"""Order Service: înregistrarea comenzilor, transactional outbox și rezultatele plăților (increment 2).

Probleme rezolvate:
1. Clientul care nu primește răspunsul la POST /v1/orders repetă cererea cu același `Idempotency-Key`
   și primește aceeași comandă (același `orderId`), nu o comandă nouă.
2. Comanda și evenimentul `order.submitted` sunt scrise în aceeași tranzacție SQLite (tabelele
   `order_requests` și `outbox`). Publicarea în broker se face după commit, de către `relay_outbox`.
   Dacă broker-ul este indisponibil sau procesul cade după commit, evenimentul rămâne în outbox și
   este publicat ulterior. `publish` este idempotent după `messageId` (ADR-0001), deci o republicare
   după o cădere între publish și marcarea ca publicat nu creează duplicate.
3. `messageId` este derivat determinist din `orderId` (UUID v5): o comandă are un singur eveniment,
   indiferent de câte ori este republicat.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator, Optional

from .contracts import validate
from .logs import StructuredLogger
from .producer import Producer, build_message

_NAMESPACE = uuid.UUID("5d0f3a52-6c1e-4b8e-9d64-3f1c0a2b7e91")


def message_id_for(order_id: str) -> str:
    return str(uuid.uuid5(_NAMESPACE, f"order.submitted:{order_id}"))


def payment_key_for(order_id: str) -> str:
    """Cheia de idempotență a plății este o cheie de business: o comandă se plătește cel mult o dată,
    chiar dacă există mai multe mesaje pentru ea (limita din ADR-0001 este acoperită pe această cale)."""
    return f"pay-{order_id}"


class IdempotencyConflict(Exception):
    """Aceeași cheie de idempotență a fost trimisă cu alt conținut."""


@dataclass(frozen=True)
class OrderRecord:
    order_id: str
    idempotency_key: str
    amount_cents: int
    currency: str
    correlation_id: str
    message_id: str
    created_at: str


class OrderRepository:
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS order_requests (
        order_id        TEXT PRIMARY KEY,
        idempotency_key TEXT NOT NULL UNIQUE,
        request_hash    TEXT NOT NULL,
        amount_cents    INTEGER NOT NULL,
        currency        TEXT NOT NULL,
        correlation_id  TEXT NOT NULL,
        message_id      TEXT NOT NULL,
        created_at      TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS outbox (
        message_id   TEXT PRIMARY KEY,
        body         TEXT NOT NULL,
        created_at   TEXT NOT NULL,
        published_at TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (published_at, created_at);
    CREATE TABLE IF NOT EXISTS payment_results (
        order_id    TEXT PRIMARY KEY,
        message_id  TEXT NOT NULL,
        payment_id  TEXT NOT NULL,
        status      TEXT NOT NULL CHECK (status IN ('captured', 'declined')),
        replayed    INTEGER NOT NULL,
        recorded_at TEXT NOT NULL
    );
    """

    def __init__(self, path: str) -> None:
        self._path = path
        with self._connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.executescript(self.SCHEMA)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self._path, isolation_level=None, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._connect() as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                yield c
            except BaseException:
                c.execute("ROLLBACK")
                raise
            else:
                c.execute("COMMIT")

    def ping(self) -> None:
        with self._connect() as c:
            c.execute("SELECT 1").fetchone()

    def pending_outbox_count(self) -> int:
        with self._connect() as c:
            return c.execute("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL").fetchone()[0]

    # ------------------------------------------------------------------ comenzi + outbox
    def create_or_get(self, idempotency_key: str, req_hash: str, amount_cents: int, currency: str,
                      correlation_id: str) -> tuple[OrderRecord, bool]:
        """(comanda, True) dacă a fost creată acum; (comanda existentă, False) la repetarea aceleiași cereri."""
        with self._tx() as c:
            row = c.execute("SELECT * FROM order_requests WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
            if row is not None:
                if row["request_hash"] != req_hash:
                    raise IdempotencyConflict(idempotency_key)
                return _record(row), False

            order_id = f"ORD-{uuid.uuid4().hex[:12]}"
            return self._insert(c, order_id, idempotency_key, req_hash, amount_cents, currency, correlation_id), True

    def put(self, order_id: str, req_hash: str, amount_cents: int, currency: str,
            correlation_id: str) -> tuple[OrderRecord, bool]:
        """PUT /v1/orders/{orderId}: clientul alege identificatorul, deci URL-ul este cheia de idempotență.

        (comanda, True) = creată acum; (comanda, False) = aceeași cerere repetată.
        IdempotencyConflict = id-ul există deja cu alt conținut sau a fost creat prin POST.
        O comandă acceptată nu se modifică prin PUT: plata ei poate fi deja în curs.
        """
        key = f"put:{order_id}"
        with self._tx() as c:
            row = c.execute("SELECT * FROM order_requests WHERE order_id = ?", (order_id,)).fetchone()
            if row is not None:
                if row["idempotency_key"] != key or row["request_hash"] != req_hash:
                    raise IdempotencyConflict(order_id)
                return _record(row), False
            return self._insert(c, order_id, key, req_hash, amount_cents, currency, correlation_id), True

    def _insert(self, c: sqlite3.Connection, order_id: str, idempotency_key: str, req_hash: str,
                amount_cents: int, currency: str, correlation_id: str) -> OrderRecord:
        """Comanda și evenimentul ei, în tranzacția deschisă de apelant (transactional outbox)."""
        message_id = message_id_for(order_id)
        envelope = validate(build_message(
            "order.submitted", correlation_id,
            {"orderId": order_id, "amountCents": amount_cents, "currency": currency},
            message_id=message_id,
        ))
        now = _utc_now()
        c.execute(
            """INSERT INTO order_requests (order_id, idempotency_key, request_hash, amount_cents, currency,
               correlation_id, message_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (order_id, idempotency_key, req_hash, amount_cents, currency, correlation_id, message_id, now),
        )
        c.execute("INSERT INTO outbox (message_id, body, created_at) VALUES (?, ?, ?)",
                  (message_id, json.dumps(envelope, ensure_ascii=False), now))
        row = c.execute("SELECT * FROM order_requests WHERE order_id = ?", (order_id,)).fetchone()
        return _record(row)

    def list(self, offset: int, limit: int) -> tuple[list[OrderRecord], int]:
        """O pagină de comenzi, în ordinea înregistrării, plus numărul total (GET /v1/orders?offset=&limit=)."""
        with self._connect() as c:
            total = c.execute("SELECT COUNT(*) FROM order_requests").fetchone()[0]
            rows = c.execute("SELECT * FROM order_requests ORDER BY created_at, order_id LIMIT ? OFFSET ?",
                             (limit, offset)).fetchall()
        return [_record(r) for r in rows], total

    def get(self, order_id: str) -> Optional[OrderRecord]:
        with self._connect() as c:
            row = c.execute("SELECT * FROM order_requests WHERE order_id = ?", (order_id,)).fetchone()
            return _record(row) if row else None

    def pending_outbox(self, limit: int = 100, message_id: Optional[str] = None) -> list[tuple[str, dict]]:
        with self._connect() as c:
            if message_id is not None:
                rows = c.execute("SELECT message_id, body FROM outbox WHERE message_id = ? AND published_at IS NULL",
                                 (message_id,)).fetchall()
            else:
                rows = c.execute("SELECT message_id, body FROM outbox WHERE published_at IS NULL "
                                 "ORDER BY created_at, rowid LIMIT ?", (limit,)).fetchall()
            return [(r["message_id"], json.loads(r["body"])) for r in rows]

    def mark_published(self, message_id: str) -> None:
        with self._connect() as c:
            c.execute("UPDATE outbox SET published_at = ? WHERE message_id = ? AND published_at IS NULL",
                      (_utc_now(), message_id))

    # ------------------------------------------------------------------ rezultatele plăților
    def record_payment(self, order_id: str, message_id: str, payment: dict, replayed: bool) -> bool:
        """True = rezultat înregistrat acum; False = exista deja (mesaj redat)."""
        with self._connect() as c:
            cur = c.execute(
                """INSERT OR IGNORE INTO payment_results (order_id, message_id, payment_id, status, replayed, recorded_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (order_id, message_id, payment["paymentId"], payment["status"], int(replayed), _utc_now()),
            )
            return cur.rowcount == 1

    def payment_result(self, order_id: str) -> Optional[dict]:
        with self._connect() as c:
            row = c.execute("SELECT * FROM payment_results WHERE order_id = ?", (order_id,)).fetchone()
            return dict(row) if row else None


def relay_outbox(repo: OrderRepository, producer: Producer, logger: StructuredLogger, *,
                 limit: int = 100, message_id: Optional[str] = None) -> int:
    """Publică evenimentele din outbox. Se oprește la prima eroare (broker indisponibil); restul rămân pentru
    următoarea rulare. Returnează numărul de evenimente publicate (sau găsite deja publicate) acum."""
    done = 0
    for mid, envelope in repo.pending_outbox(limit, message_id):
        try:
            producer.send(envelope)
        except Exception as exc:  # noqa: BLE001 - orice eroare a broker-ului amână publicarea
            logger.event("outbox_relay_deferred", level="WARNING", correlation_id=envelope.get("correlationId"),
                         message_id=mid, result="pending", error_code=type(exc).__name__)
            break
        repo.mark_published(mid)
        done += 1
    return done


def _record(row: sqlite3.Row) -> OrderRecord:
    return OrderRecord(
        order_id=row["order_id"], idempotency_key=row["idempotency_key"], amount_cents=row["amount_cents"],
        currency=row["currency"], correlation_id=row["correlation_id"], message_id=row["message_id"],
        created_at=row["created_at"],
    )


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
