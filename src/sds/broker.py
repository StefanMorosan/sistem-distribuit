"""Broker SQLite cu livrare at-least-once.

Garanții oferite de broker (detalii și limite în docs/adr/0001-*.md):
- publish este idempotent după messageId: retry-ul producătorului nu creează un duplicat în broker;
- lease: un mesaj livrat devine invizibil până expiră visibility timeout, apoi este redat;
- fencing token: ack/nack reușesc numai pentru numărul încercării curente. Un consumator întârziat
  nu poate confirma sau respinge o livrare pe care broker-ul a redat-o deja altcuiva;
- retry cu backoff exponențial și full jitter, cu număr maxim de încercări;
  după epuizarea lor (sau la o eroare permanentă) mesajul ajunge în dead letter (status 'dead').

Broker-ul nu validează conținutul: validarea contractului este responsabilitatea producătorului
(Producer.send) și a consumatorului (consumer.process_one).

Increment 2: o instanță poate fi folosită din mai multe fire (endpoint-urile FastAPI sincrone rulează
într-un threadpool). Conexiunea SQLite este partajată, iar accesul este serializat printr-un lock.
"""

from __future__ import annotations

import json
import random
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Callable, Iterator, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    message_id     TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    message_type   TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    occurred_at    TEXT NOT NULL,
    body           TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('ready', 'leased', 'acked', 'dead')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    max_attempts   INTEGER NOT NULL,
    not_before     REAL NOT NULL DEFAULT 0,
    lease_until    REAL,
    last_error     TEXT
);
CREATE INDEX IF NOT EXISTS idx_messages_pick ON messages (status, not_before);
"""


@dataclass(frozen=True)
class Leased:
    message_id: str
    correlation_id: str
    body: dict
    attempt: int  # fencing token: numărul încercării care a obținut lease-ul

    @property
    def redelivered(self) -> bool:
        return self.attempt > 1


class Broker:
    def __init__(
        self,
        path: str,
        *,
        visibility_timeout_s: float = 30.0,
        max_attempts: int = 5,
        base_backoff_s: float = 1.0,
        max_backoff_s: float = 60.0,
        now: Callable[[], float] = time.time,
        rng: Optional[random.Random] = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts trebuie să fie cel puțin 1")
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, isolation_level=None, timeout=5.0, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(SCHEMA)
        self._visibility = visibility_timeout_s
        self._max_attempts = max_attempts
        self._base = base_backoff_s
        self._cap = max_backoff_s
        self._now = now
        self._rng = rng or random.Random()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    # ------------------------------------------------------------------ producător
    def publish(self, envelope: dict) -> bool:
        """Inserează mesajul. Returnează False dacă messageId există deja (retry sigur)."""
        with self._tx() as c:
            cur = c.execute(
                """INSERT OR IGNORE INTO messages
                   (message_id, correlation_id, message_type, schema_version, occurred_at,
                    body, status, attempts, max_attempts, not_before)
                   VALUES (?, ?, ?, ?, ?, ?, 'ready', 0, ?, 0)""",
                (
                    envelope["messageId"],
                    envelope["correlationId"],
                    envelope["messageType"],
                    envelope["schemaVersion"],
                    envelope["occurredAt"],
                    json.dumps(envelope, ensure_ascii=False),
                    self._max_attempts,
                ),
            )
            return cur.rowcount == 1

    # ------------------------------------------------------------------ consumator
    def lease(self) -> Optional[Leased]:
        """Obține următorul mesaj livrabil. Lease-urile expirate sunt redate (contorizate ca încercări)."""
        while True:
            now = self._now()
            with self._tx() as c:
                row = c.execute(
                    """SELECT message_id, correlation_id, body, attempts, max_attempts
                       FROM messages
                       WHERE (status = 'ready' AND not_before <= :now)
                          OR (status = 'leased' AND lease_until <= :now)
                       ORDER BY not_before, rowid
                       LIMIT 1""",
                    {"now": now},
                ).fetchone()
                if row is None:
                    return None
                if row["attempts"] >= row["max_attempts"]:
                    # Încercările au fost epuizate (de ex. consumatorul a căzut de fiecare dată): dead letter.
                    c.execute(
                        "UPDATE messages SET status = 'dead', lease_until = NULL, last_error = ? WHERE message_id = ?",
                        ("MAX_ATTEMPTS_EXCEEDED", row["message_id"]),
                    )
                    continue
                attempt = row["attempts"] + 1
                c.execute(
                    "UPDATE messages SET status = 'leased', attempts = ?, lease_until = ? WHERE message_id = ?",
                    (attempt, now + self._visibility, row["message_id"]),
                )
                return Leased(
                    message_id=row["message_id"],
                    correlation_id=row["correlation_id"],
                    body=json.loads(row["body"]),
                    attempt=attempt,
                )

    def ack(self, message_id: str, attempt: int) -> bool:
        """Confirmă procesarea. False dacă fencing token-ul nu mai corespunde (lease pierdut)."""
        with self._tx() as c:
            cur = c.execute(
                """UPDATE messages SET status = 'acked', lease_until = NULL
                   WHERE message_id = ? AND status = 'leased' AND attempts = ?""",
                (message_id, attempt),
            )
            return cur.rowcount == 1

    def nack(self, message_id: str, attempt: int, error_code: str, *, transient: bool = True) -> str:
        """Respinge o livrare. Returnează 'retry', 'dead' sau 'stale'."""
        now = self._now()
        with self._tx() as c:
            row = c.execute(
                "SELECT attempts, max_attempts FROM messages WHERE message_id = ? AND status = 'leased' AND attempts = ?",
                (message_id, attempt),
            ).fetchone()
            if row is None:
                return "stale"
            if not transient or row["attempts"] >= row["max_attempts"]:
                c.execute(
                    "UPDATE messages SET status = 'dead', lease_until = NULL, last_error = ? WHERE message_id = ?",
                    (error_code, message_id),
                )
                return "dead"
            delay = self.backoff_delay(row["attempts"])
            c.execute(
                """UPDATE messages SET status = 'ready', lease_until = NULL,
                   not_before = ?, last_error = ? WHERE message_id = ?""",
                (now + delay, error_code, message_id),
            )
            return "retry"

    def backoff_delay(self, attempt: int) -> float:
        """Exponențial cu plafon și full jitter: uniform(0, min(cap, base * 2^(attempt-1)))."""
        cap = min(self._cap, self._base * (2 ** (attempt - 1)))
        return self._rng.uniform(0, cap)

    # ------------------------------------------------------------------ diagnostic
    def status_of(self, message_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT message_id, status, attempts, max_attempts, not_before, last_error FROM messages WHERE message_id = ?",
                (message_id,),
            ).fetchone()
        return dict(row) if row else None

    def ping(self) -> None:
        """Verificare ieftină pentru readiness: baza răspunde. Fără efecte."""
        with self._lock:
            self._conn.execute("SELECT 1").fetchone()

    def stats(self) -> dict:
        """Numărul de mesaje pe stări: backlog-ul (`ready`), în procesare (`leased`), dead letter (`dead`)."""
        with self._lock:
            rows = self._conn.execute("SELECT status, COUNT(*) FROM messages GROUP BY status").fetchall()
        counts = {"ready": 0, "leased": 0, "acked": 0, "dead": 0}
        counts.update({status: n for status, n in rows})
        return counts

    def dead_letters(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                """SELECT message_id, correlation_id, message_type, attempts, last_error
                   FROM messages WHERE status = 'dead' ORDER BY rowid"""
            ).fetchall()
        return [dict(r) for r in rows]
