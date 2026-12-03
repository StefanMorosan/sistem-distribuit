"""Serviciul extern de plăți (increment 2), accesat prin HTTP. Contract: contracts/payment-service.v1.md.

Problema rezolvată: un client care nu primește răspunsul nu știe dacă plata s-a efectuat. Serviciul face
operația idempotentă după antetul `Idempotency-Key`:
1. rezervare atomică a cheii (stare `processing`, cu lock care expiră);
2. procesare; înainte de commit se verifică deadline-ul propagat. Dacă a expirat, rezervarea este
   eliberată și NU se face nicio plată (nimeni nu mai așteaptă rezultatul);
3. commit (stare `completed`), apoi răspuns.
O cerere repetată cu aceeași cheie și același conținut primește exact rezultatul memorat
(`Idempotent-Replayed: true`) fără o a doua plată. Aceeași cheie cu alt conținut -> 409.

Fereastra care rămâne: după commit și înainte ca răspunsul să ajungă la client. Pe ea o acoperă clientul,
prin retry cu aceeași cheie sau prin interogarea `GET /v1/payments/{key}` (reconciliere).

Increment 4: dacă este configurat un token (SDS_PAYMENT_API_TOKEN / _FILE), rutele /v1 cer
`Authorization: Bearer <token>`, comparat în timp constant. Tokenul nu este logat. Rutele /health nu cer token.
"""

from __future__ import annotations

import hmac
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Annotated, Callable, Iterator, Literal, Optional

from fastapi import Depends, FastAPI, Header, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from .http_common import (
    IDEMPOTENCY_HEADER,
    REPLAYED_HEADER,
    ApiError,
    correlation_id_of,
    deadline_of,
    error_responses,
    header_docs,
    install_http_common,
    request_hash,
    require_idempotency_key,
)
from .health import Check, add_health_routes
from .logs import StructuredLogger

API_VERSION = "1.1.0"


# ---------------------------------------------------------------------------------------------- contract
class PaymentRequest(BaseModel):
    """Câmpurile necunoscute sunt ignorate (compatibilitate înainte)."""

    model_config = ConfigDict(extra="ignore")

    orderId: Annotated[str, StringConstraints(min_length=1, max_length=64)]
    amountCents: Annotated[int, Field(strict=True, ge=0)]
    # Opțional, cu valoare implicită: un client care nu trimite moneda rămâne valid.
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")] = "MDL"


class PaymentResponse(BaseModel):
    paymentId: str
    idempotencyKey: str
    orderId: str
    amountCents: int
    currency: str
    status: Literal["captured", "declined"]
    processedAt: str


# ---------------------------------------------------------------------------------------------- injectare eșecuri
@dataclass
class FaultInjector:
    """Injectare controlată de eșecuri, doar din cod (teste și scenarii). Nu este expusă prin HTTP.

    - `unavailable_count`: următoarele N cereri POST primesc 503 înainte de orice efect;
    - `latency_s` / `latency_count`: întârziere ÎNAINTE de commit (dependență lentă);
    - `response_delay_s` / `response_delay_count`: întârziere după ce rezultatul este durabil (commit nou
      sau replay din memoria de idempotență) și înainte de răspuns. Un client cu timeout mai mic pierde
      răspunsul, deși plata s-a efectuat (scenariul critic).
    """

    unavailable_count: int = 0
    latency_s: float = 0.0
    latency_count: int = 0
    response_delay_s: float = 0.0
    response_delay_count: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def _take(self, name: str) -> bool:
        with self._lock:
            left = getattr(self, name)
            if left > 0:
                setattr(self, name, left - 1)
                return True
            return False

    def take_unavailable(self) -> bool:
        return self._take("unavailable_count")

    def before_commit(self) -> None:
        if self.latency_s > 0 and self._take("latency_count"):
            time.sleep(self.latency_s)

    def before_response(self) -> None:
        if self.response_delay_s > 0 and self._take("response_delay_count"):
            time.sleep(self.response_delay_s)


# ---------------------------------------------------------------------------------------------- stocare
class PaymentStore:
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS payments (
        idempotency_key TEXT PRIMARY KEY,
        request_hash    TEXT NOT NULL,
        state           TEXT NOT NULL CHECK (state IN ('processing', 'completed')),
        locked_until    REAL,
        payment_id      TEXT,
        order_id        TEXT NOT NULL,
        amount_cents    INTEGER NOT NULL,
        currency        TEXT NOT NULL,
        status          TEXT CHECK (status IN ('captured', 'declined')),
        correlation_id  TEXT NOT NULL,
        created_at      TEXT NOT NULL,
        processed_at    TEXT
    );
    """

    def __init__(self, path: str, *, now: Callable[[], float] = time.time) -> None:
        self._path = path
        self._now = now
        with self._connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.executescript(self.SCHEMA)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        # O conexiune per operație: endpoint-urile sincrone rulează în fire diferite.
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

    def reserve(self, key: str, req_hash: str, data: dict, correlation_id: str, lock_s: float) -> tuple[str, Optional[dict]]:
        """Returnează ('reserved'|'replay'|'conflict'|'in_progress', rând)."""
        now = self._now()
        with self._tx() as c:
            row = c.execute("SELECT * FROM payments WHERE idempotency_key = ?", (key,)).fetchone()
            if row is None:
                c.execute(
                    """INSERT INTO payments (idempotency_key, request_hash, state, locked_until, order_id,
                       amount_cents, currency, correlation_id, created_at)
                       VALUES (?, ?, 'processing', ?, ?, ?, ?, ?, ?)""",
                    (key, req_hash, now + lock_s, data["orderId"], data["amountCents"], data["currency"],
                     correlation_id, _utc_now()),
                )
                return "reserved", None
            row = dict(row)
            if row["request_hash"] != req_hash:
                return "conflict", row
            if row["state"] == "completed":
                return "replay", row
            if row["locked_until"] is not None and row["locked_until"] > now:
                return "in_progress", row
            # Rezervare abandonată (procesul a căzut înainte de commit): fără efect, poate fi preluată.
            c.execute("UPDATE payments SET locked_until = ?, correlation_id = ? WHERE idempotency_key = ?",
                      (now + lock_s, correlation_id, key))
            return "reserved", None

    def complete(self, key: str, status: str) -> dict:
        with self._tx() as c:
            c.execute(
                """UPDATE payments SET state = 'completed', locked_until = NULL, payment_id = ?, status = ?,
                   processed_at = ? WHERE idempotency_key = ? AND state = 'processing'""",
                (f"pay-{uuid.uuid4()}", status, _utc_now(), key),
            )
            return dict(c.execute("SELECT * FROM payments WHERE idempotency_key = ?", (key,)).fetchone())

    def release(self, key: str) -> None:
        with self._tx() as c:
            c.execute("DELETE FROM payments WHERE idempotency_key = ? AND state = 'processing'", (key,))

    def ping(self) -> None:
        with self._connect() as c:
            c.execute("SELECT 1").fetchone()

    def get(self, key: str) -> Optional[dict]:
        with self._connect() as c:
            row = c.execute("SELECT * FROM payments WHERE idempotency_key = ?", (key,)).fetchone()
            return dict(row) if row else None

    def count_completed(self, order_id: str) -> int:
        """Numărul de plăți efectuate pentru o comandă. Folosit în teste ca măsură a efectelor duplicate."""
        with self._connect() as c:
            return c.execute("SELECT COUNT(*) FROM payments WHERE order_id = ? AND state = 'completed'",
                             (order_id,)).fetchone()[0]

    def is_locked(self, row: dict) -> bool:
        return row["state"] == "processing" and row["locked_until"] is not None and row["locked_until"] > self._now()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _to_response(row: dict) -> PaymentResponse:
    return PaymentResponse(
        paymentId=row["payment_id"], idempotencyKey=row["idempotency_key"], orderId=row["order_id"],
        amountCents=row["amount_cents"], currency=row["currency"], status=row["status"],
        processedAt=row["processed_at"],
    )


# ---------------------------------------------------------------------------------------------- aplicația
def create_payment_app(
    store: PaymentStore,
    *,
    logger: Optional[StructuredLogger] = None,
    decline_above_cents: int = 1_000_000,
    lock_s: float = 10.0,
    faults: Optional[FaultInjector] = None,
    api_token: str = "",
) -> FastAPI:
    log = logger or StructuredLogger("payment-service")
    faults = faults or FaultInjector()
    app = FastAPI(title="Payment Service", version=API_VERSION,
                  description="Serviciu extern de plăți. Contract: contracts/payment-service.v1.md")
    app.state.store = store
    app.state.faults = faults
    install_http_common(app, log)
    add_health_routes(app, "payment-service", [Check("paymentsDb", store.ping)])
    expected = f"Bearer {api_token}".encode("utf-8") if api_token else b""

    def require_token(authorization: Annotated[Optional[str], Header(include_in_schema=False)] = None) -> None:
        if not expected:
            return
        if authorization is None or not hmac.compare_digest(authorization.encode("utf-8"), expected):
            raise ApiError(401, "UNAUTHORIZED", "token lipsă sau invalid", headers={"WWW-Authenticate": "Bearer"})

    @app.post(
        "/v1/payments",
        status_code=201,
        openapi_extra=header_docs(idempotency_required=True, bearer_auth=True),
        dependencies=[Depends(require_token)],
        response_model=PaymentResponse,
        responses=error_responses(400, 401, 409, 422, 503, 504),
        summary="Efectuează o plată (idempotent după Idempotency-Key)",
    )
    def create_payment(
        body: PaymentRequest,
        request: Request,
        response: Response,
        idempotency_key: Annotated[Optional[str], Header(alias=IDEMPOTENCY_HEADER)] = None,
    ) -> PaymentResponse:
        started = time.monotonic()
        key = require_idempotency_key(idempotency_key)
        cid = correlation_id_of(request)
        deadline = deadline_of(request)

        if faults.take_unavailable():
            raise ApiError(503, "SERVICE_UNAVAILABLE", "serviciul este temporar indisponibil",
                           headers={"Retry-After": "1"})

        data = body.model_dump()
        # Lock-ul trebuie să acopere toată procesarea; dacă cererea are deadline, procesarea se oprește la el.
        effective_lock = lock_s if deadline is None else max(lock_s, deadline.remaining() + 1.0)
        state, row = store.reserve(key, request_hash(data), data, cid, effective_lock)
        if state == "conflict":
            raise ApiError(409, "IDEMPOTENCY_KEY_REUSED", "cheia a fost folosită pentru o altă cerere")
        if state == "in_progress":
            raise ApiError(409, "IDEMPOTENCY_KEY_IN_PROGRESS", "o cerere cu această cheie este în procesare",
                           headers={"Retry-After": "1"})
        if state == "replay":
            response.headers[REPLAYED_HEADER] = "true"
            log.event("payment_replayed", correlation_id=cid, request_id=key, result=row["status"],
                      duration_ms=(time.monotonic() - started) * 1000)
            faults.before_response()
            return _to_response(row)

        try:
            faults.before_commit()
            if deadline is not None and deadline.expired:
                store.release(key)
                log.event("payment_aborted", level="WARNING", correlation_id=cid, request_id=key,
                          result="not_executed", duration_ms=(time.monotonic() - started) * 1000,
                          error_code="DEADLINE_EXCEEDED")
                raise ApiError(504, "DEADLINE_EXCEEDED", "deadline-ul a expirat înainte de commit; plata NU s-a efectuat")
            status = "declined" if data["amountCents"] > decline_above_cents else "captured"
            row = store.complete(key, status)
        except ApiError:
            raise
        except Exception:
            store.release(key)
            raise

        log.event("payment_processed", correlation_id=cid, request_id=key, result=row["status"],
                  duration_ms=(time.monotonic() - started) * 1000)
        faults.before_response()
        return _to_response(row)

    @app.get(
        "/v1/payments/{idempotency_key}",
        dependencies=[Depends(require_token)],
        response_model=PaymentResponse,
        responses=error_responses(401, 404, 409, 422),
        summary="Starea unei plăți după cheia de idempotență (reconciliere)",
    )
    def get_payment(idempotency_key: str) -> PaymentResponse:
        row = store.get(idempotency_key)
        if row is not None and row["state"] == "completed":
            return _to_response(row)
        if row is not None and store.is_locked(row):
            raise ApiError(409, "IDEMPOTENCY_KEY_IN_PROGRESS", "plata este în procesare", headers={"Retry-After": "1"})
        # Fără rând sau rezervare abandonată: nicio plată nu a fost efectuată cu această cheie.
        raise ApiError(404, "PAYMENT_NOT_FOUND", "nu există o plată efectuată cu această cheie")

    return app


def create_app_from_env() -> FastAPI:
    from .config import load_settings

    s = load_settings()
    # Doar pentru demonstrații (scenariul „worker saturat”): latență înainte de commit, pentru fiecare cerere.
    latency_s = float(os.environ.get("SDS_PAYMENT_FAULT_LATENCY_MS", "0")) / 1000
    faults = FaultInjector(latency_s=latency_s, latency_count=10**12 if latency_s > 0 else 0)
    return create_payment_app(PaymentStore(s.payment_db), decline_above_cents=s.payment_decline_above_cents,
                              lock_s=s.payment_lock_s, faults=faults, api_token=s.payment_api_token)


def main() -> None:  # pragma: no cover - punct de intrare
    import os

    import uvicorn

    from .config import apply_env_file, load_settings

    apply_env_file()

    s = load_settings()
    os.makedirs(os.path.dirname(s.payment_db) or ".", exist_ok=True)
    uvicorn.run(create_app_from_env(), host=s.bind_host, port=s.payment_api_port, access_log=False)


if __name__ == "__main__":  # pragma: no cover
    main()
