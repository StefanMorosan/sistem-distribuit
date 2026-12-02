"""Consumatorul: efectul local este idempotent, ACK-ul se trimite după efect.

Ordinea este: lease -> validare -> efect (cu cheie messageId) -> ACK.
Dacă procesul cade după efect și înainte de ACK, broker-ul redă mesajul după visibility timeout.
Cheia de idempotență din tabela efectului face ca redarea să nu producă un al doilea efect.

Increment 2: efectul poate fi și un apel la distanță (vezi payment_worker.PaymentEffect). Un efect
semnalează explicit natura eșecului:
- TransientEffectError: rezultatul poate apărea la o încercare ulterioară -> NACK tranzitoriu (retry cu backoff);
- PermanentEffectError: retry-ul nu poate schimba rezultatul -> dead letter imediat.
"""

from __future__ import annotations

import enum
import sqlite3
import time
from datetime import datetime, timezone
from typing import Callable, Optional

from .broker import Broker
from .contracts import ContractError, validate
from .logs import StructuredLogger


class TransientEffectError(Exception):
    """Efectul nu a putut fi confirmat acum, dar poate reuși mai târziu (de ex. serviciul extern indisponibil)."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code


class PermanentEffectError(Exception):
    """Efectul a fost respins definitiv (de ex. contract încălcat de serviciul extern). Fără retry."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code


class Outcome(str, enum.Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate_ignored"
    REJECTED = "rejected_dead_letter"
    RETRY = "retry_scheduled"
    STALE = "stale_lease"


class OrderStore:
    """Efectul local: înregistrarea comenzilor. Cheia primară este messageId, deci un mesaj produce cel mult un efect."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS orders (
        message_id     TEXT PRIMARY KEY,
        order_id       TEXT NOT NULL,
        amount_cents   INTEGER NOT NULL,
        correlation_id TEXT NOT NULL,
        applied_at     TEXT NOT NULL
    );
    """

    def __init__(self, path: str) -> None:
        self._conn = sqlite3.connect(path, isolation_level=None, timeout=5.0)
        self._conn.executescript(self.SCHEMA)

    def close(self) -> None:
        self._conn.close()

    def apply_once(self, message: dict) -> bool:
        """True = efect aplicat acum; False = mesajul fusese deja aplicat (duplicat ignorat)."""
        payload = message["payload"]
        try:
            self._conn.execute(
                "INSERT INTO orders (message_id, order_id, amount_cents, correlation_id, applied_at) VALUES (?, ?, ?, ?, ?)",
                (
                    message["messageId"],
                    payload["orderId"],
                    payload["amountCents"],
                    message["correlationId"],
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
        except sqlite3.IntegrityError:
            return False
        return True

    def count_effects(self, order_id: str) -> int:
        return self._conn.execute("SELECT COUNT(*) FROM orders WHERE order_id = ?", (order_id,)).fetchone()[0]


class NaiveOrderStore(OrderStore):
    """Doar pentru comparație în scenarii: fără cheie de idempotență. NU se folosește în producție."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS orders_naive (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id   TEXT NOT NULL,
        order_id     TEXT NOT NULL,
        amount_cents INTEGER NOT NULL
    );
    """

    def apply_once(self, message: dict) -> bool:
        payload = message["payload"]
        self._conn.execute(
            "INSERT INTO orders_naive (message_id, order_id, amount_cents) VALUES (?, ?, ?)",
            (message["messageId"], payload["orderId"], payload["amountCents"]),
        )
        return True

    def count_effects(self, order_id: str) -> int:
        return self._conn.execute("SELECT COUNT(*) FROM orders_naive WHERE order_id = ?", (order_id,)).fetchone()[0]


def process_one(
    broker: Broker,
    store: OrderStore,
    logger: StructuredLogger,
    *,
    after_effect: Optional[Callable[[dict], None]] = None,
) -> Optional[Outcome]:
    """Procesează cel mult un mesaj. `after_effect` este punctul de injectare a eșecului (doar teste/scenarii)."""
    leased = broker.lease()
    if leased is None:
        return None

    started = time.monotonic()
    mid, cid, attempt = leased.message_id, leased.correlation_id, leased.attempt

    def elapsed() -> float:
        return (time.monotonic() - started) * 1000

    try:
        message = validate(leased.body)
    except ContractError as exc:
        verdict = broker.nack(mid, attempt, exc.code, transient=False)
        logger.event(
            "message_rejected", level="ERROR", correlation_id=cid, message_id=mid,
            result=f"{Outcome.REJECTED.value}:{verdict}", duration_ms=elapsed(), error_code=exc.code,
        )
        return Outcome.REJECTED

    try:
        applied = store.apply_once(message)
    except (sqlite3.OperationalError, TransientEffectError) as exc:
        code = getattr(exc, "code", "EFFECT_TEMPORARILY_UNAVAILABLE")
        verdict = broker.nack(mid, attempt, code, transient=True)
        outcome = Outcome.RETRY if verdict == "retry" else Outcome.REJECTED
        logger.event(
            "effect_failed_transient", level="WARNING", correlation_id=cid, message_id=mid,
            result=f"{outcome.value}:{verdict}", duration_ms=elapsed(), error_code=code,
        )
        return outcome
    except PermanentEffectError as exc:
        verdict = broker.nack(mid, attempt, exc.code, transient=False)
        logger.event(
            "effect_failed_permanent", level="ERROR", correlation_id=cid, message_id=mid,
            result=f"{Outcome.REJECTED.value}:{verdict}", duration_ms=elapsed(), error_code=exc.code,
        )
        return Outcome.REJECTED

    if after_effect is not None:
        after_effect(message)

    acked = broker.ack(mid, attempt)
    if not acked:
        outcome = Outcome.STALE
    else:
        outcome = Outcome.APPLIED if applied else Outcome.DUPLICATE
    logger.event(
        "message_processed", level="INFO" if acked else "WARNING", correlation_id=cid, message_id=mid,
        result=f"{outcome.value}:attempt={attempt}", duration_ms=elapsed(),
    )
    return outcome
