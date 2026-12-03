"""Worker-ul de plăți (increment 2): consumatorul B din arhitectura de referință.

Leagă fluxul asincron din increment 1 de apelul sincron către serviciul extern:
    outbox -> broker -> process_one (lab1) -> PaymentEffect.apply_once -> PaymentClient.charge -> Payment Service

PaymentEffect respectă interfața efectului din increment 1 (`apply_once` întoarce True/False), deci
garanțiile din ADR-0001 (at-least-once, ACK după efect, retry finit, dead letter) rămân valabile.
Rezultatele apelului la distanță sunt traduse astfel:
- captured / declined  -> rezultatul se înregistrează local, apoi ACK;
- unavailable          -> TransientEffectError(PAYMENT_SERVICE_UNAVAILABLE): NACK, retry cu backoff în broker;
- unknown              -> TransientEffectError(PAYMENT_OUTCOME_UNKNOWN): NACK; la redare se folosește
                          ACEEAȘI cheie, deci serviciul întoarce rezultatul memorat dacă plata s-a efectuat;
- rejected             -> PermanentEffectError(PAYMENT_REJECTED): dead letter, fără retry.

Increment 3:
- circuit breaker pe apelul către Payment Service. Cât timp este deschis, worker-ul NU mai preia mesaje
  (`worker_paused`): altfel fiecare livrare ar eșua imediat și ar consuma din `SDS_MAX_ATTEMPTS`,
  iar o pană lungă ar trimite comenzi valide în dead letter;
- după înregistrarea rezultatului plății, worker-ul invalidează cheia comenzii din cache-ul partajat.

Rulare: `python -m sds.payment_worker` (oprire cu Ctrl+C: anulare cooperativă, fără mesaje pierdute).
"""

from __future__ import annotations

import random
import signal
import time
from typing import Callable, Optional

from .broker import Broker
from .cache import CacheInvalidator
from .config import Settings, load_settings
from .consumer import PermanentEffectError, TransientEffectError, process_one
from .deadline import CancelToken, Deadline
from .logs import StructuredLogger
from .order_service import OrderRepository, payment_key_for, relay_outbox
from .payment_client import PaymentClient, RetryPolicy
from .producer import Producer
from .resilience import OPEN, CircuitBreaker


class PaymentEffect:
    def __init__(
        self,
        repo: OrderRepository,
        client: PaymentClient,
        *,
        deadline_s: float,
        cancel: Optional[CancelToken] = None,
        clock: Callable[[], float] = time.monotonic,
        invalidator: Optional[CacheInvalidator] = None,
    ) -> None:
        self._repo = repo
        self._invalidator = invalidator
        self._client = client
        self._deadline_s = deadline_s
        self._cancel = cancel
        self._clock = clock

    def apply_once(self, message: dict) -> bool:
        payload = message["payload"]
        order_id = payload["orderId"]
        if self._repo.payment_result(order_id) is not None:
            return False  # rezultat deja înregistrat: mesaj redat după o cădere înainte de ACK
        outcome = self._client.charge(
            idempotency_key=payment_key_for(order_id),
            order_id=order_id,
            amount_cents=payload["amountCents"],
            currency=payload.get("currency", "MDL"),  # câmp adăugat compatibil în increment 2
            correlation_id=message["correlationId"],
            deadline=Deadline(self._deadline_s, clock=self._clock),
            cancel=self._cancel,
        )
        if outcome.resolved:
            recorded = self._repo.record_payment(order_id, message["messageId"], outcome.payment,
                                                 outcome.replayed or outcome.reconciled)
            if recorded and self._invalidator is not None:
                self._invalidator.invalidate_order(order_id, correlation_id=message["correlationId"])
            return recorded
        if outcome.status == "rejected":
            raise PermanentEffectError("PAYMENT_REJECTED", outcome.error_code or "")
        if outcome.status == "unavailable":
            raise TransientEffectError("PAYMENT_SERVICE_UNAVAILABLE", outcome.error_code or "")
        raise TransientEffectError("PAYMENT_OUTCOME_UNKNOWN", outcome.error_code or "")

    def available(self) -> bool:
        """False cât timp circuitul către Payment Service este deschis."""
        breaker = self._client.breaker
        return breaker is None or breaker.state != OPEN

    def count_effects(self, order_id: str) -> int:
        return 1 if self._repo.payment_result(order_id) is not None else 0


def build_worker(settings: Settings, *, cancel: CancelToken, logger: Optional[StructuredLogger] = None,
                 client: Optional[PaymentClient] = None):
    settings.validate()
    log = logger or StructuredLogger("payment-worker")
    broker = Broker(settings.broker_db, visibility_timeout_s=settings.visibility_timeout_s,
                    max_attempts=settings.max_attempts, base_backoff_s=settings.base_backoff_s,
                    max_backoff_s=settings.max_backoff_s)
    repo = OrderRepository(settings.orders_db)
    policy = RetryPolicy(max_attempts=settings.rpc_max_attempts, attempt_timeout_s=settings.rpc_attempt_timeout_s,
                         base_backoff_s=settings.rpc_base_backoff_s, max_backoff_s=settings.rpc_max_backoff_s)
    if client is None:
        breaker = CircuitBreaker(
            "payment-service", failure_rate=settings.payment_breaker_failure_rate,
            window=settings.payment_breaker_window, min_calls=settings.payment_breaker_min_calls,
            open_s=settings.payment_breaker_open_s,
            on_change=lambda name, old, new: log.event("circuit_state_changed", level="WARNING",
                                                       result=f"{old}->{new}", backend=name),
        )
        client = PaymentClient.for_url(settings.payment_base_url, policy=policy, logger=log, rng=random.Random(),
                                       breaker=breaker)
    invalidator = CacheInvalidator.from_url(settings.cache_url, logger=log)
    effect = PaymentEffect(repo, client, deadline_s=settings.rpc_deadline_s, cancel=cancel, invalidator=invalidator)
    return broker, repo, effect, Producer(broker, log), log


def run_worker(settings: Settings, *, cancel: CancelToken, logger: Optional[StructuredLogger] = None) -> None:
    broker, repo, effect, producer, log = build_worker(settings, cancel=cancel, logger=logger)
    log.event("worker_started", result="running")
    try:
        paused = False
        while not cancel.cancelled:
            relay_outbox(repo, producer, log)
            if not effect.available():
                if not paused:
                    log.event("worker_paused", level="WARNING", result="circuit_open")
                    paused = True
                cancel.wait(settings.worker_poll_interval_s)
                continue
            if paused:
                log.event("worker_resumed", result="circuit_half_open")
                paused = False
            if process_one(broker, effect, log) is None:
                cancel.wait(settings.worker_poll_interval_s)
    finally:
        broker.close()
        log.event("worker_stopped", result="stopped")


def main() -> None:  # pragma: no cover - punct de intrare
    import os

    from .config import apply_env_file

    apply_env_file()
    settings = load_settings()
    for path in (settings.orders_db, settings.broker_db):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    cancel = CancelToken()

    def _stop(_signum, _frame):
        cancel.cancel()

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)
    run_worker(settings, cancel=cancel)


if __name__ == "__main__":  # pragma: no cover
    main()
