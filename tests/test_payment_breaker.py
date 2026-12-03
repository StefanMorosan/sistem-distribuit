"""Circuit breaker pe apelul către Payment Service și pauza worker-ului (increment 3)."""

import threading
import time

from conftest import order_message

from sds.config import load_settings
from sds.consumer import Outcome, process_one
from sds.deadline import CancelToken, Deadline
from sds.logs import StructuredLogger
from sds.payment_worker import PaymentEffect, run_worker
from sds.resilience import CircuitBreaker
from sds.testing import FakeClock, LoseResponses


def charge(client, key="pay-ORD-1"):
    return client.charge(idempotency_key=key, order_id="ORD-1", amount_cents=100, currency="MDL",
                         correlation_id="corr-b", deadline=Deadline(5))


def make_breaker(clock):
    return CircuitBreaker("payment-service", failure_rate=0.5, window=10, min_calls=3, open_s=5, clock=clock)


def test_breaker_opens_after_service_failures_and_then_sends_nothing(payment_env, make_payment_client):
    clock = FakeClock()
    client = make_payment_client(payment_env.http, breaker=make_breaker(clock))
    payment_env.faults.unavailable_count = 99
    first = charge(client)
    assert first.status == "unavailable" and client.breaker.state == "open"

    seen = []
    payment_env.http.event_hooks = {"request": [seen.append]}
    second = charge(client, key="pay-ORD-2")
    assert seen == [] and second.status == "unavailable" and second.error_code == "CIRCUIT_OPEN"


def test_business_rejections_do_not_open_the_breaker(payment_env, make_payment_client):
    clock = FakeClock()
    client = make_payment_client(payment_env.http, breaker=make_breaker(clock))
    charge(client)
    for _ in range(5):
        assert client.charge(idempotency_key="pay-ORD-1", order_id="ORD-1", amount_cents=999, currency="MDL",
                             correlation_id="c", deadline=Deadline(5)).status == "rejected"  # 409 KEY_REUSED
    assert client.breaker.state == "closed"


def test_ambiguous_attempt_with_open_breaker_is_unknown_without_reconciliation(payment_env, make_payment_client):
    clock = FakeClock()
    client = make_payment_client(payment_env.http, breaker=make_breaker(clock))
    payment_env.http.event_hooks = {"response": [LoseResponses(3)]}
    outcome = charge(client)
    assert outcome.status == "unknown" and outcome.error_code == "CIRCUIT_OPEN"
    assert payment_env.store.count_completed("ORD-1") == 1  # plata există; se confirmă la redare, cu aceeași cheie


def test_half_open_probe_resumes_payments(payment_env, make_payment_client):
    clock = FakeClock()
    client = make_payment_client(payment_env.http, breaker=make_breaker(clock))
    payment_env.faults.unavailable_count = 3
    charge(client)
    assert client.breaker.state == "open"
    clock.advance(5)
    assert charge(client).status == "captured" and client.breaker.state == "closed"


def test_effect_reports_unavailable_while_circuit_is_open(order_env, payment_env, make_payment_client):
    clock = FakeClock()
    client = make_payment_client(payment_env.http, breaker=make_breaker(clock))
    effect = PaymentEffect(order_env.repo, client, deadline_s=5)
    payment_env.faults.unavailable_count = 99
    order_env.broker.publish(order_message("m-1", order_id="ORD-B1"))
    assert process_one(order_env.broker, effect, StructuredLogger("w", sink=lambda _l: None)) is Outcome.RETRY
    assert effect.available() is False
    clock.advance(5)
    assert effect.available() is True  # half-open: worker-ul poate trimite o probă


def test_worker_pauses_instead_of_burning_delivery_attempts(tmp_path, logs):
    """Serviciul de plăți este oprit. Fără pauză, fiecare livrare ar eșua și mesajul ar ajunge în dead letter."""
    import socket

    from sds.broker import Broker

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {
        "SDS_BROKER_DB": str(tmp_path / "broker.db"), "SDS_ORDERS_DB": str(tmp_path / "orders.db"),
        "SDS_PAYMENT_BASE_URL": f"http://127.0.0.1:{port}", "SDS_VISIBILITY_TIMEOUT_S": "10",
        "SDS_RPC_DEADLINE_S": "1", "SDS_RPC_ATTEMPT_TIMEOUT_S": "0.2", "SDS_RPC_BASE_BACKOFF_S": "0.01",
        "SDS_RPC_MAX_BACKOFF_S": "0.02", "SDS_WORKER_POLL_INTERVAL_S": "0.05", "SDS_BASE_BACKOFF_S": "0.05",
        "SDS_MAX_BACKOFF_S": "0.05", "SDS_MAX_ATTEMPTS": "5", "SDS_PAYMENT_BREAKER_MIN_CALLS": "3",
        "SDS_PAYMENT_BREAKER_OPEN_S": "30", "SDS_WORKER_HEALTH_PORT": "0",
    }
    settings = load_settings(env)
    broker = Broker(settings.broker_db)
    broker.publish(order_message("m-pause", order_id="ORD-P"))
    cancel = CancelToken()
    worker = threading.Thread(target=run_worker, args=(settings,),
                              kwargs={"cancel": cancel, "logger": StructuredLogger("payment-worker", sink=logs)})
    worker.start()
    time.sleep(1.0)  # cu backoff-ul broker-ului de 0,05 s, fără pauză s-ar epuiza toate cele 5 livrări
    cancel.cancel()
    worker.join(timeout=5)
    status = broker.status_of("m-pause")
    broker.close()
    assert status["status"] != "dead" and status["attempts"] == 1
    assert logs.events("worker_paused") and logs.events("circuit_state_changed")[0]["result"] == "closed->open"
