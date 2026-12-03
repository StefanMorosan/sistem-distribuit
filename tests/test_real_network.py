"""Integrare cu infrastructura: servere uvicorn reale pe 127.0.0.1, timeout-uri și deadline-uri reale.

Durată totală: câteva secunde. Pot fi excluse cu `python -m pytest -m "not network"`.
"""

import socket
import threading
import time

import httpx
import pytest

from sds.config import load_settings
from sds.deadline import CancelToken, Deadline
from sds.logs import StructuredLogger
from sds.order_service import payment_key_for
from sds.payment_client import PaymentClient, RetryPolicy
from sds.payment_service import FaultInjector, PaymentStore, create_payment_app
from sds.payment_worker import run_worker
from sds.testing import ServerThread

pytestmark = pytest.mark.network


@pytest.fixture
def payment_server(tmp_path, logs):
    store = PaymentStore(str(tmp_path / "payments.db"))
    faults = FaultInjector()
    app = create_payment_app(store, logger=StructuredLogger("payment-service", sink=logs), faults=faults)
    with ServerThread(app) as server:
        server.store, server.faults = store, faults
        yield server


def client_for(url, logs, **policy):
    opts = dict(max_attempts=3, attempt_timeout_s=0.3, base_backoff_s=0.05, max_backoff_s=0.1)
    opts.update(policy)
    return PaymentClient.for_url(url, policy=RetryPolicy(**opts), logger=StructuredLogger("payment-client", sink=logs))


def charge(client, deadline_s=3.0, key="pay-NET-1"):
    return client.charge(idempotency_key=key, order_id="NET-1", amount_cents=500, currency="MDL",
                         correlation_id="corr-net", deadline=Deadline(deadline_s))


def test_real_timeout_after_commit_is_resolved_by_replay(payment_server, logs):
    payment_server.faults.response_delay_s, payment_server.faults.response_delay_count = 1.0, 1
    started = time.monotonic()
    outcome = charge(client_for(payment_server.base_url, logs))
    elapsed = time.monotonic() - started
    assert outcome.status == "captured" and outcome.replayed and outcome.ambiguous
    assert elapsed < 1.0  # clientul nu a așteptat răspunsul întârziat
    assert payment_server.store.count_completed("NET-1") == 1
    first = logs.events("rpc_attempt")[0]
    assert first["errorCode"] == "PAYMENT_TIMEOUT" and first["outcomeKnown"] is False


def test_slow_dependency_respects_deadline_and_server_aborts_before_commit(payment_server, logs):
    payment_server.faults.latency_s, payment_server.faults.latency_count = 1.0, 1
    started = time.monotonic()
    outcome = charge(client_for(payment_server.base_url, logs, max_attempts=1, attempt_timeout_s=0.5), deadline_s=0.5)
    elapsed = time.monotonic() - started
    assert elapsed < 0.9  # deadline-ul total este respectat
    assert outcome.status == "unknown" and not outcome.resolved
    time.sleep(1.0)  # cererea abandonată își termină procesarea pe server
    assert payment_server.store.count_completed("NET-1") == 0
    assert payment_server.store.get("pay-NET-1") is None
    assert logs.events("payment_aborted")[0]["errorCode"] == "DEADLINE_EXCEEDED"


def test_all_responses_delayed_falls_back_to_reconciliation_over_http(payment_server, logs):
    payment_server.faults.response_delay_s, payment_server.faults.response_delay_count = 1.0, 3
    outcome = charge(client_for(payment_server.base_url, logs))
    assert outcome.status == "captured" and outcome.reconciled and outcome.attempts == 3
    assert payment_server.store.count_completed("NET-1") == 1
    time.sleep(1.0)  # răspunsurile întârziate se termină înainte de oprirea serverului


def test_connection_refused_is_reported_as_unavailable(logs):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]  # port liber, nimeni nu ascultă după închidere
    outcome = charge(client_for(f"http://127.0.0.1:{port}", logs, base_backoff_s=0.01), deadline_s=2.0)
    assert outcome.status == "unavailable" and not outcome.ambiguous
    assert outcome.error_code == "PAYMENT_SERVICE_UNREACHABLE"


def test_full_system_over_http_with_worker_process_loop(tmp_path, payment_server, logs):
    """Order API real + worker real (run_worker) + Payment Service real, cu răspunsul primei plăți pierdut."""
    from sds.broker import Broker
    from sds.order_api import create_order_app
    from sds.order_service import OrderRepository

    env = {
        "SDS_BROKER_DB": str(tmp_path / "broker.db"), "SDS_ORDERS_DB": str(tmp_path / "orders.db"),
        "SDS_PAYMENT_BASE_URL": payment_server.base_url, "SDS_VISIBILITY_TIMEOUT_S": "10",
        "SDS_RPC_DEADLINE_S": "3", "SDS_RPC_ATTEMPT_TIMEOUT_S": "0.3", "SDS_RPC_BASE_BACKOFF_S": "0.05",
        "SDS_RPC_MAX_BACKOFF_S": "0.1", "SDS_WORKER_POLL_INTERVAL_S": "0.05", "SDS_WORKER_HEALTH_PORT": "0",
    }
    settings = load_settings(env)
    payment_server.faults.response_delay_s, payment_server.faults.response_delay_count = 1.0, 1
    broker = Broker(settings.broker_db, visibility_timeout_s=settings.visibility_timeout_s)
    order_app = create_order_app(OrderRepository(settings.orders_db), broker, logger=StructuredLogger("order-api", sink=logs))
    cancel = CancelToken()
    worker = threading.Thread(target=run_worker, args=(settings,),
                              kwargs={"cancel": cancel, "logger": StructuredLogger("payment-worker", sink=logs)})
    with ServerThread(order_app) as api:
        worker.start()
        try:
            http = httpx.Client(base_url=api.base_url, trust_env=False)
            r = http.post("/v1/orders", json={"amountCents": 990},
                          headers={"Idempotency-Key": "net-order-1", "X-Correlation-ID": "corr-full"})
            assert r.status_code == 202
            order_id = r.json()["orderId"]
            limit = time.monotonic() + 8
            while http.get(f"/v1/orders/{order_id}").json()["status"] != "paid":
                assert time.monotonic() < limit, "comanda nu a fost plătită la timp"
                time.sleep(0.05)
        finally:
            cancel.cancel()
            worker.join(timeout=5)
            broker.close()
    assert not worker.is_alive()  # anularea cooperativă oprește worker-ul
    assert payment_server.store.count_completed(order_id) == 1
    assert payment_server.store.get(payment_key_for(order_id))["correlation_id"] == "corr-full"
    assert logs.events("worker_stopped")
