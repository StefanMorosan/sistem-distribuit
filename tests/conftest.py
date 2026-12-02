import json
import random
from types import SimpleNamespace

import pytest

from sds.broker import Broker
from sds.consumer import OrderStore
from sds.logs import StructuredLogger
from sds.producer import Producer, build_message
from sds.testing import FakeClock


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def make_broker(tmp_path, clock):
    created = []

    def _make(**kwargs):
        opts = dict(visibility_timeout_s=10, max_attempts=3, base_backoff_s=1, max_backoff_s=8,
                    now=clock, rng=random.Random(1))
        opts.update(kwargs)
        broker = Broker(str(tmp_path / f"broker-{len(created)}.db"), **opts)
        created.append(broker)
        return broker

    yield _make
    for b in created:
        b.close()


@pytest.fixture
def store(tmp_path):
    s = OrderStore(str(tmp_path / "orders.db"))
    yield s
    s.close()


@pytest.fixture
def captured_logs():
    lines = []
    return lines, StructuredLogger("test", sink=lines.append)


def order_message(message_id="msg-1", correlation_id="corr-1", order_id="ORD-1", amount=1250):
    return build_message(
        "order.submitted", correlation_id, {"orderId": order_id, "amountCents": amount}, message_id=message_id
    )


@pytest.fixture
def producer(make_broker, captured_logs):
    broker = make_broker()
    return broker, Producer(broker, StructuredLogger("producer", sink=lambda _l: None))


# ---------------------------------------------------------------------------------------------- increment 2
from fastapi.testclient import TestClient  # noqa: E402

from sds.order_api import create_order_app  # noqa: E402
from sds.order_service import OrderRepository  # noqa: E402
from sds.payment_client import PaymentClient, RetryPolicy  # noqa: E402
from sds.payment_service import FaultInjector, PaymentStore, create_payment_app  # noqa: E402

FAST_POLICY = RetryPolicy(max_attempts=3, attempt_timeout_s=1.0, base_backoff_s=0.001, max_backoff_s=0.002)


class LogSink(list):
    """Colectează log-urile JSON ca dicționare."""

    def __call__(self, line):
        self.append(json.loads(line))

    def events(self, name):
        return [r for r in self if r["event"] == name]


@pytest.fixture
def logs():
    return LogSink()


@pytest.fixture
def payment_env(tmp_path, logs):
    """Serviciul de plăți în proces (TestClient), cu injector de eșecuri și log-uri colectate."""
    store = PaymentStore(str(tmp_path / "payments.db"))
    faults = FaultInjector()
    app = create_payment_app(store, logger=StructuredLogger("payment-service", sink=logs), faults=faults,
                             decline_above_cents=1_000_000)
    http = TestClient(app)
    yield SimpleNamespace(store=store, faults=faults, app=app, http=http, logs=logs)
    http.close()


@pytest.fixture
def make_payment_client(logs):
    def _make(http, policy=FAST_POLICY, **kwargs):
        kwargs.setdefault("rng", random.Random(3))
        kwargs.setdefault("sleep", lambda _s: None)
        return PaymentClient(http, policy=policy, logger=StructuredLogger("payment-client", sink=logs), **kwargs)

    return _make


@pytest.fixture
def order_env(tmp_path, make_broker, logs):
    repo = OrderRepository(str(tmp_path / "orders.db"))
    broker = make_broker()
    app = create_order_app(repo, broker, logger=StructuredLogger("order-api", sink=logs))
    http = TestClient(app)
    yield SimpleNamespace(repo=repo, broker=broker, app=app, http=http, logs=logs)
    http.close()


def post_order(http, key="client-key-1", amount=1250, correlation_id="corr-lab2", **extra):
    headers = {"Idempotency-Key": key, "X-Correlation-ID": correlation_id}
    return http.post("/v1/orders", json={"amountCents": amount, **extra}, headers=headers)
