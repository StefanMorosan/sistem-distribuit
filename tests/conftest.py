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


# ---------------------------------------------------------------------------------------------- increment 3
import asyncio  # noqa: E402

import httpx  # noqa: E402


class FakeBackend(httpx.AsyncBaseTransport):
    """O instanță Order API programabilă, pentru testele gateway-ului.

    mode: "ok" | "slow" (așteaptă `delay_s`, apoi ok) | "error" (500) | "down" (conexiune refuzată)
          | "overloaded" (503). Înregistrează antetele primite.
    """

    def __init__(self, name: str, mode: str = "ok", delay_s: float = 0.0, status: str = "accepted") -> None:
        self.name = name
        self.mode = mode
        self.delay_s = delay_s
        self.order_status = status
        self.cache_control = "max-age=2"
        self.calls = 0
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        self.requests.append(request)
        if self.mode == "down":
            raise httpx.ConnectError("connection refused (simulat)", request=request)
        if self.mode == "slow":
            await asyncio.sleep(self.delay_s)
        if self.mode == "error":
            return httpx.Response(500, json={"error": {"code": "INTERNAL_ERROR", "message": "x", "correlationId": None}})
        if self.mode == "overloaded":
            return httpx.Response(503, json={"error": {"code": "SERVICE_UNAVAILABLE", "message": "x", "correlationId": None}})
        path = request.url.path
        if request.method == "POST":
            return httpx.Response(202, json={"orderId": "ORD-1", "status": "accepted", "from": self.name})
        if request.method == "PUT":
            return httpx.Response(201, json={"orderId": path.rsplit("/", 1)[1], "status": "accepted", "from": self.name})
        if "xml" in request.headers.get("accept", ""):
            order_id = path.rsplit("/", 1)[1]
            body = f"<order><orderId>{order_id}</orderId><status>{self.order_status}</status><from>{self.name}</from></order>"
            return httpx.Response(200, content=body.encode(), headers={
                "Content-Type": "application/xml", "Cache-Control": self.cache_control, "Vary": "Accept"})
        if path == "/v1/orders/missing":
            return httpx.Response(404, json={"error": {"code": "ORDER_NOT_FOUND", "message": "x", "correlationId": None}})
        return httpx.Response(200, json={"orderId": path.rsplit("/", 1)[1], "status": self.order_status, "from": self.name},
                              headers={"Cache-Control": self.cache_control})


def gateway_for(*backends, cache=None, logs=None, clock=None, **config):
    """Gateway cu backend-urile date, plus un client ASGI către el. Se folosește în interiorul asyncio.run."""
    import random as _random

    from sds.gateway import Gateway, GatewayConfig, create_gateway_app

    urls = tuple(f"http://{b.name}" for b in backends)
    http = httpx.AsyncClient(mounts={f"http://{b.name}": b for b in backends})
    opts = dict(attempt_timeout_s=0.2, request_timeout_s=1.0, retry_base_backoff_s=0.001,
                breaker_min_calls=4, breaker_window=10, breaker_open_s=5.0)
    opts.update(config)
    cfg = GatewayConfig(backends=urls, **opts)
    kwargs = {"clock": clock} if clock is not None else {}
    gw = Gateway(cfg, http=http, cache=cache, rng=_random.Random(1),
                 logger=StructuredLogger("gateway", sink=logs if logs is not None else (lambda _l: None)), **kwargs)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(create_gateway_app(gw)), base_url="http://gw")
    return gw, client
