"""Increment 3 pe rețea reală: gateway + două instanțe Order API (uvicorn) + Redis real, dacă este instalat.

Testele cu Redis sunt sărite automat dacă `redis-server` nu există (de ex. pe Windows fără Docker/WSL).
"""

import shutil
import socket
import subprocess
import time

import httpx
import pytest

from sds.broker import Broker
from sds.cache import build_cache
from sds.gateway import Gateway, GatewayConfig, create_gateway_app
from sds.logs import StructuredLogger
from sds.order_api import OrderFaults, create_order_app
from sds.order_service import OrderRepository
from sds.testing import ServerThread

pytestmark = pytest.mark.network
QUIET = StructuredLogger("test", sink=lambda _l: None)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def redis_url():
    binary = shutil.which("redis-server")
    if binary is None:
        pytest.skip("redis-server nu este instalat")
    port = free_port()
    proc = subprocess.Popen([binary, "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = f"redis://127.0.0.1:{port}/0"
    limit = time.monotonic() + 5
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            assert time.monotonic() < limit, "redis-server nu a pornit"
            time.sleep(0.05)
    yield url
    proc.terminate()
    proc.wait(timeout=5)


@pytest.fixture
def backends(tmp_path):
    repo = OrderRepository(str(tmp_path / "orders.db"))
    broker = Broker(str(tmp_path / "broker.db"))
    yield repo, broker
    broker.close()


def gateway_server(urls, cache=None, **cfg):
    config = GatewayConfig(backends=tuple(urls), attempt_timeout_s=0.3, request_timeout_s=2.0,
                           breaker_min_calls=4, breaker_window=10, breaker_open_s=30, **cfg)
    gw = Gateway(config, cache=cache, logger=QUIET)
    return gw, ServerThread(create_gateway_app(gw))


def test_redis_cache_through_real_gateway_and_backend_crash(backends, redis_url):
    repo, broker = backends
    b1 = ServerThread(create_order_app(repo, broker, logger=QUIET)).__enter__()
    b2 = ServerThread(create_order_app(repo, broker, logger=QUIET)).__enter__()
    gw, server = gateway_server([b1.base_url, b2.base_url], cache=build_cache(redis_url, logger=QUIET))
    try:
        with server:
            http = httpx.Client(base_url=server.base_url, trust_env=False)
            order_id = http.post("/v1/orders", json={"amountCents": 10},
                                 headers={"Idempotency-Key": "net-3", "X-Correlation-ID": "corr-n3"}).json()["orderId"]
            labels = [http.get(f"/v1/orders/{order_id}").headers["X-Cache"] for _ in range(3)]
            assert labels == ["MISS", "HIT", "HIT"]

            b1.__exit__(None, None, None)  # o instanță cade
            statuses = [http.get(f"/v1/orders/ORD-nope-{i}").status_code for i in range(12)]
            assert set(statuses) == {404}  # toate cererile au primit răspuns de la b2
            backend_state = http.get("/gateway/status").json()["backends"][0]["breaker"]["state"]
            assert backend_state == "open"
    finally:
        b2.__exit__(None, None, None)


def test_redis_down_gateway_still_serves_from_backends(backends):
    repo, broker = backends
    dead_redis = f"redis://127.0.0.1:{free_port()}/0"
    with ServerThread(create_order_app(repo, broker, logger=QUIET)) as b1:
        cache = build_cache(dead_redis, logger=QUIET)
        gw, server = gateway_server([b1.base_url], cache=cache)
        with server:
            http = httpx.Client(base_url=server.base_url, trust_env=False)
            started = time.monotonic()
            statuses = [http.get(f"/v1/orders/ORD-{i}").status_code for i in range(10)]
            elapsed = time.monotonic() - started
    assert statuses == [404] * 10
    assert cache.breaker.state == "open" and cache.stats["skipped"] > 0
    assert elapsed < 3  # cache-ul căzut nu blochează cererile


def test_real_slow_backend_is_avoided_by_timeout_and_retry(backends):
    repo, broker = backends
    slow = ServerThread(create_order_app(repo, broker, logger=QUIET, faults=OrderFaults(latency_s=1.0))).__enter__()
    fast = ServerThread(create_order_app(repo, broker, logger=QUIET)).__enter__()
    gw, server = gateway_server([slow.base_url, fast.base_url], balancing="round_robin")
    try:
        with server:
            http = httpx.Client(base_url=server.base_url, trust_env=False)
            durations = []
            for i in range(6):
                started = time.monotonic()
                assert http.get(f"/v1/orders/ORD-{i}").status_code == 404
                durations.append(time.monotonic() - started)
    finally:
        time.sleep(1.0)  # cererile abandonate la instanța lentă se termină
        slow.__exit__(None, None, None)
        fast.__exit__(None, None, None)
    assert max(durations) < 0.8  # niciun client nu a așteptat secunda instanței lente
