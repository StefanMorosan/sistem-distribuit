"""Health checks: live vs ready, dependențe obligatorii și opționale, sonda Docker (increment 4)."""

import asyncio
import json
import sqlite3
import urllib.request

import pytest
from conftest import FakeBackend, gateway_for, order_message
from fastapi.testclient import TestClient

from sds.cache import SafeCache
from sds.health import Check, HealthEndpoints, run_checks
from sds.healthcheck import probe
from sds.logs import StructuredLogger
from sds.order_api import create_order_app
from sds.payment_worker import PaymentEffect, WorkerHealthServer, worker_health
from sds.resilience import CircuitBreaker
from sds.testing import FakeClock, ServerThread

QUIET = StructuredLogger("t", sink=lambda _l: None)


def ok():
    return None


def boom():
    raise ConnectionError("down")


def test_status_is_ready_degraded_or_not_ready():
    async def scenario():
        return (
            await run_checks([Check("a", ok), Check("b", ok)]),
            await run_checks([Check("a", ok), Check("opt", boom, required=False)]),
            await run_checks([Check("a", boom), Check("opt", ok, required=False)]),
        )

    (s1, _), (s2, r2), (s3, r3) = asyncio.run(scenario())
    assert (s1, s2, s3) == ("ready", "degraded", "not_ready")
    assert r2["opt"] == {"status": "down", "required": False, "error": "ConnectionError", "latencyMs": r2["opt"]["latencyMs"]}
    assert r3["a"]["status"] == "down"


def test_slow_check_times_out_instead_of_blocking_the_probe():
    async def slow():
        await asyncio.sleep(5)

    status, report = asyncio.run(run_checks([Check("slow", slow)], timeout_s=0.05))
    assert status == "not_ready" and report["slow"]["error"] == "TimeoutError"


def test_ready_result_is_cached_to_keep_probes_cheap():
    clock = FakeClock()
    calls = []
    health = HealthEndpoints("x", [Check("a", lambda: calls.append(1))], cache_s=1.0, clock=clock)

    async def scenario():
        await health.ready()
        await health.ready()
        clock.advance(1.0)
        await health.ready()

    asyncio.run(scenario())
    assert len(calls) == 2


def test_order_api_ready_degraded_and_not_ready(order_env):
    r = order_env.http.get("/health/ready")
    assert r.status_code == 200 and r.json()["status"] == "ready"
    assert r.json()["checks"]["outbox"]["pending"] == 0
    assert order_env.http.get("/health/live").json()["status"] == "live"

    class BrokerDown:
        def ping(self):
            raise sqlite3.OperationalError("broker indisponibil")

    degraded = TestClient(create_order_app(order_env.repo, BrokerDown(), logger=QUIET)).get("/health/ready")
    assert degraded.status_code == 200 and degraded.json()["status"] == "degraded"  # outbox-ul acoperă broker-ul

    class RepoDown:
        def ping(self):
            raise sqlite3.OperationalError("disc plin")

        def pending_outbox_count(self):
            raise sqlite3.OperationalError("disc plin")

    not_ready = TestClient(create_order_app(RepoDown(), order_env.broker, logger=QUIET)).get("/health/ready")
    assert not_ready.status_code == 503 and not_ready.json()["status"] == "not_ready"
    assert TestClient(create_order_app(RepoDown(), order_env.broker, logger=QUIET)).get("/health/live").status_code == 200


def test_health_probes_are_not_logged_at_info(order_env, logs):
    order_env.http.get("/health/ready")
    order_env.http.get("/health/live")
    assert [r for r in logs if r["event"] == "http_request" and r["path"].startswith("/health")] == []


def test_gateway_not_ready_when_all_circuits_open_and_degraded_without_cache():
    class DownCache:
        async def get(self, k): raise ConnectionError()
        async def set(self, k, v, t): raise ConnectionError()
        async def delete(self, k): raise ConnectionError()
        async def ping(self): raise ConnectionError()

    b1, b2 = FakeBackend("b1", "down"), FakeBackend("b2", "down")

    async def scenario():
        _, client = gateway_for(b1, b2, cache=SafeCache(DownCache()))
        first = await client.get("/health/ready")
        for i in range(12):
            await client.get(f"/v1/orders/ORD-{i}")
        await asyncio.sleep(1.05)  # rezultatul readiness este păstrat 1 s
        return first, await client.get("/health/ready")

    first, after = asyncio.run(scenario())
    assert first.status_code == 200 and first.json()["status"] == "degraded"
    assert first.json()["checks"]["cache"]["status"] == "down"
    assert after.status_code == 503 and after.json()["checks"]["backends"]["status"] == "down"


def _get(url):
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(url, timeout=2) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_worker_health_server_reports_backlog_and_paused_state(order_env, payment_env, make_payment_client):
    clock = FakeClock()
    breaker = CircuitBreaker("payment-service", min_calls=3, window=10, open_s=5, clock=clock)
    effect = PaymentEffect(order_env.repo, make_payment_client(payment_env.http, breaker=breaker), deadline_s=5)
    for i in range(3):
        order_env.broker.publish(order_message(f"m-{i}", order_id=f"ORD-H{i}"))
    server = WorkerHealthServer(0, worker_health(order_env.broker, order_env.repo, effect), host="127.0.0.1").start()
    try:
        base = f"http://127.0.0.1:{server.port}"
        code, body = _get(base + "/health/ready")
        assert code == 200 and body["status"] == "ready" and body["checks"]["backlog"]["ready"] == 3
        assert _get(base + "/health/live")[1]["status"] == "live"
        assert _get(base + "/nope")[0] == 404
        for _ in range(3):
            breaker.record_failure()
        server_health = worker_health(order_env.broker, order_env.repo, effect)
        status, report = asyncio.run(run_checks(server_health.checks))
        assert status == "degraded" and report["paymentService"]["status"] == "down"
    finally:
        server.stop()


def test_docker_probe_exit_codes(order_env):
    app = create_order_app(order_env.repo, order_env.broker, logger=QUIET)
    with ServerThread(app) as server:
        assert probe(f"{server.base_url}/health/ready") == 0
        assert probe(f"{server.base_url}/v1/orders/missing") == 1  # 404 nu este „sănătos”
    assert probe(f"{server.base_url}/health/ready", timeout_s=0.5) == 1  # serverul oprit


@pytest.mark.parametrize("path", ["/health/live", "/health/ready"])
def test_health_endpoints_do_not_require_auth(tmp_path, path):
    from sds.payment_service import PaymentStore, create_payment_app

    http = TestClient(create_payment_app(PaymentStore(str(tmp_path / "p.db")), logger=QUIET, api_token="t" * 32))
    assert http.get(path).status_code == 200
