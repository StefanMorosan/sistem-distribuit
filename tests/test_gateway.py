"""Gateway: load balancing, timeout, retry, circuit breaker, limitarea concurenței, cache (increment 3)."""

import asyncio
import time

import pytest
from conftest import FakeBackend, gateway_for

from sds.cache import MemoryCache, SafeCache
from sds.gateway import GatewayConfig
from sds.testing import FakeClock


def run(coro):
    return asyncio.run(coro)


# ------------------------------------------------------------------ load balancing
def test_requests_are_spread_across_healthy_backends():
    b1, b2 = FakeBackend("b1"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2)
        for i in range(10):
            assert (await client.get(f"/v1/orders/ORD-{i}")).status_code == 200

    run(scenario())
    assert (b1.calls, b2.calls) == (5, 5)


def test_least_outstanding_sends_less_traffic_to_slow_backend():
    slow, fast = FakeBackend("b1", "slow", delay_s=0.2), FakeBackend("b2", "slow", delay_s=0.005)

    async def scenario():
        _, client = gateway_for(slow, fast, attempt_timeout_s=0.5)

        async def later(i):
            await asyncio.sleep(i * 0.01)  # cereri eșalonate, ca de la clienți independenți
            return await client.get(f"/v1/orders/ORD-{i}")

        await asyncio.gather(*(later(i) for i in range(40)))

    run(scenario())
    assert slow.calls * 3 < fast.calls


def test_bulkhead_overflows_to_other_backend():
    slow, fast = FakeBackend("b1", "slow", delay_s=0.3), FakeBackend("b2", "slow", delay_s=0.3)

    async def scenario():
        _, client = gateway_for(slow, fast, backend_max_inflight=2, attempt_timeout_s=1.0, balancing="round_robin")
        return await asyncio.gather(*(client.get(f"/v1/orders/ORD-{i}") for i in range(5)))

    responses = run(scenario())
    statuses = sorted(r.status_code for r in responses)
    # Capacitate totală 2 + 2: patru cereri sunt servite, a cincea nu are loc la nicio instanță.
    assert statuses == [200, 200, 200, 200, 503]
    assert slow.calls == 2 and fast.calls == 2
    rejected = [r for r in responses if r.status_code == 503][0]
    assert rejected.json()["error"]["code"] == "NO_BACKEND_AVAILABLE"


# ------------------------------------------------------------------ timeout și retry
def test_get_is_retried_on_another_backend_after_error():
    b1, b2 = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2, balancing="round_robin")
        return await client.get("/v1/orders/ORD-1")

    r = run(scenario())
    assert r.status_code == 200 and r.headers["X-Upstream"] == "b2"
    assert (b1.calls, b2.calls) == (1, 1)


def test_slow_backend_times_out_and_get_is_served_by_other_within_deadline():
    slow, fast = FakeBackend("b1", "slow", delay_s=2.0), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(slow, fast, balancing="round_robin", attempt_timeout_s=0.1)
        started = time.monotonic()
        r = await client.get("/v1/orders/ORD-1")
        return r, time.monotonic() - started

    r, elapsed = run(scenario())
    assert r.status_code == 200 and r.headers["X-Upstream"] == "b2"
    assert elapsed < 0.5


def test_post_without_idempotency_key_is_not_retried_after_it_was_sent():
    b1, b2 = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2, balancing="round_robin")
        return await client.post("/v1/orders", json={"amountCents": 1})

    r = run(scenario())
    assert r.status_code == 503 and r.json()["error"]["code"] == "UPSTREAM_UNAVAILABLE"
    assert (b1.calls, b2.calls) == (1, 0)


def test_post_with_idempotency_key_is_retried():
    b1, b2 = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2, balancing="round_robin")
        return await client.post("/v1/orders", json={"amountCents": 1}, headers={"Idempotency-Key": "k-1"})

    r = run(scenario())
    assert r.status_code == 202 and r.json()["from"] == "b2"
    assert b2.requests[0].headers["Idempotency-Key"] == "k-1"


def test_post_without_key_is_retried_when_request_never_left():
    b1, b2 = FakeBackend("b1", "down"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2, balancing="round_robin")
        return await client.post("/v1/orders", json={"amountCents": 1})

    assert run(scenario()).status_code == 202  # conexiune refuzată: cererea nu a ajuns, deci retry sigur


def test_put_is_retried_on_another_backend_because_put_is_idempotent():
    b1, b2 = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2, balancing="round_robin")
        return await client.put("/v1/orders/SRC-1", json={"amountCents": 1})

    r = run(scenario())
    assert r.status_code == 201 and r.json()["from"] == "b2"  # fără Idempotency-Key: URL-ul este cheia
    assert (b1.calls, b2.calls) == (1, 1)


def test_deadline_is_propagated_and_respected():
    b1, b2 = FakeBackend("b1", "slow", delay_s=2.0), FakeBackend("b2", "slow", delay_s=2.0)

    async def scenario():
        _, client = gateway_for(b1, b2, attempt_timeout_s=0.5, request_timeout_s=5.0)
        started = time.monotonic()
        r = await client.get("/v1/orders/ORD-1", headers={"X-Timeout-Ms": "300"})
        return r, time.monotonic() - started

    r, elapsed = run(scenario())
    assert r.status_code == 504 and r.json()["error"]["code"] == "UPSTREAM_TIMEOUT"
    assert elapsed < 0.6
    assert int(b1.requests[0].headers["X-Timeout-Ms"]) <= 300


def test_correlation_id_is_propagated_to_backend_and_echoed():
    b1 = FakeBackend("b1")

    async def scenario():
        _, client = gateway_for(b1)
        return await client.get("/v1/orders/ORD-1", headers={"X-Correlation-ID": "corr-gw"})

    r = run(scenario())
    assert r.headers["X-Correlation-ID"] == "corr-gw"
    assert b1.requests[0].headers["X-Correlation-ID"] == "corr-gw"


def test_backend_4xx_is_passed_through_without_retry():
    b1, b2 = FakeBackend("b1"), FakeBackend("b2")

    async def scenario():
        _, client = gateway_for(b1, b2)
        return await client.get("/v1/orders/missing")

    r = run(scenario())
    assert r.status_code == 404 and r.json()["error"]["code"] == "ORDER_NOT_FOUND"
    assert b1.calls + b2.calls == 1


# ------------------------------------------------------------------ circuit breaker
def test_breaker_opens_and_failing_backend_stops_receiving_traffic():
    clock = FakeClock()
    bad, good = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        gw, client = gateway_for(bad, good, clock=clock, balancing="round_robin")
        for i in range(10):
            assert (await client.get(f"/v1/orders/ORD-{i}")).status_code == 200
        calls_when_open = bad.calls
        for i in range(10):
            await client.get(f"/v1/orders/ORD-x{i}")
        status = (await client.get("/gateway/status")).json()
        return calls_when_open, status

    calls_when_open, status = run(scenario())
    assert bad.calls == calls_when_open  # circuit deschis: nicio cerere nouă către b1
    assert status["backends"][0]["breaker"]["state"] == "open"


def test_half_open_probe_closes_breaker_when_backend_recovers():
    clock = FakeClock()
    flaky, good = FakeBackend("b1", "error"), FakeBackend("b2")

    async def scenario():
        gw, client = gateway_for(flaky, good, clock=clock, balancing="round_robin")
        for i in range(8):
            await client.get(f"/v1/orders/ORD-{i}")
        assert gw.balancer.backends[0].breaker.state == "open"
        flaky.mode = "ok"
        clock.advance(5)
        for i in range(4):
            await client.get(f"/v1/orders/ORD-r{i}")
        return gw.balancer.backends[0].breaker.state

    assert run(scenario()) == "closed"
    assert flaky.calls > 4


def test_all_backends_unavailable_returns_503_with_retry_after():
    b1, b2 = FakeBackend("b1", "down"), FakeBackend("b2", "down")

    async def scenario():
        _, client = gateway_for(b1, b2)
        return [await client.get(f"/v1/orders/ORD-{i}") for i in range(12)]

    responses = run(scenario())
    assert all(r.status_code == 503 and r.headers["Retry-After"] == "1" for r in responses)
    codes = {r.json()["error"]["code"] for r in responses}
    assert codes <= {"UPSTREAM_UNAVAILABLE", "NO_BACKEND_AVAILABLE"} and "NO_BACKEND_AVAILABLE" in codes


# ------------------------------------------------------------------ limitarea concurenței
def test_global_limit_sheds_load_fast_with_503_overloaded():
    slow = FakeBackend("b1", "slow", delay_s=0.2)

    async def scenario():
        _, client = gateway_for(slow, max_inflight=2, max_queue_wait_s=0.0, attempt_timeout_s=1.0)
        started = time.monotonic()
        responses = await asyncio.gather(*(client.get(f"/v1/orders/ORD-{i}") for i in range(6)))
        return responses, time.monotonic() - started

    responses, elapsed = run(scenario())
    statuses = sorted(r.status_code for r in responses)
    assert statuses == [200, 200, 503, 503, 503, 503]
    rejected = [r for r in responses if r.status_code == 503]
    assert all(r.json()["error"]["code"] == "OVERLOADED" and r.headers["Retry-After"] == "1" for r in rejected)
    assert slow.calls == 2


# ------------------------------------------------------------------ cache
def test_cache_miss_then_hit_respects_backend_max_age():
    clock = FakeClock()
    b1 = FakeBackend("b1")
    cache = SafeCache(MemoryCache(clock=clock))

    async def scenario():
        _, client = gateway_for(b1, cache=cache)
        labels = [(await client.get("/v1/orders/ORD-1")).headers["X-Cache"] for _ in range(3)]
        clock.advance(2.01)  # max-age=2 expirat
        labels.append((await client.get("/v1/orders/ORD-1")).headers["X-Cache"])
        return labels

    assert run(scenario()) == ["MISS", "HIT", "HIT", "MISS"]
    assert b1.calls == 2


def test_responses_without_max_age_errors_and_queries_are_not_cached():
    b1 = FakeBackend("b1")
    b1.cache_control = "no-store"
    cache = SafeCache(MemoryCache())

    async def scenario():
        _, client = gateway_for(b1, cache=cache)
        await client.get("/v1/orders/ORD-1")
        await client.get("/v1/orders/ORD-1")
        await client.get("/v1/orders/missing")
        await client.get("/v1/orders/missing")
        r = await client.get("/v1/orders/ORD-1?x=1")
        return r.headers["X-Cache"]

    assert run(scenario()) == "BYPASS"
    assert b1.calls == 5


def test_json_and_xml_are_cached_separately_and_never_mixed():
    b1 = FakeBackend("b1")
    cache = SafeCache(MemoryCache())

    async def scenario():
        _, client = gateway_for(b1, cache=cache)
        xml1 = await client.get("/v1/orders/ORD-1", headers={"Accept": "application/xml"})
        json1 = await client.get("/v1/orders/ORD-1")
        xml2 = await client.get("/v1/orders/ORD-1", headers={"Accept": "application/xml"})
        json2 = await client.get("/v1/orders/ORD-1", headers={"Accept": "application/json"})
        return xml1, json1, xml2, json2

    xml1, json1, xml2, json2 = run(scenario())
    assert [r.headers["X-Cache"] for r in (xml1, json1, xml2, json2)] == ["MISS", "MISS", "HIT", "HIT"]
    assert xml2.headers["content-type"].startswith("application/xml") and xml2.text.startswith("<order>")
    assert json2.json()["orderId"] == "ORD-1"
    assert xml1.headers["vary"] == "Accept"
    assert b1.calls == 2


def test_unsupported_accept_bypasses_cache():
    b1 = FakeBackend("b1")
    cache = SafeCache(MemoryCache())

    async def scenario():
        _, client = gateway_for(b1, cache=cache)
        await client.get("/v1/orders/ORD-1", headers={"Accept": "text/html"})
        return await client.get("/v1/orders/ORD-1", headers={"Accept": "text/html"})

    assert run(scenario()).headers["X-Cache"] == "BYPASS"
    assert b1.calls == 2


def test_concurrent_misses_are_coalesced_into_one_backend_call():
    b1 = FakeBackend("b1", "slow", delay_s=0.05)
    cache = SafeCache(MemoryCache())

    async def scenario():
        _, client = gateway_for(b1, cache=cache, attempt_timeout_s=0.5)
        return await asyncio.gather(*(client.get("/v1/orders/ORD-HOT") for _ in range(20)))

    responses = run(scenario())
    assert all(r.status_code == 200 for r in responses)
    assert b1.calls == 1
    labels = [r.headers["X-Cache"] for r in responses]
    assert labels.count("MISS") == 1 and labels.count("COALESCED") == 19


def test_stale_copy_is_served_when_no_backend_can_answer():
    clock = FakeClock()
    b1 = FakeBackend("b1")
    cache = SafeCache(MemoryCache(clock=clock))

    async def scenario():
        _, client = gateway_for(b1, cache=cache, clock=clock, stale_ttl_s=300)
        await client.get("/v1/orders/ORD-1")
        clock.advance(10)  # copia proaspătă a expirat, copia stale nu
        b1.mode = "down"
        return await client.get("/v1/orders/ORD-1"), await client.get("/v1/orders/ORD-unknown")

    stale, unknown = run(scenario())
    assert stale.status_code == 200 and stale.headers["X-Cache"] == "STALE"
    assert stale.headers["Warning"].startswith("110") and int(stale.headers["Age"]) >= 0
    assert unknown.status_code == 503  # nu există nicio copie: eroare explicită, nu date inventate


class BrokenCache:
    async def get(self, key):
        raise ConnectionError("redis down")

    async def set(self, key, value, ttl_s):
        raise ConnectionError("redis down")

    async def delete(self, key):
        raise ConnectionError("redis down")


def test_cache_failure_fails_open_and_cache_breaker_stops_trying():
    b1 = FakeBackend("b1")
    cache = SafeCache(BrokenCache())

    async def scenario():
        _, client = gateway_for(b1, cache=cache)
        return [await client.get(f"/v1/orders/ORD-{i}") for i in range(10)]

    responses = run(scenario())
    assert all(r.status_code == 200 for r in responses)
    assert b1.calls == 10
    assert cache.breaker.state == "open" and cache.stats["skipped"] > 0


# ------------------------------------------------------------------ configurare
def test_config_from_env_and_unprotected_mode():
    cfg = GatewayConfig.from_env({"SDS_GW_BACKENDS": "http://a:1/, http://b:2", "SDS_GW_MAX_ATTEMPTS": "3"})
    assert cfg.backends == ("http://a:1", "http://b:2") and cfg.max_attempts == 3 and cfg.breaker_enabled
    off = GatewayConfig.from_env({"SDS_GW_BACKENDS": "http://a:1", "SDS_GW_PROTECTIONS": "off"})
    assert off.balancing == "round_robin" and off.max_attempts == 1 and not off.breaker_enabled
    assert off.max_inflight == 0 and off.attempt_timeout_s == 30
    with pytest.raises(ValueError):
        GatewayConfig.from_env({"SDS_GW_BACKENDS": "http://a:1", "SDS_GW_ATTEMPT_TIMEOUT_S": "5",
                                "SDS_GW_REQUEST_TIMEOUT_S": "1"})


def test_unprotected_gateway_waits_for_slow_backend_and_does_not_retry():
    slow, fast = FakeBackend("b1", "slow", delay_s=0.3), FakeBackend("b2")

    async def scenario():
        unprotected = vars(GatewayConfig(backends=("x",)).unprotected())
        _, client = gateway_for(slow, fast, **{k: v for k, v in unprotected.items() if k != "backends"})
        started = time.monotonic()
        r = await client.get("/v1/orders/ORD-1")
        return r, time.monotonic() - started

    r, elapsed = run(scenario())
    assert r.status_code == 200 and r.headers["X-Upstream"] == "b1"
    assert elapsed >= 0.3  # fără timeout scurt și fără retry, clientul așteaptă instanța lentă
