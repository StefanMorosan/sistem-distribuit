"""Cache: TTL după stare, Redis, fail-open, invalidare din worker (increment 3)."""

import asyncio

import fakeredis
import pytest
from conftest import FakeBackend, gateway_for, post_order

from sds.cache import (
    CacheInvalidator,
    MemoryCache,
    RedisCache,
    SafeCache,
    build_cache,
    max_age_of,
    order_key,
    stale_key,
)
from sds.logs import StructuredLogger
from sds.testing import FakeClock


def run(coro):
    return asyncio.run(coro)


@pytest.mark.parametrize("header, expected", [
    ("max-age=2", 2), ("public, max-age=300", 300), ("MAX-AGE=5, must-revalidate", 5),
    (None, None), ("", None), ("no-store", None), ("private, max-age=60", None), ("max-age=0", None),
    ("no-cache, max-age=10", None), ("s-maxage=10", None),
])
def test_max_age_parsing(header, expected):
    assert max_age_of(header) == expected


def test_memory_cache_ttl_and_lru():
    clock = FakeClock()

    async def scenario():
        c = MemoryCache(max_entries=2, clock=clock)
        await c.set("a", {"v": 1}, 1.0)
        await c.set("b", {"v": 2}, 10.0)
        assert await c.get("a") == {"v": 1}  # „a” devine cea mai recent folosită
        await c.set("c", {"v": 3}, 10.0)     # evacuează „b”
        assert await c.get("b") is None
        clock.advance(1.0)
        assert await c.get("a") is None      # TTL expirat
        await c.delete("c")
        return await c.get("c")

    assert run(scenario()) is None


def test_redis_cache_sets_ttl_in_redis():
    server = fakeredis.FakeServer()

    async def scenario():
        client = fakeredis.FakeAsyncRedis(server=server, decode_responses=True)
        c = RedisCache(client)
        await c.set(order_key("ORD-1"), {"status": 200}, 2.0)
        ttl_ms = await client.pttl(order_key("ORD-1"))
        value = await c.get(order_key("ORD-1"))
        await c.delete(order_key("ORD-1"))
        return ttl_ms, value, await c.get(order_key("ORD-1"))

    ttl_ms, value, after = run(scenario())
    assert 0 < ttl_ms <= 2000 and value == {"status": 200} and after is None


class SlowCache:
    async def get(self, key):
        await asyncio.sleep(1)

    async def set(self, key, value, ttl_s):
        await asyncio.sleep(1)

    async def delete(self, key):
        await asyncio.sleep(1)


def test_safe_cache_times_out_and_returns_miss():
    logs = []

    async def scenario():
        c = SafeCache(SlowCache(), timeout_s=0.02, logger=StructuredLogger("cache", sink=logs.append))
        return await c.get("k"), c.stats["errors"]

    value, errors = run(scenario())
    assert value is None and errors == 1
    assert '"errorCode": "TimeoutError"' in logs[0]


def test_build_cache_variants():
    assert build_cache("") is None and build_cache("off") is None
    assert isinstance(build_cache("memory").inner, MemoryCache)
    assert isinstance(build_cache("redis://127.0.0.1:6379/0").inner, RedisCache)
    with pytest.raises(ValueError):
        build_cache("memcached://x")
    assert CacheInvalidator.from_url("memory") is None and CacheInvalidator.from_url("") is None


def test_invalidator_deletes_only_fresh_key_and_survives_redis_failure():
    server = fakeredis.FakeServer()
    sync = fakeredis.FakeRedis(server=server)
    sync.set(order_key("ORD-1"), "x")
    sync.set(order_key("ORD-1", "xml"), "x")
    sync.set(stale_key("ORD-1"), "x")
    logs = []
    inv = CacheInvalidator(sync, logger=StructuredLogger("w", sink=logs.append))
    assert inv.invalidate_order("ORD-1", correlation_id="corr-i")
    assert sync.get(order_key("ORD-1")) is None and sync.get(stale_key("ORD-1")) is not None
    assert sync.get(order_key("ORD-1", "xml")) is None  # ambele forme (JSON și XML) ale comenzii

    server.connected = False  # Redis indisponibil
    assert inv.invalidate_order("ORD-1") is False
    assert "cache_invalidation_failed" in logs[-1]


def test_end_to_end_payment_invalidates_gateway_cache(order_env, payment_env, make_payment_client):
    """Gateway (Redis async) + worker (Redis sync) pe același server: după plată, următorul GET vede `paid`."""
    from fastapi.testclient import TestClient  # noqa: F401 - order_env folosește TestClient
    import httpx

    from sds.consumer import process_one
    from sds.payment_worker import PaymentEffect

    server = fakeredis.FakeServer()
    order_id = post_order(order_env.http).json()["orderId"]
    effect = PaymentEffect(order_env.repo, make_payment_client(payment_env.http), deadline_s=5,
                           invalidator=CacheInvalidator(fakeredis.FakeRedis(server=server)))

    async def scenario():
        cache = SafeCache(RedisCache(fakeredis.FakeAsyncRedis(server=server, decode_responses=True)))
        from sds.gateway import Gateway, GatewayConfig, create_gateway_app

        http = httpx.AsyncClient(mounts={"http://b1": httpx.ASGITransport(order_env.app)})
        gw = Gateway(GatewayConfig(backends=("http://b1",)), http=http, cache=cache,
                     logger=StructuredLogger("gateway", sink=lambda _l: None))
        client = httpx.AsyncClient(transport=httpx.ASGITransport(create_gateway_app(gw)), base_url="http://gw")
        first = await client.get(f"/v1/orders/{order_id}")
        cached = await client.get(f"/v1/orders/{order_id}")
        await asyncio.to_thread(process_one, order_env.broker, effect, StructuredLogger("w", sink=lambda _l: None))
        after = await client.get(f"/v1/orders/{order_id}")
        again = await client.get(f"/v1/orders/{order_id}")
        return first, cached, after, again

    first, cached, after, again = run(scenario())
    assert (first.headers["X-Cache"], first.json()["status"]) == ("MISS", "accepted")
    assert first.headers["Cache-Control"] == "max-age=2"
    assert (cached.headers["X-Cache"], cached.json()["status"]) == ("HIT", "accepted")
    assert (after.headers["X-Cache"], after.json()["status"]) == ("MISS", "paid")  # invalidat, nu așteaptă TTL
    assert after.headers["Cache-Control"] == "max-age=300"  # stare finală: TTL lung
    assert again.headers["X-Cache"] == "HIT"


def test_order_api_sets_ttl_by_status(order_env):
    from sds.order_service import message_id_for

    order_id = post_order(order_env.http).json()["orderId"]
    assert order_env.http.get(f"/v1/orders/{order_id}").headers["Cache-Control"] == "max-age=2"
    order_env.repo.record_payment(order_id, message_id_for(order_id), {"paymentId": "p", "status": "declined"}, False)
    assert order_env.http.get(f"/v1/orders/{order_id}").headers["Cache-Control"] == "max-age=300"


def test_gateway_hit_does_not_touch_backend():
    b1 = FakeBackend("b1")

    async def scenario():
        _, client = gateway_for(b1, cache=SafeCache(MemoryCache()))
        for _ in range(5):
            await client.get("/v1/orders/ORD-1")

    run(scenario())
    assert b1.calls == 1
