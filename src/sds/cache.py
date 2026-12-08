"""Cache pentru citirile frecvente (increment 3).

Ce se pune în cache: răspunsurile 200 la `GET /v1/orders/{id}`, separat pentru JSON și XML, cu TTL dictat de backend prin
`Cache-Control: max-age` (TTL după stare: o comandă în stare finală se schimbă rar, una `accepted` se
schimbă curând). Lângă copia „proaspătă” se păstrează o copie „stale”, cu TTL mai lung, servită doar
când niciun backend nu poate răspunde (stale-if-error), marcată explicit `X-Cache: STALE`.

Invalidare: worker-ul de plăți șterge cheia comenzii după ce înregistrează rezultatul plății
(`CacheInvalidator`). Cu cache în memorie (fără Redis) invalidarea nu ajunge la gateway și
vechimea maximă rămâne TTL-ul.

Cache-ul nu are voie să devină o dependență critică: `SafeCache` aplică un timeout scurt și un circuit
breaker. Dacă Redis nu răspunde, gateway-ul tratează cererea ca MISS și merge la backend (fail-open).
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections import OrderedDict
from typing import Callable, Optional, Protocol

from .logs import StructuredLogger
from .resilience import CircuitBreaker

KEY_PREFIX = "sds:"
_MAX_AGE = re.compile(r"(?:^|,)\s*max-age\s*=\s*(\d+)\s*(?:,|$)", re.IGNORECASE)


FORMATS = ("json", "xml")


def _suffix(fmt: str) -> str:
    # JSON păstrează cheia din increment 3; XML are cheie proprie (răspunsurile au `Vary: Accept`).
    return "" if fmt == "json" else f":{fmt}"


def order_key(order_id: str, fmt: str = "json") -> str:
    return f"{KEY_PREFIX}order:{order_id}{_suffix(fmt)}"


def stale_key(order_id: str, fmt: str = "json") -> str:
    return f"{KEY_PREFIX}order-stale:{order_id}{_suffix(fmt)}"


def max_age_of(cache_control: Optional[str]) -> Optional[int]:
    """TTL-ul cerut de backend. None = nu se pune în cache (lipsă antet, `no-store`, `private`, `max-age=0`)."""
    if not cache_control:
        return None
    lowered = cache_control.lower()
    if "no-store" in lowered or "private" in lowered or "no-cache" in lowered:
        return None
    match = _MAX_AGE.search(cache_control)
    if not match or int(match.group(1)) <= 0:
        return None
    return int(match.group(1))


class Cache(Protocol):
    async def get(self, key: str) -> Optional[dict]: ...
    async def set(self, key: str, value: dict, ttl_s: float) -> None: ...
    async def delete(self, key: str) -> None: ...


class MemoryCache:
    """Cache în procesul gateway-ului. Simplu și fără dependențe, dar nepartajat între instanțe și
    neinvalidabil din alt proces. LRU limitat la `max_entries`."""

    def __init__(self, *, max_entries: int = 10_000, clock: Callable[[], float] = time.monotonic) -> None:
        self._data: OrderedDict[str, tuple[float, str]] = OrderedDict()
        self._max = max_entries
        self._clock = clock

    async def get(self, key: str) -> Optional[dict]:
        item = self._data.get(key)
        if item is None:
            return None
        expires_at, raw = item
        if expires_at <= self._clock():
            self._data.pop(key, None)
            return None
        self._data.move_to_end(key)
        return json.loads(raw)

    async def set(self, key: str, value: dict, ttl_s: float) -> None:
        self._data[key] = (self._clock() + ttl_s, json.dumps(value))
        self._data.move_to_end(key)
        while len(self._data) > self._max:
            self._data.popitem(last=False)

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)

    async def ping(self) -> None:
        return None


class RedisCache:
    """Cache partajat în Redis. TTL-ul este aplicat de Redis (PX), deci expirarea nu depinde de gateway."""

    def __init__(self, client) -> None:  # client: redis.asyncio.Redis (sau fakeredis în teste)
        self._r = client

    @classmethod
    def from_url(cls, url: str, *, timeout_s: float = 0.1) -> "RedisCache":
        import redis.asyncio as redis_async

        return cls(redis_async.from_url(url, socket_timeout=timeout_s, socket_connect_timeout=timeout_s,
                                        decode_responses=True))

    async def get(self, key: str) -> Optional[dict]:
        raw = await self._r.get(key)
        return json.loads(raw) if raw is not None else None

    async def set(self, key: str, value: dict, ttl_s: float) -> None:
        await self._r.set(key, json.dumps(value), px=max(1, int(ttl_s * 1000)))

    async def delete(self, key: str) -> None:
        await self._r.delete(key)

    async def close(self) -> None:
        await self._r.aclose()

    async def ping(self) -> None:
        await self._r.ping()


class SafeCache:
    """Învelește un cache cu timeout + circuit breaker și contorizează rezultatele. Nu ridică excepții."""

    def __init__(self, inner: Cache, *, logger: Optional[StructuredLogger] = None, timeout_s: float = 0.1,
                 breaker: Optional[CircuitBreaker] = None) -> None:
        self.inner = inner
        self._log = logger or StructuredLogger("cache")
        self._timeout = timeout_s
        self.breaker = breaker or CircuitBreaker("cache", failure_rate=0.5, window=10, min_calls=5, open_s=5.0)
        self.stats = {"hit": 0, "miss": 0, "stale": 0, "coalesced": 0, "errors": 0, "skipped": 0}

    async def _call(self, op: str, coro_factory):
        if not self.breaker.allow():
            self.stats["skipped"] += 1
            return None
        try:
            result = await asyncio.wait_for(coro_factory(), timeout=self._timeout)
        except Exception as exc:  # noqa: BLE001 - orice eroare a cache-ului înseamnă „fără cache”
            self.breaker.record_failure()
            self.stats["errors"] += 1
            self._log.event("cache_error", level="WARNING", result=op, error_code=type(exc).__name__)
            return None
        self.breaker.record_success()
        return result

    async def get(self, key: str) -> Optional[dict]:
        return await self._call("get", lambda: self.inner.get(key))

    async def set(self, key: str, value: dict, ttl_s: float) -> None:
        await self._call("set", lambda: self.inner.set(key, value, ttl_s))

    async def delete(self, key: str) -> None:
        await self._call("delete", lambda: self.inner.delete(key))

    async def ping(self) -> dict:
        """Pentru readiness: întreabă direct cache-ul, fără să afecteze circuitul sau statisticile."""
        await asyncio.wait_for(self.inner.ping(), timeout=self._timeout)
        return {"backend": type(self.inner).__name__, "circuit": self.breaker.state}

    def snapshot(self) -> dict:
        return {"backend": type(self.inner).__name__, "breaker": self.breaker.snapshot(), **self.stats}


def build_cache(url: str, *, logger: Optional[StructuredLogger] = None, timeout_s: float = 0.1) -> Optional[SafeCache]:
    """`""` sau `off` -> fără cache; `memory` -> MemoryCache; `redis://...` -> RedisCache."""
    url = (url or "").strip()
    if url in ("", "off", "none"):
        return None
    if url == "memory":
        return SafeCache(MemoryCache(), logger=logger, timeout_s=timeout_s)
    if url.startswith(("redis://", "rediss://", "unix://")):
        return SafeCache(RedisCache.from_url(url, timeout_s=timeout_s), logger=logger, timeout_s=timeout_s)
    raise ValueError("SDS_CACHE_URL trebuie să fie gol, 'memory' sau o adresă redis://")


class CacheInvalidator:
    """Invalidare sincronă, folosită de worker după înregistrarea rezultatului plății. Best effort:
    o eroare este logată, nu propagată; vechimea maximă rămâne oricum TTL-ul cheii."""

    def __init__(self, client, *, logger: Optional[StructuredLogger] = None) -> None:
        self._r = client  # redis.Redis (sincron) sau fakeredis.FakeRedis
        self._log = logger or StructuredLogger("cache-invalidator")

    @classmethod
    def from_url(cls, url: str, *, logger: Optional[StructuredLogger] = None, timeout_s: float = 0.2) -> Optional["CacheInvalidator"]:
        if not url or not url.startswith(("redis://", "rediss://", "unix://")):
            return None  # fără Redis nu există un cache partajat de invalidat
        import redis

        return cls(redis.from_url(url, socket_timeout=timeout_s, socket_connect_timeout=timeout_s), logger=logger)

    def invalidate_order(self, order_id: str, *, correlation_id: Optional[str] = None) -> bool:
        try:
            self._r.delete(*(order_key(order_id, fmt) for fmt in FORMATS))  # ambele forme ale aceleiași comenzi
        except Exception as exc:  # noqa: BLE001
            self._log.event("cache_invalidation_failed", level="WARNING", correlation_id=correlation_id,
                            result=order_id, error_code=type(exc).__name__)
            return False
        self._log.event("cache_invalidated", correlation_id=correlation_id, result=order_id)
        return True
