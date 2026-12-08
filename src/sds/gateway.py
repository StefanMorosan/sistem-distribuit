"""API Gateway / reverse proxy (increment 3). Contract: contracts/gateway.v1.md.

Clientul vorbește numai cu gateway-ul. Gateway-ul distribuie cererile către mai multe instanțe Order API și
le protejează de dependențele lente sau indisponibile:

- load balancing „least outstanding requests”: cererea merge la instanța cu cele mai puține cereri în
  curs. O instanță lentă acumulează cereri și primește automat mai puțin trafic;
- timeout per încercare și deadline total (propagat în `X-Timeout-Ms`);
- retry pe ALTĂ instanță, cu backoff și jitter, doar când semantica permite: GET și PUT întotdeauna
  (idempotente prin definiție), POST doar cu `Idempotency-Key` (contractul din increment 2 garantează
  că repetarea nu dublează efectul);
- circuit breaker per instanță: o instanță care eșuează nu mai primește trafic o perioadă;
- bulkhead per instanță (cereri simultane maxime) și limită globală de concurență, cu respingere
  rapidă (503 OVERLOADED + Retry-After) în loc de o coadă nelimitată;
- cache pentru `GET /v1/orders/{id}` (TTL din `Cache-Control`, câte o intrare pentru JSON și XML), coalescența cererilor identice și
  stale-if-error: dacă nicio instanță nu răspunde, se servește ultima copie cunoscută, marcată `X-Cache: STALE`.

Modul `SDS_GW_PROTECTIONS=off` dezactivează toate protecțiile (round robin, fără timeout scurt, fără retry,
fără breaker, fără limite) și există doar pentru a măsura comparativ efectul lor.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import random
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Mapping, Optional

import httpx
from fastapi import FastAPI, Request, Response

from .cache import SafeCache, build_cache, max_age_of, order_key, stale_key
from .representation import preferred_format
from .deadline import TIMEOUT_HEADER, Deadline
from .http_common import CORRELATION_HEADER, correlation_id_of, deadline_of, error_response, install_http_common
from .health import Check, add_health_routes
from .logs import StructuredLogger
from .resilience import CircuitBreaker, ConcurrencyLimiter, Overloaded, SingleFlight

CACHEABLE_PATH = re.compile(r"^/v1/orders/[A-Za-z0-9._:\-]{1,128}$")
REQUEST_HEADERS = ("content-type", "accept", "idempotency-key")
RESPONSE_HEADERS = ("content-type", "location", "idempotent-replayed", "cache-control", "retry-after", "vary")
CACHE_HEADER = "X-Cache"
UPSTREAM_HEADER = "X-Upstream"


@dataclass(frozen=True)
class GatewayConfig:
    backends: tuple[str, ...]
    balancing: str = "least_outstanding"   # sau "round_robin"
    request_timeout_s: float = 2.0         # deadline implicit pentru o cerere prin gateway
    attempt_timeout_s: float = 0.5         # timeout-ul unei încercări la o instanță
    max_attempts: int = 2
    retry_base_backoff_s: float = 0.02
    max_inflight: int = 200                # limită globală (0 = nelimitat)
    max_queue_wait_s: float = 0.05
    backend_max_inflight: int = 50         # bulkhead per instanță (0 = nelimitat)
    breaker_enabled: bool = True
    breaker_failure_rate: float = 0.5
    breaker_window: int = 20
    breaker_min_calls: int = 10
    breaker_open_s: float = 5.0
    stale_ttl_s: float = 300.0

    def validate(self) -> "GatewayConfig":
        if not self.backends:
            raise ValueError("SDS_GW_BACKENDS trebuie să conțină cel puțin o instanță")
        if self.balancing not in ("least_outstanding", "round_robin"):
            raise ValueError("balancing: least_outstanding sau round_robin")
        if self.attempt_timeout_s > self.request_timeout_s or self.max_attempts < 1:
            raise ValueError("timeout-ul încercării nu poate depăși deadline-ul; max_attempts >= 1")
        return self

    def unprotected(self) -> "GatewayConfig":
        """Aceleași instanțe, fără nicio protecție: referința pentru măsurători."""
        return replace(self, balancing="round_robin", request_timeout_s=30.0, attempt_timeout_s=30.0,
                       max_attempts=1, max_inflight=0, backend_max_inflight=0, breaker_enabled=False)

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "GatewayConfig":
        e = os.environ if env is None else env
        backends = tuple(u.strip().rstrip("/") for u in e.get("SDS_GW_BACKENDS", "http://127.0.0.1:8001").split(",") if u.strip())
        cfg = cls(
            backends=backends,
            balancing=e.get("SDS_GW_BALANCING", "least_outstanding"),
            request_timeout_s=float(e.get("SDS_GW_REQUEST_TIMEOUT_S", "2")),
            attempt_timeout_s=float(e.get("SDS_GW_ATTEMPT_TIMEOUT_S", "0.5")),
            max_attempts=int(e.get("SDS_GW_MAX_ATTEMPTS", "2")),
            retry_base_backoff_s=float(e.get("SDS_GW_RETRY_BASE_BACKOFF_S", "0.02")),
            max_inflight=int(e.get("SDS_GW_MAX_INFLIGHT", "200")),
            max_queue_wait_s=float(e.get("SDS_GW_MAX_QUEUE_WAIT_S", "0.05")),
            backend_max_inflight=int(e.get("SDS_GW_BACKEND_MAX_INFLIGHT", "50")),
            breaker_failure_rate=float(e.get("SDS_GW_BREAKER_FAILURE_RATE", "0.5")),
            breaker_window=int(e.get("SDS_GW_BREAKER_WINDOW", "20")),
            breaker_min_calls=int(e.get("SDS_GW_BREAKER_MIN_CALLS", "10")),
            breaker_open_s=float(e.get("SDS_GW_BREAKER_OPEN_S", "5")),
            stale_ttl_s=float(e.get("SDS_GW_STALE_TTL_S", "300")),
        )
        if e.get("SDS_GW_PROTECTIONS", "on").lower() == "off":
            cfg = cfg.unprotected()
        return cfg.validate()


class Backend:
    def __init__(self, name: str, url: str, breaker: Optional[CircuitBreaker], max_inflight: int) -> None:
        self.name = name
        self.url = url
        self.breaker = breaker
        self.max_inflight = max_inflight
        self.in_flight = 0
        self.requests = 0
        self.failures = 0

    def has_capacity(self) -> bool:
        return self.max_inflight == 0 or self.in_flight < self.max_inflight

    def allow(self) -> bool:
        return self.breaker is None or self.breaker.allow()

    def record(self, ok: bool) -> None:
        if not ok:
            self.failures += 1
        if self.breaker is not None:
            self.breaker.record_success() if ok else self.breaker.record_failure()

    def snapshot(self) -> dict:
        return {"name": self.name, "url": self.url, "inFlight": self.in_flight, "requests": self.requests,
                "failures": self.failures, "breaker": self.breaker.snapshot() if self.breaker else None}


class Balancer:
    def __init__(self, backends: list[Backend], strategy: str) -> None:
        self.backends = backends
        self._strategy = strategy
        self._rr = itertools.count()

    def pick(self, exclude: list[Backend]) -> Optional[Backend]:
        n = len(self.backends)
        start = next(self._rr)
        rotated = [self.backends[(start + i) % n] for i in range(n)]  # rotația rupe egalitățile (round robin)
        candidates = [b for b in rotated if b not in exclude and b.has_capacity()]
        if self._strategy == "least_outstanding":
            candidates.sort(key=lambda b: b.in_flight)  # sortare stabilă: la egalitate rămâne rotația
        for backend in candidates:
            if backend.allow():
                return backend
        return None


@dataclass(frozen=True)
class Upstream:
    status: int
    body: bytes
    headers: dict
    backend: str
    attempts: int


class UpstreamFailure(Exception):
    def __init__(self, status: int, code: str, attempts: int, last_error: Optional[str]) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.attempts = attempts
        self.last_error = last_error


class Gateway:
    def __init__(self, config: GatewayConfig, *, http: Optional[httpx.AsyncClient] = None,
                 cache: Optional[SafeCache] = None, logger: Optional[StructuredLogger] = None,
                 rng: Optional[random.Random] = None, clock=time.monotonic) -> None:
        self.config = config.validate()
        self.log = logger or StructuredLogger("gateway")
        self.http = http or httpx.AsyncClient(
            trust_env=False, limits=httpx.Limits(max_connections=1000, max_keepalive_connections=200))
        self.cache = cache
        self.rng = rng or random.Random()
        self.limiter = ConcurrencyLimiter(config.max_inflight, config.max_queue_wait_s)
        self.single_flight = SingleFlight()
        backends = []
        for i, url in enumerate(config.backends, start=1):
            breaker = None
            if config.breaker_enabled:
                breaker = CircuitBreaker(
                    f"b{i}", failure_rate=config.breaker_failure_rate, window=config.breaker_window,
                    min_calls=config.breaker_min_calls, open_s=config.breaker_open_s, clock=clock,
                    on_change=self._breaker_changed)
            backends.append(Backend(f"b{i}", url, breaker, config.backend_max_inflight))
        self.balancer = Balancer(backends, config.balancing)

    def _breaker_changed(self, name: str, old: str, new: str) -> None:
        self.log.event("circuit_state_changed", level="WARNING", result=f"{old}->{new}", backend=name)

    async def aclose(self) -> None:
        await self.http.aclose()

    # ------------------------------------------------------------------ apelul către instanțe
    async def forward(self, method: str, path: str, query: str, headers: dict, body: bytes, cid: str,
                      deadline: Deadline) -> Upstream:
        # GET și PUT sunt idempotente prin definiție (HTTP); POST doar cu Idempotency-Key.
        retry_allowed = method in ("GET", "PUT") or "idempotency-key" in headers
        tried: list[Backend] = []
        timed_out = False
        last_error: Optional[str] = None
        url_suffix = path + (f"?{query}" if query else "")
        for attempt in range(1, self.config.max_attempts + 1):
            remaining = deadline.remaining()
            if remaining < 0.005:
                timed_out = True
                break
            backend = self.balancer.pick(tried)
            if backend is None:
                break
            tried.append(backend)
            timeout = min(self.config.attempt_timeout_s, remaining)
            out_headers = {k: v for k, v in headers.items() if k in REQUEST_HEADERS}
            out_headers[CORRELATION_HEADER] = cid
            out_headers[TIMEOUT_HEADER] = str(max(1, int(timeout * 1000)))
            backend.in_flight += 1
            backend.requests += 1
            sent = True
            try:
                # Timeout-ul httpx se aplică pe fiecare fază (conectare, citire); wait_for limitează încercarea întreagă.
                resp = await asyncio.wait_for(
                    self.http.request(method, backend.url + url_suffix, content=body or None,
                                      headers=out_headers, timeout=timeout),
                    timeout=timeout)
            except (httpx.ConnectError, httpx.ConnectTimeout):
                sent, code = False, "UPSTREAM_UNREACHABLE"
            except httpx.PoolTimeout:
                sent, code = False, "UPSTREAM_POOL_EXHAUSTED"
            except (httpx.TimeoutException, asyncio.TimeoutError):
                timed_out, code = True, "UPSTREAM_TIMEOUT"
            except httpx.TransportError:
                code = "UPSTREAM_CONNECTION_LOST"
            else:
                if resp.status_code < 500:
                    backend.record(True)
                    picked = {k: v for k, v in resp.headers.items() if k.lower() in RESPONSE_HEADERS}
                    return Upstream(resp.status_code, resp.content, picked, backend.name, attempt)
                code = f"UPSTREAM_{resp.status_code}"
                if resp.status_code == 504:
                    timed_out = True
            finally:
                backend.in_flight -= 1
            backend.record(False)
            last_error = code
            can_retry = retry_allowed or not sent
            self.log.event("upstream_attempt_failed", level="WARNING", correlation_id=cid, result="retry" if (
                can_retry and attempt < self.config.max_attempts) else "give_up", error_code=code,
                backend=backend.name, attempt=attempt)
            if not can_retry:
                break
            if attempt < self.config.max_attempts:
                pause = self.rng.uniform(0, self.config.retry_base_backoff_s * (2 ** (attempt - 1)))
                await asyncio.sleep(min(pause, deadline.remaining()))
        if timed_out:
            raise UpstreamFailure(504, "UPSTREAM_TIMEOUT", len(tried), last_error)
        if not tried:
            raise UpstreamFailure(503, "NO_BACKEND_AVAILABLE", 0, last_error)
        raise UpstreamFailure(503, "UPSTREAM_UNAVAILABLE", len(tried), last_error)

    # ------------------------------------------------------------------ cererea clientului
    async def handle(self, request: Request) -> Response:
        started = time.monotonic()
        cid = correlation_id_of(request)
        deadline = Deadline(self.config.request_timeout_s)
        incoming = deadline_of(request)
        if incoming is not None and incoming.remaining() < deadline.remaining():
            deadline = incoming
        info = {"cache": "BYPASS", "backend": None, "attempts": 0}
        try:
            async with self.limiter.slot():
                response = await self._route(request, cid, deadline, info)
        except Overloaded:
            info["cache"] = "-"
            response = error_response(503, "OVERLOADED", "gateway-ul este la capacitate maximă", cid,
                                      headers={"Retry-After": "1"})
        self.log.event("gateway_request", correlation_id=cid, result=str(response.status_code),
                       duration_ms=(time.monotonic() - started) * 1000, method=request.method,
                       path=request.url.path, backend=info["backend"], attempts=info["attempts"], cache=info["cache"])
        return response

    async def _route(self, request: Request, cid: str, deadline: Deadline, info: dict) -> Response:
        method = request.method
        path = request.url.path
        headers = {k.lower(): v for k, v in request.headers.items()}
        body = await request.body()
        query = request.url.query

        async def call() -> Upstream:
            return await self.forward(method, path, query, headers, body, cid, deadline)

        if self.cache is None or method != "GET" or not CACHEABLE_PATH.match(path) or query:
            try:
                upstream = await call()
            except UpstreamFailure as failure:
                info["attempts"] = failure.attempts
                return self._failure_response(failure, cid)
            return self._upstream_response(upstream, "BYPASS", info)

        fmt = preferred_format(headers.get("accept"))
        if fmt is None:  # niciun format suportat: backend-ul răspunde 406, nu se pune nimic în cache
            try:
                return self._upstream_response(await call(), "BYPASS", info)
            except UpstreamFailure as failure:
                info["attempts"] = failure.attempts
                return self._failure_response(failure, cid)
        order_id = path.rsplit("/", 1)[1]
        cached = await self.cache.get(order_key(order_id, fmt))
        if cached is not None:
            self.cache.stats["hit"] += 1
            info["cache"] = "HIT"
            return self._cached_response(cached, "HIT")
        try:
            upstream, shared = await self.single_flight.do(order_key(order_id, fmt), call)
        except UpstreamFailure as failure:
            info["attempts"] = failure.attempts
            stale = await self.cache.get(stale_key(order_id, fmt))
            if stale is not None:
                self.cache.stats["stale"] += 1
                info["cache"] = "STALE"
                response = self._cached_response(stale, "STALE")
                response.headers["Warning"] = '110 - "Response is Stale"'
                return response
            return self._failure_response(failure, cid)
        if shared:
            self.cache.stats["coalesced"] += 1
            return self._upstream_response(upstream, "COALESCED", info)
        self.cache.stats["miss"] += 1
        if upstream.status == 200:
            ttl = max_age_of(upstream.headers.get("cache-control"))
            if ttl is not None:
                entry = {"status": upstream.status, "body": upstream.body.decode("utf-8"),
                         "headers": {k: v for k, v in upstream.headers.items() if k.lower() in ("content-type", "cache-control", "vary")},
                         "storedAt": time.time(), "backend": upstream.backend}
                await self.cache.set(order_key(order_id, fmt), entry, ttl)
                await self.cache.set(stale_key(order_id, fmt), entry, max(ttl, self.config.stale_ttl_s))
        return self._upstream_response(upstream, "MISS", info)

    def _upstream_response(self, upstream: Upstream, cache_label: str, info: dict) -> Response:
        info.update(cache=cache_label, backend=upstream.backend, attempts=upstream.attempts)
        response = Response(content=upstream.body, status_code=upstream.status, headers=upstream.headers)
        response.headers[UPSTREAM_HEADER] = upstream.backend
        response.headers[CACHE_HEADER] = cache_label
        return response

    @staticmethod
    def _cached_response(entry: dict, label: str) -> Response:
        response = Response(content=entry["body"], status_code=entry["status"], headers=entry["headers"])
        response.headers["Age"] = str(max(0, int(time.time() - entry["storedAt"])))
        response.headers[CACHE_HEADER] = label
        return response

    @staticmethod
    def _failure_response(failure: UpstreamFailure, cid: str) -> Response:
        message = {"UPSTREAM_TIMEOUT": "nicio instanță nu a răspuns în deadline",
                   "NO_BACKEND_AVAILABLE": "toate instanțele sunt indisponibile (circuit deschis sau la capacitate)",
                   "UPSTREAM_UNAVAILABLE": "instanțele au răspuns cu erori"}[failure.code]
        return error_response(failure.status, failure.code, message, cid, headers={"Retry-After": "1"})

    def snapshot(self) -> dict:
        return {
            "backends": [b.snapshot() for b in self.balancer.backends],
            "limiter": self.limiter.snapshot(),
            "cache": self.cache.snapshot() if self.cache else None,
            "config": {"balancing": self.config.balancing, "attemptTimeoutS": self.config.attempt_timeout_s,
                       "maxAttempts": self.config.max_attempts, "breaker": self.config.breaker_enabled},
        }


def create_gateway_app(gateway: Gateway) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        await gateway.aclose()  # închide conexiunile către instanțe la oprirea serverului

    app = FastAPI(title="API Gateway", version="1.0.0", description="Contract: contracts/gateway.v1.md",
                  lifespan=lifespan)
    app.state.gateway = gateway
    install_http_common(app, gateway.log)

    async def backends_check() -> dict:
        # Citește starea circuitelor fără să consume proba half-open (nu apelează allow()).
        states = {b.name: (b.breaker.state if b.breaker else "disabled") for b in gateway.balancer.backends}
        available = [n for n, st in states.items() if st != "open"]
        if not available:
            raise RuntimeError("toate instanțele au circuitul deschis")
        return {"available": len(available), "total": len(states), "circuits": states}

    checks = [Check("backends", backends_check)]
    if gateway.cache is not None:
        checks.append(Check("cache", gateway.cache.ping, required=False))
    add_health_routes(app, "gateway", checks)

    @app.get("/gateway/status", include_in_schema=False)
    async def status() -> dict:
        """Diagnostic: starea instanțelor, a circuitelor, a limitelor și a cache-ului. Ieftin, fără efecte."""
        return gateway.snapshot()

    @app.api_route("/v1/{rest:path}", methods=["GET", "POST", "PUT"], include_in_schema=False)
    async def proxy(request: Request, rest: str) -> Response:
        return await gateway.handle(request)

    return app


def create_app_from_env() -> FastAPI:
    log = StructuredLogger("gateway")
    cache = build_cache(os.environ.get("SDS_CACHE_URL", ""), logger=log)
    return create_gateway_app(Gateway(GatewayConfig.from_env(), cache=cache, logger=log))


def main() -> None:  # pragma: no cover - punct de intrare
    import uvicorn

    from .config import apply_env_file

    apply_env_file()

    uvicorn.run(create_app_from_env(), host=os.environ.get("SDS_BIND_HOST", "127.0.0.1"),
                port=int(os.environ.get("SDS_GW_PORT", "8000")), access_log=False)


if __name__ == "__main__":  # pragma: no cover
    main()
