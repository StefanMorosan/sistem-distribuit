"""Health checks (increment 4).

Fiecare serviciu expune două endpoint-uri, cu semnificații diferite:

- `GET /health/live`: procesul rulează și poate răspunde. Nu verifică nicio dependență. Dacă eșuează,
  platforma repornește containerul. O dependență căzută NU trebuie să provoace repornirea serviciului
  care depinde de ea (repornirea nu repară dependența și pierde starea din memorie, de ex. circuitele).
- `GET /health/ready`: serviciul poate primi trafic acum.
    * `ready` (200): toate dependențele sunt disponibile;
    * `degraded` (200): o dependență opțională este temporar indisponibilă, dar serviciul funcționează
      (de ex. Order API fără broker: comenzile intră în outbox; gateway fără Redis: fără cache);
    * `not_ready` (503): o dependență obligatorie lipsește; traficul trebuie trimis în altă parte.

Reguli: verificările sunt ieftine (SELECT 1, PING, citirea stării din memorie), au timeout individual și nu
modifică starea sistemului. Rezultatul este păstrat `cache_s` secunde, ca sondele frecvente să nu încarce
dependențele.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Union

from fastapi import FastAPI
from fastapi.responses import JSONResponse

CheckFn = Callable[[], Union[Optional[dict], Awaitable[Optional[dict]]]]


def version() -> str:
    return os.environ.get("SDS_VERSION", "dev")


@dataclass(frozen=True)
class Check:
    """`fn` întoarce None (sau un dict cu detalii) dacă dependența este disponibilă și ridică excepție altfel.
    `required=False`: indisponibilitatea face serviciul `degraded`, nu `not_ready`."""

    name: str
    fn: CheckFn
    required: bool = True


async def run_checks(checks: list[Check], *, timeout_s: float = 0.5) -> tuple[str, dict]:
    async def one(check: Check) -> dict:
        started = time.monotonic()
        try:
            if inspect.iscoroutinefunction(check.fn):
                details = await asyncio.wait_for(check.fn(), timeout=timeout_s)
            else:
                details = await asyncio.wait_for(asyncio.to_thread(check.fn), timeout=timeout_s)
        except Exception as exc:  # noqa: BLE001 - orice eroare înseamnă „indisponibil”
            return {"status": "down", "required": check.required, "error": type(exc).__name__,
                    "latencyMs": round((time.monotonic() - started) * 1000, 1)}
        result: dict[str, Any] = {"status": "up", "required": check.required,
                                  "latencyMs": round((time.monotonic() - started) * 1000, 1)}
        if details:
            result.update(details)
        return result

    results = await asyncio.gather(*(one(c) for c in checks))
    report = {c.name: r for c, r in zip(checks, results)}
    if any(r["status"] != "up" and r["required"] for r in report.values()):
        status = "not_ready"
    elif any(r["status"] != "up" for r in report.values()):
        status = "degraded"
    else:
        status = "ready"
    return status, report


class HealthEndpoints:
    def __init__(self, component: str, checks: list[Check], *, cache_s: float = 1.0, timeout_s: float = 0.5,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.component = component
        self.checks = checks
        self._cache_s = cache_s
        self._timeout_s = timeout_s
        self._clock = clock
        self._started = clock()
        self._cached: Optional[tuple[float, int, dict]] = None

    def live(self) -> dict:
        return {"status": "live", "component": self.component, "version": version(),
                "uptimeS": round(self._clock() - self._started, 1)}

    async def ready(self) -> tuple[int, dict]:
        now = self._clock()
        if self._cached is not None and now - self._cached[0] < self._cache_s:
            return self._cached[1], self._cached[2]
        status, report = await run_checks(self.checks, timeout_s=self._timeout_s)
        body = {"status": status, "component": self.component, "version": version(), "checks": report}
        code = 503 if status == "not_ready" else 200
        self._cached = (now, code, body)
        return code, body


def add_health_routes(app: FastAPI, component: str, checks: list[Check], **kwargs) -> HealthEndpoints:
    health = HealthEndpoints(component, checks, **kwargs)
    app.state.health = health

    @app.get("/health/live", include_in_schema=False)
    async def live() -> dict:
        return health.live()

    @app.get("/health/ready", include_in_schema=False)
    async def ready() -> JSONResponse:
        code, body = await health.ready()
        return JSONResponse(status_code=code, content=body)

    return health
