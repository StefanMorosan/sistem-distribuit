"""Primitive de reziliență (increment 3): circuit breaker, limitarea concurenței, single-flight.

Toate primesc ceasul prin injecție, ca tranzițiile să poată fi testate determinist (vezi tests/test_resilience.py).
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Awaitable, Callable, Optional

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"


class CircuitBreaker:
    """Circuit breaker cu fereastră glisantă după numărul de apeluri.

    - closed: apelurile trec; se rețin ultimele `window` rezultate. Dacă există cel puțin `min_calls`
      rezultate și proporția eșecurilor este >= `failure_rate`, circuitul se deschide.
    - open: apelurile sunt refuzate imediat, fără să atingă dependența, timp de `open_s` secunde.
    - half_open: se permite câte o probă. Succesul închide circuitul, eșecul îl redeschide.
      Dacă proba nu raportează rezultatul (de ex. a fost anulată), după `open_s` se permite alta.

    Scopul nu este să „repare” dependența, ci să nu-i mai trimitem trafic cât timp eșuează: apelantul
    primește imediat un răspuns de degradare, iar dependența are timp să-și revină fără presiune.
    """

    def __init__(
        self,
        name: str,
        *,
        failure_rate: float = 0.5,
        window: int = 20,
        min_calls: int = 10,
        open_s: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        on_change: Optional[Callable[[str, str, str], None]] = None,
    ) -> None:
        if not 0 < failure_rate <= 1 or window < 1 or not 1 <= min_calls <= window or open_s <= 0:
            raise ValueError("parametri invalizi pentru circuit breaker")
        self.name = name
        self._failure_rate = failure_rate
        self._min_calls = min_calls
        self._open_s = open_s
        self._clock = clock
        self._on_change = on_change
        self._results: deque[bool] = deque(maxlen=window)
        self._state = CLOSED
        self._opened_at = 0.0
        self._probe_started_at: Optional[float] = None
        self._lock = threading.Lock()
        self.rejected = 0

    @property
    def state(self) -> str:
        with self._lock:
            self._maybe_half_open()
            return self._state

    def allow(self) -> bool:
        """True dacă apelul poate fi făcut acum. Fiecare apel permis trebuie urmat de record_*()."""
        with self._lock:
            self._maybe_half_open()
            if self._state == CLOSED:
                return True
            if self._state == HALF_OPEN:
                now = self._clock()
                if self._probe_started_at is None or now - self._probe_started_at >= self._open_s:
                    self._probe_started_at = now
                    return True
            self.rejected += 1
            return False

    def record_success(self) -> None:
        with self._lock:
            if self._state == HALF_OPEN:
                self._transition(CLOSED)
                self._results.clear()
            self._results.append(True)

    def record_failure(self) -> None:
        with self._lock:
            if self._state == HALF_OPEN:
                self._open()
                return
            self._results.append(False)
            if self._state == CLOSED and len(self._results) >= self._min_calls:
                failures = self._results.count(False)
                if failures / len(self._results) >= self._failure_rate:
                    self._open()

    def snapshot(self) -> dict:
        with self._lock:
            self._maybe_half_open()
            return {
                "state": self._state,
                "recentCalls": len(self._results),
                "recentFailures": self._results.count(False),
                "rejected": self.rejected,
            }

    def _open(self) -> None:
        self._opened_at = self._clock()
        self._probe_started_at = None
        self._results.clear()
        self._transition(OPEN)

    def _maybe_half_open(self) -> None:
        if self._state == OPEN and self._clock() - self._opened_at >= self._open_s:
            self._probe_started_at = None
            self._transition(HALF_OPEN)

    def _transition(self, new: str) -> None:
        old, self._state = self._state, new
        if self._on_change is not None and old != new:
            self._on_change(self.name, old, new)


class Overloaded(Exception):
    """Limita de concurență este atinsă și nu s-a eliberat un loc în timpul de așteptare permis."""


class ConcurrencyLimiter:
    """Limitarea concurenței (bulkhead) pentru cod async.

    Cel mult `limit` operații rulează simultan. O cerere nouă așteaptă cel mult `max_wait_s` un loc liber,
    apoi este respinsă (`Overloaded`). Respingerea rapidă este preferabilă unei cozi nelimitate: o coadă
    lungă crește latența tuturor cererilor, iar clienții care au renunțat deja încă ocupă resurse.
    `limit = 0` dezactivează limitarea (folosit în experimentul „fără protecții”).
    """

    def __init__(self, limit: int, max_wait_s: float = 0.0) -> None:
        if limit < 0 or max_wait_s < 0:
            raise ValueError("limit și max_wait_s nu pot fi negative")
        self.limit = limit
        self.max_wait_s = max_wait_s
        self._sem = asyncio.Semaphore(limit) if limit > 0 else None
        self.in_flight = 0
        self.rejected = 0

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        if self._sem is not None:
            try:
                if self.max_wait_s > 0:
                    await asyncio.wait_for(self._sem.acquire(), timeout=self.max_wait_s)
                elif self._sem.locked():
                    raise asyncio.TimeoutError
                else:
                    await self._sem.acquire()
            except asyncio.TimeoutError:
                self.rejected += 1
                raise Overloaded() from None
        self.in_flight += 1
        try:
            yield
        finally:
            self.in_flight -= 1
            if self._sem is not None:
                self._sem.release()

    def snapshot(self) -> dict:
        return {"limit": self.limit, "inFlight": self.in_flight, "rejected": self.rejected}


class SingleFlight:
    """Coalescența cererilor (protecție împotriva „cache stampede”): dacă mai multe cereri cer aceeași cheie
    în timp ce prima este încă în curs, doar prima ajunge la backend; celelalte așteaptă rezultatul ei."""

    def __init__(self) -> None:
        self._calls: dict[str, asyncio.Future] = {}

    async def do(self, key: str, fn: Callable[[], Awaitable[Any]]) -> tuple[Any, bool]:
        """Returnează (rezultat, shared). shared=True înseamnă că rezultatul a venit de la apelul altei cereri."""
        existing = self._calls.get(key)
        if existing is not None:
            return await asyncio.shield(existing), True
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._calls[key] = future
        try:
            result = await fn()
        except asyncio.CancelledError:
            future.cancel()
            raise
        except BaseException as exc:
            future.set_exception(exc)
            future.exception()  # marcat ca preluat: fără avertisment dacă nu așteaptă nimeni
            raise
        else:
            future.set_result(result)
            return result, False
        finally:
            self._calls.pop(key, None)

    @property
    def in_flight(self) -> int:
        return len(self._calls)
