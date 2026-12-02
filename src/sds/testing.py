"""Utilitare pentru teste și scenarii de eșec. Nu sunt folosite în calea de producție."""

from __future__ import annotations

import sqlite3


class FakeClock:
    """Ceas controlabil: permite verificarea deterministă a lease-urilor și a backoff-ului."""

    def __init__(self, start: float = 1_000_000.0) -> None:
        self.t = float(start)

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


class SimulatedCrash(Exception):
    """Simulează căderea procesului în punctul indicat."""


class FlakyStore:
    """Înfășoară un store și eșuează primele `failures` apeluri cu eroare tranzitorie (ex. baza de date blocată)."""

    def __init__(self, inner, failures: float) -> None:
        self._inner = inner
        self.failures = failures

    def apply_once(self, message: dict) -> bool:
        if self.failures > 0:
            self.failures -= 1
            raise sqlite3.OperationalError("database is locked (simulat)")
        return self._inner.apply_once(message)

    def count_effects(self, order_id: str) -> int:
        return self._inner.count_effects(order_id)


# ---------------------------------------------------------------------------------------------- increment 2
class LoseResponses:
    """Hook de răspuns pentru httpx: pentru următoarele `count` cereri care se potrivesc, serverul a procesat
    cererea, dar clientul nu primește răspunsul (se ridică ReadTimeout). Simulează scenariul critic al
    increment-ului 2 în proces, fără rețea. Pentru varianta cu rețea reală vezi FaultInjector.response_delay."""

    def __init__(self, count: int = 1, *, method: str = "POST", path_prefix: str = "/v1/") -> None:
        self.count = count
        self.method = method
        self.path_prefix = path_prefix
        self.lost = 0

    def __call__(self, response) -> None:
        import httpx

        request = response.request
        if self.count > 0 and request.method == self.method and request.url.path.startswith(self.path_prefix):
            self.count -= 1
            self.lost += 1
            response.read()
            raise httpx.ReadTimeout("răspuns pierdut după procesare (simulat)", request=request)


class ServerThread:
    """Rulează o aplicație ASGI cu uvicorn pe 127.0.0.1, pe un port liber, într-un fir separat.
    Folosit în testele cu rețea reală și în scenariul de eșec: timeout-urile sunt reale, nu simulate."""

    def __init__(self, app) -> None:
        self.app = app
        self.port = None
        self._server = None
        self._thread = None

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def __enter__(self) -> "ServerThread":
        import socket
        import threading
        import time

        import uvicorn

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        config = uvicorn.Config(self.app, log_level="warning", access_log=False, lifespan="off")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, kwargs={"sockets": [sock]}, daemon=True)
        self._thread.start()
        limit = time.monotonic() + 10
        while not self._server.started:
            if time.monotonic() > limit or not self._thread.is_alive():
                raise RuntimeError("serverul nu a pornit")
            time.sleep(0.01)
        return self

    def __exit__(self, *exc) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10)
