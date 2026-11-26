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
