"""Statistici de latență pentru măsurătorile sub încărcare (increment 3)."""

from __future__ import annotations

import math
from typing import Iterable


def percentile(values: Iterable[float], p: float) -> float:
    """Percentila prin metoda „nearest rank”: cea mai mică valoare v pentru care cel puțin p% din
    observații sunt <= v. Nu interpolează: rezultatul este întotdeauna o latență măsurată efectiv."""
    data = sorted(values)
    if not data:
        raise ValueError("nu există observații")
    if not 0 < p <= 100:
        raise ValueError("p trebuie să fie în (0, 100]")
    rank = math.ceil(p / 100 * len(data))
    return data[rank - 1]


def latency_summary(latencies_ms: Iterable[float]) -> dict:
    data = sorted(latencies_ms)
    if not data:
        return {"count": 0, "p50": None, "p95": None, "p99": None, "max": None, "mean": None}
    return {
        "count": len(data),
        "p50": round(percentile(data, 50), 1),
        "p95": round(percentile(data, 95), 1),
        "p99": round(percentile(data, 99), 1),
        "max": round(data[-1], 1),
        "mean": round(sum(data) / len(data), 1),
    }
