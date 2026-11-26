"""Configurația vine din variabile de mediu (vezi .env.example). Nu există valori sensibile în cod."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping, Optional


@dataclass(frozen=True)
class Settings:
    broker_db: str
    orders_db: str
    visibility_timeout_s: float
    max_attempts: int
    base_backoff_s: float
    max_backoff_s: float


def load_settings(env: Optional[Mapping[str, str]] = None) -> Settings:
    e = os.environ if env is None else env
    return Settings(
        broker_db=e.get("SDS_BROKER_DB", "data/broker.db"),
        orders_db=e.get("SDS_ORDERS_DB", "data/orders.db"),
        visibility_timeout_s=float(e.get("SDS_VISIBILITY_TIMEOUT_S", "30")),
        max_attempts=int(e.get("SDS_MAX_ATTEMPTS", "5")),
        base_backoff_s=float(e.get("SDS_BASE_BACKOFF_S", "1")),
        max_backoff_s=float(e.get("SDS_MAX_BACKOFF_S", "60")),
    )
