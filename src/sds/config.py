"""Configurația vine din variabile de mediu (vezi .env.example). Nu există valori sensibile în cod.

Ordinea de precedență: variabilele de mediu ale procesului > fișierul `.env` din directorul curent >
valorile implicite de mai jos. Fișierul `.env` nu se comite (.gitignore).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping, Optional


@dataclass(frozen=True)
class Settings:
    # increment 1: mesagerie
    broker_db: str
    orders_db: str
    visibility_timeout_s: float
    max_attempts: int
    base_backoff_s: float
    max_backoff_s: float
    # increment 2: RPC către serviciul de plăți
    payment_base_url: str = "http://127.0.0.1:8002"
    payment_db: str = "data/payments.db"
    payment_decline_above_cents: int = 1_000_000
    payment_lock_s: float = 10.0
    rpc_deadline_s: float = 5.0
    rpc_attempt_timeout_s: float = 2.0
    rpc_max_attempts: int = 3
    rpc_base_backoff_s: float = 0.2
    rpc_max_backoff_s: float = 1.0
    order_api_port: int = 8001
    payment_api_port: int = 8002
    worker_poll_interval_s: float = 0.5
    bind_host: str = "127.0.0.1"
    # increment 3: cache partajat și circuit breaker pe apelul către plăți
    cache_url: str = ""
    payment_breaker_failure_rate: float = 0.5
    payment_breaker_window: int = 20
    payment_breaker_min_calls: int = 5
    payment_breaker_open_s: float = 5.0

    def validate(self) -> "Settings":
        """Verifică relațiile dintre valori. O configurație greșită trebuie să oprească pornirea, nu să apară sub încărcare."""
        if self.rpc_deadline_s >= self.visibility_timeout_s:
            # Dacă apelul la distanță durează mai mult decât lease-ul, broker-ul redă mesajul altui worker
            # în timp ce primul încă așteaptă răspunsul: două apeluri concurente pentru aceeași comandă.
            raise ValueError("SDS_RPC_DEADLINE_S trebuie să fie mai mic decât SDS_VISIBILITY_TIMEOUT_S")
        if self.rpc_attempt_timeout_s > self.rpc_deadline_s:
            raise ValueError("SDS_RPC_ATTEMPT_TIMEOUT_S nu poate depăși SDS_RPC_DEADLINE_S")
        if self.rpc_max_attempts < 1 or self.max_attempts < 1:
            raise ValueError("numărul maxim de încercări trebuie să fie cel puțin 1")
        return self


def read_env_file(path: str = ".env") -> dict[str, str]:
    """Citește un fișier `CHEIE=valoare` (comentarii cu #, linii goale ignorate). Lipsa fișierului nu este o eroare."""
    values: dict[str, str] = {}
    if not os.path.isfile(path):
        return values
    with open(path, encoding="utf-8") as handle:
        for raw in handle:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def apply_env_file(path: str = ".env") -> None:
    """Copiază în os.environ valorile din `.env` care nu sunt deja setate. Apelat la pornirea fiecărui proces,
    ca toate componentele (inclusiv cele care citesc direct os.environ, de ex. gateway-ul) să vadă aceleași valori."""
    for key, value in read_env_file(path).items():
        os.environ.setdefault(key, value)


def load_settings(env: Optional[Mapping[str, str]] = None, *, env_file: Optional[str] = ".env") -> Settings:
    if env is None:
        e: Mapping[str, str] = {**(read_env_file(env_file) if env_file else {}), **os.environ}
    else:
        e = env
    return Settings(
        broker_db=e.get("SDS_BROKER_DB", "data/broker.db"),
        orders_db=e.get("SDS_ORDERS_DB", "data/orders.db"),
        visibility_timeout_s=float(e.get("SDS_VISIBILITY_TIMEOUT_S", "30")),
        max_attempts=int(e.get("SDS_MAX_ATTEMPTS", "5")),
        base_backoff_s=float(e.get("SDS_BASE_BACKOFF_S", "1")),
        max_backoff_s=float(e.get("SDS_MAX_BACKOFF_S", "60")),
        payment_base_url=e.get("SDS_PAYMENT_BASE_URL", "http://127.0.0.1:8002"),
        payment_db=e.get("SDS_PAYMENT_DB", "data/payments.db"),
        payment_decline_above_cents=int(e.get("SDS_PAYMENT_DECLINE_ABOVE_CENTS", "1000000")),
        payment_lock_s=float(e.get("SDS_PAYMENT_LOCK_S", "10")),
        rpc_deadline_s=float(e.get("SDS_RPC_DEADLINE_S", "5")),
        rpc_attempt_timeout_s=float(e.get("SDS_RPC_ATTEMPT_TIMEOUT_S", "2")),
        rpc_max_attempts=int(e.get("SDS_RPC_MAX_ATTEMPTS", "3")),
        rpc_base_backoff_s=float(e.get("SDS_RPC_BASE_BACKOFF_S", "0.2")),
        rpc_max_backoff_s=float(e.get("SDS_RPC_MAX_BACKOFF_S", "1")),
        order_api_port=int(e.get("SDS_ORDER_API_PORT", "8001")),
        payment_api_port=int(e.get("SDS_PAYMENT_API_PORT", "8002")),
        worker_poll_interval_s=float(e.get("SDS_WORKER_POLL_INTERVAL_S", "0.5")),
        bind_host=e.get("SDS_BIND_HOST", "127.0.0.1"),
        cache_url=e.get("SDS_CACHE_URL", ""),
        payment_breaker_failure_rate=float(e.get("SDS_PAYMENT_BREAKER_FAILURE_RATE", "0.5")),
        payment_breaker_window=int(e.get("SDS_PAYMENT_BREAKER_WINDOW", "20")),
        payment_breaker_min_calls=int(e.get("SDS_PAYMENT_BREAKER_MIN_CALLS", "5")),
        payment_breaker_open_s=float(e.get("SDS_PAYMENT_BREAKER_OPEN_S", "5")),
    )
