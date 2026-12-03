"""Configurația vine din variabile de mediu (vezi .env.example). Nu există valori sensibile în cod.

Ordinea de precedență: variabilele de mediu ale procesului > fișierul `.env` din directorul curent >
valorile implicite de mai jos. Fișierul `.env` nu se comite (.gitignore).

Secretele (increment 4) se citesc din `SDS_X` sau, preferat în containere, din fișierul indicat de `SDS_X_FILE`
(convenția Docker secrets: /run/secrets/...). Ele nu apar în `repr`, în log-uri sau în `python -m sds.config`.

`python -m sds.config` afișează configurația efectivă (secretele mascate) și o validează. Cod de ieșire 2
dacă este invalidă: util la diagnostic și în CI.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import asdict, dataclass, field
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
    # increment 4: health server al worker-ului și secretul pentru apelul către Payment Service
    worker_health_port: int = 8003
    payment_api_token: str = field(default="", repr=False)

    SECRET_FIELDS = ("payment_api_token",)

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
        if self.payment_api_token and len(self.payment_api_token) < 16:
            raise ValueError("SDS_PAYMENT_API_TOKEN este prea scurt (minimum 16 caractere)")
        return self

    def redacted(self) -> dict:
        data = asdict(self)
        for name in self.SECRET_FIELDS:
            data[name] = "***" if data[name] else ""
        data["cache_url"] = _redact_url(data["cache_url"])  # redis://:parola@host -> redis://:***@host
        return data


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


def read_secret(name: str, env: Mapping[str, str]) -> str:
    """Valoarea secretului `name`: din `name_FILE` (dacă e setat) sau din `name`. Fișierul lipsă este o eroare:
    o configurație care cere un secret și nu îl găsește trebuie să oprească pornirea, nu să ruleze fără el."""
    path = env.get(f"{name}_FILE")
    if path:
        try:
            with open(path, encoding="utf-8") as handle:
                return handle.read().strip()
        except OSError as exc:
            raise ValueError(f"{name}_FILE indică un fișier care nu poate fi citit ({type(exc).__name__})") from None
    return env.get(name, "").strip()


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
        worker_health_port=int(e.get("SDS_WORKER_HEALTH_PORT", "8003")),
        payment_api_token=read_secret("SDS_PAYMENT_API_TOKEN", e),
    )


def main(argv: Optional[list] = None) -> int:
    """Afișează configurația efectivă a tuturor componentelor (secrete mascate) și o validează."""
    from .gateway import GatewayConfig

    apply_env_file()
    try:
        settings = load_settings().validate()
        gateway = GatewayConfig.from_env()
    except ValueError as exc:
        print(json.dumps({"valid": False, "error": str(exc)}, ensure_ascii=False))
        return 2
    print(json.dumps({"valid": True, "version": os.environ.get("SDS_VERSION", "dev"),
                      "settings": settings.redacted(), "gateway": asdict(gateway),
                      "cacheUrl": _redact_url(os.environ.get("SDS_CACHE_URL", ""))},
                     indent=2, ensure_ascii=False))
    return 0


def _redact_url(url: str) -> str:
    """redis://:parola@host -> redis://:***@host"""
    if "@" not in url or "://" not in url:
        return url
    scheme, rest = url.split("://", 1)
    creds, host = rest.rsplit("@", 1)
    user = creds.split(":", 1)[0] if ":" in creds else creds
    return f"{scheme}://{user}:***@{host}"


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
