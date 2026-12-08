"""Logare structurată JSON, o linie per eveniment.

Reguli:
- timestamp UTC, nivel, componentă, eveniment, correlationId, messageId/requestId, rezultat, durată, cod de eroare;
- payload-ul mesajului și corpul cererilor HTTP NU sunt logate (pot conține date sensibile); se loghează doar codul erorii;
- câmpurile suplimentare (increment 2: httpStatus, attempt, method, path) se transmit prin `extra`
  și trebuie să fie metadate tehnice, niciodată valori din payload;
- increment 3: nivelul minim vine din `SDS_LOG_LEVEL` (implicit INFO). În măsurătorile sub încărcare
  serviciile rulează cu WARNING, ca latența măsurată să fie a sistemului, nu a scrierii log-urilor.
"""

from __future__ import annotations

import json
import os
import sys
import threading
from datetime import datetime, timezone
from typing import Callable, Optional


LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40}

_STDOUT_LOCK = threading.Lock()


def _stdout(line: str) -> None:
    # O singură scriere per linie, sub lock: în procesele cu mai multe fire, `print` scrie textul și `\n`
    # separat, iar două evenimente simultane puteau ajunge pe aceeași linie.
    with _STDOUT_LOCK:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


class StructuredLogger:
    def __init__(self, component: str, sink: Optional[Callable[[str], None]] = None,
                 min_level: Optional[str] = None) -> None:
        self.component = component
        self._sink = sink if sink is not None else _stdout
        level = (min_level or os.environ.get("SDS_LOG_LEVEL") or "INFO").upper()
        self._min = LEVELS.get(level, LEVELS["INFO"])

    def event(
        self,
        name: str,
        *,
        level: str = "INFO",
        correlation_id: Optional[str] = None,
        message_id: Optional[str] = None,
        result: Optional[str] = None,
        duration_ms: Optional[float] = None,
        error_code: Optional[str] = None,
        request_id: Optional[str] = None,
        **extra: object,
    ) -> None:
        if LEVELS.get(level, LEVELS["INFO"]) < self._min:
            return
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": level,
            "component": self.component,
            "event": name,
            "correlationId": correlation_id,
            "messageId": message_id,
            "requestId": request_id,
            "result": result,
            "durationMs": None if duration_ms is None else round(duration_ms, 2),
            "errorCode": error_code,
        }
        for key, value in extra.items():
            if key not in record:
                record[key] = value
        self._sink(json.dumps(record, ensure_ascii=False))
