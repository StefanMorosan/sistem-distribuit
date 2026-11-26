"""Logare structurată JSON, o linie per eveniment.

Reguli:
- timestamp UTC, nivel, componentă, eveniment, correlationId, messageId, rezultat, durată, cod de eroare;
- payload-ul mesajului NU este logat (poate conține date sensibile); se loghează doar codul erorii.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from typing import Callable, Optional


class StructuredLogger:
    def __init__(self, component: str, sink: Optional[Callable[[str], None]] = None) -> None:
        self.component = component
        self._sink = sink or (lambda line: print(line, file=sys.stdout, flush=True))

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
    ) -> None:
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": level,
            "component": self.component,
            "event": name,
            "correlationId": correlation_id,
            "messageId": message_id,
            "result": result,
            "durationMs": None if duration_ms is None else round(duration_ms, 2),
            "errorCode": error_code,
        }
        self._sink(json.dumps(record, ensure_ascii=False))
