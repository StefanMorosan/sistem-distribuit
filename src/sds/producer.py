"""Producătorul: construiește envelope-ul, îl validează și îl publică în broker."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from .broker import Broker
from .contracts import validate
from .logs import StructuredLogger


def build_message(
    message_type: str,
    correlation_id: str,
    payload: dict,
    *,
    message_id: Optional[str] = None,
    now: Optional[datetime] = None,
    schema_version: int = 1,
) -> dict:
    occurred = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return {
        "messageId": message_id or str(uuid.uuid4()),
        "correlationId": correlation_id,
        "messageType": message_type,
        "schemaVersion": schema_version,
        "occurredAt": occurred.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "payload": payload,
    }


class Producer:
    def __init__(self, broker: Broker, logger: StructuredLogger) -> None:
        self._broker = broker
        self._logger = logger

    def send(self, envelope: dict) -> bool:
        """Validează și publică. Returnează False dacă mesajul fusese deja publicat (retry sigur)."""
        validate(envelope)
        inserted = self._broker.publish(envelope)
        self._logger.event(
            "message_published" if inserted else "publish_duplicate_ignored",
            correlation_id=envelope["correlationId"],
            message_id=envelope["messageId"],
            result="inserted" if inserted else "ignored",
        )
        return inserted
