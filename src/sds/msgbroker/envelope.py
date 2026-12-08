"""Mesajul transportat de agent: același envelope ca în increment 1 (contracts/message-envelope.v1.md).

Agentul nu interpretează payload-ul: verifică numai câmpurile envelope-ului, de care are nevoie ca să ruteze
(`messageType` = subiectul) și să deduplice (`messageId`). Validarea payload-ului rămâne treaba receptorului.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from sds.contracts import ContractError, parse_occurred_at

SUPPORTED_SCHEMA_VERSIONS = frozenset({1})
TOPIC_PATTERN = re.compile(r"^[a-z][a-z0-9_-]*(\.[a-z0-9_-]+)*$")
MAX_TOPIC_LENGTH = 64
MAX_ID_LENGTH = 128


class InvalidMessage(ContractError):
    """Mesaj respins de agent. Eroare permanentă: retrimiterea aceluiași mesaj dă același rezultat."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def validate_topic(topic: object) -> str:
    if not isinstance(topic, str) or not topic or len(topic) > MAX_TOPIC_LENGTH or not TOPIC_PATTERN.match(topic):
        raise InvalidMessage("INVALID_TOPIC", "subiectul trebuie să fie de forma 'order.created' (litere mici, cifre, . _ -)")
    return topic


@dataclass(frozen=True)
class Message:
    message_id: str
    correlation_id: str
    message_type: str
    schema_version: int
    occurred_at: str
    payload: dict = field(default_factory=dict)

    @property
    def topic(self) -> str:
        return self.message_type

    def to_dict(self) -> dict:
        return {
            "messageId": self.message_id,
            "correlationId": self.correlation_id,
            "messageType": self.message_type,
            "schemaVersion": self.schema_version,
            "occurredAt": self.occurred_at,
            "payload": self.payload,
        }

    @classmethod
    def from_dict(cls, data: object) -> "Message":
        """Validează envelope-ul și construiește mesajul. Câmpurile necunoscute sunt ignorate."""
        if not isinstance(data, dict):
            raise InvalidMessage("INVALID_MESSAGE", "mesajul nu este un obiect JSON")
        missing = [name for name in ("messageId", "correlationId", "messageType", "schemaVersion", "occurredAt", "payload")
                   if name not in data]
        if missing:
            raise InvalidMessage("INVALID_MESSAGE", f"lipsesc câmpurile: {', '.join(missing)}")
        for name in ("messageId", "correlationId"):
            value = data[name]
            if not isinstance(value, str) or not value.strip() or len(value) > MAX_ID_LENGTH:
                raise InvalidMessage("INVALID_MESSAGE", f"{name} trebuie să fie un șir nevid de cel mult {MAX_ID_LENGTH} caractere")
        try:
            validate_topic(data["messageType"])
        except InvalidMessage as exc:
            raise InvalidMessage("INVALID_MESSAGE", f"messageType: {exc.detail}") from None
        version = data["schemaVersion"]
        if not isinstance(version, int) or isinstance(version, bool):
            raise InvalidMessage("INVALID_MESSAGE", "schemaVersion trebuie să fie întreg")
        if version not in SUPPORTED_SCHEMA_VERSIONS:
            raise InvalidMessage("UNSUPPORTED_SCHEMA_VERSION", f"schemaVersion {version} nu este suportat")
        try:
            parse_occurred_at(data["occurredAt"])
        except ContractError as exc:
            raise InvalidMessage(exc.code, exc.detail) from None
        if not isinstance(data["payload"], dict):
            raise InvalidMessage("INVALID_MESSAGE", "payload trebuie să fie un obiect")
        return cls(
            message_id=data["messageId"],
            correlation_id=data["correlationId"],
            message_type=data["messageType"],
            schema_version=version,
            occurred_at=data["occurredAt"],
            payload=data["payload"],
        )

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, separators=(",", ":"))


def new_message(message_type: str, payload: dict[str, Any], correlation_id: Optional[str] = None,
                message_id: Optional[str] = None) -> Message:
    """Construiește un mesaj nou, gata de trimis (folosit de sender)."""
    return Message.from_dict({
        "messageId": message_id or str(uuid.uuid4()),
        "correlationId": correlation_id or f"corr-{uuid.uuid4().hex[:12]}",
        "messageType": message_type,
        "schemaVersion": 1,
        "occurredAt": utc_now(),
        "payload": payload,
    })
