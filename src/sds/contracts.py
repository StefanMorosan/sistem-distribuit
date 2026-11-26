"""Contractul envelope-ului de mesaj (increment 1).

Semantica erorilor face parte din contract:
- INVALID_MESSAGE, UNSUPPORTED_SCHEMA_VERSION, UNSUPPORTED_MESSAGE_TYPE sunt erori permanente:
  un mesaj invalid nu devine valid prin retry, deci nu se reîncearcă niciodată.
- Câmpurile necunoscute sunt ignorate (compatibilitate înainte): consumatorii v1 acceptă mesaje v1 cu câmpuri noi.

Documentația completă este în contracts/message-envelope.v1.md.
"""

from __future__ import annotations

from datetime import datetime

REQUIRED_FIELDS = ("messageId", "correlationId", "messageType", "schemaVersion", "occurredAt", "payload")
SUPPORTED_SCHEMA_VERSIONS = frozenset({1})

# Tipul de mesaj -> câmpurile obligatorii din payload și tipul lor.
PAYLOAD_RULES: dict[str, dict[str, type]] = {
    "order.submitted": {"orderId": str, "amountCents": int},
}


class ContractError(Exception):
    """Încălcare permanentă de contract. Mesajul nu se reîncearcă."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


def _is_int(value: object) -> bool:
    # bool este subclasă a int în Python; îl excludem explicit.
    return isinstance(value, int) and not isinstance(value, bool)


def parse_occurred_at(value: object) -> datetime:
    """Acceptă numai timestamp ISO 8601 în UTC, cu sufixul 'Z'."""
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ContractError("INVALID_MESSAGE", "occurredAt trebuie să fie în UTC, cu sufixul 'Z'")
    try:
        return datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise ContractError("INVALID_MESSAGE", "occurredAt nu este un timestamp ISO 8601") from exc


def validate(envelope: object) -> dict:
    """Validează envelope-ul. Returnează același dicționar sau ridică ContractError."""
    if not isinstance(envelope, dict):
        raise ContractError("INVALID_MESSAGE", "envelope-ul nu este un obiect JSON")

    missing = [field for field in REQUIRED_FIELDS if field not in envelope]
    if missing:
        raise ContractError("INVALID_MESSAGE", f"lipsesc câmpurile: {', '.join(missing)}")

    for field in ("messageId", "correlationId", "messageType"):
        if not isinstance(envelope[field], str) or not envelope[field].strip():
            raise ContractError("INVALID_MESSAGE", f"{field} trebuie să fie un șir nevid")

    parse_occurred_at(envelope["occurredAt"])

    version = envelope["schemaVersion"]
    if not _is_int(version) or version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ContractError("UNSUPPORTED_SCHEMA_VERSION", f"versiune de schemă necunoscută: {version!r}")

    message_type = envelope["messageType"]
    if message_type not in PAYLOAD_RULES:
        raise ContractError("UNSUPPORTED_MESSAGE_TYPE", f"tip de mesaj necunoscut: {message_type}")

    payload = envelope["payload"]
    if not isinstance(payload, dict):
        raise ContractError("INVALID_MESSAGE", "payload trebuie să fie un obiect")
    for key, expected in PAYLOAD_RULES[message_type].items():
        value = payload.get(key)
        ok = _is_int(value) if expected is int else isinstance(value, expected)
        if not ok:
            raise ContractError("INVALID_MESSAGE", f"payload.{key} lipsește sau are tip greșit")
    if payload["amountCents"] < 0:
        raise ContractError("INVALID_MESSAGE", "payload.amountCents nu poate fi negativ")

    return envelope
