import copy

import pytest

from sds.contracts import ContractError, validate
from sds.producer import build_message


def valid():
    return build_message("order.submitted", "corr-1", {"orderId": "ORD-1", "amountCents": 100}, message_id="m1")


def test_valid_envelope_is_accepted():
    assert validate(valid())["messageId"] == "m1"


def test_built_message_has_utc_timestamp_with_z_suffix():
    assert valid()["occurredAt"].endswith("Z")


@pytest.mark.parametrize("field", ["messageId", "correlationId", "messageType", "schemaVersion", "occurredAt", "payload"])
def test_missing_required_field_is_permanent_invalid_message(field):
    env = valid()
    del env[field]
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "INVALID_MESSAGE"


def test_empty_correlation_id_is_rejected():
    env = valid()
    env["correlationId"] = "   "
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "INVALID_MESSAGE"


@pytest.mark.parametrize("stamp", ["2026-11-26T10:00:00.000", "2026-11-26T10:00:00.000+02:00", "not-a-date"])
def test_occurred_at_must_be_utc_iso(stamp):
    env = valid()
    env["occurredAt"] = stamp
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "INVALID_MESSAGE"


def test_unsupported_schema_version_has_its_own_permanent_code():
    env = valid()
    env["schemaVersion"] = 2
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "UNSUPPORTED_SCHEMA_VERSION"


def test_boolean_is_not_a_schema_version():
    env = valid()
    env["schemaVersion"] = True
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "UNSUPPORTED_SCHEMA_VERSION"


def test_unknown_message_type():
    env = valid()
    env["messageType"] = "order.teleported"
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "UNSUPPORTED_MESSAGE_TYPE"


@pytest.mark.parametrize(
    "payload",
    [{"orderId": "ORD-1"}, {"orderId": 7, "amountCents": 1}, {"orderId": "x", "amountCents": -5}, "text"],
)
def test_payload_shape_is_checked(payload):
    env = valid()
    env["payload"] = payload
    with pytest.raises(ContractError) as exc:
        validate(env)
    assert exc.value.code == "INVALID_MESSAGE"


def test_unknown_extra_fields_are_tolerated_for_forward_compatibility():
    env = copy.deepcopy(valid())
    env["traceHint"] = "added-by-producer-v1.1"
    env["payload"]["currency"] = "MDL"
    assert validate(env) is env
