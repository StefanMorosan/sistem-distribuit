"""Teste de contract: codul respectă contractele din contracts/, iar modificările incompatibile sunt detectate."""

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import order_message

from sds.contract_compat import breaking_changes, surface
from sds.contracts import validate
from sds.openapi_export import CONTRACT_FILES, current_openapi

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def current():
    return current_openapi()


def committed(name):
    return json.loads((ROOT / CONTRACT_FILES[name]).read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", sorted(CONTRACT_FILES))
def test_code_matches_committed_contract(current, name):
    assert surface(current[name]) == surface(committed(name)), (
        "Codul diferă de contract. Rulați `python scripts/export_openapi.py` și revizuiți diferența.")


@pytest.mark.parametrize("name", sorted(CONTRACT_FILES))
def test_code_is_backward_compatible_with_committed_contract(current, name):
    assert breaking_changes(surface(committed(name)), surface(current[name])) == []


@pytest.mark.parametrize("name", sorted(CONTRACT_FILES))
def test_every_error_status_uses_the_common_error_shape(name):
    doc = committed(name)
    for path, item in doc["paths"].items():
        for method, op in item.items():
            for status, resp in op["responses"].items():
                if int(status) >= 400:
                    ref = resp["content"]["application/json"]["schema"]["$ref"]
                    assert ref.endswith("/ErrorResponse"), f"{method.upper()} {path} {status}"


def test_idempotency_key_is_documented_as_required_on_every_post():
    for name in CONTRACT_FILES:
        for path, item in committed(name)["paths"].items():
            if "post" in item:
                headers = {p["name"]: p["required"] for p in item["post"]["parameters"] if p["in"] == "header"}
                assert headers.get("Idempotency-Key") is True, path


# ------------------------------------------------------------------ verificatorul detectează incompatibilitățile
def _payment_surface():
    return surface(committed("payment-service"))


def test_removing_a_response_field_is_breaking():
    old = _payment_surface()
    new = copy.deepcopy(old)
    del new["operations"]["POST /v1/payments"]["responses"]["201"]["properties"]["paymentId"]
    new["operations"]["POST /v1/payments"]["responses"]["201"]["required"].remove("paymentId")
    problems = breaking_changes(old, new)
    assert any("paymentId" in p for p in problems)


def test_new_required_request_field_is_breaking():
    old = _payment_surface()
    new = copy.deepcopy(old)
    request = new["operations"]["POST /v1/payments"]["request"]
    request["properties"]["customerId"] = {"type": "string"}
    request["required"].append("customerId")
    assert breaking_changes(old, new) == ["POST /v1/payments: câmp obligatoriu nou în cerere 'customerId'"]


def test_new_value_in_response_enum_is_breaking():
    old = _payment_surface()
    new = copy.deepcopy(old)
    new["operations"]["POST /v1/payments"]["responses"]["201"]["properties"]["status"]["enum"].append("refunded")
    assert any("enum" in p for p in breaking_changes(old, new))


def test_type_change_and_removed_operation_are_breaking():
    old = _payment_surface()
    new = copy.deepcopy(old)
    new["operations"]["POST /v1/payments"]["request"]["properties"]["amountCents"] = {"type": "string"}
    del new["operations"]["GET /v1/payments/{idempotency_key}"]
    problems = breaking_changes(old, new)
    assert any("amountCents" in p for p in problems) and any("eliminată" in p for p in problems)


def test_optional_request_field_and_new_response_field_are_compatible():
    old = _payment_surface()
    new = copy.deepcopy(old)
    new["operations"]["POST /v1/payments"]["request"]["properties"]["note"] = {"type": "string"}
    new["operations"]["POST /v1/payments"]["responses"]["201"]["properties"]["riskScore"] = {"type": "number"}
    assert breaking_changes(old, new) == []


def test_export_script_check_mode_passes():
    result = subprocess.run([sys.executable, str(ROOT / "scripts" / "export_openapi.py"), "--check"],
                            capture_output=True, text=True, cwd=ROOT)
    assert result.returncode == 0, result.stdout + result.stderr


# ------------------------------------------------------------------ evoluția mesajului order.submitted
def test_v1_consumer_accepts_payload_with_new_optional_currency():
    message = order_message("m-cur")
    message["payload"]["currency"] = "EUR"
    assert validate(message) is message
