"""Serviciul de plăți: idempotența, deadline-ul și semantica erorilor (contracts/payment-service.v1.md)."""

import pytest

BODY = {"orderId": "ORD-1", "amountCents": 1250}


def pay(http, key="pay-ORD-1", body=BODY, **headers):
    return http.post("/v1/payments", json=body, headers={"Idempotency-Key": key, **headers})


def test_new_key_executes_one_payment(payment_env):
    r = pay(payment_env.http)
    assert r.status_code == 201
    body = r.json()
    assert body["status"] == "captured" and body["currency"] == "MDL" and body["idempotencyKey"] == "pay-ORD-1"
    assert "Idempotent-Replayed" not in r.headers
    assert payment_env.store.count_completed("ORD-1") == 1


def test_same_key_same_body_replays_same_result_without_second_payment(payment_env):
    first = pay(payment_env.http).json()
    second = pay(payment_env.http)
    assert second.status_code == 201
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json() == first
    assert payment_env.store.count_completed("ORD-1") == 1


def test_default_values_do_not_change_request_identity(payment_env):
    pay(payment_env.http, body={"orderId": "ORD-1", "amountCents": 1250})
    r = pay(payment_env.http, body={"orderId": "ORD-1", "amountCents": 1250, "currency": "MDL"})
    assert r.status_code == 201 and r.headers["Idempotent-Replayed"] == "true"


def test_same_key_different_body_is_rejected_with_409(payment_env):
    pay(payment_env.http)
    r = pay(payment_env.http, body={"orderId": "ORD-1", "amountCents": 9999})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert payment_env.store.count_completed("ORD-1") == 1


def test_missing_idempotency_key_is_400_and_has_no_effect(payment_env):
    r = payment_env.http.post("/v1/payments", json=BODY)
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"
    assert payment_env.store.count_completed("ORD-1") == 0


@pytest.mark.parametrize("bad", [
    {"orderId": "ORD-1", "amountCents": "1250"},
    {"orderId": "ORD-1", "amountCents": 12.5},
    {"orderId": "ORD-1", "amountCents": True},
    {"orderId": "ORD-1", "amountCents": -1},
    {"orderId": "", "amountCents": 1},
    {"orderId": "ORD-1", "amountCents": 1, "currency": "lei"},
    {"amountCents": 1},
])
def test_invalid_body_is_422_with_contract_error_shape_and_no_input_echo(payment_env, bad):
    r = pay(payment_env.http, body=bad)
    assert r.status_code == 422
    error = r.json()["error"]
    assert error["code"] == "INVALID_REQUEST" and error["details"]
    assert all(set(d) == {"field", "issue"} for d in error["details"])
    assert "lei" not in r.text


def test_unknown_request_fields_are_ignored_for_forward_compatibility(payment_env):
    r = pay(payment_env.http, body={**BODY, "loyaltyPoints": 10})
    assert r.status_code == 201


def test_amount_above_limit_is_declined_as_business_result_and_replayed(payment_env):
    r = pay(payment_env.http, key="pay-big", body={"orderId": "ORD-BIG", "amountCents": 1_000_001})
    assert r.status_code == 201 and r.json()["status"] == "declined"
    again = pay(payment_env.http, key="pay-big", body={"orderId": "ORD-BIG", "amountCents": 1_000_001})
    assert again.json()["status"] == "declined" and again.headers["Idempotent-Replayed"] == "true"


def test_expired_deadline_on_arrival_returns_504_without_effect(payment_env):
    r = pay(payment_env.http, **{"X-Timeout-Ms": "0"})
    assert r.status_code == 504 and r.json()["error"]["code"] == "DEADLINE_EXCEEDED"
    assert payment_env.store.get("pay-ORD-1") is None


def test_deadline_expiring_during_processing_aborts_before_commit(payment_env):
    payment_env.faults.latency_s, payment_env.faults.latency_count = 0.3, 1
    r = pay(payment_env.http, **{"X-Timeout-Ms": "100"})
    assert r.status_code == 504
    assert payment_env.store.count_completed("ORD-1") == 0
    assert payment_env.store.get("pay-ORD-1") is None  # rezervarea a fost eliberată
    aborted = payment_env.logs.events("payment_aborted")
    assert aborted and aborted[0]["errorCode"] == "DEADLINE_EXCEEDED"
    # Cheia poate fi folosită din nou: operația nu s-a efectuat.
    assert pay(payment_env.http).status_code == 201
    assert payment_env.store.count_completed("ORD-1") == 1


@pytest.mark.parametrize("value", ["abc", "-5", "1.5", "999999999"])
def test_invalid_timeout_header_is_400(payment_env, value):
    r = pay(payment_env.http, **{"X-Timeout-Ms": value})
    assert r.status_code == 400 and r.json()["error"]["code"] == "INVALID_TIMEOUT"


def test_concurrent_request_with_same_key_gets_in_progress(payment_env):
    from sds.http_common import request_hash

    data = {"orderId": "ORD-1", "amountCents": 1250, "currency": "MDL"}
    state, _ = payment_env.store.reserve("pay-ORD-1", request_hash(data), data, "corr-x", lock_s=30)
    assert state == "reserved"
    r = pay(payment_env.http)
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "IDEMPOTENCY_KEY_IN_PROGRESS" and r.headers["Retry-After"] == "1"
    g = payment_env.http.get("/v1/payments/pay-ORD-1")
    assert g.status_code == 409


def test_abandoned_reservation_is_taken_over_after_lock_expires(tmp_path):
    from fastapi.testclient import TestClient

    from sds.http_common import request_hash
    from sds.payment_service import PaymentStore, create_payment_app
    from sds.testing import FakeClock

    clock = FakeClock()
    store = PaymentStore(str(tmp_path / "p.db"), now=clock)
    data = {"orderId": "ORD-1", "amountCents": 1250, "currency": "MDL"}
    store.reserve("pay-ORD-1", request_hash(data), data, "corr-x", lock_s=10)  # procesul „cade” aici
    clock.advance(11)
    http = TestClient(create_payment_app(store, lock_s=10))
    assert http.get("/v1/payments/pay-ORD-1").status_code == 404  # nicio plată efectuată
    assert pay(http).status_code == 201
    assert store.count_completed("ORD-1") == 1


def test_get_payment_returns_stored_result_or_404(payment_env):
    assert payment_env.http.get("/v1/payments/pay-ORD-1").status_code == 404
    created = pay(payment_env.http).json()
    g = payment_env.http.get("/v1/payments/pay-ORD-1")
    assert g.status_code == 200 and g.json() == created


def test_unavailable_fault_returns_503_with_retry_after_and_no_effect(payment_env):
    payment_env.faults.unavailable_count = 1
    r = pay(payment_env.http)
    assert r.status_code == 503 and r.headers["Retry-After"] == "1"
    assert payment_env.store.get("pay-ORD-1") is None


def test_correlation_id_is_echoed_or_generated(payment_env):
    r = pay(payment_env.http, **{"X-Correlation-ID": "corr-abc"})
    assert r.headers["X-Correlation-ID"] == "corr-abc"
    r2 = pay(payment_env.http, key="k2", **{"X-Correlation-ID": "bad value with spaces"})
    assert r2.headers["X-Correlation-ID"].startswith("corr-") and r2.headers["X-Correlation-ID"] != "bad value with spaces"


def test_logs_have_correlation_and_never_amount_or_body(payment_env):
    pay(payment_env.http, body={"orderId": "ORD-SECRET-77", "amountCents": 987654}, **{"X-Correlation-ID": "corr-L"})
    raw = str(list(payment_env.logs))
    assert "987654" not in raw
    request_logs = payment_env.logs.events("http_request")
    assert request_logs[-1]["correlationId"] == "corr-L" and request_logs[-1]["httpStatus"] == 201
    assert all(r["timestamp"].endswith("Z") for r in payment_env.logs)
