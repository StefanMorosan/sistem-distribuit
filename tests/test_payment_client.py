"""Clientul RPC: retry numai când semantica permite, deadline, anulare, fallback prin reconciliere."""

import random

import httpx
import pytest
from conftest import FAST_POLICY

from sds.deadline import CancelToken, Deadline
from sds.http_common import request_hash
from sds.payment_client import PaymentClient, RetryPolicy
from sds.testing import FakeClock, LoseResponses


def charge(client, key="pay-ORD-1", amount=1250, deadline=None, **kwargs):
    return client.charge(idempotency_key=key, order_id="ORD-1", amount_cents=amount, currency="MDL",
                         correlation_id="corr-c", deadline=deadline or Deadline(5), **kwargs)


def test_lost_response_after_commit_is_retried_with_same_key_and_pays_once(payment_env, make_payment_client):
    """Scenariul critic al increment-ului 2, în proces."""
    loss = LoseResponses(1)
    payment_env.http.event_hooks = {"response": [loss]}
    outcome = charge(make_payment_client(payment_env.http))
    assert loss.lost == 1
    assert outcome.status == "captured" and outcome.attempts == 2
    assert outcome.ambiguous and outcome.replayed
    assert payment_env.store.count_completed("ORD-1") == 1


def test_unavailable_service_is_retried_then_succeeds(payment_env, make_payment_client):
    payment_env.faults.unavailable_count = 2
    outcome = charge(make_payment_client(payment_env.http))
    assert outcome.status == "captured" and outcome.attempts == 3 and not outcome.ambiguous


def test_permanent_rejection_is_not_retried(payment_env, make_payment_client):
    charge(make_payment_client(payment_env.http), amount=1250)
    outcome = charge(make_payment_client(payment_env.http), amount=9999)  # aceeași cheie, alt corp
    assert outcome.status == "rejected" and outcome.attempts == 1
    assert outcome.error_code == "IDEMPOTENCY_KEY_REUSED"


def test_all_responses_lost_falls_back_to_reconciliation(payment_env, make_payment_client, logs):
    payment_env.http.event_hooks = {"response": [LoseResponses(3)]}
    outcome = charge(make_payment_client(payment_env.http))
    assert outcome.status == "captured" and outcome.reconciled and outcome.attempts == 3
    assert payment_env.store.count_completed("ORD-1") == 1
    assert logs.events("rpc_reconciliation")[0]["result"] == "captured"


def test_reconciliation_that_also_fails_reports_unknown_not_failure(payment_env, make_payment_client):
    payment_env.http.event_hooks = {"response": [LoseResponses(3), LoseResponses(1, method="GET")]}
    outcome = charge(make_payment_client(payment_env.http))
    assert outcome.status == "unknown" and outcome.ambiguous and not outcome.resolved
    assert payment_env.store.count_completed("ORD-1") == 1  # plata există; clientul doar nu o poate confirma


def test_service_down_for_whole_budget_is_unavailable_without_reconciliation(payment_env, make_payment_client, logs):
    payment_env.faults.unavailable_count = 99
    outcome = charge(make_payment_client(payment_env.http))
    assert outcome.status == "unavailable" and outcome.attempts == 3 and not outcome.ambiguous
    assert logs.events("rpc_reconciliation") == []


def test_retries_are_finite(payment_env, make_payment_client):
    payment_env.faults.unavailable_count = 99
    seen = []
    payment_env.http.event_hooks = {"request": [seen.append]}
    charge(make_payment_client(payment_env.http, policy=RetryPolicy(max_attempts=4, base_backoff_s=0.001)))
    assert len(seen) == 4


def test_in_progress_conflict_is_retried_until_original_completes(payment_env, make_payment_client):
    data = {"orderId": "ORD-1", "amountCents": 1250, "currency": "MDL"}
    payment_env.store.reserve("pay-ORD-1", request_hash(data), data, "corr-orig", lock_s=30)

    def original_finishes(_seconds):
        payment_env.store.complete("pay-ORD-1", "captured")

    outcome = charge(make_payment_client(payment_env.http, sleep=original_finishes))
    assert outcome.status == "captured" and outcome.replayed and outcome.attempts == 2
    assert payment_env.store.count_completed("ORD-1") == 1


def test_headers_carry_same_key_and_correlation_and_bounded_timeout(payment_env, make_payment_client):
    seen = []
    payment_env.http.event_hooks = {"request": [seen.append], "response": [LoseResponses(1)]}
    charge(make_payment_client(payment_env.http, policy=RetryPolicy(attempt_timeout_s=0.5, base_backoff_s=0.001)))
    assert len(seen) == 2
    assert {r.headers["Idempotency-Key"] for r in seen} == {"pay-ORD-1"}
    assert {r.headers["X-Correlation-ID"] for r in seen} == {"corr-c"}
    assert all(0 < int(r.headers["X-Timeout-Ms"]) <= 500 for r in seen)


def test_backoff_never_exceeds_the_deadline(payment_env):
    clock = FakeClock(0)
    payment_env.faults.unavailable_count = 99
    client = PaymentClient(payment_env.http, policy=RetryPolicy(max_attempts=10, base_backoff_s=5, max_backoff_s=5),
                           rng=random.Random(0), sleep=clock.advance)
    outcome = charge(client, deadline=Deadline(1.0, clock=clock))
    assert clock.t <= 1.0
    assert outcome.status == "unavailable" and outcome.attempts < 10


def test_expired_deadline_sends_nothing(payment_env, make_payment_client):
    seen = []
    payment_env.http.event_hooks = {"request": [seen.append]}
    outcome = charge(make_payment_client(payment_env.http), deadline=Deadline(0))
    assert seen == [] and outcome.status == "unavailable" and outcome.error_code == "DEADLINE_EXCEEDED"


def test_cancellation_before_start_sends_nothing(payment_env, make_payment_client):
    token = CancelToken()
    token.cancel()
    outcome = charge(make_payment_client(payment_env.http), cancel=token)
    assert outcome.attempts == 0 and outcome.error_code == "CANCELLED"
    assert payment_env.store.get("pay-ORD-1") is None


def test_cancellation_during_backoff_stops_further_attempts(payment_env, make_payment_client):
    token = CancelToken()
    payment_env.faults.unavailable_count = 99
    seen = []
    payment_env.http.event_hooks = {"request": [seen.append]}
    outcome = charge(make_payment_client(payment_env.http, sleep=lambda _s: token.cancel()), cancel=token)
    assert len(seen) == 1 and outcome.error_code == "CANCELLED"


def test_post_without_idempotency_key_is_refused_by_client(payment_env, make_payment_client):
    with pytest.raises(ValueError):
        charge(make_payment_client(payment_env.http), key="")


def _mock(handler):
    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://payments.test")


def test_client_tolerates_unknown_response_fields():
    def handler(request):
        return httpx.Response(201, json={
            "paymentId": "pay-1", "idempotencyKey": "pay-ORD-1", "orderId": "ORD-1", "amountCents": 1250,
            "currency": "MDL", "status": "captured", "processedAt": "2026-11-26T10:00:00.000Z",
            "riskScore": 0.1, "links": {"self": "/v1/payments/pay-ORD-1"},  # câmpuri noi, compatibile
        })

    outcome = charge(PaymentClient(_mock(handler), policy=FAST_POLICY, sleep=lambda _s: None))
    assert outcome.status == "captured"


def test_intermediary_500_is_treated_as_unknown_and_reconciled():
    calls = []

    def handler(request):
        calls.append(request.method)
        if request.method == "POST":
            return httpx.Response(502, text="<html>bad gateway</html>")  # corp care nu respectă contractul
        return httpx.Response(404, json={"error": {"code": "PAYMENT_NOT_FOUND", "message": "x", "correlationId": None}})

    outcome = charge(PaymentClient(_mock(handler), policy=FAST_POLICY, sleep=lambda _s: None))
    assert calls == ["POST", "POST", "POST", "GET"]
    assert outcome.status == "unavailable" and outcome.reconciled and outcome.error_code == "PAYMENT_NOT_FOUND"


def test_connection_refused_is_known_not_executed():
    def handler(request):
        raise httpx.ConnectError("connection refused", request=request)

    outcome = charge(PaymentClient(_mock(handler), policy=FAST_POLICY, sleep=lambda _s: None))
    assert outcome.status == "unavailable" and not outcome.ambiguous
    assert outcome.error_code == "PAYMENT_SERVICE_UNREACHABLE"
