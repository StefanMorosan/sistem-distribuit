"""Order API: idempotența POST, outbox, starea comenzii (contracts/order-api.v1.md)."""

import sqlite3

from conftest import post_order
from fastapi.testclient import TestClient

from sds.logs import StructuredLogger
from sds.order_api import create_order_app
from sds.order_service import message_id_for, relay_outbox
from sds.producer import Producer


class BrokerDown:
    """Broker indisponibil: orice operație eșuează."""

    def publish(self, envelope):
        raise sqlite3.OperationalError("broker indisponibil (simulat)")

    def status_of(self, message_id):
        raise sqlite3.OperationalError("broker indisponibil (simulat)")


def test_post_accepts_order_and_publishes_one_event(order_env):
    r = post_order(order_env.http)
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "accepted" and body["correlationId"] == "corr-lab2" and body["currency"] == "MDL"
    assert r.headers["Location"] == f"/v1/orders/{body['orderId']}"
    mid = message_id_for(body["orderId"])
    assert order_env.broker.status_of(mid)["status"] == "ready"
    assert order_env.repo.pending_outbox() == []


def test_lost_response_retry_with_same_key_returns_same_order_and_no_new_event(order_env):
    first = post_order(order_env.http, correlation_id="corr-first").json()
    again = post_order(order_env.http, correlation_id="corr-retry")
    assert again.status_code == 202 and again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first  # același orderId și correlationId-ul original
    leased = order_env.broker.lease()
    assert leased.message_id == message_id_for(first["orderId"])
    assert order_env.broker.lease() is None  # un singur eveniment


def test_same_key_different_body_is_409(order_env):
    post_order(order_env.http, amount=100)
    r = post_order(order_env.http, amount=200)
    assert r.status_code == 409 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_missing_key_is_400_and_invalid_body_is_422(order_env):
    r = order_env.http.post("/v1/orders", json={"amountCents": 1})
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"
    r = post_order(order_env.http, amount="1")
    assert r.status_code == 422 and r.json()["error"]["details"][0]["field"] == "amountCents"


def test_get_unknown_order_is_404(order_env):
    r = order_env.http.get("/v1/orders/ORD-nope")
    assert r.status_code == 404 and r.json()["error"]["code"] == "ORDER_NOT_FOUND"


def test_get_reports_accepted_then_paid(order_env):
    order_id = post_order(order_env.http).json()["orderId"]
    view = order_env.http.get(f"/v1/orders/{order_id}").json()
    assert view["status"] == "accepted" and view["payment"] is None
    order_env.repo.record_payment(order_id, message_id_for(order_id),
                                  {"paymentId": "pay-1", "status": "captured"}, replayed=False)
    view = order_env.http.get(f"/v1/orders/{order_id}").json()
    assert view["status"] == "paid" and view["payment"] == {"status": "captured", "paymentId": "pay-1"}


def test_dead_lettered_payment_is_reported_as_needs_reconciliation(order_env):
    order_id = post_order(order_env.http).json()["orderId"]
    leased = order_env.broker.lease()
    order_env.broker.nack(leased.message_id, leased.attempt, "PAYMENT_OUTCOME_UNKNOWN", transient=False)
    assert order_env.http.get(f"/v1/orders/{order_id}").json()["status"] == "needs_reconciliation"


def test_permanently_rejected_payment_is_reported_as_payment_failed(order_env):
    order_id = post_order(order_env.http).json()["orderId"]
    leased = order_env.broker.lease()
    order_env.broker.nack(leased.message_id, leased.attempt, "PAYMENT_REJECTED", transient=False)
    assert order_env.http.get(f"/v1/orders/{order_id}").json()["status"] == "payment_failed"


def test_broker_down_still_accepts_order_and_outbox_publishes_later(order_env, logs):
    """Căderea între commit-ul comenzii și publicare: evenimentul nu se pierde."""
    http = TestClient(create_order_app(order_env.repo, BrokerDown(), logger=StructuredLogger("order-api", sink=logs)))
    r = post_order(http)
    assert r.status_code == 202
    order_id = r.json()["orderId"]
    assert [mid for mid, _ in order_env.repo.pending_outbox()] == [message_id_for(order_id)]
    assert logs.events("outbox_relay_deferred")[0]["errorCode"] == "OperationalError"
    # GET funcționează și fără broker (fallback la starea locală).
    assert http.get(f"/v1/orders/{order_id}").json()["status"] == "accepted"

    producer = Producer(order_env.broker, StructuredLogger("relay", sink=logs))
    assert relay_outbox(order_env.repo, producer, StructuredLogger("relay", sink=logs)) == 1
    assert order_env.repo.pending_outbox() == []
    assert order_env.broker.status_of(message_id_for(order_id))["status"] == "ready"


def test_crash_between_publish_and_mark_published_does_not_duplicate_event(order_env, logs):
    http = TestClient(create_order_app(order_env.repo, BrokerDown(), logger=StructuredLogger("order-api", sink=logs)))
    order_id = post_order(http).json()["orderId"]
    mid, envelope = order_env.repo.pending_outbox()[0]
    order_env.broker.publish(envelope)  # publicat, dar procesul „cade” înainte de mark_published
    producer = Producer(order_env.broker, StructuredLogger("relay", sink=logs))
    relay_outbox(order_env.repo, producer, StructuredLogger("relay", sink=logs))
    assert logs.events("publish_duplicate_ignored")[0]["messageId"] == mid
    assert order_env.broker.lease().message_id == message_id_for(order_id)
    assert order_env.broker.lease() is None


def test_event_carries_request_correlation_id_and_currency(order_env):
    order_id = post_order(order_env.http, correlation_id="corr-evt", currency="EUR").json()["orderId"]
    body = order_env.broker.lease().body
    assert body["correlationId"] == "corr-evt"
    assert body["payload"] == {"orderId": order_id, "amountCents": 1250, "currency": "EUR"}
