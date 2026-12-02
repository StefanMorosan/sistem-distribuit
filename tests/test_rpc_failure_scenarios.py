"""Scenariile de eșec ale increment-ului 2, cap la cap: Order API -> outbox -> broker -> worker -> Payment Service.

Scenariul critic: răspunsul se pierde după efectuarea operației la distanță.
"""

import uuid

import httpx
import pytest
from conftest import order_message, post_order

from sds.config import load_settings
from sds.consumer import Outcome, process_one
from sds.logs import StructuredLogger
from sds.order_service import message_id_for, payment_key_for
from sds.payment_worker import PaymentEffect
from sds.testing import LoseResponses, SimulatedCrash


@pytest.fixture
def system(order_env, payment_env, make_payment_client, logs, clock):
    client = make_payment_client(payment_env.http)
    effect = PaymentEffect(order_env.repo, client, deadline_s=5)
    worker_log = StructuredLogger("payment-worker", sink=logs)

    class System:
        api = order_env.http
        repo = order_env.repo
        broker = order_env.broker
        payments = payment_env
        log = logs

        @staticmethod
        def work():
            return process_one(order_env.broker, effect, worker_log)

        @staticmethod
        def order(order_id):
            return order_env.http.get(f"/v1/orders/{order_id}").json()

    System.effect = effect
    System.clock = clock
    return System


def test_lost_payment_response_after_commit_results_in_exactly_one_payment(system):
    order_id = post_order(system.api, correlation_id="corr-critical").json()["orderId"]
    system.payments.http.event_hooks = {"response": [LoseResponses(1)]}

    assert system.work() is Outcome.APPLIED
    assert system.payments.store.count_completed(order_id) == 1
    view = system.order(order_id)
    assert view["status"] == "paid"
    assert system.broker.status_of(message_id_for(order_id))["status"] == "acked"
    assert system.repo.payment_result(order_id)["replayed"] == 1

    # Același correlationId în toate componentele implicate în flux.
    components = {r["component"] for r in system.log if r["correlationId"] == "corr-critical"}
    assert {"order-api", "payment-client", "payment-service", "payment-worker"} <= components


def test_without_stable_key_the_same_loss_produces_two_payments(payment_env):
    """Comparație: un client care generează o cheie nouă la fiecare încercare plătește de două ori."""
    payment_env.http.event_hooks = {"response": [LoseResponses(1)]}
    body = {"orderId": "ORD-naive", "amountCents": 1250}
    for _ in range(2):
        try:
            payment_env.http.post("/v1/payments", json=body, headers={"Idempotency-Key": str(uuid.uuid4())})
            break
        except httpx.ReadTimeout:
            continue
    assert payment_env.store.count_completed("ORD-naive") == 2


def test_worker_crash_after_remote_payment_before_local_record_pays_once(system):
    """Căderea combină scenariul din lab1 cu cel din lab2: plata s-a făcut, dar nici rezultatul local, nici ACK-ul."""
    order_id = post_order(system.api).json()["orderId"]
    real_charge = system.effect._client.charge

    def charge_then_crash(**kwargs):
        real_charge(**kwargs)
        raise SimulatedCrash("worker-ul cade după plată, înainte de înregistrarea locală")

    system.effect._client.charge = charge_then_crash
    with pytest.raises(SimulatedCrash):
        system.work()
    assert system.payments.store.count_completed(order_id) == 1
    assert system.repo.payment_result(order_id) is None

    system.effect._client.charge = real_charge
    system.clock.advance(11)  # visibility timeout: broker-ul redă mesajul
    assert system.work() is Outcome.APPLIED
    assert system.payments.store.count_completed(order_id) == 1
    assert system.order(order_id)["status"] == "paid"


def test_unavailable_service_is_retried_by_broker_and_recovers(system):
    order_id = post_order(system.api).json()["orderId"]
    system.payments.faults.unavailable_count = 3  # epuizează cele 3 încercări RPC ale primei livrări
    assert system.work() is Outcome.RETRY
    status = system.broker.status_of(message_id_for(order_id))
    assert status["status"] == "ready" and status["last_error"] == "PAYMENT_SERVICE_UNAVAILABLE"
    assert system.order(order_id)["status"] == "accepted"

    system.clock.advance(10)
    assert system.work() is Outcome.APPLIED
    assert system.order(order_id)["status"] == "paid"


def test_unknown_outcome_is_retried_with_same_key_and_resolved_by_replay(system):
    order_id = post_order(system.api).json()["orderId"]
    system.payments.http.event_hooks = {"response": [LoseResponses(3), LoseResponses(1, method="GET")]}
    assert system.work() is Outcome.RETRY
    assert system.broker.status_of(message_id_for(order_id))["last_error"] == "PAYMENT_OUTCOME_UNKNOWN"
    assert system.payments.store.count_completed(order_id) == 1  # plata există, dar nu era confirmată

    system.clock.advance(10)
    assert system.work() is Outcome.APPLIED
    assert system.payments.store.count_completed(order_id) == 1
    assert system.order(order_id)["status"] == "paid"


def test_exhausted_attempts_dead_letter_and_api_reports_needs_reconciliation(system):
    order_id = post_order(system.api).json()["orderId"]
    system.payments.faults.unavailable_count = 999
    outcomes = []
    for _ in range(3):  # max_attempts al broker-ului în teste
        outcomes.append(system.work())
        system.clock.advance(10)
    assert outcomes[-1] is Outcome.REJECTED
    dead = system.broker.dead_letters()
    assert dead[0]["message_id"] == message_id_for(order_id) and dead[0]["last_error"] == "PAYMENT_SERVICE_UNAVAILABLE"
    assert system.order(order_id)["status"] == "needs_reconciliation"


def test_permanent_rejection_goes_to_dead_letter_without_retry(system):
    order_id = post_order(system.api, amount=1250).json()["orderId"]
    # Cheia comenzii a fost deja folosită cu alt conținut: serviciul respinge definitiv (409 KEY_REUSED).
    system.payments.http.post("/v1/payments", json={"orderId": order_id, "amountCents": 1},
                              headers={"Idempotency-Key": payment_key_for(order_id)})
    assert system.work() is Outcome.REJECTED
    status = system.broker.status_of(message_id_for(order_id))
    assert status["status"] == "dead" and status["attempts"] == 1 and status["last_error"] == "PAYMENT_REJECTED"
    assert system.order(order_id)["status"] == "payment_failed"


def test_declined_payment_is_a_result_not_an_error(system):
    order_id = post_order(system.api, amount=2_000_000).json()["orderId"]
    assert system.work() is Outcome.APPLIED
    assert system.order(order_id)["status"] == "declined"


def test_worker_accepts_lab1_message_without_currency(system):
    message = order_message("m-lab1", order_id="ORD-LAB1", amount=700)  # format din increment 1
    assert "currency" not in message["payload"]
    system.broker.publish(message)
    assert system.work() is Outcome.APPLIED
    payment = system.payments.store.get(payment_key_for("ORD-LAB1"))
    assert payment["currency"] == "MDL" and payment["amount_cents"] == 700


def test_two_messages_for_same_order_pay_once_business_key(system):
    """Limita din ADR-0001 (deduplicare doar după messageId) este acoperită de cheia de business a plății."""
    system.broker.publish(order_message("m-a", order_id="ORD-DUP"))
    system.broker.publish(order_message("m-b", order_id="ORD-DUP"))
    assert system.work() is Outcome.APPLIED
    assert system.work() is Outcome.DUPLICATE
    assert system.payments.store.count_completed("ORD-DUP") == 1


def test_rpc_deadline_must_be_shorter_than_visibility_timeout():
    with pytest.raises(ValueError, match="SDS_RPC_DEADLINE_S"):
        load_settings({"SDS_VISIBILITY_TIMEOUT_S": "5", "SDS_RPC_DEADLINE_S": "5"}).validate()
    assert load_settings({}).validate().rpc_deadline_s == 5


def test_env_file_is_read_and_process_environment_wins(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("# comentariu\nSDS_RPC_DEADLINE_S=4\nSDS_PAYMENT_BASE_URL='http://payments:9000'\n", encoding="utf-8")
    monkeypatch.setenv("SDS_RPC_DEADLINE_S", "3")
    settings = load_settings(env_file=str(env_file))
    assert settings.rpc_deadline_s == 3  # variabila de mediu are prioritate
    assert settings.payment_base_url == "http://payments:9000"
