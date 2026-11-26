import json

from conftest import order_message

from sds.consumer import Outcome, process_one
from sds.testing import FlakyStore


def test_happy_path_applies_effect_and_acks(producer, store, captured_logs):
    broker, prod = producer
    logs, logger = captured_logs
    prod.send(order_message("m1", correlation_id="corr-7", order_id="ORD-7"))
    assert process_one(broker, store, logger) is Outcome.APPLIED
    assert store.count_effects("ORD-7") == 1
    assert broker.status_of("m1")["status"] == "acked"


def test_same_message_applied_twice_produces_one_effect(store):
    msg = order_message("m1", order_id="ORD-1")
    assert store.apply_once(msg) is True
    assert store.apply_once(msg) is False
    assert store.count_effects("ORD-1") == 1


def test_poison_message_is_dead_lettered_without_retry(make_broker, captured_logs, store):
    broker = make_broker(max_attempts=5)
    logs, logger = captured_logs
    poison = order_message("m-poison")
    poison["schemaVersion"] = 2  # producător mai nou decât consumatorul
    broker.publish(poison)  # broker-ul nu validează conținutul
    assert process_one(broker, store, logger) is Outcome.REJECTED
    status = broker.status_of("m-poison")
    assert status["status"] == "dead" and status["attempts"] == 1
    assert status["last_error"] == "UNSUPPORTED_SCHEMA_VERSION"


def test_transient_effect_failure_is_retried_then_applied(make_broker, clock, captured_logs, store):
    broker = make_broker(max_attempts=3, base_backoff_s=0.1, max_backoff_s=0.1)
    logs, logger = captured_logs
    broker.publish(order_message("m1", order_id="ORD-9"))
    flaky = FlakyStore(store, failures=1)
    assert process_one(broker, flaky, logger) is Outcome.RETRY
    clock.advance(1)
    assert process_one(broker, flaky, logger) is Outcome.APPLIED
    assert store.count_effects("ORD-9") == 1


def test_logs_carry_correlation_id_and_never_payload_values(producer, store, captured_logs):
    broker, prod = producer
    logs, logger = captured_logs
    prod.send(order_message("m1", correlation_id="corr-LOG", order_id="SECRET-ORDER-ID", amount=987654))
    process_one(broker, store, logger)
    records = [json.loads(line) for line in logs]
    assert records, "trebuie să existe cel puțin un eveniment de log"
    assert all(r["correlationId"] == "corr-LOG" for r in records if r["event"] == "message_processed")
    raw = "\n".join(logs)
    assert "SECRET-ORDER-ID" not in raw and "987654" not in raw
    for record in records:
        assert {"timestamp", "level", "component", "event", "result", "durationMs"} <= record.keys()
        assert record["timestamp"].endswith("Z")
