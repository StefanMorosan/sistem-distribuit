from conftest import order_message

import pytest

from sds.contracts import ContractError


def test_publish_is_idempotent_on_message_id(producer):
    broker, prod = producer
    assert prod.send(order_message("m1")) is True
    assert prod.send(order_message("m1")) is False  # retry-ul producătorului
    assert len(broker.dead_letters()) == 0
    assert broker.status_of("m1")["status"] == "ready"


def test_producer_refuses_invalid_message_before_publishing(producer):
    broker, prod = producer
    bad = order_message("m-bad")
    bad["schemaVersion"] = 9
    with pytest.raises(ContractError):
        prod.send(bad)
    assert broker.status_of("m-bad") is None


def test_lease_then_ack_marks_message_acked(make_broker):
    broker = make_broker()
    broker.publish(order_message("m1"))
    leased = broker.lease()
    assert leased.message_id == "m1" and leased.attempt == 1 and not leased.redelivered
    assert broker.lease() is None  # invizibil cât timp este în lease
    assert broker.ack("m1", leased.attempt) is True
    assert broker.status_of("m1")["status"] == "acked"


def test_expired_lease_is_redelivered_and_counts_as_attempt(make_broker, clock):
    broker = make_broker(visibility_timeout_s=10)
    broker.publish(order_message("m1"))
    first = broker.lease()
    clock.advance(11)
    second = broker.lease()
    assert second is not None and second.redelivered and second.attempt == 2


def test_stale_consumer_cannot_ack_after_redelivery(make_broker, clock):
    broker = make_broker(visibility_timeout_s=10)
    broker.publish(order_message("m1"))
    old = broker.lease()
    clock.advance(11)
    new = broker.lease()
    assert broker.ack("m1", old.attempt) is False  # fencing: tokenul vechi nu mai este valid
    assert broker.ack("m1", new.attempt) is True


def test_stale_consumer_nack_is_ignored(make_broker, clock):
    broker = make_broker(visibility_timeout_s=10)
    broker.publish(order_message("m1"))
    old = broker.lease()
    clock.advance(11)
    broker.lease()
    assert broker.nack("m1", old.attempt, "LATE") == "stale"


def test_transient_nack_respects_backoff_window(make_broker, clock):
    broker = make_broker(max_attempts=3, base_backoff_s=1, max_backoff_s=8)
    broker.publish(order_message("m1"))
    leased = broker.lease()
    assert broker.nack("m1", leased.attempt, "BUSY", transient=True) == "retry"
    assert broker.lease() is None  # încă în fereastra de backoff (not_before în viitor)
    clock.advance(8.0)  # plafonul backoff-ului: jitter-ul nu depășește acest interval
    assert broker.lease() is not None


def test_permanent_nack_goes_straight_to_dead_letter(make_broker):
    broker = make_broker(max_attempts=5)
    broker.publish(order_message("m1"))
    leased = broker.lease()
    assert broker.nack("m1", leased.attempt, "INVALID_MESSAGE", transient=False) == "dead"
    assert broker.lease() is None
    dlq = broker.dead_letters()
    assert [d["message_id"] for d in dlq] == ["m1"] and dlq[0]["attempts"] == 1


def test_repeated_crashes_are_bounded_by_max_attempts(make_broker, clock):
    """Consumatorul cade de fiecare dată după lease: mesajul nu este repetat la infinit."""
    broker = make_broker(max_attempts=3, visibility_timeout_s=5)
    broker.publish(order_message("m1"))
    for _ in range(3):
        assert broker.lease() is not None  # consumatorul "cade" fără ack
        clock.advance(6)
    assert broker.lease() is None
    assert broker.status_of("m1")["status"] == "dead"
    assert broker.status_of("m1")["last_error"] == "MAX_ATTEMPTS_EXCEEDED"


def test_retries_exhausted_after_transient_failures_go_to_dead_letter(make_broker, clock):
    broker = make_broker(max_attempts=2, base_backoff_s=0.1, max_backoff_s=0.1)
    broker.publish(order_message("m1"))
    for _ in range(2):
        leased = broker.lease()
        broker.nack("m1", leased.attempt, "BUSY")
        clock.advance(1)
    assert broker.status_of("m1")["status"] == "dead"


@pytest.mark.parametrize("attempt", range(1, 12))
def test_backoff_is_capped_and_jittered(make_broker, attempt):
    broker = make_broker(base_backoff_s=1, max_backoff_s=8)
    assert 0 <= broker.backoff_delay(attempt) <= 8
