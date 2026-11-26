"""Scenariile de eșec ale increment-ului 1. Scenariul critic: consumatorul cade după efect și înainte de ACK."""

from conftest import order_message

from sds.consumer import NaiveOrderStore, Outcome, process_one
from sds.testing import SimulatedCrash


def _crash(_message):
    raise SimulatedCrash("procesul cade după efect, înainte de ACK")


def test_crash_after_effect_before_ack_does_not_duplicate_effect(make_broker, clock, store, captured_logs, producer):
    broker, prod = producer
    _, logger = captured_logs
    prod.send(order_message("m1", order_id="ORD-1"))

    try:
        process_one(broker, store, logger, after_effect=_crash)
    except SimulatedCrash:
        pass
    assert store.count_effects("ORD-1") == 1
    assert broker.status_of("m1")["status"] == "leased"  # ACK-ul nu a ajuns

    clock.advance(11)  # visibility timeout
    assert process_one(broker, store, logger) is Outcome.DUPLICATE
    assert store.count_effects("ORD-1") == 1
    assert broker.status_of("m1")["status"] == "acked"


def test_without_idempotency_the_same_crash_duplicates_the_effect(make_broker, clock, tmp_path, captured_logs, producer):
    """Dovedește că deduplicarea este necesară: fără ea, scenariul critic produce două comenzi."""
    broker, prod = producer
    _, logger = captured_logs
    naive = NaiveOrderStore(str(tmp_path / "naive.db"))
    prod.send(order_message("m1", order_id="ORD-1"))

    try:
        process_one(broker, naive, logger, after_effect=_crash)
    except SimulatedCrash:
        pass
    clock.advance(11)
    process_one(broker, naive, logger)
    assert naive.count_effects("ORD-1") == 2
    naive.close()


def test_crash_before_effect_is_recovered_with_single_effect(make_broker, clock, store, captured_logs, producer):
    broker, prod = producer
    _, logger = captured_logs
    prod.send(order_message("m1", order_id="ORD-2"))

    # Simulăm căderea înainte de efect: lease obținut, apoi procesul moare fără să aplice nimic.
    assert broker.lease() is not None
    clock.advance(11)
    assert process_one(broker, store, logger) is Outcome.APPLIED
    assert store.count_effects("ORD-2") == 1
