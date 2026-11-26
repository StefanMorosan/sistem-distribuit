"""Reproduce scenariile de eșec ale increment-ului 1 și afișează dovezile (loguri JSON + stare finală).

Rulare (din rădăcina repository-ului):
    python scripts/run_failure_scenario.py > docs/evidence/lab1-failure-scenario.log

Nu are efecte externe: toate bazele de date sunt temporare, ceasul este simulat.
"""

from __future__ import annotations

import math
import random
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sds.broker import Broker  # noqa: E402
from sds.config import load_settings  # noqa: E402
from sds.consumer import NaiveOrderStore, OrderStore, Outcome, process_one  # noqa: E402
from sds.logs import StructuredLogger  # noqa: E402
from sds.producer import Producer, build_message  # noqa: E402
from sds.testing import FakeClock, FlakyStore, SimulatedCrash  # noqa: E402


def heading(text: str) -> None:
    print(f"\n## {text}\n")


def make_broker(path: Path, clock: FakeClock, max_attempts: int | None = None) -> Broker:
    s = load_settings()
    return Broker(
        str(path),
        visibility_timeout_s=10,  # scurt, pentru demonstrație
        max_attempts=max_attempts or s.max_attempts,
        base_backoff_s=s.base_backoff_s,
        max_backoff_s=s.max_backoff_s,
        now=clock,
        rng=random.Random(7),
    )


def print_state(label: str, broker: Broker, mid: str, effects: int, order_id: str, store) -> None:
    state = broker.status_of(mid)
    print(f"- {label}: status={state['status']}, attempts={state['attempts']}, "
          f"last_error={state['last_error']}, efecte_pentru_{order_id}={store.count_effects(order_id)}")


def scenario_crash_after_effect(workdir: Path, store_cls, label: str) -> None:
    clock = FakeClock()
    broker = make_broker(workdir / f"broker-{label}.db", clock)
    store = store_cls(str(workdir / f"orders-{label}.db"))
    logger = StructuredLogger("consumer")
    producer = Producer(broker, StructuredLogger("producer"))

    producer.send(build_message("order.submitted", "corr-42",
                                {"orderId": "ORD-1", "amountCents": 1250}, message_id="msg-1"))

    print("Stare inițială: msg-1 în stadiul 'ready', niciun efect.")
    print("Acțiune: procesul cade după efectul local și înainte de ACK.")

    def crash(_message):
        raise SimulatedCrash("procesul cade după efect, înainte de ACK")

    try:
        process_one(broker, store, logger, after_effect=crash)
    except SimulatedCrash as exc:
        print(f"Eșec injectat: {exc}")
    print_state("Imediat după cădere", broker, "msg-1", 0, "ORD-1", store)

    clock.advance(11)
    print("Recuperare: visibility timeout expirat, broker-ul redă mesajul.")
    outcome = process_one(broker, store, logger)
    print(f"Rezultat procesare la redare: {outcome.value if outcome else None}")
    print_state("Stare finală", broker, "msg-1", 0, "ORD-1", store)
    broker.close()
    store.close()


def scenario_poison_message(workdir: Path) -> None:
    clock = FakeClock()
    broker = make_broker(workdir / "broker-poison.db", clock)
    store = OrderStore(str(workdir / "orders-poison.db"))
    logger = StructuredLogger("consumer")
    print("Acțiune: se publică un mesaj cu schemaVersion=2 (necunoscut consumatorului v1).")
    poison = build_message("order.submitted", "corr-poison", {"orderId": "ORD-P", "amountCents": 1}, message_id="msg-poison")
    poison["schemaVersion"] = 2
    broker.publish(poison)
    outcome = process_one(broker, store, logger)
    print(f"Rezultat: {outcome.value}. Eroarea este permanentă, deci nu există retry.")
    print("Dead letter queue:", broker.dead_letters())
    broker.close()
    store.close()


def scenario_transient_then_exhausted(workdir: Path) -> None:
    clock = FakeClock()
    broker = make_broker(workdir / "broker-flaky.db", clock, max_attempts=3)
    inner = OrderStore(str(workdir / "orders-flaky.db"))
    logger = StructuredLogger("consumer")
    producer = Producer(broker, StructuredLogger("producer"))
    producer.send(build_message("order.submitted", "corr-flaky", {"orderId": "ORD-F", "amountCents": 5}, message_id="msg-flaky"))

    print("Acțiune: baza efectului returnează eroare tranzitorie la fiecare apel (simulat).")
    flaky = FlakyStore(inner, failures=math.inf)
    for step in range(1, 5):
        outcome = process_one(broker, flaky, logger)
        if outcome is None:
            break
        print(f"Încercarea {step}: {outcome.value}")
        clock.advance(10)
    print("Dead letter queue:", broker.dead_letters())
    print_state("Stare finală", broker, "msg-flaky", 0, "ORD-F", inner)
    broker.close()
    inner.close()


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        heading("Scenariul A — consumator cade după efect, înainte de ACK (cu deduplicare)")
        scenario_crash_after_effect(workdir, OrderStore, "a")
        heading("Scenariul B — același eșec, fără deduplicare (comparație)")
        scenario_crash_after_effect(workdir, NaiveOrderStore, "b")
        heading("Scenariul C — mesaj neprocesabil (contract încălcat)")
        scenario_poison_message(workdir)
        heading("Scenariul D — eroare tranzitorie permanentă: retry limitat, apoi dead letter")
        scenario_transient_then_exhausted(workdir)


if __name__ == "__main__":
    main()
