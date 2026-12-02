"""Reproduce scenariile de eșec ale increment-ului 2 pe rețea reală (uvicorn pe 127.0.0.1) și afișează dovezile.

Rulare (din rădăcina repository-ului):
    python scripts/run_rpc_failure_scenario.py > docs/evidence/lab2-rpc-failure-scenario.log

Serviciile HTTP și timeout-urile sunt reale. Ceasul broker-ului este simulat (FakeClock), ca să nu așteptăm
visibility timeout-ul și backoff-ul broker-ului în timp real. Toate bazele de date sunt temporare.
Durată: aproximativ 10 secunde.
"""

from __future__ import annotations

import random
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import httpx  # noqa: E402

from sds.broker import Broker  # noqa: E402
from sds.consumer import process_one  # noqa: E402
from sds.logs import StructuredLogger  # noqa: E402
from sds.order_api import create_order_app  # noqa: E402
from sds.order_service import OrderRepository, message_id_for, payment_key_for  # noqa: E402
from sds.payment_client import PaymentClient, RetryPolicy  # noqa: E402
from sds.payment_service import FaultInjector, PaymentStore, create_payment_app  # noqa: E402
from sds.payment_worker import PaymentEffect  # noqa: E402
from sds.testing import FakeClock, ServerThread  # noqa: E402

POLICY = RetryPolicy(max_attempts=3, attempt_timeout_s=0.5, base_backoff_s=0.1, max_backoff_s=0.2)
RPC_DEADLINE_S = 4.0


def heading(text: str) -> None:
    print(f"\n## {text}\n", flush=True)


def say(text: str) -> None:
    print(text, flush=True)


class Env:
    """Un sistem complet: Order API + Payment Service pe HTTP real, broker și worker în acest proces."""

    def __init__(self, workdir: Path, name: str) -> None:
        self.clock = FakeClock()
        self.faults = FaultInjector()
        self.payments = PaymentStore(str(workdir / f"payments-{name}.db"))
        self.repo = OrderRepository(str(workdir / f"orders-{name}.db"))
        self.broker = Broker(str(workdir / f"broker-{name}.db"), visibility_timeout_s=10, max_attempts=5,
                             base_backoff_s=1, max_backoff_s=8, now=self.clock, rng=random.Random(7))
        self._pay_server = ServerThread(create_payment_app(self.payments, faults=self.faults))
        self._api_server = ServerThread(create_order_app(self.repo, self.broker))

    def __enter__(self) -> "Env":
        self._pay_server.__enter__()
        self._api_server.__enter__()
        self.api = httpx.Client(base_url=self._api_server.base_url, trust_env=False)
        self.client_events: list[str] = []

        def tee(line: str) -> None:
            print(line, flush=True)
            self.client_events.append(line)

        client = PaymentClient.for_url(self._pay_server.base_url, policy=POLICY, rng=random.Random(7),
                                       logger=StructuredLogger("payment-client", sink=tee))
        self.effect = PaymentEffect(self.repo, client, deadline_s=RPC_DEADLINE_S)
        self.worker_log = StructuredLogger("payment-worker")
        return self

    def __exit__(self, *exc) -> None:
        self.api.close()
        self._api_server.__exit__(*exc)
        self._pay_server.__exit__(*exc)
        self.broker.close()

    @property
    def payment_url(self) -> str:
        return self._pay_server.base_url

    def create_order(self, key: str, cid: str, amount: int = 1250) -> str:
        r = self.api.post("/v1/orders", json={"amountCents": amount},
                          headers={"Idempotency-Key": key, "X-Correlation-ID": cid})
        say(f"POST /v1/orders -> {r.status_code}, orderId={r.json()['orderId']}")
        return r.json()["orderId"]

    def work(self) -> str:
        outcome = process_one(self.broker, self.effect, self.worker_log)
        return outcome.value if outcome else "nimic de procesat"

    def state(self, label: str, order_id: str) -> None:
        view = self.api.get(f"/v1/orders/{order_id}").json()
        msg = self.broker.status_of(message_id_for(order_id))
        say(f"- {label}: comanda={view['status']}, mesaj={msg['status']} (attempts={msg['attempts']}, "
            f"last_error={msg['last_error']}), plăți_efectuate={self.payments.count_completed(order_id)}")


def scenario_a(workdir: Path) -> None:
    heading("Scenariul A — răspunsul plății se pierde după commit (cheie de idempotență stabilă)")
    with Env(workdir, "a") as env:
        order_id = env.create_order("client-A", "corr-A")
        env.state("Stare inițială", order_id)
        env.faults.response_delay_s, env.faults.response_delay_count = 2.0, 1
        say("Acțiune: Payment Service face commit, apoi întârzie răspunsul 2,0 s; timeout-ul încercării este 0,5 s.")
        started = time.monotonic()
        result = env.work()
        say(f"Rezultat worker: {result} în {time.monotonic() - started:.2f} s")
        env.state("Stare finală", order_id)


def scenario_b(workdir: Path) -> None:
    heading("Scenariul B — același eșec, client fără cheie stabilă (comparație)")
    with Env(workdir, "b") as env:
        env.faults.response_delay_s, env.faults.response_delay_count = 2.0, 1
        http = httpx.Client(base_url=env.payment_url, trust_env=False)
        say("Acțiune: clientul naiv generează o cheie nouă la fiecare încercare.")
        for attempt in (1, 2):
            try:
                r = http.post("/v1/payments", json={"orderId": "ORD-naive", "amountCents": 1250},
                              headers={"Idempotency-Key": str(uuid.uuid4()), "X-Correlation-ID": "corr-B"}, timeout=0.5)
                say(f"Încercarea {attempt}: {r.status_code}")
                break
            except httpx.TimeoutException:
                say(f"Încercarea {attempt}: timeout (răspuns pierdut)")
        time.sleep(2.1)
        say(f"- Stare finală: plăți_efectuate_pentru_ORD-naive={env.payments.count_completed('ORD-naive')}")


def scenario_c(workdir: Path) -> None:
    heading("Scenariul C — dependență lentă: deadline-ul expiră înainte de commit")
    with Env(workdir, "c") as env:
        env.effect._deadline_s = 0.6  # buget mic pentru această demonstrație
        order_id = env.create_order("client-C", "corr-C")
        env.faults.latency_s, env.faults.latency_count = 1.5, 1
        say("Acțiune: Payment Service procesează 1,5 s înainte de commit; bugetul worker-ului este 0,6 s.")
        say(f"Rezultat worker: {env.work()}")
        time.sleep(1.2)  # cererea abandonată își termină procesarea pe server
        env.state("După prima livrare", order_id)
        env.effect._deadline_s = RPC_DEADLINE_S
        env.clock.advance(10)
        say("Recuperare: broker-ul redă mesajul după backoff; serviciul răspunde normal.")
        say(f"Rezultat worker: {env.work()}")
        env.state("Stare finală", order_id)


def scenario_d(workdir: Path) -> None:
    heading("Scenariul D — serviciul de plăți indisponibil (503) pe toată durata primei livrări")
    with Env(workdir, "d") as env:
        order_id = env.create_order("client-D", "corr-D")
        env.faults.unavailable_count = 4
        say("Acțiune: următoarele 4 cereri primesc 503 SERVICE_UNAVAILABLE.")
        say(f"Rezultat worker (livrarea 1): {env.work()}")
        env.state("După livrarea 1", order_id)
        env.clock.advance(10)
        say(f"Rezultat worker (livrarea 2): {env.work()}")
        env.state("Stare finală", order_id)


def scenario_e(workdir: Path) -> None:
    heading("Scenariul E — toate răspunsurile POST pierdute: fallback prin reconciliere (GET)")
    with Env(workdir, "e") as env:
        order_id = env.create_order("client-E", "corr-E")
        env.faults.response_delay_s, env.faults.response_delay_count = 1.0, 3
        say("Acțiune: primele 3 răspunsuri POST sunt întârziate 1,0 s (> timeout 0,5 s).")
        say(f"Rezultat worker: {env.work()}")
        attempts = sum('"event": "rpc_attempt"' in e for e in env.client_events)
        reconciled = [e for e in env.client_events if '"event": "rpc_reconciliation"' in e]
        say(f"Încercări POST: {attempts}; reconciliere prin GET: {'da' if reconciled else 'nu'}"
            f"{' -> captured' if reconciled and 'captured' in reconciled[0] else ''}")
        env.state("Stare finală", order_id)
        time.sleep(1.1)


def scenario_f(workdir: Path) -> None:
    heading("Scenariul F — clientul extern pierde răspunsul la POST /v1/orders și repetă cererea")
    with Env(workdir, "f") as env:
        first = env.create_order("client-F", "corr-F")
        say("Acțiune: clientul nu a primit răspunsul și retrimite cu același Idempotency-Key.")
        r = env.api.post("/v1/orders", json={"amountCents": 1250},
                         headers={"Idempotency-Key": "client-F", "X-Correlation-ID": "corr-F-retry"})
        say(f"POST repetat -> {r.status_code}, orderId={r.json()['orderId']}, "
            f"Idempotent-Replayed={r.headers.get('Idempotent-Replayed')}, correlationId={r.json()['correlationId']}")
        events = 0
        while env.broker.lease() is not None:
            events += 1
        say(f"- Stare finală: aceeași comandă={r.json()['orderId'] == first}, evenimente_în_broker={events}")


def main() -> None:
    say("# Dovezi increment 2 — RPC, contracte și integrare")
    say(f"Politica RPC: {POLICY}, deadline worker={RPC_DEADLINE_S} s")
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        for scenario in (scenario_a, scenario_b, scenario_c, scenario_d, scenario_e, scenario_f):
            scenario(workdir)
    say("\nGata.")


if __name__ == "__main__":
    main()
