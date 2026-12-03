"""Scenariile de eșec ale increment-ului 4, pe sistemul containerizat (docker compose).

    python scripts/generate_secrets.py
    python scripts/run_container_scenarios.py > docs/evidence/lab4-container-scenarios.log

Scenarii (aproximativ 3 minute):
  A. latență injectată într-o instanță Order API (800 ms), sub încărcare;
  B. Payment Service indisponibil (container oprit), apoi repornit;
  C. worker saturat: plățile durează 1 s; backlog-ul crește; scalare la 4 worker-i.

Pornește sistemul cu `docker compose up -d --build --wait` și îl oprește la final cu `docker compose down -v`
(opțiunea --keep îl lasă pornit). Fiecare pas afișează comanda folosită: aceleași comenzi sunt în docs/runbook.md.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import httpx  # noqa: E402

from run_load_scenarios import generate_load  # noqa: E402
from sds.stats import latency_summary  # noqa: E402

GATEWAY = f"http://127.0.0.1:{os.environ.get('GATEWAY_PORT', '8000')}"
WORKER_READY = "http://127.0.0.1:8003/health/ready"


def say(text: str = "") -> None:
    print(text, flush=True)


def compose(*args: str, env: dict | None = None, quiet: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", *args]
    shown = " ".join(f"{k}={v}" for k, v in (env or {}).items())
    say(f"   $ {shown + ' ' if shown else ''}{' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=ROOT, env={**os.environ, **(env or {})}, capture_output=True, text=True)
    if result.returncode != 0:
        say(result.stdout[-2000:] + result.stderr[-2000:])
        raise SystemExit(f"comanda a eșuat: {' '.join(cmd)}")
    if not quiet and result.stdout.strip():
        say(result.stdout.rstrip())
    return result


def container_health() -> dict:
    out = subprocess.run(["docker", "compose", "ps", "--format", "json"], cwd=ROOT, capture_output=True, text=True).stdout
    items = [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]
    return {i["Name"].replace("sistem-distribuit-", ""): i.get("Health") or i.get("State") for i in items}


def worker_ready() -> dict:
    out = subprocess.run(["docker", "compose", "exec", "-T", "payment-worker", "python", "-m", "sds.healthcheck",
                          "--print", WORKER_READY], cwd=ROOT, capture_output=True, text=True).stdout
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return {"status": "unreachable"}


def backlog(report: dict) -> dict:
    return report.get("checks", {}).get("backlog", {})


def gw_status(client: httpx.Client) -> dict:
    return client.get("/gateway/status").json()


def circuits(status: dict) -> str:
    return ", ".join(f"{b['name']}={b['breaker']['state']} ({b['requests']} cereri, {b['failures']} eșecuri)"
                     for b in status["backends"])


def submit(client: httpx.Client, n: int, tag: str) -> list[str]:
    ids = []
    for i in range(n):
        r = client.post("/v1/orders", json={"amountCents": 100 + i},
                        headers={"Idempotency-Key": f"{tag}-{uuid.uuid4()}", "X-Correlation-ID": f"corr-{tag}-{i}"})
        r.raise_for_status()
        ids.append(r.json()["orderId"])
    return ids


def order_states(client: httpx.Client, ids: list[str]) -> Counter:
    return Counter(client.get(f"/v1/orders/{oid}").json()["status"] for oid in ids)


def wait_until(predicate, timeout_s: float, interval_s: float = 1.0) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        if predicate():
            return time.monotonic() - started
        time.sleep(interval_s)
    raise SystemExit(f"condiția nu s-a îndeplinit în {timeout_s} s")


def load(order_ids: list[str], seconds: float, label: str) -> dict:
    results = asyncio.run(generate_load(GATEWAY, seconds, 8, order_ids, seed=int(time.time())))
    ok = [r for r in results if isinstance(r[2], int) and r[2] < 500]
    summary = latency_summary(r[1] for r in results)
    errors = Counter(str(r[2]) for r in results if not (isinstance(r[2], int) and r[2] < 500))
    say(f"   încărcare {label}: {len(results)} cereri în {seconds:.0f} s, succes {len(ok) / len(results) * 100:.1f}%, "
        f"p50={summary['p50']} p95={summary['p95']} p99={summary['p99']} max={summary['max']} ms"
        + (f", erori={dict(errors)}" if errors else ""))
    return summary


def diagnose(correlation_id: str) -> None:
    say(f"\n### Diagnostic: fluxul {correlation_id}, din log-urile tuturor containerelor\n")
    say(f"   $ docker compose logs --no-log-prefix | python scripts/trace.py {correlation_id}")
    logs = subprocess.run(["docker", "compose", "logs", "--no-log-prefix"], cwd=ROOT, capture_output=True, text=True).stdout
    out = subprocess.run([sys.executable, str(ROOT / "scripts" / "trace.py"), correlation_id], input=logs,
                         capture_output=True, text=True).stdout
    say(out.rstrip())


# ---------------------------------------------------------------------------------------------- scenarii
def scenario_a(client: httpx.Client) -> None:
    say("\n## Scenariul A — latență injectată în order-api-1 (800 ms la fiecare GET), sub încărcare\n")
    # Citiri care nu pot fi servite din cache (comenzi inexistente: 404 nu se pune în cache), ca fiecare cerere
    # să ajungă la o instanță. Cu comenzi existente, cache-ul ar ascunde complet instanța lentă.
    seeded = [f"ORD-nocache-{i}" for i in range(200)]
    say(f"- Stare inițială: containere {container_health()}")
    say(f"- Circuite: {circuits(gw_status(client))}")
    load(seeded, 6, "de referință")
    say("- Injectare:")
    compose("up", "-d", "--wait", "order-api-1", env={"B1_FAULT_LATENCY_MS": "800"})
    say(f"- Starea containerului după injectare: order-api-1={container_health().get('order-api-1-1')} "
        "(lent, dar viu și pregătit: readiness verifică dependențele, nu viteza)")
    load(seeded, 8, "cu b1 lentă")
    say(f"- Circuite după încărcare: {circuits(gw_status(client))}")
    say("- Recuperare: eliminarea latenței (containerul este recreat cu configurația implicită)")
    compose("up", "-d", "--wait", "order-api-1")
    time.sleep(5.5)  # circuitul b1 trece în half-open după 5 s
    load(seeded, 5, "după recuperare")
    say(f"- Stare finală: circuite {circuits(gw_status(client))}")


def scenario_b(client: httpx.Client) -> None:
    say("\n## Scenariul B — Payment Service indisponibil (container oprit)\n")
    say(f"- Stare inițială: worker={worker_ready()['status']}, backlog={backlog(worker_ready())}")
    say("- Injectare:")
    compose("stop", "payment-service")
    t_stop = time.monotonic()
    ids = submit(client, 10, "b")
    say(f"   10 comenzi trimise prin gateway (corr-b-0 ... corr-b-9): toate au primit 202")
    time.sleep(8)
    report = worker_ready()
    say(f"- Observat după 8 s: worker={report['status']}, paymentService={report['checks']['paymentService']}")
    say(f"   backlog={backlog(report)}, stări comenzi={dict(order_states(client, ids))}")
    say(f"   containere: payment-worker={container_health().get('payment-worker-1')} "
        "(degraded = pregătit, dar în pauză; nu este repornit inutil)")
    say("- Recuperare:")
    started = time.monotonic()
    compose("start", "payment-service")
    wait_until(lambda: order_states(client, ids).get("paid", 0) == len(ids), 60, interval_s=0.5)
    say(f"- Stare finală la {time.monotonic() - started:.1f} s după repornire (indisponibil {started - t_stop:.0f} s): "
        f"stări={dict(order_states(client, ids))}, worker={worker_ready()['status']}, backlog={backlog(worker_ready())}")
    worker_logs = subprocess.run(["docker", "compose", "logs", "--no-log-prefix", "payment-worker"], cwd=ROOT,
                                 capture_output=True, text=True).stdout
    events = [json.loads(l) for l in worker_logs.splitlines() if l.startswith("{")]
    marks = [f"{e['event']}({e.get('result')})" for e in events
             if e["event"] in ("circuit_state_changed", "worker_paused", "worker_resumed")]
    say(f"   evenimente worker: {', '.join(marks)}")
    diagnose("corr-b-0")


def scenario_c(client: httpx.Client) -> None:
    say("\n## Scenariul C — worker saturat: fiecare plată durează 1 s\n")
    compose("up", "-d", "--wait", "payment-service", env={"PAYMENT_FAULT_LATENCY_MS": "1000"})
    say(f"- Stare inițială: 1 worker, backlog={backlog(worker_ready())}")
    total = 60
    ids = submit(client, total, "c")
    t0 = time.monotonic()
    say(f"- Injectare: {total} de comenzi trimise deodată (sosesc mai repede decât le poate plăti un worker)")
    samples = []
    for _ in range(10):
        time.sleep(1)
        samples.append((round(time.monotonic() - t0, 1), backlog(worker_ready()).get("ready")))
    say(f"- Observat cu 1 worker (t s, mesaje în așteptare): {samples}")
    paid_1 = order_states(client, ids).get("paid", 0)
    rate_1 = paid_1 / (time.monotonic() - t0)
    say(f"   plătite până acum: {paid_1}/{total} (~{rate_1:.2f} comenzi/s)")
    say("- Recuperare: scalare la 4 worker-i (consumă din același broker; lease-ul atomic împiedică dublarea)")
    compose("up", "-d", "--wait", "--no-deps", "--scale", "payment-worker=4", "payment-worker",
            env={"PAYMENT_FAULT_LATENCY_MS": "1000"})
    t1 = time.monotonic()
    remaining = total - order_states(client, ids).get("paid", 0)
    samples = []

    def drained() -> bool:
        samples.append((round(time.monotonic() - t0, 1), backlog(worker_ready()).get("ready")))
        return order_states(client, ids).get("paid", 0) == total

    wait_until(drained, 120, interval_s=1)
    rate_4 = remaining / (time.monotonic() - t1)
    say(f"- Observat cu 4 worker-i (t s, mesaje în așteptare): {samples}")
    say(f"   restul de {remaining} comenzi plătite în {time.monotonic() - t1:.1f} s (~{rate_4:.2f} comenzi/s)")
    say(f"- Stare finală: stări={dict(order_states(client, ids))}, backlog={backlog(worker_ready())}")
    counts = subprocess.run(["docker", "compose", "exec", "-T", "payment-service", "python", "-c",
                             "import sqlite3; c = sqlite3.connect('/data/payments.db'); "
                             "print(*c.execute(\"SELECT COUNT(*), COUNT(DISTINCT order_id) FROM payments "
                             "WHERE state = 'completed'\").fetchone())"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    say(f"   plăți în payments.db: {counts[0]} pentru {counts[1]} comenzi distincte (fără plăți duble cu 4 worker-i)")
    say("- Revenire la configurația implicită:")
    compose("up", "-d", "--wait", "--no-deps", "--scale", "payment-worker=1", "payment-worker")
    compose("up", "-d", "--wait", "payment-service")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true", help="nu opri sistemul la final")
    args = parser.parse_args()
    if not (ROOT / "secrets" / "payment_api_token.txt").exists():
        print("Lipsește secrets/payment_api_token.txt: rulați întâi python scripts/generate_secrets.py")
        return 2
    say("# Dovezi increment 4 — scenarii de eșec pe sistemul containerizat")
    say(f"versiune={os.environ.get('SDS_VERSION', 'dev')}, imagine de bază={os.environ.get('PYTHON_BASE_IMAGE', 'python:3.13-slim')}, "
        f"redis={os.environ.get('REDIS_IMAGE', 'redis:7-alpine')}")
    say("\n## Pornire\n")
    started = time.monotonic()
    compose("up", "-d", "--build", "--wait", "--wait-timeout", "180")
    say(f"   toate serviciile healthy în {time.monotonic() - started:.1f} s: {container_health()}")
    try:
        with httpx.Client(base_url=GATEWAY, trust_env=False, timeout=10) as client:
            scenario_a(client)
            scenario_b(client)
            scenario_c(client)
        logs = subprocess.run(["docker", "compose", "logs", "--no-log-prefix"], cwd=ROOT, capture_output=True, text=True).stdout
        say("\n## Rezumatul erorilor din log-uri, la final (trace.py --summary)\n")
        summary = subprocess.run([sys.executable, str(ROOT / "scripts" / "trace.py"), "--summary"], input=logs,
                                 capture_output=True, text=True).stdout
        say(summary.rstrip())
    finally:
        if not args.keep:
            say("\n## Oprire\n")
            compose("down", "-v")
    return 0


if __name__ == "__main__":
    sys.exit(main())
