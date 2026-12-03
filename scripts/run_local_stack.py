"""Pornește tot sistemul local, fără Docker (increment 4), cu o singură comandă. Util pe Windows.

    python scripts/run_local_stack.py                  # pornește, așteaptă readiness, afișează starea; Ctrl+C oprește tot
    python scripts/run_local_stack.py --workers 3      # trei worker-i de plăți
    python scripts/run_local_stack.py --b1-latency-ms 800 --payment-latency-ms 500   # injectare de eșecuri

Procese: payment-service (8002), order-api b1 (8001), order-api b2 (8011), gateway (8000), worker(i) (sănătate
pe 8003, 8004, ...), plus redis-server dacă este instalat (altfel cache în memorie). Datele și log-urile JSON
sunt în --data-dir (implicit ./data): data/logs/<serviciu>.log. Tokenul dintre worker și Payment Service este
generat la pornire și transmis prin mediul proceselor; nu este scris pe disc și nu apare în log-uri.

Diagnostic: python scripts/trace.py <correlationId> data/logs/*.log
"""

from __future__ import annotations

import argparse
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


def port_free(port: int) -> bool:
    """Liber = nimeni nu acceptă conexiuni pe port. Un test cu bind() ar raporta greșit „ocupat” un port
    rămas doar în TIME_WAIT după sondele anterioare, iar pe Windows SO_REUSEADDR are altă semnificație."""
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) != 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=str(ROOT / "data"))
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--b1-latency-ms", type=int, default=0)
    parser.add_argument("--payment-latency-ms", type=int, default=0)
    parser.add_argument("--cache", choices=("auto", "redis", "memory", "off"), default="auto")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--exit-after-ready", action="store_true", help="pentru CI/teste: pornește, verifică, oprește")
    args = parser.parse_args()

    def _terminate(_signum, _frame):
        raise KeyboardInterrupt  # SIGTERM (de ex. `kill`, CI): aceeași oprire ordonată ca la Ctrl+C

    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _terminate)

    data = Path(args.data_dir)
    logs = data / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    token = secrets.token_urlsafe(32)
    worker_ports = [8003 + i for i in range(args.workers)]
    needed = [8000, 8001, 8011, 8002, *worker_ports]
    busy = [p for p in needed if not port_free(p)]
    if busy:
        print(f"Porturi ocupate: {busy}. Opriți procesele care le folosesc (sau docker compose down).")
        return 2

    procs: list[tuple[str, subprocess.Popen]] = []

    def spawn(name: str, args_: list[str], env: dict) -> None:
        full = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "SDS_BROKER_DB": str(data / "broker.db"),
                "SDS_ORDERS_DB": str(data / "orders.db"), "SDS_PAYMENT_DB": str(data / "payments.db"),
                "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost", **env}
        handle = open(logs / f"{name}.log", "a", encoding="utf-8")
        kwargs = {}
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP  # permite CTRL_BREAK la oprire
        procs.append((name, subprocess.Popen(args_, env=full, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT, **kwargs)))

    cache_url = ""
    redis_bin = shutil.which("redis-server")
    if args.cache in ("auto", "redis") and redis_bin and port_free(args.redis_port):
        spawn("redis", [redis_bin, "--port", str(args.redis_port), "--save", "", "--appendonly", "no"], {})
        cache_url = f"redis://127.0.0.1:{args.redis_port}/0"
    elif args.cache == "redis":
        print("redis-server nu este disponibil (sau portul e ocupat). Folosiți --cache memory.")
        return 2
    elif args.cache in ("auto", "memory"):
        cache_url = "memory"

    py = sys.executable
    common = {"SDS_CACHE_URL": cache_url}
    spawn("payment-service", [py, "-m", "sds.payment_service"],
          {**common, "SDS_PAYMENT_API_TOKEN": token, "SDS_PAYMENT_FAULT_LATENCY_MS": str(args.payment_latency_ms)})
    spawn("order-api-1", [py, "-m", "sds.order_api"],
          {**common, "SDS_ORDER_API_PORT": "8001", "SDS_FAULT_LATENCY_MS": str(args.b1_latency_ms)})
    spawn("order-api-2", [py, "-m", "sds.order_api"], {**common, "SDS_ORDER_API_PORT": "8011"})
    spawn("gateway", [py, "-m", "sds.gateway"],
          {**common, "SDS_GW_BACKENDS": "http://127.0.0.1:8001,http://127.0.0.1:8011"})
    for i, port in enumerate(worker_ports, start=1):
        spawn(f"payment-worker-{i}", [py, "-m", "sds.payment_worker"],
              {**common, "SDS_PAYMENT_API_TOKEN": token, "SDS_WORKER_HEALTH_PORT": str(port)})

    health = {"payment-service": 8002, "order-api-1": 8001, "order-api-2": 8011, "gateway": 8000,
              **{f"payment-worker-{i}": p for i, p in enumerate(worker_ports, start=1)}}
    exit_code = 0
    try:
        limit = time.monotonic() + 30
        pending = dict(health)
        with httpx.Client(trust_env=False, timeout=2) as client:
            while pending and time.monotonic() < limit:
                for name, port in list(pending.items()):
                    try:
                        if client.get(f"http://127.0.0.1:{port}/health/ready").status_code == 200:
                            pending.pop(name)
                    except httpx.TransportError:
                        pass
                for name, proc in procs:
                    if proc.poll() is not None:
                        print(f"{name} s-a oprit (cod {proc.returncode}); vezi {logs / (name + '.log')}")
                        return 1
                time.sleep(0.3)
            print("\nServiciu             Port  Readiness")
            for name, port in health.items():
                try:
                    status = client.get(f"http://127.0.0.1:{port}/health/ready").json().get("status")
                except httpx.TransportError:
                    status = "nu răspunde"
                print(f"{name:<20} {port:<5} {status}")
        print(f"\ncache: {cache_url or 'dezactivat'} | date și log-uri: {data}")
        print("Punct de intrare: http://127.0.0.1:8000  |  verificare: python scripts/smoke_test.py")
        if pending:
            print(f"Nu au devenit ready în 30 s: {sorted(pending)}")
            exit_code = 1
        if args.exit_after_ready:
            return exit_code
        print("Ctrl+C pentru oprire.")
        while all(proc.poll() is None for _, proc in procs):
            time.sleep(0.5)
        stopped = [n for n, p in procs if p.poll() is not None]
        print(f"S-a oprit neașteptat: {stopped}; opresc restul.")
        return 1
    except KeyboardInterrupt:
        print("\nOprire...")
        return exit_code
    finally:
        for _, proc in reversed(procs):  # în ordine inversă: întâi worker-ii și gateway-ul
            if proc.poll() is None:
                if os.name == "nt":
                    proc.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    proc.terminate()
        for name, proc in procs:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        print("Toate procesele au fost oprite.")


if __name__ == "__main__":
    sys.exit(main())
