"""Măsurători sub încărcare pentru increment 3: p50 / p95 / p99 în condiții normale și degradate.

Pornește procese reale: Redis (dacă este cerut și instalat), două instanțe Order API și gateway-ul. Fiecare
experiment repornește procesele (stare curată: circuite închise, cache gol). Generatorul de încărcare
rulează în acest proces: `--concurrency` utilizatori virtuali trimit cereri una după alta, timp de `--duration`
secunde (95% GET pe comenzi existente, 80% dintre ele pe 20 de comenzi „fierbinți”; 5% POST cu chei noi).

    python scripts/run_load_scenarios.py                       # toate experimentele, ~2 minute
    python scripts/run_load_scenarios.py --only slow-protected --duration 5
    python scripts/run_load_scenarios.py --cache memory        # fără Redis (de ex. pe Windows)

Rezultate: tabel pe ecran și `docs/evidence/lab3-load-results.json` (cu --output).
Serviciile rulează cu SDS_LOG_LEVEL=WARNING: se măsoară sistemul, nu scrierea log-urilor.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import httpx  # noqa: E402

from sds.order_service import OrderRepository, message_id_for  # noqa: E402
from sds.stats import latency_summary  # noqa: E402

SLOW_MS = 800       # latența instanței „lente”
# Suprasarcină: ambele instanțe răspund în 300 ms (o bază de date lentă). Fiecare are 40 de fire de execuție,
# deci capacitatea totală este ~2 × 40 / 0,3 s ≈ 266 cereri/s. 300 de utilizatori cer mai mult decât atât.
# Latența este aleasă astfel încât limita să fie capacitatea instanțelor, nu procesorul mașinii de test.
OVERLOAD_MS = 300


@dataclass
class Experiment:
    name: str
    title: str
    protections: bool
    cache: bool
    b1_latency_ms: int = 0
    b2_latency_ms: int = 0
    kill_b1_at_s: Optional[float] = None
    concurrency: Optional[int] = None
    gateway_env: dict = field(default_factory=dict)


EXPERIMENTS = [
    Experiment("baseline", "Referință: 2 instanțe sănătoase, fără cache", True, False),
    Experiment("cache", "2 instanțe sănătoase, cu cache Redis", True, True),
    Experiment("slow-unprotected", f"Instanța b1 lentă ({SLOW_MS} ms), FĂRĂ protecții", False, False, b1_latency_ms=SLOW_MS),
    Experiment("slow-protected", f"Instanța b1 lentă ({SLOW_MS} ms), cu protecții", True, False, b1_latency_ms=SLOW_MS),
    Experiment("slow-protected-cache", f"Instanța b1 lentă ({SLOW_MS} ms), cu protecții și cache", True, True,
               b1_latency_ms=SLOW_MS),
    Experiment("crash-unprotected", "Instanța b1 oprită în timpul testului, FĂRĂ protecții", False, False, kill_b1_at_s=3),
    Experiment("crash-protected", "Instanța b1 oprită în timpul testului, cu protecții", True, False, kill_b1_at_s=3),
    Experiment("overload-unprotected", f"Suprasarcină: 300 utilizatori, instanțe de {OVERLOAD_MS} ms, FĂRĂ protecții",
               False, False, b1_latency_ms=OVERLOAD_MS, b2_latency_ms=OVERLOAD_MS, concurrency=300),
    # Limitele sunt puțin sub capacitatea instanțelor (40 de fire): la egalitate, răspunsurile de la limită
    # depășesc timeout-ul, iar timeout-urile deschid circuitul pe instanțe sănătoase (observat la reglare).
    Experiment("overload-protected", f"Suprasarcină: 300 utilizatori, instanțe de {OVERLOAD_MS} ms, cu limitare (60)",
               True, False, b1_latency_ms=OVERLOAD_MS, b2_latency_ms=OVERLOAD_MS, concurrency=300,
               gateway_env={"SDS_GW_MAX_INFLIGHT": "60", "SDS_GW_BACKEND_MAX_INFLIGHT": "30"}),
]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_http(url: str, timeout_s: float = 15) -> None:
    limit = time.monotonic() + timeout_s
    with httpx.Client(trust_env=False, timeout=1) as c:
        while True:
            try:
                c.get(url)
                return
            except httpx.TransportError:
                if time.monotonic() > limit:
                    raise RuntimeError(f"{url} nu răspunde")
                time.sleep(0.1)


class Stack:
    """Procesele unui experiment."""

    def __init__(self, workdir: Path, exp: Experiment, cache_url: str) -> None:
        self.workdir, self.exp, self.cache_url = workdir, exp, cache_url
        self.procs: dict[str, subprocess.Popen] = {}
        self.logs: dict[str, Path] = {}

    def _spawn(self, name: str, module: str, env: dict) -> None:
        full = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "SDS_LOG_LEVEL": "WARNING",
                "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost", **env}
        log_path = self.workdir / f"{self.exp.name}-{name}.log"
        self.logs[name] = log_path
        handle = open(log_path, "w", encoding="utf-8")
        self.procs[name] = subprocess.Popen([sys.executable, "-m", module], env=full, cwd=self.workdir,
                                            stdout=handle, stderr=subprocess.STDOUT)

    def __enter__(self) -> "Stack":
        common = {"SDS_ORDERS_DB": str(self.workdir / "orders.db"), "SDS_BROKER_DB": str(self.workdir / "broker.db")}
        self.ports = {"b1": free_port(), "b2": free_port(), "gw": free_port()}
        for b, latency in (("b1", self.exp.b1_latency_ms), ("b2", self.exp.b2_latency_ms)):
            self._spawn(b, "sds.order_api", {**common, "SDS_ORDER_API_PORT": str(self.ports[b]),
                                              "SDS_FAULT_LATENCY_MS": str(latency)})
        gw_env = {
            "SDS_GW_PORT": str(self.ports["gw"]),
            "SDS_GW_BACKENDS": f"http://127.0.0.1:{self.ports['b1']},http://127.0.0.1:{self.ports['b2']}",
            "SDS_GW_PROTECTIONS": "on" if self.exp.protections else "off",
            "SDS_CACHE_URL": self.cache_url if self.exp.cache else "",
            **self.exp.gateway_env,
        }
        self._spawn("gw", "sds.gateway", gw_env)
        for name in ("b1", "b2", "gw"):
            wait_http(f"http://127.0.0.1:{self.ports[name]}/v1/orders/warmup")
        return self

    def kill(self, name: str) -> None:
        self.procs[name].kill()

    def __exit__(self, *exc) -> None:
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


async def generate_load(base_url: str, duration_s: float, concurrency: int, order_ids: list[str],
                        seed: int, on_tick=None) -> list[tuple]:
    """Fiecare utilizator virtual trimite cereri una după alta. La orice 503 cu Retry-After așteaptă (cel mult 1 s),
    cum cere RFC 9110; un client care ignoră Retry-After transformă o respingere într-o avalanșă de cereri."""
    hot = order_ids[:20]
    results: list[tuple] = []  # (t_rel_s, latency_ms, status, cache)
    # Fiecare utilizator are clientul și conexiunea lui: un singur AsyncClient partajat de sute de conexiuni
    # devine el însuși gâtul de sticlă (verificat: latența văzută de client era de 4 ori cea a gateway-ului).
    loop = asyncio.get_running_loop()
    start = loop.time()
    stop = start + duration_s

    async def user(uid: int) -> None:
        async with httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=15,
                                     limits=httpx.Limits(max_connections=1)) as client:
            await _user_loop(uid, client)

    async def _user_loop(uid: int, client: httpx.AsyncClient) -> None:
        rng = random.Random(seed * 1000 + uid)
        n = 0
        while loop.time() < stop:
            n += 1
            if rng.random() < 0.05:
                request = client.post("/v1/orders", json={"amountCents": rng.randint(1, 5000)},
                                      headers={"Idempotency-Key": f"load-{seed}-{uid}-{n}"})
            else:
                oid = rng.choice(hot) if rng.random() < 0.8 else rng.choice(order_ids)
                request = client.get(f"/v1/orders/{oid}")
            t_rel = loop.time() - start
            t0 = time.perf_counter()
            retry_after = 0.0
            try:
                resp = await request
                status, cache = resp.status_code, resp.headers.get("x-cache", "-")
                if status == 503:
                    retry_after = min(float(resp.headers.get("retry-after", "0") or 0), 1.0)
            except httpx.TimeoutException:
                status, cache = "timeout", "-"
            except httpx.TransportError:
                status, cache = "conn_error", "-"
            results.append((t_rel, (time.perf_counter() - t0) * 1000, status, cache))
            if retry_after:
                await asyncio.sleep(retry_after)

    ticker = None
    if on_tick is not None:
        async def tick() -> None:
            while loop.time() < stop:
                await asyncio.sleep(0.05)
                on_tick(loop.time() - start)
        ticker = asyncio.create_task(tick())
    await asyncio.gather(*(user(i) for i in range(concurrency)))
    if ticker:
        await ticker
    return results


def summarize(exp: Experiment, results: list[tuple], duration_s: float, status: dict) -> dict:
    ok = [r for r in results if isinstance(r[2], int) and r[2] < 500]
    errors = Counter(str(r[2]) for r in results if not (isinstance(r[2], int) and r[2] < 500))
    caches = Counter(r[3] for r in ok)
    timeline = {}
    for t, _lat, st, _c in results:
        sec = int(t)
        bucket = timeline.setdefault(sec, {"ok": 0, "err": 0})
        bucket["ok" if isinstance(st, int) and st < 500 else "err"] += 1
    gets = sum(caches.values()) or 1
    return {
        "experiment": exp.name, "title": exp.title, "protections": exp.protections, "cache": exp.cache,
        "requests": len(results), "throughputRps": round(len(results) / duration_s, 1),
        "successRate": round(len(ok) / len(results) * 100, 2) if results else None,
        "errors": dict(errors),
        "latencyAllMs": latency_summary(r[1] for r in results),
        "latencySuccessMs": latency_summary(r[1] for r in ok),
        "cacheHitRatio": round((caches.get("HIT", 0) + caches.get("COALESCED", 0)) / gets * 100, 1) if exp.cache else None,
        "timeline": timeline,
        "gateway": status,
    }


def seed_orders(workdir: Path, count: int = 200) -> list[str]:
    repo = OrderRepository(str(workdir / "orders.db"))
    ids = []
    for i in range(count):
        record, _ = repo.create_or_get(f"seed-{i}", f"h{i}", 1000 + i, "MDL", f"corr-seed-{i}")
        if i % 2 == 0:
            repo.record_payment(record.order_id, message_id_for(record.order_id),
                                {"paymentId": f"pay-seed-{i}", "status": "captured"}, False)
        ids.append(record.order_id)
    return ids


def start_redis(workdir: Path) -> tuple[Optional[subprocess.Popen], str]:
    binary = shutil.which("redis-server")
    if binary is None:
        return None, ""
    port = free_port()
    proc = subprocess.Popen([binary, "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=workdir)
    limit = time.monotonic() + 5
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return proc, f"redis://127.0.0.1:{port}/0"
        except OSError:
            if time.monotonic() > limit:
                proc.kill()
                return None, ""
            time.sleep(0.05)


def print_table(rows: list[dict]) -> None:
    print("\n| Experiment | Cereri | RPS | Succes | p50 ms | p95 ms | p99 ms | max ms | p99 succese ms | Cache hit | Erori |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        lat, ok = r["latencyAllMs"], r["latencySuccessMs"]
        hit = f"{r['cacheHitRatio']}%" if r["cacheHitRatio"] is not None else "—"
        errors = ", ".join(f"{k}: {v}" for k, v in sorted(r["errors"].items())) or "—"
        print(f"| {r['experiment']} | {r['requests']} | {r['throughputRps']} | {r['successRate']}% | {lat['p50']} | "
              f"{lat['p95']} | {lat['p99']} | {lat['max']} | {ok['p99']} | {hit} | {errors} |")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=8.0)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--cache", choices=("auto", "redis", "memory"), default="auto")
    parser.add_argument("--only", action="append")
    parser.add_argument("--output")
    args = parser.parse_args()

    experiments = [e for e in EXPERIMENTS if not args.only or e.name in args.only]
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        order_ids = seed_orders(workdir)
        redis_proc, cache_url = (None, "")
        if args.cache in ("auto", "redis"):
            redis_proc, cache_url = start_redis(workdir)
            if args.cache == "redis" and not cache_url:
                print("redis-server nu este disponibil; folosiți --cache memory")
                return 1
        cache_url = cache_url or "memory"
        print(f"# Măsurători increment 3 — {platform.system()} {platform.machine()}, Python "
              f"{platform.python_version()}, {os.cpu_count()} CPU, cache={cache_url.split(':')[0]}, "
              f"durata={args.duration}s/experiment")
        try:
            for i, exp in enumerate(experiments):
                concurrency = exp.concurrency or args.concurrency
                print(f"\n## {exp.name}: {exp.title} (concurență {concurrency})", flush=True)
                with Stack(workdir, exp, cache_url) as stack:
                    killed = {"done": False}

                    def on_tick(t: float) -> None:
                        if exp.kill_b1_at_s is not None and not killed["done"] and t >= exp.kill_b1_at_s:
                            stack.kill("b1")
                            killed["done"] = True
                            print(f"   t={t:.1f}s: instanța b1 a fost oprită (kill)", flush=True)

                    results = asyncio.run(generate_load(f"http://127.0.0.1:{stack.ports['gw']}", args.duration,
                                                        concurrency, order_ids, seed=i + 1, on_tick=on_tick))
                    status = httpx.get(f"http://127.0.0.1:{stack.ports['gw']}/gateway/status", trust_env=False).json()
                    gw_log = stack.logs["gw"].read_text(encoding="utf-8", errors="replace")
                    transitions = [json.loads(line)["result"] + f" ({json.loads(line).get('backend')})"
                                   for line in gw_log.splitlines()
                                   if line.startswith("{") and '"circuit_state_changed"' in line]
                row = summarize(exp, results, args.duration, status)
                row["concurrency"] = concurrency
                row["breakerTransitions"] = transitions
                rows.append(row)
                lat = row["latencyAllMs"]
                print(f"   cereri={row['requests']} rps={row['throughputRps']} succes={row['successRate']}% "
                      f"p50={lat['p50']} p95={lat['p95']} p99={lat['p99']} max={lat['max']} ms erori={row['errors']}")
                if row["cacheHitRatio"] is not None:
                    print(f"   cache hit={row['cacheHitRatio']}%  {status['cache']}")
                print("   instanțe: " + ", ".join(
                    f"{b['name']}: {b['requests']} cereri, {b['failures']} eșecuri, circuit="
                    f"{b['breaker']['state'] if b['breaker'] else 'dezactivat'}" for b in status["backends"]))
                if status["limiter"]["rejected"]:
                    print(f"   respinse de limitare (503 OVERLOADED): {status['limiter']['rejected']}")
                if transitions:
                    print(f"   tranziții circuit: {', '.join(transitions)}")
                if exp.kill_b1_at_s is not None:
                    print("   pe secunde (ok/erori): " + "  ".join(
                        f"{s}s:{v['ok']}/{v['err']}" for s, v in sorted(row["timeline"].items())))
        finally:
            if redis_proc is not None:
                redis_proc.terminate()
                redis_proc.wait(timeout=5)
    print_table(rows)
    if args.output:
        Path(args.output).write_text(json.dumps({"generatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                                 "durationS": args.duration, "results": rows},
                                                indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"\nRezultate salvate în {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
