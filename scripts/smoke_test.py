"""Verificare cap la cap a unui sistem pornit (increment 4): Docker Compose, run_local_stack sau CI.

    python scripts/smoke_test.py                                  # gateway pe http://127.0.0.1:8000
    python scripts/smoke_test.py --base-url http://host:8000 --timeout 60

Verifică, prin gateway: readiness, starea instanțelor, crearea unei comenzi, idempotența POST, propagarea
correlationId și ajungerea comenzii în starea `paid` (adică worker-ul și Payment Service funcționează).
Cod de ieșire 0 dacă toate verificările trec, 1 altfel.
"""

from __future__ import annotations

import argparse
import sys
import time
import uuid

import httpx


class Checks:
    def __init__(self) -> None:
        self.failed = 0

    def check(self, ok: bool, label: str, detail: str = "") -> bool:
        print(f"  [{'OK' if ok else 'EȘEC'}] {label}" + (f" — {detail}" if detail else ""), flush=True)
        if not ok:
            self.failed += 1
        return ok


def wait_ready(client: httpx.Client, timeout_s: float) -> httpx.Response | None:
    limit = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < limit:
        try:
            last = client.get("/health/ready")
            if last.status_code == 200:
                return last
        except httpx.TransportError:
            pass
        time.sleep(1)
    return last


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args(argv)
    c = Checks()
    cid = f"corr-smoke-{uuid.uuid4().hex[:8]}"
    key = f"smoke-{uuid.uuid4()}"
    print(f"Smoke test pe {args.base_url} (correlationId={cid})")
    with httpx.Client(base_url=args.base_url, trust_env=False, timeout=10) as client:
        ready = wait_ready(client, args.timeout)
        if not c.check(ready is not None and ready.status_code == 200, "gateway /health/ready",
                       ready.json().get("status") if ready is not None else "nu răspunde"):
            return 1
        status = client.get("/gateway/status").json()
        circuits = {b["name"]: (b["breaker"] or {}).get("state", "disabled") for b in status["backends"]}
        c.check(all(s != "open" for s in circuits.values()), "nicio instanță cu circuitul deschis", str(circuits))

        body = {"amountCents": 4242}
        headers = {"Idempotency-Key": key, "X-Correlation-ID": cid}
        created = client.post("/v1/orders", json=body, headers=headers)
        if not c.check(created.status_code == 202, "POST /v1/orders -> 202", f"{created.status_code}"):
            return 1
        order_id = created.json()["orderId"]
        c.check(created.headers.get("X-Correlation-ID") == cid, "correlationId întors de gateway")
        replay = client.post("/v1/orders", json=body, headers=headers)
        c.check(replay.status_code == 202 and replay.json()["orderId"] == order_id
                and replay.headers.get("Idempotent-Replayed") == "true", "POST repetat -> aceeași comandă (idempotent)")

        limit = time.monotonic() + args.timeout
        view = {}
        while time.monotonic() < limit:
            view = client.get(f"/v1/orders/{order_id}", headers={"X-Correlation-ID": cid}).json()
            if view.get("status") in ("paid", "declined", "payment_failed", "needs_reconciliation"):
                break
            time.sleep(0.5)
        c.check(view.get("status") == "paid", "comanda ajunge în starea paid", f"status={view.get('status')}")
        missing = client.get("/v1/orders/ORD-does-not-exist")
        c.check(missing.status_code == 404 and missing.json()["error"]["code"] == "ORDER_NOT_FOUND",
                "eroare de contract pentru comandă inexistentă")
    print(f"\n{'Toate verificările au trecut' if not c.failed else f'{c.failed} verificări au eșuat'}. "
          f"Pentru diagnostic: python scripts/trace.py {cid} <log-uri>")
    return 1 if c.failed else 0


if __name__ == "__main__":
    sys.exit(main())
