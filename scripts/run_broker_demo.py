"""Demonstrația agentului de mesaje (proiectul 1 din indicațiile metodice), cu procese separate.

    python scripts/run_broker_demo.py                 # ambele părți: socket (partea 1) și gRPC (partea 2)
    python scripts/run_broker_demo.py --part socket
    python scripts/run_broker_demo.py --part grpc

Fiecare pas pornește procese reale (agent, receptori, sender) și verifică rezultatul:
  1. rutare după tip + multicast: doi receptori pe `order.created`, unul pe `invoice.issued`;
  2. unicast: un mesaj trimis doar lui receiver-a;
  3. sender XML (doar socket): același agent, alt format pe fir;
  4. mesaj invalid: refuzat cu cod de eroare, agentul merge mai departe;
  5. scenariul critic: receptorul face efectul și cade înainte de ACK; la repornire mesajul vine din nou,
     iar receptorul îl recunoaște după messageId (fără al doilea efect);
  6. persistență: agentul este oprit cu mesaje neconfirmate și repornit; mesajele nu se pierd.

Ieșirea (log-urile JSON ale tuturor proceselor) se scrie în docs/evidence/lab2-broker-demo.log.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "PYTHONUNBUFFERED": "1", "SDS_LOG_LEVEL": "INFO"}
LOG_LINES: list[str] = []


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def say(text: str) -> None:
    print(text, flush=True)
    LOG_LINES.append(f"# {text}")


class Proc:
    def __init__(self, name: str, args: list[str], log_dir: Path) -> None:
        self.name = name
        self.path = log_dir / f"{name}.log"
        self.handle = open(self.path, "w", encoding="utf-8")
        self.proc = subprocess.Popen([sys.executable, "-m", *args], cwd=ROOT, env=ENV,
                                     stdout=self.handle, stderr=subprocess.STDOUT)

    def lines(self) -> list[dict]:
        out = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        return out

    def events(self, name: str) -> list[dict]:
        return [l for l in self.lines() if l.get("event") == name]

    def wait_exit(self, timeout: float = 10) -> int:
        return self.proc.wait(timeout=timeout)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.handle.close()
        for line in self.path.read_text(encoding="utf-8").splitlines():
            LOG_LINES.append(f"[{self.name}] {line}")


def wait_for(predicate, timeout: float = 8.0, what: str = "") -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.1)
    raise AssertionError(f"nu s-a întâmplat la timp: {what}")


def wait_port(port: int, timeout: float = 8.0) -> None:
    def open_() -> bool:
        with socket.socket() as s:
            return s.connect_ex(("127.0.0.1", port)) == 0
    wait_for(open_, timeout, f"portul {port}")


def send(transport: str, port: int, *extra: str) -> subprocess.CompletedProcess:
    result = subprocess.run([sys.executable, "-m", "sds.msgbroker.sender", "--transport", transport,
                             "--port", str(port), *extra], cwd=ROOT, env=ENV, capture_output=True, text=True,
                            timeout=20)
    for line in (result.stdout + result.stderr).splitlines():
        LOG_LINES.append(f"[sender] {line}")
    return result


def run_part(transport: str, work: Path) -> None:
    module = "sds.msgbroker.socket_broker" if transport == "socket" else "sds.msgbroker.grpc_broker"
    port = free_port()
    data = work / f"{transport}-broker.jsonl"
    broker_args = [module, "--port", str(port), "--data", str(data), "--ack-timeout", "2"]
    say(f"=== {transport.upper()}: agent pe portul {port}, stocare persistentă în {data.name}")
    procs: list[Proc] = []

    def start(name: str, args: list[str]) -> Proc:
        p = Proc(f"{transport}-{name}", args, work)
        procs.append(p)
        return p

    def receiver(name: str, *args: str) -> Proc:
        return start(name, ["sds.msgbroker.receiver", "--transport", transport, "--port", str(port), "--id", name,
                            "--seen", str(work / f"{transport}-{name}.seen"), *args])

    try:
        broker = start("broker", broker_args)
        wait_port(port)
        a = receiver("receiver-a", "--topics", "order.created")
        b = receiver("receiver-b", "--topics", "order.created", "invoice.issued")
        c = receiver("receiver-c", "--topics", "invoice.issued")
        for r in (a, b, c):
            wait_for(lambda r=r: r.events("subscribed"), what=f"{r.name} abonat")

        say("1. rutare după tip + multicast")
        assert send(transport, port, "--topic", "order.created", "--count", "2").returncode == 0
        assert send(transport, port, "--topic", "invoice.issued").returncode == 0
        wait_for(lambda: len(a.events("message.processed")) == 2 and len(b.events("message.processed")) == 3
                 and len(c.events("message.processed")) == 1, what="livrarea către receptori")
        say("   receiver-a: 2 x order.created | receiver-b: 2 x order.created + 1 x invoice.issued | "
            "receiver-c: 1 x invoice.issued  -> OK")

        say("2. unicast: --to receiver-a")
        assert send(transport, port, "--topic", "order.created", "--to", "receiver-a",
                    "--payload", '{"orderId":"DIRECT-1"}').returncode == 0
        wait_for(lambda: len(a.events("message.processed")) == 3, what="unicast")
        time.sleep(0.5)
        assert len(b.events("message.processed")) == 3
        say("   doar receiver-a l-a primit  -> OK")

        if transport == "socket":
            say("3. sender XML pe același agent")
            assert send(transport, port, "--format", "xml", "--topic", "invoice.issued",
                        "--payload", '{"invoiceId":"INV-7","amountCents":990,"paid":false}').returncode == 0
            wait_for(lambda: len(c.events("message.processed")) == 2, what="mesajul XML")
            payload = c.events("message.processed")[-1]["payload"]
            assert payload == {"invoiceId": "INV-7", "amountCents": 990, "paid": False}
            say(f"   receiver-c a primit {payload} (tipurile păstrate)  -> OK")
        else:
            say("3. formatul pe fir: protobuf (generat din contracts/broker_v1.proto), nu JSON/XML scris de mână")

        say("4. mesaj invalid (subiect cu spații)")
        bad = send(transport, port, "--topic", "Order Created", "--unchecked")
        assert bad.returncode == 2 and "INVALID" in bad.stderr
        assert send(transport, port, "--topic", "invoice.issued").returncode == 0
        say(f"   refuzat: {bad.stderr.strip()}; agentul a acceptat următorul mesaj  -> OK")

        say("5. scenariul critic: receptorul cade după efect, înainte de ACK")
        a.stop()
        procs.remove(a)
        crash = receiver("receiver-a", "--topics", "order.created", "--crash-after", "1")
        wait_for(lambda: crash.events("subscribed"), what="receiver-a repornit")
        assert send(transport, port, "--topic", "order.created", "--payload", '{"orderId":"CRASH-1"}').returncode == 0
        assert crash.wait_exit() == 3
        crashed_id = crash.events("crash.before_ack")[0]["messageId"]
        say(f"   receiver-a a prelucrat {crashed_id} și a căzut fără ACK")
        crash.stop()
        procs.remove(crash)
        again = receiver("receiver-a", "--topics", "order.created")
        wait_for(lambda: any(e["messageId"] == crashed_id for e in again.events("message.duplicate_ignored")),
                 timeout=10, what="relivrarea după cădere")
        attempt = [e for e in again.events("message.duplicate_ignored") if e["messageId"] == crashed_id][0]["attempt"]
        say(f"   după repornire: același messageId livrat din nou (attempt {attempt}), recunoscut ca duplicat, "
            "fără al doilea efect  -> OK")

        say("6. persistență: agentul se oprește cu mesaje neconfirmate")
        again.stop()
        procs.remove(again)
        time.sleep(0.5)
        assert send(transport, port, "--topic", "order.created", "--count", "3").returncode == 0
        broker.stop()
        procs.remove(broker)
        broker = start("broker-restart", broker_args)
        wait_port(port)
        restored = [l for l in broker.lines() if l.get("event") == "broker.restored"]
        back = receiver("receiver-a", "--topics", "order.created")
        wait_for(lambda: len(back.events("message.processed")) == 3, timeout=10, what="mesajele după repornire")
        say(f"   după repornirea agentului: {restored[0]['pending'] if restored else '?'} mesaje în așteptare "
            "restaurate din jurnal, toate 3 livrate lui receiver-a  -> OK")
    finally:
        for p in procs:
            p.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--part", choices=("socket", "grpc", "both"), default="both")
    parser.add_argument("--evidence", default=str(ROOT / "docs" / "evidence" / "lab2-broker-demo.log"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        parts = ("socket", "grpc") if args.part == "both" else (args.part,)
        try:
            for part in parts:
                run_part(part, work)
        finally:
            Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
            Path(args.evidence).write_text("\n".join(LOG_LINES) + "\n", encoding="utf-8")
    say("Toți pașii au trecut. Log-urile complete: " + os.path.relpath(args.evidence, ROOT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
