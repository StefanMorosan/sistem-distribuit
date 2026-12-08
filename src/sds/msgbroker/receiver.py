"""Receiver (receptorul): se abonează la subiecte și prelucrează mesajele primite de la agent.

    python -m sds.msgbroker.receiver --id receiver-1 --topics order.created
    python -m sds.msgbroker.receiver --transport grpc --port 7001 --id receiver-2 --topics order.created invoice.issued
    python -m sds.msgbroker.receiver --id receiver-1 --topics order.created --crash-after 2

Receptorul este idempotent: ține minte messageId-urile prelucrate (în fișierul `--seen`, dacă e dat), deci o
relivrare (at-least-once) nu repetă efectul. `--crash-after N` simulează scenariul critic: după al N-lea mesaj
procesul face efectul și se oprește ÎNAINTE de ACK; la repornire, agentul relivrează mesajul, iar receptorul
îl recunoaște și doar confirmă.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
from typing import Optional

from sds.msgbroker.envelope import Message


class SeenStore:
    """messageId-urile deja prelucrate. Cu fișier: supraviețuiesc repornirii receptorului."""

    def __init__(self, path: Optional[str]) -> None:
        self.path = path
        self.ids: set[str] = set()
        self.lock = threading.Lock()
        if path and os.path.exists(path):
            with open(path, encoding="utf-8") as handle:
                self.ids = {line.strip() for line in handle if line.strip()}

    def add(self, message_id: str) -> bool:
        """True = mesaj nou (efectul se face acum); False = duplicat."""
        with self.lock:
            if message_id in self.ids:
                return False
            self.ids.add(message_id)
            if self.path:
                with open(self.path, "a", encoding="utf-8") as handle:
                    handle.write(message_id + "\n")
                    handle.flush()
                    os.fsync(handle.fileno())
            return True


_OUT = threading.Lock()


def emit(record: dict) -> None:
    """O linie JSON întreagă o dată: firul de citire și firul principal nu-și amestecă liniile."""
    with _OUT:
        sys.stdout.write(json.dumps(record, ensure_ascii=False) + "\n")
        sys.stdout.flush()


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Primește mesaje de la agentul de mesaje")
    parser.add_argument("--transport", choices=("socket", "grpc"), default="socket")
    parser.add_argument("--format", choices=("json", "xml"), default="json", help="doar pentru socket")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--id", required=True, help="subscriberId: abonarea este durabilă după acest nume")
    parser.add_argument("--topics", nargs="+", required=True)
    parser.add_argument("--seen", default=None, help="fișier cu messageId-urile prelucrate (deduplicare)")
    parser.add_argument("--crash-after", type=int, default=0, help="se oprește înainte de ACK după N mesaje")
    args = parser.parse_args(argv)

    seen = SeenStore(args.seen)
    stop = threading.Event()
    processed = 0
    subscriber = None

    def handle(message: Message, attempt: int) -> None:
        nonlocal processed
        fresh = seen.add(message.message_id)
        emit({"receiver": args.id, "event": "message.processed" if fresh else "message.duplicate_ignored",
              "messageId": message.message_id, "correlationId": message.correlation_id,
              "topic": message.topic, "attempt": attempt, "payload": message.payload})
        if fresh:
            processed += 1
            if args.crash_after and processed >= args.crash_after:
                emit({"receiver": args.id, "event": "crash.before_ack", "messageId": message.message_id})
                os._exit(3)  # efectul e făcut, ACK-ul nu mai pleacă

    if args.transport == "grpc":
        from sds.msgbroker.grpc_client import GrpcSubscriber

        subscriber = GrpcSubscriber(args.id, args.topics, handle, args.host, args.port or 7001)
    else:
        from sds.msgbroker.socket_client import SocketSubscriber

        subscriber = SocketSubscriber(args.id, args.topics, handle, args.host, args.port or 7000, fmt=args.format)
    emit({"receiver": args.id, "event": "subscribed", "topics": args.topics, "transport": args.transport})
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        while not stop.wait(0.5) and not subscriber.closed.is_set():
            pass
    except KeyboardInterrupt:
        pass
    subscriber.close()
    return 0 if subscriber.error is None else 1


if __name__ == "__main__":
    raise SystemExit(main())
