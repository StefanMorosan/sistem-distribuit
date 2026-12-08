"""Sender (emițătorul): serializează mesajele și le trimite agentului.

    python -m sds.msgbroker.sender --topic order.created --count 3
    python -m sds.msgbroker.sender --transport socket --format xml --topic order.created
    python -m sds.msgbroker.sender --transport grpc --port 7001 --topic invoice.issued --to receiver-2

Fără `--to`, mesajul merge la toți abonații subiectului (multicast); cu `--to`, doar la acel receptor (unicast).
Fiecare mesaj primește un messageId nou; dacă agentul nu răspunde, sender-ul repetă cu ACELAȘI messageId
(agentul răspunde `duplicate` dacă îl primise deja, deci repetarea nu dublează mesajul).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Optional

import uuid

from sds.msgbroker.envelope import InvalidMessage, new_message, utc_now
from sds.msgbroker.socket_client import BrokerError


class _Unchecked(dict):
    """Un envelope trimis fără validare locală; `message_id` ca la Message, pentru afișare."""

    @property
    def message_id(self) -> str:
        return self["messageId"]


def _unchecked(topic: str, payload: dict) -> _Unchecked:
    return _Unchecked(messageId=str(uuid.uuid4()), correlationId=f"corr-{uuid.uuid4().hex[:12]}",
                      messageType=topic, schemaVersion=1, occurredAt=utc_now(), payload=payload)


def make_publisher(transport: str, host: str, port: Optional[int], fmt: str):
    if transport == "grpc":
        from sds.msgbroker.grpc_client import GrpcPublisher

        return GrpcPublisher(host, port or 7001)
    from sds.msgbroker.socket_client import SocketPublisher

    return SocketPublisher(host, port or 7000, fmt=fmt)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Trimite mesaje către agentul de mesaje")
    parser.add_argument("--transport", choices=("socket", "grpc"), default="socket")
    parser.add_argument("--format", choices=("json", "xml"), default="json", help="doar pentru socket")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=None, help="implicit 7000 (socket) / 7001 (grpc)")
    parser.add_argument("--topic", default="order.created", help="tipul mesajului = subiectul")
    parser.add_argument("--to", default=None, help="unicast: subscriberId-ul receptorului")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--payload", default=None, help='payload JSON, de ex. \'{"orderId":"ORD-1"}\'')
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--unchecked", action="store_true",
                        help="nu validează local (demonstrează că agentul respinge singur un mesaj invalid)")
    args = parser.parse_args(argv)

    base = json.loads(args.payload) if args.payload else {}
    publisher = None
    for index in range(1, args.count + 1):
        payload = dict(base) or {"orderId": f"ORD-{index}", "amountCents": 100 * index}
        try:
            message = new_message(args.topic, payload)
        except InvalidMessage as exc:
            if not args.unchecked:
                print(f"mesaj invalid, netrimis: {exc.code}: {exc.detail}", file=sys.stderr)
                return 2
            message = _unchecked(args.topic, payload)
        for attempt in range(1, args.retries + 2):
            try:
                if publisher is None:
                    publisher = make_publisher(args.transport, args.host, args.port, args.format)
                status = publisher.publish(message, to=args.to)
                print(f"{message.message_id} {args.topic} -> {status}" + (f" (doar {args.to})" if args.to else ""))
                break
            except BrokerError as exc:  # eroare de contract: repetarea nu ajută
                print(f"{message.message_id} respins: {exc.code}: {exc.detail}", file=sys.stderr)
                return 2
            except (OSError, ConnectionError) as exc:
                publisher = None  # conexiune nouă la următoarea încercare, același messageId
                if attempt > args.retries:
                    print(f"agentul nu răspunde: {exc}", file=sys.stderr)
                    return 1
                time.sleep(0.2 * attempt)
    if publisher is not None:
        publisher.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
