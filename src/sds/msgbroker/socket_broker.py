"""Partea 1: agentul de mesaje pe socket-uri TCP.

Protocolul (contracts/broker-socket.v1.md), cadre JSON sau XML cu prefix de lungime (`framing.py`):

    client -> agent  {"op":"publish","message":{...envelope...}}        -> {"op":"published","messageId","status"}
    client -> agent  {"op":"publish","to":"r1","message":{...}}         (unicast: doar receptorul r1)
    client -> agent  {"op":"subscribe","subscriberId","topics":[...]}   -> {"op":"subscribed",...}
    agent  -> client {"op":"deliver","message":{...},"attempt":n}        (doar după subscribe)
    client -> agent  {"op":"ack","messageId"} / {"op":"nack","messageId","permanent":bool}
    client -> agent  {"op":"stats"} -> {"op":"stats","stats":{...}}     {"op":"ping"} -> {"op":"pong"}
    orice eroare     -> {"op":"error","code","detail","requestOp"}       conexiunea rămâne deschisă

Concurență: `ThreadingTCPServer` pornește un fir de execuție pentru fiecare conexiune (thread per connection:
un client păstrează conexiunea deschisă și trimite pe ea multe cereri). Livrarea către abonați o fac firele
de livrare din `BrokerCore`; ele scriu pe socket-ul abonatului sub un lock de scriere, ca răspunsurile și
livrările să nu se amestece pe aceeași conexiune.

Pornire: python -m sds.msgbroker.socket_broker --port 7000 [--data data/broker.jsonl]
"""

from __future__ import annotations

import argparse
import signal
import socket
import socketserver
import threading
from typing import Optional

from sds.config import apply_env_file
from sds.logs import StructuredLogger
from sds.msgbroker import framing
from sds.msgbroker.core import BrokerCore
from sds.msgbroker.envelope import InvalidMessage, Message
from sds.msgbroker.storage import FileJournal, MemoryJournal


class _Connection:
    """Socket-ul unui client, cu lock de scriere (îl folosesc firul conexiunii și firele de livrare)."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.write_lock = threading.Lock()

    def send(self, obj: dict, fmt: str) -> None:
        data = framing.encode(obj, fmt)
        with self.write_lock:
            self.sock.sendall(data)


class _Handler(socketserver.BaseRequestHandler):
    """Un fir de execuție per conexiune: citește cadrele clientului și răspunde în ordine."""

    server: "SocketBrokerServer"

    def handle(self) -> None:
        core = self.server.core
        log = self.server.log
        conn = _Connection(self.request)
        self.subscription: Optional[tuple[str, int]] = None
        peer = "%s:%s" % self.client_address[:2]
        log.event("connection.opened", result="ok", peer=peer)
        try:
            while True:
                body = framing.read_raw(self.request)
                if body is None:
                    return
                try:
                    frame, fmt = framing.decode(body)
                except framing.BadFrame as exc:
                    code = "INVALID_XML" if exc.fmt == framing.XML else "INVALID_JSON"
                    core.record_rejection(InvalidMessage(code, str(exc)))
                    conn.send({"op": "error", "code": code, "detail": str(exc)[:200]}, exc.fmt)
                    continue  # mesajul invalid este refuzat; agentul și conexiunea merg mai departe
                op = frame.get("op")
                try:
                    reply = self._dispatch(core, conn, frame, fmt)
                except InvalidMessage as exc:
                    message = frame.get("message")
                    reply = {"op": "error", "code": exc.code, "detail": exc.detail, "requestOp": op,
                             "messageId": message.get("messageId") if isinstance(message, dict) else frame.get("messageId")}
                if reply is not None:
                    conn.send({k: v for k, v in reply.items() if v is not None}, fmt)
        except framing.FrameTooLarge as exc:
            log.event("frame.rejected", level="WARNING", result="closed", error_code="FRAME_TOO_LARGE", peer=peer)
            try:
                conn.send({"op": "error", "code": "FRAME_TOO_LARGE", "detail": str(exc)}, framing.JSON)
            except OSError:
                pass
        except (ConnectionError, OSError):
            pass
        finally:
            if self.subscription is not None:
                core.disconnect(*self.subscription)
            log.event("connection.closed", result="ok", peer=peer)

    def _dispatch(self, core: BrokerCore, conn: _Connection, frame: dict, fmt: str) -> Optional[dict]:
        op = frame.get("op")
        if op == "publish":
            to = frame.get("to")
            if to is not None and not isinstance(to, str):
                raise InvalidMessage("INVALID_SUBSCRIBER", "to trebuie să fie un subscriberId")
            status, message = core.publish(frame.get("message"), to=to)
            return {"op": "published", "messageId": message.message_id, "status": status}
        if op == "subscribe":
            if self.subscription is not None:
                raise InvalidMessage("ALREADY_SUBSCRIBED", "conexiunea are deja un abonament")
            subscriber_id = frame.get("subscriberId")
            topics = frame.get("topics")
            if not isinstance(topics, list):
                raise InvalidMessage("INVALID_TOPIC", "topics trebuie să fie o listă")

            def deliver(message: Message, attempt: int) -> None:
                # livrările merg în formatul în care s-a abonat receptorul (JSON sau XML)
                conn.send({"op": "deliver", "message": message.to_dict(), "attempt": attempt}, fmt)

            # Confirmarea abonării pleacă înaintea primei livrări: lock-ul de scriere e ținut până după trimitere.
            with conn.write_lock:
                session = core.subscribe(subscriber_id, topics, deliver)
                self.subscription = (subscriber_id, session)
                self.request.sendall(framing.encode(
                    {"op": "subscribed", "subscriberId": subscriber_id, "topics": sorted(set(topics))}, fmt))
            return None
        if op in ("ack", "nack"):
            if self.subscription is None:
                raise InvalidMessage("NOT_SUBSCRIBED", "ack/nack sunt permise doar după subscribe")
            message_id = frame.get("messageId")
            if not isinstance(message_id, str):
                raise InvalidMessage("INVALID_MESSAGE", "messageId lipsește")
            if op == "ack":
                core.ack(self.subscription[0], message_id)
            else:
                core.nack(self.subscription[0], message_id, permanent=bool(frame.get("permanent")),
                          reason=str(frame.get("reason", ""))[:200])
            return None  # fără răspuns: ACK-ul nu se confirmă (dacă se pierde, mesajul se relivrează)
        if op == "stats":
            return {"op": "stats", "stats": core.stats()}
        if op == "ping":
            return {"op": "pong"}
        raise InvalidMessage("UNKNOWN_OP", f"operație necunoscută: {op!r}")


class SocketBrokerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], core: BrokerCore, logger: Optional[StructuredLogger] = None) -> None:
        self.core = core
        self.log = logger or core.log
        super().__init__(address, _Handler)

    @property
    def port(self) -> int:
        return self.server_address[1]

    def start_background(self) -> threading.Thread:
        self.core.start()
        thread = threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        thread.start()
        return thread

    def shutdown_all(self) -> None:
        self.shutdown()
        self.server_close()
        self.core.stop()


def build_core(data: Optional[str], ack_timeout: float, max_attempts: int, workers: int,
               component: str) -> BrokerCore:
    log = StructuredLogger(component)
    journal = FileJournal(data) if data else MemoryJournal()
    return BrokerCore(journal, ack_timeout=ack_timeout, max_attempts=max_attempts, workers=workers, logger=log)


def add_common_args(parser: argparse.ArgumentParser, default_port: int) -> None:
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=default_port)
    parser.add_argument("--data", default=None,
                        help="jurnal persistent (de ex. data/broker.jsonl); lipsă = stocare transientă, în memorie")
    parser.add_argument("--ack-timeout", type=float, default=5.0)
    parser.add_argument("--max-attempts", type=int, default=5)
    parser.add_argument("--workers", type=int, default=4, help="fire de livrare (work jobs)")


def main(argv: Optional[list[str]] = None) -> int:
    apply_env_file()
    parser = argparse.ArgumentParser(description="Agent de mesaje pe socket-uri TCP (proiectul 1, partea 1)")
    add_common_args(parser, 7000)
    args = parser.parse_args(argv)
    core = build_core(args.data, args.ack_timeout, args.max_attempts, args.workers, "socket-broker")
    server = SocketBrokerServer((args.host, args.port), core)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    server.start_background()
    core.log.event("broker.started", result="ok", transport="tcp", port=server.port,
                   storage="persistent" if args.data else "transient")
    try:
        while not stop.wait(0.5):  # cu timeout, ca Ctrl+C să funcționeze și pe Windows
            pass
    except KeyboardInterrupt:
        pass
    server.shutdown_all()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
