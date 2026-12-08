"""Clienții pentru Partea 1 (sender și receiver), peste socket-uri TCP.

`SocketPublisher` trimite mesaje și așteaptă confirmarea agentului (request/response pe aceeași conexiune).
`SocketSubscriber` se abonează și primește mesajele pe un fir de citire; pentru fiecare mesaj apelează
handler-ul și trimite ACK. Dacă handler-ul ridică `PermanentError`, trimite NACK permanent (dead letter);
orice altă excepție = NACK temporar (agentul relivrează).
"""

from __future__ import annotations

import socket
import threading
from typing import Callable, Optional

from sds.msgbroker import framing
from sds.msgbroker.envelope import Message


class BrokerError(Exception):
    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


class PermanentError(Exception):
    """Ridicată de handler-ul receiver-ului: mesajul nu poate fi prelucrat niciodată."""


def _connect(host: str, port: int, timeout: float) -> socket.socket:
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # mesaje mici: fără întârzierea lui Nagle
    return sock


class SocketPublisher:
    """fmt = "json" sau "xml": formatul cadrelor pe socket (agentul răspunde în același format)."""

    def __init__(self, host: str = "127.0.0.1", port: int = 7000, timeout: float = 10.0, fmt: str = "json") -> None:
        self.sock = _connect(host, port, timeout)
        self.fmt = fmt
        self._lock = threading.Lock()

    def request(self, frame: dict) -> dict:
        with self._lock:  # o cerere o dată pe conexiune: răspunsul vine în ordine
            self.sock.sendall(framing.encode(frame, self.fmt))
            reply = framing.read_frame(self.sock)
        if reply is None:
            raise ConnectionError("agentul a închis conexiunea")
        if reply.get("op") == "error":
            raise BrokerError(reply.get("code", "ERROR"), reply.get("detail", ""))
        return reply

    def publish(self, message: Message | dict, to: Optional[str] = None) -> str:
        """Fără `to`: multicast către abonații subiectului. Cu `to`: unicast către acel receptor."""
        body = message.to_dict() if isinstance(message, Message) else message
        frame = {"op": "publish", "message": body}
        if to is not None:
            frame["to"] = to
        return self.request(frame)["status"]

    def stats(self) -> dict:
        return self.request({"op": "stats"})["stats"]

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "SocketPublisher":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class SocketSubscriber:
    def __init__(self, subscriber_id: str, topics: list[str], handler: Callable[[Message, int], None],
                 host: str = "127.0.0.1", port: int = 7000, auto_ack: bool = True, fmt: str = "json") -> None:
        self.fmt = fmt
        self.subscriber_id = subscriber_id
        self.topics = topics
        self.handler = handler
        self.auto_ack = auto_ack
        self.sock = _connect(host, port, 10.0)
        self.sock.settimeout(None)
        self._write = threading.Lock()
        self.closed = threading.Event()
        self.error: Optional[BaseException] = None
        self._send({"op": "subscribe", "subscriberId": subscriber_id, "topics": topics})
        reply = framing.read_frame(self.sock)
        if reply is None or reply.get("op") != "subscribed":
            code = (reply or {}).get("code", "NO_REPLY")
            self.sock.close()
            raise BrokerError(code, (reply or {}).get("detail", ""))
        self._reader = threading.Thread(target=self._read_loop, name=f"subscriber-{subscriber_id}", daemon=True)
        self._reader.start()

    def _send(self, frame: dict) -> None:
        with self._write:
            self.sock.sendall(framing.encode(frame, self.fmt))

    def ack(self, message_id: str) -> None:
        self._send({"op": "ack", "messageId": message_id})

    def nack(self, message_id: str, permanent: bool = False, reason: str = "") -> None:
        self._send({"op": "nack", "messageId": message_id, "permanent": permanent, "reason": reason})

    def _read_loop(self) -> None:
        try:
            while True:
                frame = framing.read_frame(self.sock)
                if frame is None:
                    return
                if frame.get("op") != "deliver":
                    continue
                message = Message.from_dict(frame["message"])
                try:
                    self.handler(message, int(frame.get("attempt", 1)))
                except PermanentError as exc:
                    self.nack(message.message_id, permanent=True, reason=str(exc))
                    continue
                except Exception as exc:
                    self.nack(message.message_id, permanent=False, reason=type(exc).__name__)
                    continue
                if self.auto_ack:
                    self.ack(message.message_id)
        except (OSError, ConnectionError, framing.BadFrame) as exc:
            self.error = exc
        finally:
            self.closed.set()

    def close(self) -> None:
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
        self.closed.wait(timeout=2)
