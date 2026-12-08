"""Clienții pentru Partea 2 (sender și receiver), peste gRPC.

Același comportament ca `socket_client`, dar fără cod de rețea scris de mână: stub-urile sunt generate din
`contracts/broker_v1.proto`. Fiecare apel unar are un deadline explicit (`timeout`); dacă agentul nu răspunde
la timp, apelul eșuează cu DEADLINE_EXCEEDED, iar publicatorul poate repeta cu același messageId
(agentul deduplică, deci repetarea nu creează un al doilea mesaj).
"""

from __future__ import annotations

import json
import threading
from typing import Callable, Optional

import grpc

from sds.msgbroker.envelope import Message
from sds.msgbroker.grpc_broker import envelope_to_message, message_to_envelope
from sds.msgbroker.grpc_gen import broker_v1_pb2 as pb
from sds.msgbroker.grpc_gen import broker_v1_pb2_grpc as pb_grpc
from sds.msgbroker.socket_client import BrokerError, PermanentError

DEFAULT_TIMEOUT_S = 5.0


def _error(exc: grpc.RpcError) -> BrokerError:
    detail = exc.details() or ""
    code, _, text = detail.partition(": ")
    return BrokerError(code if text else exc.code().name, text or detail)


class GrpcPublisher:
    def __init__(self, host: str = "127.0.0.1", port: int = 7001, timeout: float = DEFAULT_TIMEOUT_S) -> None:
        self.channel = grpc.insecure_channel(f"{host}:{port}")
        self.stub = pb_grpc.BrokerStub(self.channel)
        self.timeout = timeout

    def publish(self, message: Message | dict, to: Optional[str] = None) -> str:
        if isinstance(message, dict):  # trimis așa cum este; validarea o face agentul
            envelope = pb.Envelope(
                message_id=str(message.get("messageId", "")), correlation_id=str(message.get("correlationId", "")),
                message_type=str(message.get("messageType", "")), schema_version=int(message.get("schemaVersion", 0)),
                occurred_at=str(message.get("occurredAt", "")), payload_json=json.dumps(message.get("payload", {})))
        else:
            envelope = message_to_envelope(message)
        return self.publish_raw(envelope, to or "")

    def publish_raw(self, envelope: "pb.Envelope", to: str = "") -> str:
        """Trimite un envelope proto așa cum este (folosit în teste pentru mesaje invalide)."""
        try:
            return self.stub.Publish(pb.PublishRequest(message=envelope, to=to), timeout=self.timeout).status
        except grpc.RpcError as exc:
            raise _error(exc) from None

    def stats(self) -> dict:
        return json.loads(self.stub.Stats(pb.StatsRequest(), timeout=self.timeout).stats_json)

    def close(self) -> None:
        self.channel.close()

    def __enter__(self) -> "GrpcPublisher":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class GrpcSubscriber:
    """Se abonează printr-un flux gRPC; pentru fiecare livrare apelează handler-ul, apoi Ack (sau Nack)."""

    def __init__(self, subscriber_id: str, topics: list[str], handler: Callable[[Message, int], None],
                 host: str = "127.0.0.1", port: int = 7001, auto_ack: bool = True) -> None:
        self.subscriber_id = subscriber_id
        self.handler = handler
        self.auto_ack = auto_ack
        self.channel = grpc.insecure_channel(f"{host}:{port}")
        self.stub = pb_grpc.BrokerStub(self.channel)
        self.closed = threading.Event()
        self.error: Optional[BaseException] = None
        self._stream = self.stub.Subscribe(pb.SubscribeRequest(subscriber_id=subscriber_id, topics=topics))
        metadata = dict(self._stream.initial_metadata())  # așteaptă confirmarea abonării sau eroarea
        if metadata.get("x-subscribed") != subscriber_id:
            try:
                next(iter(self._stream))
            except grpc.RpcError as exc:
                self.channel.close()
                raise _error(exc) from None
            self.channel.close()
            raise BrokerError("SUBSCRIBE_FAILED", "agentul nu a confirmat abonarea")
        self._reader = threading.Thread(target=self._read_loop, name=f"grpc-subscriber-{subscriber_id}", daemon=True)
        self._reader.start()

    def ack(self, message_id: str) -> bool:
        return self.stub.Ack(pb.AckRequest(subscriber_id=self.subscriber_id, message_id=message_id),
                             timeout=DEFAULT_TIMEOUT_S).accepted

    def nack(self, message_id: str, permanent: bool = False, reason: str = "") -> bool:
        return self.stub.Nack(pb.NackRequest(subscriber_id=self.subscriber_id, message_id=message_id,
                                             permanent=permanent, reason=reason), timeout=DEFAULT_TIMEOUT_S).accepted

    def _read_loop(self) -> None:
        try:
            for delivery in self._stream:
                message = envelope_to_message(delivery.message)
                try:
                    self.handler(message, delivery.attempt)
                except PermanentError as exc:
                    self.nack(message.message_id, permanent=True, reason=str(exc))
                    continue
                except Exception as exc:
                    self.nack(message.message_id, permanent=False, reason=type(exc).__name__)
                    continue
                if self.auto_ack:
                    self.ack(message.message_id)
        except grpc.RpcError as exc:
            if exc.code() != grpc.StatusCode.CANCELLED:
                self.error = _error(exc)
        finally:
            self.closed.set()

    def close(self) -> None:
        self._stream.cancel()
        self.closed.wait(timeout=2)
        self.channel.close()
