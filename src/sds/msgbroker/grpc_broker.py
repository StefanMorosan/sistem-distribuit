"""Partea 2: același agent de mesaje, expus prin gRPC (contracts/broker_v1.proto).

Arhitectura nu se schimbă: `BrokerCore` face validarea, stocarea, rutarea și livrarea. Aici se schimbă doar:
- transportul: gRPC peste HTTP/2 în loc de socket-uri cu cadre scrise de mână;
- reprezentarea datelor: mesaje protobuf generate din `.proto` în loc de JSON.

Concurență: serverul gRPC rulează fiecare apel pe un fir dintr-un `ThreadPoolExecutor`. `Subscribe` este un
flux de la server la client: livrările făcute de firele din nucleu intră într-o coadă thread-safe, iar firul
apelului le scrie în flux. Când clientul închide fluxul, abonatul este deconectat și mesajele lui în zbor
se întorc în coadă.

Pornire: python -m sds.msgbroker.grpc_broker --port 7001 [--data data/broker-grpc.jsonl]
"""

from __future__ import annotations

import argparse
import json
import queue
import signal
import threading
from concurrent import futures
from typing import Iterator, Optional

import grpc

from sds.config import apply_env_file
from sds.msgbroker.core import BrokerCore
from sds.msgbroker.envelope import InvalidMessage, Message
from sds.msgbroker.grpc_gen import broker_v1_pb2 as pb
from sds.msgbroker.grpc_gen import broker_v1_pb2_grpc as pb_grpc
from sds.msgbroker.socket_broker import add_common_args, build_core


def envelope_to_message(envelope: "pb.Envelope") -> Message:
    """proto -> Message. Payload-ul JSON invalid este o eroare de contract, ca la socket-uri."""
    try:
        payload = json.loads(envelope.payload_json) if envelope.payload_json else {}
    except json.JSONDecodeError:
        raise InvalidMessage("INVALID_MESSAGE", "payload_json nu este JSON valid") from None
    return Message.from_dict({
        "messageId": envelope.message_id,
        "correlationId": envelope.correlation_id,
        "messageType": envelope.message_type,
        "schemaVersion": envelope.schema_version,
        "occurredAt": envelope.occurred_at,
        "payload": payload,
    })


def message_to_envelope(message: Message) -> "pb.Envelope":
    return pb.Envelope(
        message_id=message.message_id,
        correlation_id=message.correlation_id,
        message_type=message.message_type,
        schema_version=message.schema_version,
        occurred_at=message.occurred_at,
        payload_json=json.dumps(message.payload, ensure_ascii=False, separators=(",", ":")),
    )


_CLOSED = object()


class BrokerServicer(pb_grpc.BrokerServicer):
    def __init__(self, core: BrokerCore) -> None:
        self.core = core

    def Publish(self, request, context):
        try:
            message = envelope_to_message(request.message)
        except InvalidMessage as exc:
            self.core.record_rejection(exc, request.message.message_id or None, request.message.correlation_id or None)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{exc.code}: {exc.detail}")
        try:
            status, _ = self.core.publish(message, to=request.to or None)
        except InvalidMessage as exc:
            code = grpc.StatusCode.NOT_FOUND if exc.code == "UNKNOWN_RECEIVER" else grpc.StatusCode.INVALID_ARGUMENT
            context.abort(code, f"{exc.code}: {exc.detail}")
        return pb.PublishReply(message_id=message.message_id, status=status)

    def Subscribe(self, request, context) -> Iterator["pb.Delivery"]:
        outbox: "queue.Queue[object]" = queue.Queue()

        def deliver(message: Message, attempt: int) -> None:
            if not context.is_active():
                raise ConnectionError("fluxul abonatului s-a închis")
            outbox.put(pb.Delivery(message=message_to_envelope(message), attempt=attempt))

        try:
            session = self.core.subscribe(request.subscriber_id, list(request.topics), deliver)
        except InvalidMessage as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{exc.code}: {exc.detail}")
        # Antetele de răspuns pleacă imediat: clientul află că abonarea a reușit înainte de prima livrare.
        context.send_initial_metadata((("x-subscribed", request.subscriber_id),))
        context.add_callback(lambda: outbox.put(_CLOSED))
        try:
            while True:
                item = outbox.get()
                if item is _CLOSED or not context.is_active():
                    return
                yield item
        finally:
            self.core.disconnect(request.subscriber_id, session)

    def Ack(self, request, context):
        return pb.AckReply(accepted=self.core.ack(request.subscriber_id, request.message_id))

    def Nack(self, request, context):
        return pb.AckReply(accepted=self.core.nack(request.subscriber_id, request.message_id,
                                                   permanent=request.permanent, reason=request.reason))

    def Stats(self, request, context):
        return pb.StatsReply(stats_json=json.dumps(self.core.stats(), ensure_ascii=False))


class GrpcBrokerServer:
    def __init__(self, core: BrokerCore, host: str = "127.0.0.1", port: int = 7001, max_workers: int = 32) -> None:
        self.core = core
        # fiecare abonat ține ocupat un fir cât e conectat; restul firelor servesc Publish/Ack
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="grpc"))
        pb_grpc.add_BrokerServicer_to_server(BrokerServicer(core), self.server)
        self.port = self.server.add_insecure_port(f"{host}:{port}")
        if self.port == 0:
            raise OSError(f"portul {port} nu poate fi deschis")

    def start(self) -> "GrpcBrokerServer":
        self.core.start()
        self.server.start()
        return self

    def stop(self) -> None:
        self.server.stop(grace=1).wait()
        self.core.stop()


def main(argv: Optional[list[str]] = None) -> int:
    apply_env_file()
    parser = argparse.ArgumentParser(description="Agent de mesaje pe gRPC (proiectul 1, partea 2)")
    add_common_args(parser, 7001)
    args = parser.parse_args(argv)
    core = build_core(args.data, args.ack_timeout, args.max_attempts, args.workers, "grpc-broker")
    server = GrpcBrokerServer(core, args.host, args.port).start()
    core.log.event("broker.started", result="ok", transport="grpc", port=server.port,
                   storage="persistent" if args.data else "transient")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        while not stop.wait(0.5):
            pass
    except KeyboardInterrupt:
        pass
    server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
