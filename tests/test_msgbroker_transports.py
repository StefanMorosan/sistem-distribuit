"""Agentul de mesaje prin rețea reală: Partea 1 (socket-uri TCP) și Partea 2 (gRPC), același comportament."""

import socket
import struct
import threading
import time

import pytest

from sds.logs import StructuredLogger
from sds.msgbroker import framing
from sds.msgbroker.core import BrokerCore
from sds.msgbroker.envelope import new_message
from sds.msgbroker.grpc_broker import GrpcBrokerServer
from sds.msgbroker.grpc_client import GrpcPublisher, GrpcSubscriber
from sds.msgbroker.grpc_gen import broker_v1_pb2 as pb
from sds.msgbroker.socket_broker import SocketBrokerServer
from sds.msgbroker.socket_client import BrokerError, PermanentError, SocketPublisher, SocketSubscriber


def quiet():
    return StructuredLogger("test", sink=lambda _l: None)


class Collector:
    def __init__(self, fail_first=0, permanent=None):
        self.items = []
        self.cond = threading.Condition()
        self.fail_first = fail_first
        self.permanent = permanent or set()

    def __call__(self, message, attempt):
        if message.payload.get("n") in self.permanent:
            raise PermanentError("nu se poate prelucra")
        if self.fail_first > 0:
            self.fail_first -= 1
            raise RuntimeError("eroare temporară")
        with self.cond:
            self.items.append((message, attempt))
            self.cond.notify_all()

    def wait(self, count, timeout=5.0):
        end = time.monotonic() + timeout
        with self.cond:
            while len(self.items) < count and time.monotonic() < end:
                self.cond.wait(0.05)
        return [m.payload for m, _ in self.items]


class Transport:
    """Pornește agentul pe un transport și construiește clienții potriviți, ca testele să fie comune."""

    def __init__(self, kind, fmt="json", **core_opts):
        self.kind, self.fmt = kind, fmt
        self.core = BrokerCore(logger=quiet(), **core_opts)
        if kind == "socket":
            self.server = SocketBrokerServer(("127.0.0.1", 0), self.core)
            self.server.start_background()
            self.port = self.server.port
        else:
            self.server = GrpcBrokerServer(self.core, port=0).start()
            self.port = self.server.port

    def publisher(self):
        if self.kind == "socket":
            return SocketPublisher(port=self.port, fmt=self.fmt)
        return GrpcPublisher(port=self.port)

    def subscriber(self, sub_id, topics, handler, **kw):
        if self.kind == "socket":
            return SocketSubscriber(sub_id, topics, handler, port=self.port, fmt=self.fmt, **kw)
        return GrpcSubscriber(sub_id, topics, handler, port=self.port, **kw)

    def stop(self):
        if self.kind == "socket":
            self.server.shutdown_all()
        else:
            self.server.stop()


@pytest.fixture(params=["socket-json", "socket-xml", "grpc"])
def net(request):
    kind, _, fmt = request.param.partition("-")
    t = Transport(kind, fmt or "json", ack_timeout=0.5, max_attempts=3)
    yield t
    t.stop()


# ------------------------------------------------------------------ comune pentru ambele părți
def test_sender_broker_receiver_with_routing_by_type(net):
    orders, invoices = Collector(), Collector()
    s1 = net.subscriber("r-orders", ["order.created"], orders)
    s2 = net.subscriber("r-invoices", ["invoice.issued"], invoices)
    with net.publisher() as pub:
        assert pub.publish(new_message("order.created", {"n": 1, "amountCents": 1250})) == "accepted"
        assert pub.publish(new_message("invoice.issued", {"n": 2, "vip": True})) == "accepted"
    assert orders.wait(1) == [{"n": 1, "amountCents": 1250}]  # tipurile ajung neschimbate (și prin XML)
    assert invoices.wait(1) == [{"n": 2, "vip": True}]
    s1.close(), s2.close()


def test_multicast_and_unicast(net):
    a, b = Collector(), Collector()
    sa, sb = net.subscriber("a", ["news.posted"], a), net.subscriber("b", ["news.posted"], b)
    with net.publisher() as pub:
        pub.publish(new_message("news.posted", {"n": 1}))
        pub.publish(new_message("news.posted", {"n": 2}), to="b")
        with pytest.raises(BrokerError) as err:
            pub.publish(new_message("news.posted", {"n": 3}), to="ghost")
        assert err.value.code == "UNKNOWN_RECEIVER"
    assert sorted(p["n"] for p in b.wait(2)) == [1, 2]
    assert a.wait(1) == [{"n": 1}]
    time.sleep(0.2)
    assert len(a.items) == 1
    sa.close(), sb.close()


def test_invalid_message_is_refused_and_broker_survives(net):
    good = Collector()
    sub = net.subscriber("r", ["order.created"], good)
    with net.publisher() as pub:
        bad = new_message("order.created", {"n": 0}).to_dict()
        bad["occurredAt"] = "ieri"
        with pytest.raises(BrokerError) as err:
            pub.publish(bad) if net.kind == "socket" else pub.publish_raw(pb.Envelope(
                message_id="m-1", correlation_id="c", message_type="order.created", schema_version=1,
                occurred_at="ieri", payload_json="{}"))
        assert err.value.code == "INVALID_MESSAGE"
        assert pub.publish(new_message("order.created", {"n": 1})) == "accepted"  # aceeași conexiune merge
    assert good.wait(1) == [{"n": 1}]
    assert net.core.stats()["rejected"] == 1
    sub.close()


def test_transient_failure_is_redelivered_and_permanent_goes_to_dead_letter(net):
    inbox = Collector(fail_first=1, permanent={9})
    sub = net.subscriber("r", ["order.created"], inbox)
    with net.publisher() as pub:
        pub.publish(new_message("order.created", {"n": 1}))
        pub.publish(new_message("order.created", {"n": 9}))
    assert inbox.wait(1) == [{"n": 1}]
    assert inbox.items[0][1] == 2  # prima încercare a eșuat, a doua a reușit
    end = time.monotonic() + 3
    while not net.core.dead_letters() and time.monotonic() < end:
        time.sleep(0.05)
    assert [d["errorCode"] for d in net.core.dead_letters()] == ["REJECTED_BY_RECEIVER"]
    sub.close()


def test_receiver_that_dies_before_ack_gets_the_message_again(net):
    first = Collector()
    sub = net.subscriber("r", ["order.created"], first, auto_ack=False)  # efectul se face, ACK-ul nu
    with net.publisher() as pub:
        message = new_message("order.created", {"n": 1})
        pub.publish(message)
    first.wait(1)
    sub.close()  # căderea receptorului: conexiunea se închide fără ACK
    again = Collector()
    sub2 = net.subscriber("r", ["order.created"], again)
    assert again.wait(1) == [{"n": 1}] and again.items[0][0].message_id == message.message_id
    assert again.items[0][1] == 2  # a doua livrare a aceluiași mesaj: receptorul deduplică după messageId
    sub2.close()


def test_concurrent_senders(net):
    inbox = Collector()
    sub = net.subscriber("r", ["order.created"], inbox)
    errors = []

    def send(t):
        try:
            with net.publisher() as pub:  # fiecare sender are conexiunea lui; agentul le servește în paralel
                for n in range(25):
                    pub.publish(new_message("order.created", {"t": t, "n": n}))
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=send, args=(t,)) for t in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    received = inbox.wait(150, timeout=10)
    assert len({(p["t"], p["n"]) for p in received}) == 150
    sub.close()


# ------------------------------------------------------------------ specifice socket-urilor
@pytest.fixture
def socket_net():
    t = Transport("socket")
    yield t
    t.stop()


def raw_connection(port):
    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    return sock


def test_garbage_frames_get_an_error_and_the_connection_continues(socket_net):
    sock = raw_connection(socket_net.port)
    for body, code in ((b"{not json", "INVALID_JSON"), (b"[1,2]", "INVALID_JSON"),
                       (b"<frame><n type='int'>x</n></frame>", "INVALID_XML"), (b"<frame>", "INVALID_XML")):
        sock.sendall(struct.pack(">I", len(body)) + body)
        assert framing.read_frame(sock)["code"] == code
    sock.sendall(framing.encode({"op": "nope"}))
    assert framing.read_frame(sock)["code"] == "UNKNOWN_OP"
    sock.sendall(framing.encode({"op": "ping"}))
    assert framing.read_frame(sock) == {"op": "pong"}
    sock.close()


def test_xml_request_gets_xml_reply(socket_net):
    sock = raw_connection(socket_net.port)
    sock.sendall(framing.encode({"op": "ping"}, framing.XML))
    body = framing.read_raw(sock)
    assert body.startswith(b"<frame>") and framing.decode(body) == ({"op": "pong"}, framing.XML)
    sock.close()


def test_oversized_frame_closes_only_that_connection(socket_net):
    sock = raw_connection(socket_net.port)
    sock.sendall(struct.pack(">I", framing.MAX_FRAME + 1))
    assert framing.read_frame(sock)["code"] == "FRAME_TOO_LARGE"
    assert sock.recv(1) == b""  # conexiunea a fost închisă
    sock.close()
    with socket_net.publisher() as pub:  # agentul servește în continuare alți clienți
        assert pub.publish(new_message("order.created", {"n": 1})) == "accepted"


def test_ack_before_subscribe_is_refused(socket_net):
    sock = raw_connection(socket_net.port)
    sock.sendall(framing.encode({"op": "ack", "messageId": "x"}))
    assert framing.read_frame(sock)["code"] == "NOT_SUBSCRIBED"
    sock.close()


# ------------------------------------------------------------------ specifice gRPC
def test_grpc_subscribe_with_bad_topic_fails_fast():
    t = Transport("grpc")
    try:
        with pytest.raises(BrokerError) as err:
            GrpcSubscriber("r", ["NOT A TOPIC"], lambda m, a: None, port=t.port)
        assert err.value.code == "INVALID_TOPIC"
    finally:
        t.stop()


def test_grpc_call_has_an_explicit_deadline():
    t = Transport("grpc")
    original = t.core.publish

    def slow_publish(*args, **kwargs):
        time.sleep(0.5)
        return original(*args, **kwargs)

    t.core.publish = slow_publish
    try:
        pub = GrpcPublisher(port=t.port, timeout=0.1)
        message = new_message("order.created", {"n": 1})
        with pytest.raises(BrokerError) as err:
            pub.publish(message)
        assert err.value.code == "DEADLINE_EXCEEDED"
        time.sleep(0.6)
        pub.timeout = 2
        assert pub.publish(message) == "duplicate"  # repetarea după timeout nu creează un al doilea mesaj
        pub.close()
    finally:
        t.stop()
