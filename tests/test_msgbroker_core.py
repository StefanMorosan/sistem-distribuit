"""Agentul de mesaje (proiectul 1 din indicațiile metodice): nucleul, independent de transport."""

import threading
import time

import pytest

from sds.logs import StructuredLogger
from sds.msgbroker import xmlcodec
from sds.msgbroker.core import BrokerCore
from sds.msgbroker.envelope import InvalidMessage, Message, new_message
from sds.msgbroker.storage import FileJournal


def quiet():
    return StructuredLogger("test", sink=lambda _l: None)


class Inbox:
    """Un receptor în memorie: ține mesajele primite și poate confirma automat."""

    def __init__(self, core=None, sub_id=None, auto_ack=True, fail=False):
        self.items = []
        self.core, self.sub_id, self.auto_ack, self.fail = core, sub_id, auto_ack, fail
        self.event = threading.Condition()

    def __call__(self, message, attempt):
        if self.fail:
            raise ConnectionError("conexiunea abonatului a căzut (simulat)")
        with self.event:
            self.items.append((message, attempt))
            self.event.notify_all()
        if self.auto_ack:
            self.core.ack(self.sub_id, message.message_id)

    def wait(self, count, timeout=3.0):
        deadline = time.monotonic() + timeout
        with self.event:
            while len(self.items) < count:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                self.event.wait(left)
        return [m.payload for m, _ in self.items]


@pytest.fixture
def core():
    c = BrokerCore(logger=quiet(), ack_timeout=0.3, max_attempts=3).start()
    yield c
    c.stop()


def subscribe(core, sub_id, topics, **kw):
    inbox = Inbox(core, sub_id, **kw)
    session = core.subscribe(sub_id, topics, inbox)
    return inbox, session


# ------------------------------------------------------------------ validare
@pytest.mark.parametrize("mutate,code", [
    (lambda m: m.pop("messageId"), "INVALID_MESSAGE"),
    (lambda m: m.update(messageType="Order Created"), "INVALID_MESSAGE"),
    (lambda m: m.update(schemaVersion=2), "UNSUPPORTED_SCHEMA_VERSION"),
    (lambda m: m.update(schemaVersion=True), "INVALID_MESSAGE"),
    (lambda m: m.update(occurredAt="2026-12-09T10:00:00+02:00"), "INVALID_MESSAGE"),
    (lambda m: m.update(payload=[1, 2]), "INVALID_MESSAGE"),
])
def test_invalid_messages_are_rejected_with_a_code_and_broker_keeps_working(core, mutate, code):
    raw = new_message("order.created", {"orderId": "A"}).to_dict()
    mutate(raw)
    with pytest.raises(InvalidMessage) as err:
        core.publish(raw)
    assert err.value.code == code
    assert core.stats()["rejected"] == 1
    assert core.publish(new_message("order.created", {"orderId": "B"}))[0] == "accepted"


def test_unknown_fields_are_ignored_for_forward_compatibility(core):
    raw = new_message("order.created", {"orderId": "A"}).to_dict()
    raw["priority"] = "high"
    assert core.publish(raw)[0] == "accepted"


# ------------------------------------------------------------------ rutare: multicast, unicast, subiecte
def test_routing_by_message_type_and_multicast_to_all_subscribers(core):
    a, _ = subscribe(core, "a", ["order.created"])
    b, _ = subscribe(core, "b", ["order.created", "invoice.issued"])
    c, _ = subscribe(core, "c", ["invoice.issued"])
    core.publish(new_message("order.created", {"n": 1}))
    core.publish(new_message("invoice.issued", {"n": 2}))
    assert a.wait(1) == [{"n": 1}]
    assert sorted(x["n"] for x in b.wait(2)) == [1, 2]
    assert c.wait(1) == [{"n": 2}]
    time.sleep(0.1)
    assert len(a.items) == 1 and len(c.items) == 1  # fiecare primește doar subiectele lui


def test_unicast_goes_only_to_the_named_receiver(core):
    a, _ = subscribe(core, "a", ["order.created"])
    b, _ = subscribe(core, "b", ["order.created"])
    core.publish(new_message("order.created", {"n": 1}), to="b")
    assert b.wait(1) == [{"n": 1}]
    time.sleep(0.1)
    assert a.items == []
    with pytest.raises(InvalidMessage) as err:
        core.publish(new_message("order.created", {}), to="nobody")
    assert err.value.code == "UNKNOWN_RECEIVER"


def test_message_without_subscribers_waits_for_the_first_subscriber(core):
    core.publish(new_message("report.ready", {"n": 1}))
    assert core.stats()["unrouted"] == {"report.ready": 1}
    late, _ = subscribe(core, "late", ["report.ready"])
    assert late.wait(1) == [{"n": 1}]
    assert core.stats()["unrouted"] == {}


def test_duplicate_publish_is_accepted_once(core):
    inbox, _ = subscribe(core, "a", ["order.created"])
    message = new_message("order.created", {"n": 1})
    assert core.publish(message)[0] == "accepted"
    assert core.publish(message.to_dict())[0] == "duplicate"  # sender-ul a repetat după un timeout
    inbox.wait(1)
    time.sleep(0.1)
    assert len(inbox.items) == 1


def test_fifo_order_per_subscriber(core):
    inbox, _ = subscribe(core, "a", ["order.created"])
    for n in range(20):
        core.publish(new_message("order.created", {"n": n}))
    assert [p["n"] for p in inbox.wait(20)] == list(range(20))


# ------------------------------------------------------------------ politici de livrare
def test_missing_ack_is_redelivered_then_dead_lettered_after_max_attempts(core):
    inbox, _ = subscribe(core, "a", ["order.created"], auto_ack=False)
    message = new_message("order.created", {"n": 1})
    core.publish(message)
    inbox.wait(3, timeout=3)
    assert [attempt for _, attempt in inbox.items] == [1, 2, 3]  # relivrare după ack_timeout
    deadline = time.monotonic() + 2
    while not core.dead_letters() and time.monotonic() < deadline:
        time.sleep(0.05)
    dead = core.dead_letters()
    assert dead[0]["messageId"] == message.message_id and dead[0]["errorCode"] == "MAX_ATTEMPTS_EXCEEDED"
    assert core.stats()["stored"] == 0  # nu se repetă la infinit


def test_permanent_nack_goes_to_dead_letter_and_transient_nack_is_redelivered(core):
    inbox, _ = subscribe(core, "a", ["order.created"], auto_ack=False)
    bad, ok = new_message("order.created", {"bad": True}), new_message("order.created", {"bad": False})
    core.publish(bad)
    core.publish(ok)
    inbox.wait(2)
    assert core.nack("a", bad.message_id, permanent=True, reason="payload neprelucrabil")
    assert core.nack("a", ok.message_id, permanent=False)
    inbox.wait(3)
    assert inbox.items[2][0].message_id == ok.message_id and inbox.items[2][1] == 2
    core.ack("a", ok.message_id)
    assert [d["errorCode"] for d in core.dead_letters()] == ["REJECTED_BY_RECEIVER"]


def test_disconnected_subscriber_keeps_its_messages_and_gets_inflight_ones_back(core):
    first, session = subscribe(core, "a", ["order.created"], auto_ack=False)
    core.publish(new_message("order.created", {"n": 1}))
    first.wait(1)
    core.disconnect("a", session)  # a căzut înainte de ACK
    core.publish(new_message("order.created", {"n": 2}))  # publicat cât e deconectat
    again, _ = subscribe(core, "a", ["order.created"])
    assert [p["n"] for p in again.wait(2)] == [1, 2]


def test_delivery_failure_disconnects_subscriber_and_message_is_not_lost(core):
    broken, _ = subscribe(core, "a", ["order.created"], fail=True)
    core.publish(new_message("order.created", {"n": 1}))
    time.sleep(0.2)
    assert core.stats()["subscribers"]["a"]["connected"] is False
    fixed, _ = subscribe(core, "a", ["order.created"])
    assert fixed.wait(1) == [{"n": 1}]


def test_concurrent_publishers_lose_nothing(core):
    inbox, _ = subscribe(core, "a", ["order.created"])

    def publish_many(t):
        for n in range(50):
            core.publish(new_message("order.created", {"t": t, "n": n}))

    threads = [threading.Thread(target=publish_many, args=(t,)) for t in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    received = inbox.wait(400, timeout=5)
    assert len(received) == 400 and len({(p["t"], p["n"]) for p in received}) == 400
    for t in range(8):  # ordinea fiecărui publicator se păstrează
        assert [p["n"] for p in received if p["t"] == t] == list(range(50))


# ------------------------------------------------------------------ persistență
def test_persistent_storage_survives_broker_restart(tmp_path):
    path = tmp_path / "broker.jsonl"
    first = BrokerCore(FileJournal(path), logger=quiet()).start()
    inbox, session = subscribe(first, "a", ["order.created"])
    delivered = new_message("order.created", {"n": 1})
    first.publish(delivered)
    inbox.wait(1)
    time.sleep(0.1)
    first.disconnect("a", session)  # receptorul se deconectează; mesajele următoare îl așteaptă
    for n in (2, 3):
        first.publish(new_message("order.created", {"n": n}))
    first.publish(new_message("report.ready", {"n": 4}))  # fără abonați
    first.publish(delivered)
    first.stop()  # agentul „cade”

    second = BrokerCore(FileJournal(path), logger=quiet()).start()
    try:
        stats = second.stats()
        assert stats["subscribers"]["a"]["pending"] == 2 and stats["unrouted"] == {"report.ready": 1}
        assert second.publish(delivered)[0] == "duplicate"  # deduplicarea supraviețuiește repornirii
        again, _ = subscribe(second, "a", ["order.created"])
        assert [p["n"] for p in again.wait(2)] == [2, 3]  # mesajul confirmat (1) nu se mai livrează
    finally:
        second.stop()


def test_corrupt_last_journal_line_is_skipped(tmp_path):
    path = tmp_path / "broker.jsonl"
    first = BrokerCore(FileJournal(path), logger=quiet())
    first.publish(new_message("order.created", {"n": 1}))
    first.stop()
    with open(path, "a", encoding="utf-8") as handle:
        handle.write('{"t":"pub","m":{"messageId"')  # cădere în mijlocul scrierii
    journal = FileJournal(path)
    second = BrokerCore(journal, logger=quiet())
    assert second.stats()["unrouted"] == {"order.created": 1} and journal.corrupt_lines == 1
    second.stop()


# ------------------------------------------------------------------ XML
def test_xml_frames_keep_types_and_reject_bad_structure():
    message = new_message("order.created", {"orderId": "A", "amountCents": 1250, "rate": 0.5, "vip": False,
                                            "note": None, "tags": ["x", 2], "nested": {"k": "v"}})
    frame = {"op": "publish", "message": message.to_dict()}
    decoded = xmlcodec.loads(xmlcodec.dumps(frame))
    assert decoded == frame
    assert Message.from_dict(decoded["message"]) == message
    for bad in (b"<frame><op>publish</op>", b"<other/>", b"<frame><n type='int'>x</n></frame>",
                b"<frame><a>1</a><a>2</a></frame>", b"<frame><l type='list'><x/></l></frame>",
                b"<frame><n type='weird'>1</n></frame>"):
        with pytest.raises(xmlcodec.XmlFrameError):
            xmlcodec.loads(bad)
