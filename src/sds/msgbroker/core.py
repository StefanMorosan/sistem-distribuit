"""Nucleul agentului de mesaje, independent de transport (socket-uri sau gRPC).

Responsabilități (tabelul din enunț):
- primirea mesajelor: `publish` validează envelope-ul și îl înregistrează;
- determinarea destinatarilor și rutarea: subiectul mesajului este `messageType`; fiecare abonat la subiect
  primește propria copie (Publisher/Subscriber); un mesaj fără abonați așteaptă în `unrouted` până apare
  primul abonat la subiectul lui;
- tratarea diferențelor dintre interfețe: transporturile traduc din formatul lor (JSON pe socket, proto pe gRPC)
  în `Message`; nucleul nu știe prin ce transport a venit mesajul;
- transmiterea mesajelor: firele de livrare (work jobs) iau mesajele din cozile abonaților și le trimit.

Politici de livrare:
- at-least-once: un mesaj livrat rămâne „în zbor” până la ACK; fără ACK în `ack_timeout` se relivrează;
- un abonat deconectat nu pierde mesaje: abonarea este durabilă, mesajele îl așteaptă;
- cel mult `max_attempts` livrări; după aceea mesajul ajunge în dead letter (nu se reîncearcă la infinit);
- NACK permanent = dead letter imediat; NACK temporar = relivrare, cu încercarea numărată;
- mesaj invalid = refuzat la publicare cu un cod de eroare; agentul nu cade;
- publicare duplicată (același messageId) = acceptată o singură dată, răspuns `duplicate`.

Unicast și multicast (la nivel de aplicație, peste TCP sau gRPC):
- multicast: mesajul publicat pe un subiect ajunge la TOȚI abonații subiectului (câte o copie fiecăruia);
- unicast: publicarea cu `to=<subscriberId>` livrează mesajul unui singur receptor, cunoscut de agent
  (varianta minimă din enunț: brokerul știe din start adresa receptorului).

Ordinea este FIFO pe abonat, cu excepția relivrărilor, care trec în fața cozii.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Callable, Iterable, Optional

from sds.logs import StructuredLogger
from sds.msgbroker.envelope import InvalidMessage, Message, validate_topic
from sds.msgbroker.storage import MemoryJournal

Deliver = Callable[[Message, int], None]

SUBSCRIBER_ID_MAX = 64
DEDUP_WINDOW = 100_000


@dataclass
class _Subscription:
    subscriber_id: str
    topics: set[str]
    pending: deque = field(default_factory=deque)        # id-uri de mesaj care așteaptă livrarea
    inflight: dict = field(default_factory=dict)         # id -> termenul ACK-ului (time.monotonic)
    attempts: dict = field(default_factory=dict)         # id -> câte livrări au fost
    deliver: Optional[Deliver] = None                    # None = abonat deconectat
    session: int = 0


def validate_subscriber_id(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > SUBSCRIBER_ID_MAX:
        raise InvalidMessage("INVALID_SUBSCRIBER", f"subscriberId trebuie să fie un șir nevid de cel mult {SUBSCRIBER_ID_MAX} caractere")
    return value


class BrokerCore:
    def __init__(
        self,
        journal=None,
        *,
        ack_timeout: float = 5.0,
        max_attempts: int = 5,
        max_inflight: int = 16,
        workers: int = 4,
        logger: Optional[StructuredLogger] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts trebuie să fie cel puțin 1")
        self.journal = journal or MemoryJournal()
        self.ack_timeout = ack_timeout
        self.max_attempts = max_attempts
        self.max_inflight = max_inflight
        self.worker_count = workers
        self.log = logger or StructuredLogger("msg-broker")
        self._clock = clock
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        self._subs: dict[str, _Subscription] = {}
        self._messages: dict[str, Message] = {}
        self._refs: dict[str, int] = {}
        self._unrouted: dict[str, deque] = {}
        self._published: "OrderedDict[str, None]" = OrderedDict()
        self._dead: list[dict] = []
        self._rr = 0
        self._sessions = 0
        self._running = False
        self._threads: list[threading.Thread] = []
        self.counters = {"published": 0, "duplicates": 0, "rejected": 0, "delivered": 0,
                         "redelivered": 0, "acked": 0, "dead": 0}
        self._restore()

    # ---------------------------------------------------------------- pornire / oprire
    def start(self) -> "BrokerCore":
        with self._lock:
            if self._running:
                return self
            self._running = True
        for index in range(self.worker_count):
            thread = threading.Thread(target=self._work, name=f"delivery-{index}", daemon=True)
            thread.start()
            self._threads.append(thread)
        return self

    def stop(self) -> None:
        with self._wake:
            self._running = False
            self._wake.notify_all()
        for thread in self._threads:
            thread.join(timeout=2)
        self._threads.clear()
        self.journal.close()

    # ---------------------------------------------------------------- publicare
    def publish(self, raw: object, to: Optional[str] = None) -> tuple[str, Message]:
        """Primește un mesaj (dict sau Message). Întoarce ('accepted' | 'duplicate', mesaj).

        `to` = unicast către un abonat anume; fără `to` = multicast către abonații subiectului."""
        started = time.perf_counter()
        if to is not None:
            try:
                validate_subscriber_id(to)
            except InvalidMessage as exc:
                self.record_rejection(exc)
                raise
        try:
            message = raw if isinstance(raw, Message) else Message.from_dict(raw)
        except InvalidMessage as exc:
            message_id = raw.get("messageId") if isinstance(raw, dict) and isinstance(raw.get("messageId"), str) else None
            correlation_id = raw.get("correlationId") if isinstance(raw, dict) and isinstance(raw.get("correlationId"), str) else None
            self.record_rejection(exc, message_id, correlation_id)
            raise
        with self._wake:
            if message.message_id in self._published:
                self.counters["duplicates"] += 1
                status = "duplicate"
                waiter = None
            else:
                if to is not None:
                    if to not in self._subs:
                        self.counters["rejected"] += 1
                        raise InvalidMessage("UNKNOWN_RECEIVER", f"receptorul '{to}' nu este cunoscut de agent")
                    targets = [to]
                else:
                    targets = [s.subscriber_id for s in self._subs.values() if message.topic in s.topics]
                waiter = self.journal.append({"t": "pub", "m": message.to_dict(), "subs": targets})
                self._apply_publish(message, targets)
                self.counters["published"] += 1
                status = "accepted"
                self._wake.notify_all()
        if waiter is not None:
            waiter.wait(timeout=10)  # „accepted” se trimite doar după ce mesajul e pe disc (varianta persistentă)
        self.log.event("message.published", correlation_id=message.correlation_id, message_id=message.message_id,
                       result=status, duration_ms=(time.perf_counter() - started) * 1000, topic=message.topic,
                       mode="unicast" if to else "multicast")
        return status, message

    def record_rejection(self, exc: InvalidMessage, message_id: Optional[str] = None,
                         correlation_id: Optional[str] = None) -> None:
        """Un mesaj sau un cadru invalid: se numără și se loghează (fără conținut); agentul merge mai departe."""
        with self._lock:
            self.counters["rejected"] += 1
        self.log.event("message.rejected", level="WARNING", message_id=message_id, correlation_id=correlation_id,
                       result="rejected", error_code=exc.code)

    def _apply_publish(self, message: Message, targets: Iterable[str]) -> None:
        self._remember(message.message_id)
        self._messages[message.message_id] = message
        targets = [t for t in targets if t in self._subs]
        if targets:
            for subscriber_id in targets:
                self._subs[subscriber_id].pending.append(message.message_id)
            self._refs[message.message_id] = len(targets)
        else:
            self._unrouted.setdefault(message.topic, deque()).append(message.message_id)
            self._refs[message.message_id] = 1

    def _remember(self, message_id: str) -> None:
        self._published[message_id] = None
        while len(self._published) > DEDUP_WINDOW:
            self._published.popitem(last=False)

    # ---------------------------------------------------------------- abonare
    def subscribe(self, subscriber_id: str, topics: Iterable[str], deliver: Deliver) -> int:
        """Conectează (sau reconectează) un abonat. Întoarce id-ul sesiunii, folosit la deconectare."""
        validate_subscriber_id(subscriber_id)
        topic_set = {validate_topic(t) for t in topics}
        if not topic_set:
            raise InvalidMessage("INVALID_TOPIC", "lista de subiecte este goală")
        with self._wake:
            sub = self._subs.get(subscriber_id)
            if sub is None or sub.topics != topic_set:
                self.journal.append({"t": "sub", "id": subscriber_id, "topics": sorted(topic_set)})
                self._apply_subscribe(subscriber_id, topic_set)
                sub = self._subs[subscriber_id]
            assigned = self._take_unrouted(sub)
            if assigned:
                self.journal.append({"t": "assign", "sub": subscriber_id, "ids": assigned})
            if sub.deliver is not None:  # o conexiune veche a aceluiași abonat: mesajele ei în zbor se relivrează
                self._return_inflight(sub)
            self._sessions += 1
            sub.session = self._sessions
            sub.deliver = deliver
            self._wake.notify_all()
            session = sub.session
            pending = len(sub.pending)
        self.log.event("subscriber.connected", result="ok", subscriber=subscriber_id, topics=sorted(topic_set),
                       pending=pending)
        return session

    def _apply_subscribe(self, subscriber_id: str, topics: set[str]) -> None:
        sub = self._subs.get(subscriber_id)
        if sub is None:
            self._subs[subscriber_id] = _Subscription(subscriber_id, set(topics))
        else:
            sub.topics = set(topics)  # mesajele deja primite rămân la abonat, chiar dacă și-a schimbat subiectele

    def _take_unrouted(self, sub: _Subscription) -> list[str]:
        assigned: list[str] = []
        for topic in sorted(sub.topics):
            backlog = self._unrouted.pop(topic, None)
            if backlog:
                sub.pending.extend(backlog)
                assigned.extend(backlog)  # referința „unrouted” devine referința abonatului
        return assigned

    def disconnect(self, subscriber_id: str, session: int) -> None:
        with self._wake:
            sub = self._subs.get(subscriber_id)
            if sub is None or sub.session != session or sub.deliver is None:
                return
            sub.deliver = None
            returned = self._return_inflight(sub)
            self._wake.notify_all()
        self.log.event("subscriber.disconnected", result="ok", subscriber=subscriber_id, returned=returned)

    def _return_inflight(self, sub: _Subscription) -> int:
        returned = list(sub.inflight)
        sub.inflight.clear()
        for message_id in reversed(returned):
            sub.pending.appendleft(message_id)
        return len(returned)

    # ---------------------------------------------------------------- confirmări
    def ack(self, subscriber_id: str, message_id: str) -> bool:
        with self._wake:
            sub = self._subs.get(subscriber_id)
            if sub is None:
                return False
            if message_id in sub.inflight:
                del sub.inflight[message_id]
            elif message_id in sub.pending:  # ACK întârziat pentru un mesaj deja pus înapoi în coadă
                sub.pending.remove(message_id)
            else:
                return False
            self.journal.append({"t": "ack", "sub": subscriber_id, "id": message_id})
            sub.attempts.pop(message_id, None)
            self._release(message_id)
            self.counters["acked"] += 1
            self._wake.notify_all()
            message = self._messages.get(message_id)
        self.log.event("message.acked", message_id=message_id, result="acked", subscriber=subscriber_id,
                       correlation_id=message.correlation_id if message else None)
        return True

    def nack(self, subscriber_id: str, message_id: str, permanent: bool = False, reason: str = "") -> bool:
        with self._wake:
            sub = self._subs.get(subscriber_id)
            if sub is None or message_id not in sub.inflight:
                return False
            del sub.inflight[message_id]
            if permanent or sub.attempts.get(message_id, 0) >= self.max_attempts:
                self._dead_letter(sub, message_id, "REJECTED_BY_RECEIVER" if permanent else "MAX_ATTEMPTS_EXCEEDED", reason)
            else:
                sub.pending.appendleft(message_id)
                self.counters["redelivered"] += 1
            self._wake.notify_all()
        return True

    def _release(self, message_id: str) -> None:
        left = self._refs.get(message_id, 0) - 1
        if left <= 0:
            self._refs.pop(message_id, None)
            self._messages.pop(message_id, None)
        else:
            self._refs[message_id] = left

    def _dead_letter(self, sub: _Subscription, message_id: str, code: str, reason: str = "") -> None:
        message = self._messages.get(message_id)
        attempts = sub.attempts.pop(message_id, 0)
        entry = {"subscriberId": sub.subscriber_id, "messageId": message_id,
                 "messageType": message.message_type if message else None,
                 "correlationId": message.correlation_id if message else None,
                 "attempts": attempts, "errorCode": code, "reason": reason[:200]}
        self.journal.append({"t": "dead", **entry})
        self._dead.append(entry)
        self._release(message_id)
        self.counters["dead"] += 1
        self.log.event("message.dead_lettered", level="WARNING", message_id=message_id,
                       correlation_id=entry["correlationId"], result="dead", error_code=code,
                       subscriber=sub.subscriber_id, attempts=attempts)

    # ---------------------------------------------------------------- livrare (work jobs)
    def _work(self) -> None:
        while True:
            with self._wake:
                if not self._running:
                    return
                self._expire_inflight()
                job = self._next_job()
                if job is None:
                    self._wake.wait(timeout=0.05)
                    continue
            sub_id, session, deliver, message, attempt = job
            started = time.perf_counter()
            try:
                deliver(message, attempt)  # în afara lock-ului: un abonat lent nu blochează restul agentului
            except Exception as exc:  # conexiunea abonatului a căzut: mesajul se întoarce în coada lui
                self.log.event("message.delivery_failed", level="WARNING", message_id=message.message_id,
                               correlation_id=message.correlation_id, result="failed",
                               error_code=type(exc).__name__, subscriber=sub_id)
                self.disconnect(sub_id, session)
                continue
            with self._lock:
                self.counters["delivered"] += 1
            self.log.event("message.delivered", message_id=message.message_id, correlation_id=message.correlation_id,
                           result="sent", subscriber=sub_id, attempt=attempt,
                           duration_ms=(time.perf_counter() - started) * 1000)

    def _next_job(self):
        subs = list(self._subs.values())
        if not subs:
            return None
        for offset in range(len(subs)):  # round-robin între abonați, ca unul cu multe mesaje să nu-i blocheze pe ceilalți
            sub = subs[(self._rr + offset) % len(subs)]
            if sub.deliver is None or not sub.pending or len(sub.inflight) >= self.max_inflight:
                continue
            self._rr = (self._rr + offset + 1) % len(subs)
            message_id = sub.pending.popleft()
            message = self._messages.get(message_id)
            if message is None:
                continue
            attempt = sub.attempts.get(message_id, 0) + 1
            sub.attempts[message_id] = attempt
            sub.inflight[message_id] = self._clock() + self.ack_timeout
            return sub.subscriber_id, sub.session, sub.deliver, message, attempt
        return None

    def _expire_inflight(self) -> None:
        now = self._clock()
        for sub in self._subs.values():
            expired = [mid for mid, deadline in sub.inflight.items() if deadline <= now]
            for message_id in expired:
                del sub.inflight[message_id]
                if sub.attempts.get(message_id, 0) >= self.max_attempts:
                    self._dead_letter(sub, message_id, "MAX_ATTEMPTS_EXCEEDED", "fără ACK după ultima livrare")
                else:
                    sub.pending.appendleft(message_id)
                    self.counters["redelivered"] += 1
                    self.log.event("message.redelivery_scheduled", level="WARNING", message_id=message_id,
                                   result="ack_timeout", subscriber=sub.subscriber_id,
                                   attempt=sub.attempts.get(message_id, 0))

    # ---------------------------------------------------------------- reconstrucție din jurnal
    def _restore(self) -> None:
        restored = 0
        for record in self.journal.records():
            kind = record.get("t")
            try:
                if kind == "pub":
                    message = Message.from_dict(record["m"])
                    if message.message_id not in self._published:
                        self._apply_publish(message, record.get("subs", []))
                elif kind == "sub":
                    self._apply_subscribe(record["id"], set(record["topics"]))
                elif kind == "assign":
                    sub = self._subs[record["sub"]]
                    ids = set(record["ids"])
                    for backlog in self._unrouted.values():
                        for message_id in [m for m in backlog if m in ids]:
                            backlog.remove(message_id)
                    sub.pending.extend(m for m in record["ids"] if m in self._messages)
                elif kind == "ack":
                    sub = self._subs.get(record["sub"])
                    if sub is not None and record["id"] in sub.pending:
                        sub.pending.remove(record["id"])
                        self._release(record["id"])
                elif kind == "dead":
                    sub = self._subs.get(record["subscriberId"])
                    if sub is not None and record["messageId"] in sub.pending:
                        sub.pending.remove(record["messageId"])
                        self._release(record["messageId"])
                    self._dead.append({k: v for k, v in record.items() if k != "t"})
                restored += 1
            except (KeyError, TypeError, InvalidMessage):
                continue  # o înregistrare deteriorată nu oprește pornirea
        if restored:
            self.log.event("broker.restored", result="ok", records=restored,
                           pending=sum(len(s.pending) for s in self._subs.values()),
                           unrouted=sum(len(q) for q in self._unrouted.values()))

    # ---------------------------------------------------------------- observabilitate
    def stats(self) -> dict:
        with self._lock:
            return {
                **self.counters,
                "subscribers": {
                    s.subscriber_id: {"topics": sorted(s.topics), "connected": s.deliver is not None,
                                      "pending": len(s.pending), "inflight": len(s.inflight)}
                    for s in self._subs.values()
                },
                "unrouted": {topic: len(q) for topic, q in self._unrouted.items() if q},
                "stored": len(self._messages),
                "deadLetters": len(self._dead),
                "persistent": bool(getattr(self.journal, "persistent", False)),
            }

    def dead_letters(self) -> list[dict]:
        with self._lock:
            return [dict(entry) for entry in self._dead]
