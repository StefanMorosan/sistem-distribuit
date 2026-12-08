"""Păstrarea mesajelor primite de agent.

- Metoda transientă (`MemoryJournal`): mesajele trăiesc doar în colecțiile din memorie ale nucleului
  (dicționare și `collections.deque`, protejate de un lock). La repornire se pierd.
- Metoda persistentă (`FileJournal`): fiecare schimbare de stare (mesaj publicat, abonare, ACK, dead letter)
  este serializată ca o linie JSON într-un jurnal. Scrierea o face un fir de execuție dedicat (writer),
  care primește înregistrările printr-o coadă thread-safe, le scrie în grup și face un singur `fsync`
  pentru tot grupul. Cine publică așteaptă doar confirmarea că înregistrarea lui a ajuns pe disc.
  La pornire, jurnalul este citit și starea este reconstruită (`BrokerCore.restore`).

O linie incompletă la sfârșitul jurnalului (cădere în timpul scrierii) este ignorată, iar restul se încarcă.
"""

from __future__ import annotations

import json
import os
import queue
import threading
from pathlib import Path
from typing import Iterator, Optional


class JournalClosed(RuntimeError):
    pass


class _Waiter:
    __slots__ = ("event", "error")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.error: Optional[BaseException] = None

    def wait(self, timeout: Optional[float] = None) -> None:
        if not self.event.wait(timeout):
            raise TimeoutError("jurnalul nu a confirmat scrierea la timp")
        if self.error is not None:
            raise self.error


class MemoryJournal:
    """Varianta transientă: nu scrie nimic. Starea este doar în memorie."""

    persistent = False

    def append(self, record: dict) -> _Waiter:
        waiter = _Waiter()
        waiter.event.set()
        return waiter

    def records(self) -> Iterator[dict]:
        return iter(())

    def close(self) -> None:
        pass


class FileJournal:
    """Varianta persistentă: jurnal JSON Lines, scris asincron de un fir dedicat, cu fsync pe grup."""

    persistent = True

    def __init__(self, path: str | os.PathLike, fsync: bool = True) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fsync = fsync
        self.corrupt_lines = 0
        self._queue: "queue.Queue[Optional[tuple[str, _Waiter]]]" = queue.Queue()
        self._closed = False
        self._lock = threading.Lock()
        self._file = open(self.path, "a", encoding="utf-8")
        self._writer = threading.Thread(target=self._run, name="journal-writer", daemon=True)
        self._writer.start()

    def records(self) -> Iterator[dict]:
        """Citește jurnalul existent (se apelează înainte de primele scrieri noi)."""
        if not self.path.exists():
            return
        with open(self.path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    self.corrupt_lines += 1
                    continue
                if isinstance(record, dict):
                    yield record

    def append(self, record: dict) -> _Waiter:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        waiter = _Waiter()
        with self._lock:
            if self._closed:
                raise JournalClosed("jurnalul este închis")
            self._queue.put((line, waiter))
        return waiter

    def _run(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            batch = [item]
            stop = False
            while True:  # tot ce s-a adunat între timp intră în același grup
                try:
                    nxt = self._queue.get_nowait()
                except queue.Empty:
                    break
                if nxt is None:
                    stop = True
                    break
                batch.append(nxt)
            error: Optional[BaseException] = None
            try:
                self._file.write("".join(line + "\n" for line, _ in batch))
                self._file.flush()
                if self.fsync:
                    os.fsync(self._file.fileno())
            except OSError as exc:  # discul este plin, de exemplu: publicatorii primesc eroarea
                error = exc
            for _, waiter in batch:
                waiter.error = error
                waiter.event.set()
            if stop:
                return

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._queue.put(None)
        self._writer.join(timeout=5)
        self._file.close()
