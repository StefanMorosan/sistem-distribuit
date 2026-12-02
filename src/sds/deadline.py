"""Deadline și anulare cooperativă pentru apelurile la distanță (increment 2).

Deadline-ul este un buget de timp, nu un timeout per încercare. Toate încercările unui apel (inclusiv
pauzele de backoff) consumă din același buget. La fiecare hop, bugetul rămas este propagat în antetul
`X-Timeout-Ms` (durată relativă, ca `grpc-timeout`), nu ca oră absolută: astfel nu depindem de
sincronizarea ceasurilor dintre mașini. Prețul: timpul petrecut în rețea nu este scăzut, deci
serverul vede un buget ușor mai mare decât cel real (limită documentată în ADR-0002).
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional

TIMEOUT_HEADER = "X-Timeout-Ms"
MAX_TIMEOUT_MS = 60_000


class Deadline:
    def __init__(self, timeout_s: float, *, clock: Callable[[], float] = time.monotonic) -> None:
        if timeout_s < 0:
            raise ValueError("timeout_s nu poate fi negativ")
        self._clock = clock
        self._expires_at = clock() + timeout_s

    def remaining(self) -> float:
        return max(0.0, self._expires_at - self._clock())

    @property
    def expired(self) -> bool:
        return self.remaining() <= 0.0

    def header_value(self, cap_s: Optional[float] = None) -> str:
        """Bugetul rămas (eventual plafonat la `cap_s`), în milisecunde întregi, pentru antetul X-Timeout-Ms."""
        budget = self.remaining() if cap_s is None else min(self.remaining(), cap_s)
        return str(int(budget * 1000))

    @classmethod
    def from_header(cls, value: Optional[str], *, clock: Callable[[], float] = time.monotonic) -> Optional["Deadline"]:
        """None dacă antetul lipsește. ValueError dacă nu este un întreg în [0, MAX_TIMEOUT_MS]."""
        if value is None:
            return None
        value = value.strip()
        if not value.isdigit():
            raise ValueError(f"{TIMEOUT_HEADER} trebuie să fie un număr întreg de milisecunde")
        ms = int(value)
        if ms > MAX_TIMEOUT_MS:
            raise ValueError(f"{TIMEOUT_HEADER} nu poate depăși {MAX_TIMEOUT_MS} ms")
        return cls(ms / 1000, clock=clock)


class CancelToken:
    """Anulare cooperativă: cine apelează `cancel()` cere oprirea; codul care lucrează verifică `cancelled`
    între pași (înainte de o nouă încercare, înainte de backoff). Cererea aflată deja în zbor nu este
    întreruptă instantaneu: ea se termină cel târziu la timeout-ul încercării curente."""

    def __init__(self) -> None:
        self._event = threading.Event()

    def cancel(self) -> None:
        self._event.set()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def wait(self, seconds: float) -> bool:
        """Așteaptă `seconds` sau până la anulare. Returnează True dacă a fost anulat."""
        return self._event.wait(max(0.0, seconds))
