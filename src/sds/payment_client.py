"""Clientul RPC pentru serviciul de plăți (increment 2).

Tratează explicit ambiguitatea rezultatului. După o încercare, clientul se află într-una din stările:
- rezultat sigur: 201/200 (plata `captured` sau `declined`) sau respingere permanentă (4xx de contract);
- operație sigur neefectuată: conexiunea nu s-a stabilit, 503 înainte de efect;
- rezultat NECUNOSCUT: timeout după trimitere, conexiune întreruptă, 504, cheie „în procesare”.

Politica:
- POST se trimite numai cu `Idempotency-Key`; doar datorită ei retry-ul unui POST este sigur;
- retry finit (`max_attempts`), backoff exponențial cu full jitter, numai pentru erori tranzitorii;
- toate încercările și pauzele consumă din același deadline; fiecare încercare propagă bugetul ei în `X-Timeout-Ms`;
- fallback la epuizare: dacă a existat un rezultat necunoscut, clientul interoghează `GET /v1/payments/{key}`
  (reconciliere) în loc să ghicească. Dacă nici atunci nu află, întoarce `unknown`, nu `failed`.

Increment 3: un circuit breaker opțional. Cât timp este deschis, nu se trimite nicio cerere (nici
reconcilierea): rezultatul este `unavailable` cu `CIRCUIT_OPEN` dacă nu a existat nicio încercare
ambiguă, altfel `unknown`. Contează ca eșec al serviciului doar ce indică un serviciu bolnav
(conexiune, timeout, 5xx); un 4xx sau 409 „în procesare” arată un serviciu sănătos.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Callable, Optional

import httpx

from .deadline import TIMEOUT_HEADER, CancelToken, Deadline
from .http_common import CORRELATION_HEADER, IDEMPOTENCY_HEADER, REPLAYED_HEADER
from .logs import StructuredLogger
from .resilience import CircuitBreaker

# Un token greșit este o eroare de configurare, nu o respingere a plății: mesajul nu trebuie trimis în dead
# letter (ar pierde comenzi valide). Rezultatul este `unavailable`, iar circuitul îl tratează ca serviciu bolnav,
# deci worker-ul face pauză până la corectarea configurației (increment 4).
AUTH_ERRORS = frozenset({"UNAUTHORIZED", "FORBIDDEN", "HTTP_401", "HTTP_403"})

# Sub acest buget nu mai pornim o încercare: nu ar avea timp să primească răspuns.
MIN_ATTEMPT_BUDGET_S = 0.05

RESOLVED = frozenset({"captured", "declined"})


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    attempt_timeout_s: float = 2.0
    base_backoff_s: float = 0.2
    max_backoff_s: float = 1.0

    def backoff(self, attempt: int, rng: random.Random) -> float:
        return rng.uniform(0, min(self.max_backoff_s, self.base_backoff_s * (2 ** (attempt - 1))))


@dataclass(frozen=True)
class PaymentOutcome:
    """status:
    - `captured` / `declined`: rezultat sigur, primit de la serviciu;
    - `rejected`: serviciul a respins cererea definitiv (contract), fără efect; retry-ul nu ajută;
    - `unavailable`: sigur neefectuată (serviciul nu a acceptat cererea); poate fi reîncercată mai târziu;
    - `unknown`: plata poate fi efectuată sau nu; se rezolvă repetând cu ACEEAȘI cheie.
    """

    status: str
    attempts: int
    payment: Optional[dict] = None
    ambiguous: bool = False   # cel puțin o încercare a avut rezultat necunoscut
    replayed: bool = False    # rezultatul a venit din memoria de idempotență a serviciului
    reconciled: bool = False  # rezultatul a fost aflat prin GET după epuizarea încercărilor
    error_code: Optional[str] = None

    @property
    def resolved(self) -> bool:
        return self.status in RESOLVED


class PaymentClient:
    def __init__(
        self,
        http: httpx.Client,
        *,
        policy: RetryPolicy = RetryPolicy(),
        logger: Optional[StructuredLogger] = None,
        rng: Optional[random.Random] = None,
        sleep: Optional[Callable[[float], None]] = None,
        breaker: Optional[CircuitBreaker] = None,
        api_token: str = "",
    ) -> None:
        self._http = http
        self.breaker = breaker
        self._auth = {"Authorization": f"Bearer {api_token}"} if api_token else {}
        self._policy = policy
        self._log = logger or StructuredLogger("payment-client")
        self._rng = rng or random.Random()
        self._sleep = sleep

    @classmethod
    def for_url(cls, base_url: str, **kwargs) -> "PaymentClient":
        # trust_env=False: apelul intern nu trebuie să treacă printr-un proxy configurat global în mediu.
        return cls(httpx.Client(base_url=base_url, trust_env=False), **kwargs)

    def close(self) -> None:
        self._http.close()

    # ---------------------------------------------------------------------------------------------- POST
    def charge(
        self,
        *,
        idempotency_key: str,
        order_id: str,
        amount_cents: int,
        currency: str,
        correlation_id: str,
        deadline: Deadline,
        cancel: Optional[CancelToken] = None,
    ) -> PaymentOutcome:
        if not idempotency_key:
            raise ValueError("un POST fără Idempotency-Key nu poate fi reîncercat în siguranță")
        body = {"orderId": order_id, "amountCents": amount_cents, "currency": currency}
        ambiguous = False
        last_error: Optional[str] = None
        attempt = 0

        for attempt in range(1, self._policy.max_attempts + 1):
            if cancel is not None and cancel.cancelled:
                last_error = "CANCELLED"
                attempt -= 1
                break
            budget = deadline.remaining()
            if budget < MIN_ATTEMPT_BUDGET_S:
                last_error = "DEADLINE_EXCEEDED"
                attempt -= 1
                break
            if self.breaker is not None and not self.breaker.allow():
                last_error = "CIRCUIT_OPEN"
                attempt -= 1
                break
            timeout = min(self._policy.attempt_timeout_s, budget)
            headers = {
                IDEMPOTENCY_HEADER: idempotency_key,
                CORRELATION_HEADER: correlation_id,
                TIMEOUT_HEADER: str(int(timeout * 1000)),
                **self._auth,
            }
            started = time.monotonic()
            retryable, maybe_executed, code, outcome = self._attempt(body, headers, timeout, attempt, ambiguous)
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_health(code, outcome)
            if outcome is not None:
                self._log.event("rpc_attempt", correlation_id=correlation_id, request_id=idempotency_key,
                                result=outcome.status, duration_ms=elapsed_ms, attempt=attempt,
                                replayed=outcome.replayed)
                return outcome
            ambiguous = ambiguous or maybe_executed
            last_error = code
            self._log.event("rpc_attempt", level="WARNING", correlation_id=correlation_id,
                            request_id=idempotency_key,
                            result=("retry" if attempt < self._policy.max_attempts else "exhausted") if retryable else "give_up",
                            duration_ms=elapsed_ms, error_code=code, attempt=attempt,
                            outcomeKnown=not maybe_executed)
            if not retryable:
                if code in AUTH_ERRORS:
                    self._log.event("rpc_unauthorized", level="ERROR", correlation_id=correlation_id,
                                    request_id=idempotency_key, result="unavailable", error_code=code)
                    return PaymentOutcome("unavailable", attempt, ambiguous=ambiguous, error_code=code)
                return PaymentOutcome("rejected", attempt, ambiguous=ambiguous, error_code=code)
            if attempt < self._policy.max_attempts:
                pause = min(self._policy.backoff(attempt, self._rng), deadline.remaining())
                if self._wait(pause, cancel):
                    last_error = "CANCELLED"
                    break

        if ambiguous:
            if self.breaker is not None and self.breaker.state == "open":
                return PaymentOutcome("unknown", attempt, ambiguous=True, error_code="CIRCUIT_OPEN")
            return self._reconcile(idempotency_key, correlation_id, deadline, attempt, last_error)
        return PaymentOutcome("unavailable", attempt, error_code=last_error)

    _SICK = frozenset({"PAYMENT_SERVICE_UNREACHABLE", "PAYMENT_TIMEOUT", "PAYMENT_RESPONSE_LOST", "SERVICE_UNAVAILABLE",
                       "OVERLOADED"}) | AUTH_ERRORS

    def _record_health(self, code: Optional[str], outcome: Optional[PaymentOutcome]) -> None:
        if self.breaker is None:
            return
        if outcome is None and code is not None and (code in self._SICK or code.startswith("HTTP_5")
                                                    or code in ("DEADLINE_EXCEEDED", "INTERNAL_ERROR")):
            self.breaker.record_failure()
        else:
            self.breaker.record_success()

    def _attempt(self, body: dict, headers: dict, timeout: float, attempt: int, ambiguous_so_far: bool):
        """Returnează (retryable, maybe_executed, error_code, outcome_final_sau_None)."""
        try:
            resp = self._http.post("/v1/payments", json=body, headers=headers, timeout=timeout)
        except (httpx.ConnectError, httpx.ConnectTimeout):
            return True, False, "PAYMENT_SERVICE_UNREACHABLE", None   # cererea nu a plecat
        except httpx.TimeoutException:
            return True, True, "PAYMENT_TIMEOUT", None                # trimisă, răspuns neprimit
        except httpx.TransportError:
            return True, True, "PAYMENT_RESPONSE_LOST", None          # conexiune întreruptă după trimitere

        if resp.status_code in (200, 201):
            payment = resp.json()
            return False, False, None, PaymentOutcome(
                payment["status"], attempt, payment=payment, ambiguous=ambiguous_so_far,
                replayed=resp.headers.get(REPLAYED_HEADER) == "true",
            )
        code = _error_code(resp)
        if resp.status_code == 409 and code == "IDEMPOTENCY_KEY_IN_PROGRESS":
            return True, True, code, None
        if resp.status_code == 503 or resp.status_code == 429:
            return True, False, code, None
        if resp.status_code in (502, 504) or resp.status_code >= 500:
            # Un 5xx de la un intermediar nu garantează că operația nu s-a efectuat: tratat ca necunoscut.
            return True, True, code, None
        return False, False, code, None  # 400, 404, 409 IDEMPOTENCY_KEY_REUSED, 422: definitiv

    # ---------------------------------------------------------------------------------------------- GET
    def get_payment(self, idempotency_key: str, *, correlation_id: str, deadline: Deadline) -> PaymentOutcome:
        """Interogarea stării: nu are efecte, deci poate fi repetată fără cheie de idempotență."""
        budget = deadline.remaining()
        if budget < MIN_ATTEMPT_BUDGET_S:
            return PaymentOutcome("unknown", 0, ambiguous=True, error_code="DEADLINE_EXCEEDED")
        headers = {CORRELATION_HEADER: correlation_id, TIMEOUT_HEADER: str(int(budget * 1000)), **self._auth}
        try:
            resp = self._http.get(f"/v1/payments/{idempotency_key}", headers=headers, timeout=budget)
        except httpx.TransportError:
            return PaymentOutcome("unknown", 0, ambiguous=True, error_code="RECONCILIATION_FAILED")
        if resp.status_code == 200:
            payment = resp.json()
            return PaymentOutcome(payment["status"], 0, payment=payment, ambiguous=True, reconciled=True)
        if resp.status_code == 404:
            # Serviciul confirmă că nu există nicio plată cu această cheie: sigur neefectuată.
            return PaymentOutcome("unavailable", 0, ambiguous=True, reconciled=True, error_code="PAYMENT_NOT_FOUND")
        return PaymentOutcome("unknown", 0, ambiguous=True, error_code=_error_code(resp))

    def _reconcile(self, key: str, cid: str, deadline: Deadline, attempts: int, last_error: Optional[str]) -> PaymentOutcome:
        found = self.get_payment(key, correlation_id=cid, deadline=deadline)
        self._log.event("rpc_reconciliation", level="INFO" if found.resolved else "WARNING", correlation_id=cid,
                        request_id=key, result=found.status, error_code=found.error_code)
        if found.status in RESOLVED or found.status == "unavailable":
            return PaymentOutcome(found.status, attempts, payment=found.payment, ambiguous=True,
                                  reconciled=True, error_code=found.error_code)
        return PaymentOutcome("unknown", attempts, ambiguous=True, error_code=last_error or found.error_code)

    def _wait(self, seconds: float, cancel: Optional[CancelToken]) -> bool:
        if seconds <= 0:
            return bool(cancel and cancel.cancelled)
        if self._sleep is not None:
            self._sleep(seconds)
            return bool(cancel and cancel.cancelled)
        if cancel is not None:
            return cancel.wait(seconds)
        time.sleep(seconds)
        return False


def _error_code(resp: httpx.Response) -> str:
    try:
        return resp.json()["error"]["code"]
    except Exception:  # noqa: BLE001 - un intermediar poate întoarce orice corp
        return f"HTTP_{resp.status_code}"
