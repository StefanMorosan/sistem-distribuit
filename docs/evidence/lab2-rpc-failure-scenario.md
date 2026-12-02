# Dovada scenariilor de eșec — increment 2

Scenariul critic: **răspunsul se pierde după efectuarea operației la distanță.**

Reproducere: `python scripts/run_rpc_failure_scenario.py` (aproximativ 10 s). Ieșirea completă, cu log-uri JSON ale tuturor componentelor, este în `lab2-rpc-failure-scenario.log`.

Serviciile rulează cu uvicorn pe `127.0.0.1`, pe porturi libere, cu HTTP și timeout-uri reale. Doar ceasul broker-ului este simulat, ca să nu așteptăm în timp real visibility timeout-ul și backoff-ul broker-ului. Politica RPC: 3 încercări, timeout de 0,5 s per încercare, backoff 0,1–0,2 s cu jitter, deadline total de 4 s.

## Scenariul A — răspunsul plății se pierde după commit (soluția adoptată)

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | Comanda creată prin `POST /v1/orders` (`corr-A`), status `accepted`; mesajul `order.submitted` în broker, `ready`; 0 plăți. |
| **Acțiune de injectare** | `FaultInjector.response_delay_s = 2.0`: Payment Service face commit și întârzie răspunsul 2 s. Timeout-ul încercării este 0,5 s. |
| **Comportament observat** | Încercarea 1: `rpc_attempt` cu `PAYMENT_TIMEOUT`, `outcomeKnown=false`, după ~500 ms. Serverul logase deja `payment_processed: captured`. Încercarea 2, cu aceeași cheie: `payment_replayed`, `201`, `replayed=true`. |
| **Mecanism de recuperare** | Retry în deadline cu aceeași `Idempotency-Key` (`pay-{orderId}`). Serverul întoarce rezultatul memorat, fără o a doua plată. |
| **Stare finală** | comanda `paid`, mesaj `acked` (o livrare), **`plăți_efectuate=1`**. Worker-ul a terminat în ~0,55 s, fără să aștepte răspunsul întârziat, care se termină pe server după ~2 s (ultimul `http_request` cu `corr-A`). |
| **Garanție obținută** | O comandă produce cel mult o plată, chiar dacă răspunsul se pierde și apelul se repetă. |
| **Ce nu acoperă** | Un serviciu extern care nu implementează idempotența. Pierderea bazei `payments.db`, care conține memoria cheilor. |

`correlationId=corr-A` apare în log-urile tuturor componentelor: `order-api` → `payment-client` → `payment-service` → `payment-worker`.

## Scenariul B — același eșec, fără cheie stabilă (comparație)

| Element | Descriere |
|---------|-----------|
| **Acțiune** | Aceeași întârziere după commit; clientul naiv trimite o cheie nouă (UUID) la fiecare încercare. |
| **Comportament observat** | Încercarea 1: timeout; încercarea 2: `201`. |
| **Stare finală** | **`plăți_efectuate_pentru_ORD-naive=2`**. |
| **Concluzie** | Retry-ul unui POST fără cheie stabilă transformă o pierdere de răspuns într-o plată dublă. Aceasta justifică decizia 2 din ADR-0002. |

## Scenariul C — dependență lentă, deadline expirat înainte de commit

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | Comandă nouă (`corr-C`), 0 plăți. Bugetul worker-ului: 0,6 s. |
| **Acțiune de injectare** | `latency_s = 1.5`: serviciul procesează 1,5 s **înainte** de commit. |
| **Comportament observat** | Încercarea 1: timeout la 0,5 s. Încercarea 2: `409 IDEMPOTENCY_KEY_IN_PROGRESS` (prima cerere încă rulează). Reconcilierea nu mai are buget și întoarce `unknown`, cu `DEADLINE_EXCEEDED`. Worker-ul face NACK tranzitoriu: `PAYMENT_OUTCOME_UNKNOWN`. Pe server, după 1,5 s: `payment_aborted`, `not_executed`, `DEADLINE_EXCEEDED`; rezervarea este eliberată. |
| **Mecanism de recuperare** | Deadline propagat în `X-Timeout-Ms` și verificat înainte de commit (anulare cooperativă). Broker-ul redă mesajul după backoff, cu aceeași cheie. |
| **Stare finală** | După prima livrare: comanda `accepted`, **0 plăți**. După redare: `paid`, mesaj `acked` (2 livrări), **1 plată**. |
| **Garanție obținută** | Worker-ul nu așteaptă peste deadline. Serverul nu execută o operație pe care nimeni nu o mai așteaptă. Rezultatul necunoscut nu este raportat nici ca succes, nici ca eșec. |
| **Ce nu acoperă** | Fereastra foarte mică dintre verificarea deadline-ului și commit (ADR-0002, limita cunoscută). |

## Scenariul D — serviciul indisponibil pe durata unei livrări

| Element | Descriere |
|---------|-----------|
| **Acțiune** | Următoarele 4 cereri primesc `503 SERVICE_UNAVAILABLE` + `Retry-After`. |
| **Comportament observat** | Livrarea 1: 3 încercări RPC, toate 503. Operația este sigur neefectuată, deci nu se face reconciliere. NACK cu `PAYMENT_SERVICE_UNAVAILABLE`. Livrarea 2: încă un 503, apoi `201`. |
| **Stare finală** | comanda `paid`, 2 livrări, 1 plată. |
| **Garanție obținută** | Retry finit pe două niveluri: client (în deadline) și broker (`SDS_MAX_ATTEMPTS`, apoi dead letter, iar API-ul raportează `needs_reconciliation`; vezi `test_exhausted_attempts_dead_letter_and_api_reports_needs_reconciliation`). |
| **Ce nu acoperă** | Circuit breaker: worker-ul continuă să încerce un serviciu căzut. Este subiectul increment-ului 3. |

## Scenariul E — toate răspunsurile pierdute: fallback prin reconciliere

| Element | Descriere |
|---------|-----------|
| **Acțiune** | Primele 3 răspunsuri POST (commit-ul și două replay-uri) sunt întârziate 1 s, peste timeout-ul de 0,5 s. |
| **Comportament observat** | 3 × `PAYMENT_TIMEOUT`, apoi `GET /v1/payments/{key}` → `200`, `rpc_reconciliation: captured`. |
| **Stare finală** | comanda `paid` la prima livrare, 1 plată. |
| **Garanție obținută** | Epuizarea încercărilor nu este confundată cu eșecul: clientul întreabă starea în loc să ghicească. |

## Scenariul F — clientul extern pierde răspunsul la `POST /v1/orders`

| Element | Descriere |
|---------|-----------|
| **Acțiune** | Clientul repetă `POST /v1/orders` cu același `Idempotency-Key` și alt `X-Correlation-ID`. |
| **Comportament observat** | `202` + `Idempotent-Replayed: true`, **același `orderId`**, `correlationId` original (`corr-F`). |
| **Stare finală** | O comandă, **un singur eveniment** în broker (`messageId` derivat din `orderId`). |

## Teste automate care susțin dovezile

- `tests/test_rpc_failure_scenarios.py`: scenariile cap la cap în proces, inclusiv căderea worker-ului după plată și înainte de înregistrarea locală, dead letter, respingere permanentă și mesaje din lab1 fără `currency`.
- `tests/test_real_network.py`: aceleași mecanisme cu uvicorn și timeout-uri reale, inclusiv worker-ul real (`run_worker`) oprit prin anulare.
- `tests/test_payment_client.py`, `tests/test_payment_service.py`, `tests/test_order_api.py`: politica de retry, deadline, anulare, idempotență, outbox.
- `tests/test_http_contracts.py`: codul respectă contractele; modificările incompatibile sunt detectate.

Comanda: `python -m pytest -q` (134 de teste; cele cu rețea reală pot fi excluse cu `-m "not network"`).
