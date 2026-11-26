# Dovada scenariului de eșec — increment 1

Scenariul critic: **consumatorul cade după realizarea efectului local, dar înainte de ACK.**

Reproducere: `python scripts/run_failure_scenario.py`. Ieșirea completă, cu loguri JSON, este în `lab1-failure-scenario.log`.

## Scenariul A — cu deduplicare (soluția adoptată)

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | `msg-1` (`correlationId=corr-42`, `orderId=ORD-1`) publicat, status `ready`, zero efecte. |
| **Acțiune de injectare** | `after_effect` ridică `SimulatedCrash` după `apply_once` și înainte de `ack`. |
| **Comportament observat** | Imediat după cădere: status `leased`, `attempts=1`, `efecte_pentru_ORD-1=1`. ACK-ul nu a ajuns. |
| **Mecanism de recuperare** | Visibility timeout (10 s, simulat) expiră; broker-ul redă mesajul cu `attempt=2`. `apply_once` întoarce `False` (cheia `msg-1` există deja). |
| **Stare finală** | status `acked`, `attempts=2`, `efecte_pentru_ORD-1=1`. Rezultat: `duplicate_ignored:attempt=2`. |
| **Garanție obținută** | Un mesaj produce cel mult un efect local, chiar dacă este livrat de mai multe ori. |
| **Ce nu acoperă** | Două mesaje diferite pentru aceeași comandă de business. Consumatori concurenți pe mai multe instanțe. Căderea bazei efectului în mijlocul tranzacției SQLite (tranzacția este atomică, dar nu este testată pe sisteme reale). |

## Scenariul B — fără deduplicare (comparație)

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | Identică cu scenariul A. |
| **Acțiune** | Identică cu scenariul A, cu `NaiveOrderStore`. |
| **Comportament observat** | La redare, `applied:attempt=2`. `efecte_pentru_ORD-1=2`. |
| **Concluzie** | Fără cheie de idempotență, scenariul critic produce o comandă duplicată. Aceasta justifică ADR-0001. |

## Scenariul C — mesaj neprocesabil

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | Mesaj cu `schemaVersion=2`, publicat direct în broker. |
| **Acțiune** | Consumatorul v1 îl primește. |
| **Comportament observat** | `rejected_dead_letter`, cod `UNSUPPORTED_SCHEMA_VERSION`, `attempts=1`. Niciun retry. |
| **Mecanism de recuperare** | Dead letter queue. Mesajul rămâne în tabelă pentru inspecție. |
| **Stare finală** | status `dead`. |
| **Garanție obținută** | Un mesaj neprocesabil nu este repetat la infinit. |

## Scenariul D — eroare tranzitorie permanentă

| Element | Descriere |
|---------|-----------|
| **Stare inițială** | Mesaj valid, `max_attempts=3`. |
| **Acțiune** | Baza efectului eșuează la fiecare apel (`FlakyStore`, simulat). |
| **Comportament observat** | Încercările 1 și 2: `retry_scheduled`, cu `not_before` în viitor (backoff cu jitter). Încercarea 3: `rejected_dead_letter` (`attempts=3` = limita). |
| **Mecanism de recuperare** | Retry limitat; apoi dead letter. |
| **Stare finală** | status `dead`, `last_error=EFFECT_TEMPORARILY_UNAVAILABLE`, `efecte=0`. |
| **Garanție obținută** | Retry-ul este finit. Niciun efect parțial nu este înregistrat. |
| **Ce nu acoperă** | Circuit breaker și limitarea concurenței: sunt în increment-ul 3. |

## Teste automate care susțin dovezile

- `tests/test_failure_scenarios.py`: scenariile A, B și cădere înainte de efect.
- `tests/test_broker.py`: lease expirat, fencing al ACK-ului tardiv, backoff plafonat, încercări epuizate.
- `tests/test_consumer.py`: mesaj otrăvit, eroare tranzitorie, corelarea în log-uri.

Comanda: `python -m pytest -q` (49 de teste).
