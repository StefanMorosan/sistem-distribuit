# Dovezi increment 4: sistemul containerizat sub eșecuri

Scenariul critic: **se injectează latență, indisponibilitatea unui serviciu sau saturarea unui worker.** Pentru fiecare caz: cum se observă (health, log-uri, `trace.py`), cum se recuperează și cu ce garanție.

Reproducere:

```bash
python scripts/generate_secrets.py
python scripts/run_container_scenarios.py      # ~2 minute: pornește compose, rulează A, B, C, oprește cu down -v
```

Ieșirea completă a rulării de mai jos este în `lab4-container-scenarios.log`. Fiecare pas afișează comanda `docker compose` folosită; sunt aceleași comenzi ca în `docs/runbook.md`.

**Mediul rulării.** Docker 29.9, Compose 5.7, Linux, 2 CPU. Docker Hub nu era accesibil din mediul de test, așa că imaginea de bază a fost construită local: Python 3.13 cu exact pachetele din `requirements.txt`, plus un Redis 7 local. Am folosit variabilele `PYTHON_BASE_IMAGE` și `REDIS_IMAGE` din `compose.yaml`. `Dockerfile`-ul și `compose.yaml` sunt cele din repository. Pe o mașină cu acces la Docker Hub, implicitele sunt `python:3.13-slim` și `redis:7-alpine`.

## Pornire

`docker compose up -d --build --wait`: cele 6 servicii au devenit `healthy` în **13,2 s**. Ordinea a fost impusă de `depends_on: service_healthy`: Redis și instanțele Order API înaintea gateway-ului, Payment Service înaintea worker-ului.

## Scenariul A: latență de 800 ms injectată în order-api-1, sub încărcare

8 utilizatori virtuali, citiri care nu pot fi servite din cache (fiecare cerere ajunge la o instanță).

| Element | Observat |
|---------|----------|
| **Stare inițială** | 6 containere `healthy`, circuite b1 și b2 `closed`. Referință: p50 27,9 ms, p95 61,9 ms, p99 86,1 ms. |
| **Injectare** | `B1_FAULT_LATENCY_MS=800 docker compose up -d --wait order-api-1`: containerul este recreat cu latență la fiecare GET. |
| **Comportament observat** | order-api-1 rămâne **`healthy`**: este viu și are bazele de date, doar e lent. Gateway-ul îl ocolește: 11 încercări depășesc timeout-ul și sunt reîncercate pe b2, iar circuitul b1 se deschide. Sub încărcare: 100% succes, **p50 32,6 ms**, p95 64,4 ms, p99 485,7 ms. Coada p99 vine din cererile prinse înainte de deschiderea circuitului și din probele half-open. |
| **Recuperare** | `docker compose up -d --wait order-api-1` (configurația implicită), apoi proba half-open după 5 s. |
| **Stare finală** | circuitul b1 din nou `closed`; p99 103,3 ms. |
| **Garanție** | o instanță lentă nu blochează clienții; latența unei cereri afectate este limitată de timeout-ul încercării (0,5 s) plus încercarea pe altă instanță. |
| **Ce nu acoperă** | readiness-ul **nu** detectează lentoarea, deci platforma nu scoate singură instanța. Doar gateway-ul o ocolește, pe baza eșecurilor observate. |

## Scenariul B: Payment Service indisponibil

| Element | Observat |
|---------|----------|
| **Stare inițială** | worker `ready`, backlog 0. |
| **Injectare** | `docker compose stop payment-service`, apoi 10 comenzi prin gateway (`corr-b-0` … `corr-b-9`). |
| **Comportament observat** | Toate cele 10 comenzi primesc **202**: intrarea în sistem nu depinde de plăți. Prima livrare: 3 încercări `PAYMENT_SERVICE_UNREACHABLE`, circuitul către plăți se deschide, worker-ul face **pauză**. Readiness-ul worker-ului este `degraded` (`paymentService: down`), cu backlog `ready: 10, dead: 0`. Containerul rămâne `healthy`: nu este repornit inutil. Comenzile rămân `accepted`, fără să fie raportate ca eșuate. |
| **Recuperare** | `docker compose start payment-service`. Prima probă half-open a venit cât serviciul încă pornea și a redeschis circuitul (`half_open->open`); a doua a reușit. |
| **Stare finală** | la **2,9 s** după repornire, toate cele 10 comenzi sunt `paid`; backlog 0, **dead letter 0**, worker `ready`. |
| **Garanție** | o pană a unei dependențe nu pierde comenzi și nu le trimite în dead letter: mesajele așteaptă în broker, iar worker-ul nu consumă încercări de livrare cât timp circuitul e deschis. |
| **Ce nu acoperă** | o pană mai lungă decât retenția broker-ului (nelimitată aici) sau pierderea volumului `orders-data`. |

Diagnostic pentru o comandă din acest scenariu, din log-urile tuturor containerelor:

```
$ docker compose logs --no-log-prefix | python scripts/trace.py corr-b-0
14 evenimente, componente: gateway, order-api, payment-service, payment-worker

20:08:38.191  INFO    order-api        order_accepted             ORD-05ccdf550cf7
20:08:38.194  INFO    gateway          gateway_request            202          7.3ms   backend=b2 cache=BYPASS
20:08:38.383  WARNING payment-worker   rpc_attempt                retry        2.3ms ERR=PAYMENT_SERVICE_UNREACHABLE attempt=1
20:08:38.497  WARNING payment-worker   rpc_attempt                retry        1.8ms ERR=PAYMENT_SERVICE_UNREACHABLE attempt=2
20:08:38.757  WARNING payment-worker   rpc_attempt                exhausted    1.9ms ERR=PAYMENT_SERVICE_UNREACHABLE attempt=3
20:08:38.758  WARNING payment-worker   effect_failed_transient    retry_scheduled:retry  ERR=PAYMENT_SERVICE_UNAVAILABLE
20:08:49.662  INFO    payment-service  payment_processed          captured     3.8ms
20:08:49.663  INFO    payment-worker   rpc_attempt                captured     6.0ms  attempt=1
20:08:49.665  INFO    payment-worker   cache_invalidated          ORD-05ccdf550cf7
20:08:49.665  INFO    payment-worker   message_processed          applied:attempt=2
```

(Extras; lista completă, cu toate cele 14 evenimente, este în log.) Se vede întreaga poveste a comenzii: acceptată la 20:08:38, plata imposibilă (3 încercări, apoi NACK), pauză de 11 s, plată reușită la a doua livrare, cache invalidat.

## Scenariul C: worker saturat (fiecare plată durează 1 s)

| Element | Observat |
|---------|----------|
| **Stare inițială** | 1 worker, backlog 0. |
| **Injectare** | `PAYMENT_FAULT_LATENCY_MS=1000 docker compose up -d --wait payment-service`, apoi 60 de comenzi deodată. |
| **Comportament observat** | Backlog-ul (`backlog.ready` din readiness-ul worker-ului) scade lent: 58 → 46 în 13 s. Debitul este de **~0,93 comenzi/s**, adică limita unui worker care plătește secvențial câte 1 s. |
| **Recuperare** | `docker compose up -d --wait --no-deps --scale payment-worker=4 payment-worker`: 4 worker-i consumă din același broker. |
| **Stare finală** | backlog 24 → 0 în ~6 s; restul de 31 de comenzi plătite cu **~3,67 comenzi/s** (de ~4 ori mai mult). Toate cele 60 sunt `paid`. În `payments.db`: **285 de plăți pentru 285 de comenzi distincte**, deci nicio plată dublă cu 4 worker-i în paralel. |
| **Garanție** | worker-ii se scalează orizontal fără coordonare suplimentară: lease-ul atomic din broker (ADR-0001) și cheia de idempotență a plății (ADR-0002) împiedică dublarea efectului. |
| **Ce nu acoperă** | scalarea este manuală (nu există autoscaling după backlog), iar broker-ul SQLite rămâne pe o singură gazdă. Cu mult mai mulți worker-i, scrierile în SQLite devin limita. |

## Verificarea din CI, reprodusă local

Pașii jobului `containers` din `.github/workflows/ci.yml` au fost rulați local, cu același rezultat:

- `docker compose build`;
- `up --wait`;
- `smoke_test.py`: toate verificările au trecut;
- `stop order-api-1`, apoi din nou `smoke_test.py`: toate au trecut. Patru încercări `UPSTREAM_UNREACHABLE` au fost reîncercate pe b2;
- `start order-api-1`;
- `down -v`.

Jobul `test` (Python 3.11 și 3.13) a fost reprodus cu ambele versiuni: 224 de teste trec pe fiecare. Pipeline-ul în sine rulează doar după ce fișierul ajunge pe GitHub.
