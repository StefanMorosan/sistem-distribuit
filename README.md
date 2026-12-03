# Sistem distribuit rezilient — proiect longitudinal

Același sistem a fost extins în patru incremente:

1. comunicare fiabilă și mesagerie;
2. RPC, contracte și integrare;
3. cache, încărcare și reziliență;
4. **livrare cloud-native și diagnostic** (starea curentă).

## Pornire rapidă (increment 4)

```bash
python scripts/generate_secrets.py            # o singură dată
docker compose up -d --build --wait           # toate cele 6 servicii, până devin healthy
python scripts/smoke_test.py                  # verificare cap la cap prin gateway (http://127.0.0.1:8000)
docker compose down                           # oprire
```

Fără Docker: `python scripts/run_local_stack.py` (Ctrl+C oprește tot). Procedurile complete de pornire, verificare, diagnostic, injectare de eșecuri și oprire sunt în **`docs/runbook.md`**.

## Arhitectura

```
                         ┌──► Redis (cache, TTL după stare) ◄──────── invalidare ─────────┐
                         │                                                                 │
Client ──HTTP──► API Gateway ──least outstanding, timeout, retry, circuit──► Order API b1 ─┐   │
                 (limită 503)                                           └──► Order API b2 ─┤   │
                                                                                          ▼   │
                                            orders.db (order_requests + outbox + payment_results)
                                                                │
                                             relay outbox ──► Broker SQLite ◄── lease/ACK ── Payment worker ──HTTP──► Payment Service
                                                                                             (circuit, pauză)          └► payments.db
```

În increment 4, fiecare proces rulează într-un container (`compose.yaml`). Doar gateway-ul este publicat pe gazdă, iar fiecare serviciu are `/health/live` și `/health/ready`. Tokenul worker → Payment Service vine dintr-un Docker secret.

Diagrame detaliate: `docs/diagrams/lab1-flux.md`, `docs/diagrams/lab2-integrare.md`, `docs/diagrams/lab3-incarcare.md`, `docs/diagrams/lab4-livrare.md`.

## Structura

```
src/sds/              cod
  contracts.py          contractul mesajelor (lab1)
  broker.py producer.py consumer.py    mesagerie at-least-once (lab1)
  http_common.py deadline.py           corelare, deadline, forma erorilor (lab2)
  order_api.py order_service.py        Order API + transactional outbox (lab2)
  payment_service.py                   serviciul extern de plăți (lab2)
  payment_client.py                    client RPC: retry, deadline, anulare, reconciliere (lab2)
  payment_worker.py                    consumatorul care apelează serviciul extern (lab2)
  contract_compat.py openapi_export.py verificarea compatibilității contractelor (lab2)
  gateway.py                           API gateway: load balancing, timeout, retry, circuit, limitare (lab3)
  cache.py                             cache Redis / memorie, TTL după stare, invalidare, fail-open (lab3)
  resilience.py stats.py               circuit breaker, limitarea concurenței, single-flight, percentile (lab3)
  health.py healthcheck.py             /health/live, /health/ready (ready/degraded/not_ready), sonda Docker (lab4)
contracts/            contractele: mesaje, Order API, Payment Service (md + OpenAPI), gateway, health (md)
Dockerfile compose.yaml .dockerignore   imaginea unică și sistemul complet (lab4)
.github/workflows/ci.yml              CI: teste 3.11/3.13, contracte, build, compose + smoke test (lab4)
secrets/              secrete locale, ignorate de git (doar README.md este în repository)
tests/                teste: logică locală, contracte, integrare, rețea reală, scenarii de eșec
scripts/              scenarii de eșec, măsurători sub încărcare, export contracte, smoke test, trace, rulare locală
docs/adr/             Architecture Decision Records
docs/diagrams/        diagrame
docs/evidence/        dovezile scenariilor de eșec
docs/runbook.md       proceduri de operare (lab4)
```

## Cerințe

- Python 3.11 sau mai nou (testat cu 3.13).
- Dependențe de rulare: `requirements.txt` (FastAPI, uvicorn, httpx, redis). Pentru teste: `requirements-dev.txt` (adaugă pytest și fakeredis).
- **Docker este opțional** (Docker Desktop pe Windows). Fără el, `scripts/run_local_stack.py` pornește aceleași procese.
- **Redis este opțional.** Testele folosesc fakeredis, iar testele cu Redis real sunt sărite dacă `redis-server` lipsește. Pentru sistemul pornit manual cu Redis, pe Windows cea mai simplă variantă este Docker: `docker run --rm -p 6379:6379 redis:7`. Fără Redis, folosiți `SDS_CACHE_URL=memory`.

## Instrucțiuni de reproducere

```bash
python -m venv .venv
source .venv/bin/activate                 # Windows (PowerShell): .venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
cp .env.example .env                      # opțional; Windows: copy .env.example .env

python -m pytest -q                       # toate testele (224), aproximativ 20 s
python -m pytest -q -m "not network"      # fără testele cu servere reale
python scripts/run_failure_scenario.py        # dovezi lab1 (mesagerie)
python scripts/run_rpc_failure_scenario.py    # dovezi lab2 (RPC), aproximativ 10 s
python scripts/run_load_scenarios.py          # dovezi lab3: p50/p95/p99 în 9 experimente, aproximativ 2 minute
python scripts/run_load_scenarios.py --cache memory --only slow-protected   # fără Redis, un singur experiment
python scripts/export_openapi.py --check      # codul corespunde contractelor din contracts/
python scripts/run_container_scenarios.py     # dovezi lab4: latență, serviciu oprit, worker saturat (Docker, ~2 minute)
```

Ieșirile salvate ca dovadă sunt în `docs/evidence/`: `lab1-failure-scenario.log`, `lab2-rpc-failure-scenario.log`, `lab3-load-scenarios.log`, `lab3-load-results.json` și `lab4-container-scenarios.log`. Analiza lor este în fișierele `.md` alăturate.

### Pornirea manuală, proces cu proces (alternativă la Docker și la `run_local_stack.py`)

În fiecare terminal: pe Windows `$env:PYTHONPATH="src"` (PowerShell), pe Linux/macOS `export PYTHONPATH=src`.

| Terminal | Comandă | Adresă |
|----------|---------|--------|
| 1 (opțional) | `docker run --rm -p 6379:6379 redis:7` | Redis |
| 2 | `python -m sds.payment_service` | http://127.0.0.1:8002 |
| 3 | `python -m sds.order_api` | instanța b1, http://127.0.0.1:8001 |
| 4 | `python -m sds.order_api` cu `SDS_ORDER_API_PORT=8011` | instanța b2, http://127.0.0.1:8011 |
| 5 | `python -m sds.gateway` | **http://127.0.0.1:8000**, punctul de intrare |
| 6 | `python -m sds.payment_worker` | consumă `order.submitted`; Ctrl+C = oprire curată |

Gateway-ul folosește implicit doar `http://127.0.0.1:8001`. Setați `SDS_GW_BACKENDS` în terminalul 5 și `SDS_CACHE_URL` în terminalele 5 și 6, pentru invalidarea din worker. Le puteți pune și în `.env`:

```powershell
$env:SDS_GW_BACKENDS="http://127.0.0.1:8001,http://127.0.0.1:8011"
$env:SDS_CACHE_URL="redis://127.0.0.1:6379/0"     # sau "memory" fără Redis (doar în gateway)
$env:SDS_ORDER_API_PORT="8011"                     # doar în terminalul 4
```

Crearea și urmărirea unei comenzi prin gateway (PowerShell):

```powershell
$h = @{ "Idempotency-Key" = "comanda-001"; "X-Correlation-ID" = "corr-demo-1" }
$o = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/v1/orders -Headers $h `
       -ContentType "application/json" -Body '{"amountCents": 1250}'
Invoke-WebRequest http://127.0.0.1:8000/v1/orders/$($o.orderId) | Select-Object -ExpandProperty Headers   # X-Cache, X-Upstream
Invoke-RestMethod http://127.0.0.1:8000/gateway/status                                                    # circuite, limitare, cache
```

Aceeași cerere cu `curl`:

```bash
curl -s -X POST http://127.0.0.1:8000/v1/orders -H "Idempotency-Key: comanda-001" \
     -H "X-Correlation-ID: corr-demo-1" -H "Content-Type: application/json" -d '{"amountCents": 1250}'
```

Dacă repetați cererea cu aceeași cheie, primiți aceeași comandă, cu antetul `Idempotent-Replayed: true`. Dacă opriți instanța b1 (Ctrl+C în terminalul 3), cererile continuă prin b2, iar `/gateway/status` arată circuitul b1 deschis.

## Configurare

Valorile vin, în ordinea priorității, din variabilele de mediu, din fișierul `.env` și din valorile implicite din `src/sds/config.py`. Numele sunt documentate în `.env.example`.

| Variabilă | Implicit | Rol |
|-----------|----------|-----|
| `SDS_BROKER_DB` / `SDS_ORDERS_DB` | `data/broker.db` / `data/orders.db` | fișierele SQLite ale broker-ului și ale Order Service |
| `SDS_VISIBILITY_TIMEOUT_S` | `30` | cât timp un mesaj livrat rămâne invizibil fără ACK |
| `SDS_MAX_ATTEMPTS` | `5` | livrări maxime înainte de dead letter |
| `SDS_BASE_BACKOFF_S` / `SDS_MAX_BACKOFF_S` | `1` / `60` | backoff-ul broker-ului (full jitter) |
| `SDS_PAYMENT_BASE_URL` | `http://127.0.0.1:8002` | adresa Payment Service pentru worker |
| `SDS_PAYMENT_DB` | `data/payments.db` | memoria cheilor de idempotență a Payment Service |
| `SDS_PAYMENT_DECLINE_ABOVE_CENTS` | `1000000` | peste această sumă plata este refuzată (`declined`) |
| `SDS_PAYMENT_LOCK_S` | `10` | durata minimă a rezervării unei chei în procesare |
| `SDS_RPC_DEADLINE_S` | `5` | bugetul total al unui apel (toate încercările); **trebuie < `SDS_VISIBILITY_TIMEOUT_S`** |
| `SDS_RPC_ATTEMPT_TIMEOUT_S` | `2` | timeout-ul unei încercări |
| `SDS_RPC_MAX_ATTEMPTS` | `3` | încercări per livrare |
| `SDS_RPC_BASE_BACKOFF_S` / `SDS_RPC_MAX_BACKOFF_S` | `0.2` / `1` | backoff-ul clientului RPC (full jitter) |
| `SDS_ORDER_API_PORT` / `SDS_PAYMENT_API_PORT` / `SDS_BIND_HOST` | `8001` / `8002` / `127.0.0.1` | adrese de ascultare |
| `SDS_WORKER_POLL_INTERVAL_S` | `0.5` | pauza worker-ului când nu are mesaje |
| `SDS_LOG_LEVEL` | `INFO` | nivelul minim al log-urilor (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `SDS_CACHE_URL` | gol | gol = fără cache; `memory`; `redis://host:port/db` (partajat, invalidat de worker) |
| `SDS_GW_PORT` / `SDS_GW_BACKENDS` | `8000` / `http://127.0.0.1:8001` | portul gateway-ului; instanțele Order API, separate prin virgulă |
| `SDS_GW_PROTECTIONS` | `on` | `off` dezactivează toate protecțiile (doar pentru măsurători comparative) |
| `SDS_GW_BALANCING` | `least_outstanding` | sau `round_robin` |
| `SDS_GW_REQUEST_TIMEOUT_S` / `SDS_GW_ATTEMPT_TIMEOUT_S` | `2` / `0.5` | deadline-ul unei cereri prin gateway / timeout-ul unei încercări |
| `SDS_GW_MAX_ATTEMPTS` / `SDS_GW_RETRY_BASE_BACKOFF_S` | `2` / `0.02` | încercări (pe instanțe diferite) / backoff de bază |
| `SDS_GW_MAX_INFLIGHT` / `SDS_GW_MAX_QUEUE_WAIT_S` | `200` / `0.05` | limita globală de cereri simultane / așteptarea maximă a unui loc |
| `SDS_GW_BACKEND_MAX_INFLIGHT` | `50` | bulkhead per instanță; trebuie să rămână sub capacitatea instanței |
| `SDS_GW_BREAKER_*` | `0.5` / `20` / `10` / `5` | circuit per instanță: proporția eșecurilor, fereastra, apeluri minime, secunde deschis |
| `SDS_GW_STALE_TTL_S` | `300` | cât timp se păstrează copia servită când nicio instanță nu răspunde |
| `SDS_PAYMENT_BREAKER_*` | `0.5` / `20` / `5` / `5` | circuitul worker → Payment Service (aceleași semnificații) |
| `SDS_FAULT_LATENCY_MS` | `0` | **doar demonstrații:** latență injectată în `GET /v1/orders/{id}` |
| `SDS_PAYMENT_FAULT_LATENCY_MS` | `0` | **doar demonstrații:** latență injectată la fiecare plată |
| `SDS_VERSION` | `dev` | versiunea afișată în `/health/*` și pe imagine |
| `SDS_WORKER_HEALTH_PORT` | `8003` | portul health al worker-ului (`0` = dezactivat) |
| `SDS_PAYMENT_API_TOKEN_FILE` / `SDS_PAYMENT_API_TOKEN` | gol | token worker → Payment Service (fișier preferat). Gol = fără autentificare, doar local |

`python -m sds.config` (cu `PYTHONPATH=src` sau în container) afișează configurația efectivă, cu secretele mascate, și iese cu codul 2 dacă este invalidă.

O configurație inconsistentă (de exemplu, un deadline RPC mai lung decât visibility timeout) oprește pornirea worker-ului.

## Garanții

Increment 1 (ADR-0001):
- Livrare **at-least-once**, cu efect local **idempotent**; `publish` idempotent după `messageId`.
- Retry finit, cu backoff și jitter; erorile permanente merg direct în dead letter. ACK protejat prin fencing token.

Increment 2 (ADR-0002):
- `POST /v1/orders` și `POST /v1/payments` sunt **idempotente** după `Idempotency-Key`: o cerere repetată primește același răspuns și nu produce un al doilea efect.
- **O comandă produce cel mult o plată**, chiar dacă răspunsul se pierde după commit, worker-ul cade după plată sau există mai multe mesaje pentru aceeași comandă. Cheia plății este `pay-{orderId}`.
- Rezultatul unui apel este clasificat explicit ca `captured`, `declined`, `rejected`, `unavailable` sau **`unknown`**. Un rezultat necunoscut este rezolvat prin reconciliere (`GET`) sau prin redare cu aceeași cheie. Nu este raportat nici ca succes, nici ca eșec.
- Fiecare apel la distanță are un **deadline explicit**, propagat în `X-Timeout-Ms`. Serverul abandonează fără efect o operație al cărei deadline a expirat înainte de commit.
- **Comanda acceptată nu se pierde** dacă broker-ul cade: transactional outbox.
- Același `correlationId` apare în log-urile tuturor componentelor unui flux (API, outbox, broker, worker, client RPC, serviciul extern).
- Contractele sunt verificate automat. O modificare incompatibilă este refuzată de `scripts/export_openapi.py` și de teste.

Increment 3 (ADR-0003, măsurători în `docs/evidence/lab3-load-scenarios.md`):
- **O instanță lentă nu împinge latența tuturor cererilor:** timeout per încercare, retry pe altă instanță și circuit per instanță. Cu b1 la 800 ms, p95 a rămas 29 ms (față de 818 ms fără protecții).
- **O instanță căzută nu produce erori vizibile:** cererile eșuate la conectare sunt reîncercate pe altă instanță, iar circuitul o scoate din trafic. 0 erori, față de 50% fără protecții.
- **Sub suprasarcină, degradarea este explicită și rapidă:** cererile peste limită primesc imediat `503 OVERLOADED` + `Retry-After`, iar cele acceptate nu stau la coadă (p50 344 ms față de 2589 ms).
- **Cache-ul nu poate servi date inventate și nu poate opri sistemul:** TTL după stare, invalidare la plată, copie `STALE` marcată explicit și folosită doar la eșec. Cu Redis căzut, cererile merg la instanțe.
- **Retry-ul gateway-ului respectă semantica:** GET întotdeauna; POST doar cu `Idempotency-Key` sau când cererea sigur nu a plecat.
- **Un Payment Service căzut nu trimite comenzi valide în dead letter:** worker-ul face pauză cât timp circuitul e deschis.

Increment 4 (ADR-0004, dovezi în `docs/evidence/lab4-container-scenarios.md`):
- **Pornire, verificare și oprire reproductibile:** `docker compose up -d --build --wait` (6 servicii healthy în ~13 s), `smoke_test.py`, `docker compose down`. Aceiași pași rulează în CI la fiecare push.
- **Health checks cu trei stări:** o dependență opțională căzută dă `degraded`, nu `not_ready`, iar `/health/live` nu depinde de nimic. Un serviciu sănătos nu este scos din trafic sau repornit din cauza altuia.
- **Secretele nu sunt în cod, imagine, variabilele de mediu ale containerelor sau log-uri.** Tokenul greșit este tratat ca eroare de configurare: worker-ul face pauză și nu se pierd comenzi.
- **Diagnostic după `correlationId`** prin toate containerele (`trace.py`). Backlog-ul este vizibil în readiness-ul worker-ului, iar circuitele în `/gateway/status`.
- **Recuperare documentată pentru fiecare eșec injectat:** latență (gateway-ul ocolește instanța), serviciu oprit (pauză, 0 dead letter, recuperare în ~3 s), worker saturat (scalare la 4 worker-i, debit de ~4 ori mai mare, fără plăți duble).

## Limite

- **Nu este exactly-once.** Este „efect cel mult o dată” pe baza cheilor de idempotență, cu livrare at-least-once. Garanția depinde de faptul că serviciul extern păstrează cheile (`payments.db`).
- Cheile de idempotență nu expiră; nu există politică de retenție.
- Circuitul este per instanță, nu per operație. Limitele și pragurile sunt statice și au fost reglate pe mașina de test. Statisticile și circuitele sunt per proces de gateway.
- Gateway-ul este un punct de trecere unic. Instanțele sunt scoase din trafic doar pe baza erorilor observate (circuite), nu prin sonde active; readiness-ul nu detectează lentoarea.
- Cu `SDS_CACHE_URL=memory`, cache-ul nu este partajat și nu este invalidat de worker; vechimea maximă este TTL-ul (2 s).
- Broker-ul are o singură coadă: evenimentul `order.submitted` este consumat de worker-ul de plăți. Fan-out către mai multe grupuri de consumatori necesită un broker cu abonamente.
- SQLite pe volume Docker locale: toate containerele trebuie să ruleze pe aceeași gazdă; instanțele Order API și worker-ii împart aceleași fișiere.
- Docker Compose nu repornește containerele `unhealthy`, doar pe cele care se opresc cu eroare. Scalarea worker-ilor este manuală.
- Secretul nu se rotește fără repornire; Compose fără Swarm montează fișierul cu permisiunile gazdei.
- Ceasul este injectabil în teste; în producție se folosește ceasul sistemului.

## Predare

```bash
git add -A
git commit -m "lab4: livrare cloud-native și diagnostic"
git tag lab4-v1.0
git push origin HEAD --tags
```

Tag-urile predate: `lab1-v1.0`, `lab2-v1.0`, `lab3-v1.0`, `lab4-v1.0`. Un tag evaluat nu se mută. Corecturile se predau cu un tag nou (de exemplu `lab4-v1.1`).
