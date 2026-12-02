# Sistem distribuit rezilient — proiect longitudinal

Același sistem este extins în patru incremente. Starea curentă: **increment 2: RPC, contracte și integrare**, construit peste **increment 1: comunicare fiabilă și mesagerie**.

## Arhitectura (după increment 2)

```
Client ──HTTP──► Order API ──tranzacție──► orders.db (order_requests + outbox)
                     │                         ▲
                     └── relay outbox ──► Broker SQLite ◄── lease/ACK ── Payment worker ──HTTP──► Payment Service
                                                                              │                     │
                                                                              └► orders.db           └► payments.db
                                                                                 (payment_results)      (cheie -> rezultat)
```

Diagrame detaliate: `docs/diagrams/lab1-flux.md`, `docs/diagrams/lab2-integrare.md`.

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
contracts/            contractele: mesaje (md), Order API și Payment Service (md + OpenAPI)
tests/                teste: logică locală, contracte, integrare, rețea reală, scenarii de eșec
scripts/              scenariile de eșec reproduse automat; exportul contractelor
docs/adr/             Architecture Decision Records
docs/diagrams/        diagrame
docs/evidence/        dovezile scenariilor de eșec
```

## Cerințe

- Python 3.11 sau mai nou (testat cu 3.13).
- Dependențe de rulare: `requirements.txt` (FastAPI, uvicorn, httpx). Pentru teste: `requirements-dev.txt`.

## Instrucțiuni de reproducere

```bash
python -m venv .venv
source .venv/bin/activate                 # Windows (PowerShell): .venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
cp .env.example .env                      # opțional; Windows: copy .env.example .env

python -m pytest -q                       # toate testele (134), aproximativ 10 s
python -m pytest -q -m "not network"      # fără testele cu servere reale
python scripts/run_failure_scenario.py        # dovezi lab1 (mesagerie)
python scripts/run_rpc_failure_scenario.py    # dovezi lab2 (RPC), aproximativ 10 s
python scripts/export_openapi.py --check      # codul corespunde contractelor din contracts/
```

Ieșirile salvate ca dovadă sunt în `docs/evidence/lab1-failure-scenario.log` și `docs/evidence/lab2-rpc-failure-scenario.log`. Analiza lor este în fișierele `.md` alăturate.

### Pornirea sistemului (trei terminale, din rădăcina repository-ului)

Pe Windows, `$env:PYTHONPATH="src"` în PowerShell; pe Linux/macOS, `export PYTHONPATH=src`.

```bash
python -m sds.payment_service     # http://127.0.0.1:8002  (documentație: /docs)
python -m sds.order_api           # http://127.0.0.1:8001  (documentație: /docs)
python -m sds.payment_worker      # consumă order.submitted și apelează Payment Service; Ctrl+C = oprire curată
```

Crearea și urmărirea unei comenzi (PowerShell):

```powershell
$h = @{ "Idempotency-Key" = "comanda-001"; "X-Correlation-ID" = "corr-demo-1" }
$o = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8001/v1/orders -Headers $h `
       -ContentType "application/json" -Body '{"amountCents": 1250}'
Invoke-RestMethod http://127.0.0.1:8001/v1/orders/$($o.orderId)      # status: accepted -> paid
```

Aceeași cerere cu `curl`:

```bash
curl -s -X POST http://127.0.0.1:8001/v1/orders -H "Idempotency-Key: comanda-001" \
     -H "X-Correlation-ID: corr-demo-1" -H "Content-Type: application/json" -d '{"amountCents": 1250}'
```

Dacă repetați cererea cu aceeași cheie, primiți aceeași comandă, cu antetul `Idempotent-Replayed: true`.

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

## Limite

- **Nu este exactly-once.** Este „efect cel mult o dată” pe baza cheilor de idempotență, cu livrare at-least-once. Garanția depinde de faptul că serviciul extern păstrează cheile (`payments.db`).
- Cheile de idempotență nu expiră. Retenția lor este o decizie pentru increment 4.
- Nu există circuit breaker sau limitare a concurenței: un serviciu căzut este reîncercat până la epuizarea livrărilor. Acestea sunt în increment 3.
- Broker-ul are o singură coadă: evenimentul `order.submitted` este consumat de worker-ul de plăți. Fan-out către mai multe grupuri de consumatori necesită un broker cu abonamente.
- SQLite cu un singur scriitor per fișier, servicii pe aceeași mașină. Nu există containere, health checks sau secrete; acestea sunt în increment 4.
- Ceasul este injectabil în teste; în producție se folosește ceasul sistemului.

## Predare

```bash
git add -A
git commit -m "lab2: RPC, contracte și integrare"
git tag lab2-v1.0
git push origin HEAD --tags
```

Un tag evaluat nu se mută. Corecturile se predau cu un tag nou (`lab2-v1.1`).
