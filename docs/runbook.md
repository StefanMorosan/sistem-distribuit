# Runbook: pornire, verificare, diagnostic și oprire

Toate comenzile se rulează din rădăcina repository-ului. În PowerShell folosiți `curl.exe` (nu aliasul `curl`) sau `Invoke-RestMethod`. Varianta **A** folosește Docker (recomandat, la fel ca în CI). Varianta **B** rulează procesele direct, fără Docker; e utilă pe Windows fără Docker Desktop.

## 1. Pornire

### A. Docker Compose

```bash
python scripts/generate_secrets.py            # o singură dată: creează secrets/payment_api_token.txt
docker compose up -d --build --wait           # build + pornire; se întoarce când toate serviciile sunt healthy
docker compose ps                             # STATUS trebuie să fie „(healthy)” pentru toate cele 6 servicii
```

Doar gateway-ul este publicat pe gazdă: **http://127.0.0.1:8000**. Celelalte servicii sunt accesibile numai în rețeaua internă `backend`.

### B. Fără Docker

```bash
pip install -r requirements.txt
python scripts/run_local_stack.py             # pornește tot, afișează readiness-ul; Ctrl+C oprește tot
```

Log-urile JSON sunt în `data/logs/<serviciu>.log`. Fără `redis-server` instalat, cache-ul este în memorie.

## 2. Verificare

```bash
python scripts/smoke_test.py                  # cod de ieșire 0 = sistemul funcționează cap la cap
```

Smoke test-ul verifică, prin gateway: readiness, circuitele instanțelor, `POST /v1/orders` (202), idempotența (același `orderId` la repetare), propagarea `correlationId`, ajungerea comenzii în `paid` (worker + Payment Service) și forma erorilor.

Verificări individuale:

```bash
curl -s http://127.0.0.1:8000/health/ready    # gateway: backends + cache
curl -s http://127.0.0.1:8000/gateway/status  # circuite, cereri în curs, respingeri, statistici cache
docker compose exec payment-worker python -m sds.healthcheck --print http://127.0.0.1:8003/health/ready   # backlog
docker compose exec gateway python -m sds.config      # configurația efectivă (secretele mascate)
```

## 3. Diagnostic

### Un flux anume (după correlationId)

Fiecare răspuns al gateway-ului conține `X-Correlation-ID`. Cu el:

```bash
docker compose logs --no-log-prefix | python scripts/trace.py corr-42        # Docker
python scripts/trace.py corr-42 "data/logs/*.log"                            # fără Docker
```

Rezultatul arată evenimentele tuturor componentelor (gateway, order-api, payment-worker, payment-service), în ordine, cu durate și coduri de eroare. Un exemplu real este în `docs/evidence/lab4-container-scenarios.md`.

### Rezumatul erorilor

```bash
docker compose logs --no-log-prefix --since 10m | python scripts/trace.py --summary
```

### Simptom → cauză probabilă → acțiune

| Simptom | Unde se vede | Cauză probabilă | Acțiune |
|---------|--------------|-----------------|---------|
| `docker compose up --wait` nu se termină | `docker compose ps`: un serviciu `unhealthy` | dependență obligatorie lipsă (bază de date, fișierul secretului) | `docker compose logs <serviciu>`; `python -m sds.config` în container |
| comenzile rămân `accepted` | `GET /v1/orders/{id}`; backlog `ready` crește în readiness-ul worker-ului | Payment Service oprit sau lent; worker oprit | readiness worker: `paymentService` `down` = circuit deschis (pauză). Reporniți Payment Service; worker-ul reia singur. |
| backlog-ul crește constant, Payment Service e sănătos | readiness worker: `backlog.ready` | worker saturat (plăți lente) | `docker compose up -d --no-deps --scale payment-worker=4 payment-worker` |
| comenzi `needs_reconciliation` | `GET /v1/orders/{id}`; `backlog.dead` > 0 | încercările s-au epuizat fără rezultat sigur | verificați plata: `GET /v1/payments/pay-{orderId}` în Payment Service |
| readiness worker `degraded` după primele comenzi, log `rpc_unauthorized` | `trace.py --summary`: cod `UNAUTHORIZED` | token diferit la worker și la Payment Service | `python scripts/generate_secrets.py --rotate`, apoi `docker compose up -d --force-recreate payment-service payment-worker` |
| latență mare la citiri | `/gateway/status`: o instanță cu `failures` în creștere, circuit `open` | instanță lentă (readiness o vede `healthy`: e vie, doar lentă) | `docker compose logs order-api-N`; gateway-ul o ocolește automat |
| `503 OVERLOADED` | răspunsul clientului; `/gateway/status` → `limiter.rejected` | mai multe cereri decât capacitatea | comportament intenționat (ADR-0003); clientul repetă după `Retry-After` |
| gateway `degraded`, `cache: down` | `GET /health/ready` | Redis oprit | `docker compose up -d redis`; până atunci cererile merg la instanțe |

## 4. Injectarea eșecurilor (demonstrații)

Toate sunt automatizate în `python scripts/run_container_scenarios.py` (~2 minute).

| Eșec | Injectare | Revenire |
|------|-----------|----------|
| latență 800 ms în order-api-1 | `B1_FAULT_LATENCY_MS=800 docker compose up -d --wait order-api-1` | `docker compose up -d --wait order-api-1` |
| Payment Service indisponibil | `docker compose stop payment-service` | `docker compose start payment-service` |
| worker saturat (plăți de 1 s) | `PAYMENT_FAULT_LATENCY_MS=1000 docker compose up -d --wait payment-service` | `docker compose up -d --wait payment-service` |
| scalare worker-i | `docker compose up -d --no-deps --scale payment-worker=4 payment-worker` | `... --scale payment-worker=1 payment-worker` |
| instanță Order API oprită | `docker compose stop order-api-1` | `docker compose start order-api-1` |
| gateway fără protecții (comparație) | `SDS_GW_PROTECTIONS=off docker compose up -d gateway` | `docker compose up -d gateway` |

Fără Docker: `python scripts/run_local_stack.py --b1-latency-ms 800 --payment-latency-ms 1000 --workers 4`.

## 4b. Agentul de mesaje în rețea (socket-uri și gRPC)

Separat de sistemul de comenzi; fiecare comandă într-un terminal (cu `PYTHONPATH=src`, sau `$env:PYTHONPATH="src"` în PowerShell).

```bash
# Partea 1: socket-uri TCP (port 7000). Fără --data: stocare doar în memorie.
python -m sds.msgbroker.socket_broker --data data/broker.jsonl
python -m sds.msgbroker.receiver --id receiver-1 --topics order.created --seen data/receiver-1.seen
python -m sds.msgbroker.sender --topic order.created --count 3            # multicast
python -m sds.msgbroker.sender --topic order.created --to receiver-1     # unicast
python -m sds.msgbroker.sender --format xml --topic order.created        # același agent, cadre XML

# Partea 2: gRPC (port 7001), aceleași opțiuni
python -m sds.msgbroker.grpc_broker --data data/broker-grpc.jsonl
python -m sds.msgbroker.receiver --transport grpc --id receiver-1 --topics order.created
python -m sds.msgbroker.sender --transport grpc --topic order.created
```

Totul automat, cu verificări: `python scripts/run_broker_demo.py` (dovada: `docs/evidence/lab2-broker-demo.md`). Protocolul: `contracts/broker-socket.v1.md` și `contracts/broker_v1.proto`. Dacă se schimbă `.proto`: `python scripts/gen_grpc.py`.

## 5. Oprire

```bash
docker compose down             # oprește și șterge containerele; datele rămân în volume
docker compose down -v          # ... și șterge volumele (comenzi, broker, plăți)
```

Oprirea trimite SIGTERM. Serverele HTTP termină cererile în curs, iar worker-ul își termină mesajul curent (anulare cooperativă) și logează `worker_stopped`. După `stop_grace_period` (15 s), Docker trimite SIGKILL. Un mesaj în procesare în acel moment este redat după visibility timeout, fără plată dublă (ADR-0001, ADR-0002).

## 6. Secrete

- Generare: `python scripts/generate_secrets.py`. Rotire: `--rotate`, apoi `docker compose up -d --force-recreate payment-service payment-worker`.
- Fișierele din `secrets/` sunt ignorate de git și de build (`.dockerignore`). Secretele nu sunt în imagine, în variabilele de mediu ale containerelor sau în log-uri.

## 7. CI

`.github/workflows/ci.yml` rulează la fiecare push pe `main`, la tag-uri `lab*-v*` și la pull request-uri. Pașii sunt aceiași ca în secțiunile 1, 2 și 4: teste, `export_openapi.py --check`, `gen_grpc.py --check`, demonstrația agentului de mesaje, `docker compose up --wait`, smoke test, smoke test cu o instanță oprită, `docker compose down -v`.
