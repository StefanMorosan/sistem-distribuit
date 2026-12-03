# Contract: health checks (toate serviciile, increment 4)

| Serviciu | Adresă (în compose) |
|----------|---------------------|
| gateway | `http://gateway:8000/health/...` (publicat pe gazdă: `http://127.0.0.1:8000`) |
| order-api-1 / order-api-2 | `http://order-api-N:8001/health/...` |
| payment-service | `http://payment-service:8002/health/...` |
| payment-worker | `http://<container>:8003/health/...` (`SDS_WORKER_HEALTH_PORT`; 0 = dezactivat) |

Implementare: `src/sds/health.py`; sonda Docker: `python -m sds.healthcheck <url>`. Teste: `tests/test_health.py`.

## `GET /health/live`

`200` cât timp procesul răspunde. Nu verifică nicio dependență.

```json
{"status": "live", "component": "order-api", "version": "lab4-v1.0", "uptimeS": 125.3}
```

## `GET /health/ready`

| HTTP | `status` | Semnificație |
|------|----------|--------------|
| 200 | `ready` | toate dependențele răspund |
| 200 | `degraded` | o dependență **opțională** este indisponibilă; serviciul primește trafic în continuare |
| 503 | `not_ready` | o dependență **obligatorie** lipsește; traficul trebuie trimis în altă parte |

```json
{"status": "degraded", "component": "payment-worker", "version": "lab4-v1.0",
 "checks": {
   "broker":         {"status": "up",   "required": true,  "latencyMs": 0.7},
   "ordersDb":       {"status": "up",   "required": true,  "latencyMs": 0.6},
   "backlog":        {"status": "up",   "required": true,  "latencyMs": 0.9, "ready": 10, "leased": 0, "dead": 0, "outboxPending": 0},
   "paymentService": {"status": "down", "required": false, "latencyMs": 0.2, "error": "RuntimeError"}}}
```

| Serviciu | Verificări obligatorii | Verificări opționale |
|----------|------------------------|----------------------|
| gateway | `backends`: cel puțin o instanță al cărei circuit nu este deschis (`closed` sau `half_open`) | `cache`: PING Redis |
| order-api | `ordersDb` (SELECT 1), `outbox` (număr nepublicat) | `broker` (SELECT 1); fără broker, comenzile intră în outbox |
| payment-service | `paymentsDb` (SELECT 1) | — |
| payment-worker | `broker`, `ordersDb`, `backlog` (mesaje pe stări) | `paymentService`: circuitul închis; deschis = worker în pauză |

Reguli: fiecare verificare are timeout de 0,5 s, nu modifică starea și nu face I/O costisitor. Rezultatul este reținut 1 s, iar sondele cu răspuns 2xx sunt logate doar la nivel DEBUG. Detaliile unei erori conțin doar tipul excepției, nu mesaje care ar putea expune date.
