# Contract: API Gateway, versiunea 1

Punctul de intrare al clienților începând cu increment 3. Gateway-ul expune **aceleași operații** ca Order API (`contracts/order-api.v1.md`) și le transmite către una dintre instanțe. Contractul de mai jos descrie doar ce adaugă sau schimbă gateway-ul.

- Implementare: `src/sds/gateway.py`, `src/sds/cache.py`, `src/sds/resilience.py`.
- Teste: `tests/test_gateway.py`, `tests/test_cache.py`, `tests/test_real_network_lab3.py`.

## Rute

| Rută | Comportament |
|------|--------------|
| `POST /v1/orders` | transmisă unei instanțe; niciodată din cache |
| `PUT /v1/orders/{orderId}` | transmisă unei instanțe; niciodată din cache |
| `GET /v1/orders/{orderId}` | servită din cache dacă există o copie validă **în formatul cerut** (JSON sau XML, după `Accept`); altfel transmisă unei instanțe |
| `GET /v1/orders?offset=&limit=` | transmisă fără cache (lista se schimbă la fiecare comandă nouă) |
| alte rute `/v1/...` (GET, POST, PUT) | transmise fără cache |
| `GET /gateway/status` | diagnostic: instanțe, starea circuitelor, limitare, statistici cache. Fără efecte, fără I/O. |

## Antete adăugate în răspuns

| Antet | Valori | Semnificație |
|-------|--------|--------------|
| `X-Cache` | `HIT` | servit din cache, fără apel către o instanță |
| | `MISS` | cerut de la o instanță, apoi pus în cache |
| | `COALESCED` | aceeași comandă era deja cerută de altă cerere; s-a folosit rezultatul ei (un singur apel) |
| | `STALE` | nicio instanță nu a putut răspunde; ultima copie cunoscută, posibil veche. Vine cu `Warning: 110` și `Age`. |
| | `BYPASS` | operație fără cache (POST, query string, cache dezactivat) |
| `X-Upstream` | `b1`, `b2`, … | instanța care a răspuns (lipsește la `HIT` și `STALE`) |
| `Age` | secunde | vârsta copiei din cache |

`X-Correlation-ID` este propagat către instanță și întors clientului. `X-Timeout-Ms` trimis către instanță este bugetul încercării curente: cel mult `SDS_GW_ATTEMPT_TIMEOUT_S` și cel mult ce a mai rămas din deadline-ul clientului.

## Cache

- JSON și XML au intrări separate în cache (răspunsurile au `Vary: Accept`): un client care cere XML nu primește niciodată copia JSON. Invalidarea le șterge pe amândouă. Un `Accept` fără format suportat ocolește cache-ul (Order API răspunde 406).
- Se pun în cache doar răspunsurile `200` la `GET /v1/orders/{orderId}`, cu TTL-ul din `Cache-Control: max-age` trimis de Order API: **300 s pentru stări finale** (`paid`, `declined`, `payment_failed`), **2 s pentru celelalte**. `no-store`, `private`, `no-cache` sau lipsa antetului înseamnă că răspunsul nu se pune în cache. Erorile, inclusiv 404, nu se pun în cache.
- Lângă copia proaspătă se păstrează o copie pentru degradare, timp de `SDS_GW_STALE_TTL_S` (implicit 300 s). Ea este servită **numai** când toate încercările către instanțe au eșuat.
- Invalidare: după înregistrarea plății, worker-ul șterge copia proaspătă din Redis. Următorul GET vede imediat noua stare (`test_end_to_end_payment_invalidates_gateway_cache`). Cu `SDS_CACHE_URL=memory` nu există invalidare între procese, iar vechimea maximă este TTL-ul (2 s).
- Dacă Redis este lent sau căzut, cache-ul este ocolit: timeout de 100 ms și circuit breaker propriu. Cererea merge la instanțe (fail-open).

## Erori produse de gateway

Forma este cea comună (`{"error": {"code", "message", "correlationId"}}`). Toate au `Retry-After`.

| Status | Cod | Când | Ce face clientul |
|--------|-----|------|------------------|
| 503 | `OVERLOADED` | limita globală de cereri simultane este atinsă și nu s-a eliberat un loc în `SDS_GW_MAX_QUEUE_WAIT_S` | așteaptă `Retry-After`, apoi repetă |
| 503 | `NO_BACKEND_AVAILABLE` | toate instanțele au circuitul deschis sau sunt la capacitate | la fel |
| 503 | `UPSTREAM_UNAVAILABLE` | instanțele încercate au răspuns cu 5xx sau conexiunea a eșuat | la fel; un POST se repetă cu același `Idempotency-Key` |
| 504 | `UPSTREAM_TIMEOUT` | nicio instanță nu a răspuns în deadline | la fel; rezultatul unui POST este **necunoscut**, deci se repetă cu aceeași cheie |

Erorile 4xx ale instanțelor (400, 404, 409, 422) sunt transmise neschimbate și nu se reîncearcă.

## Politica de retry

- **GET:** până la `SDS_GW_MAX_ATTEMPTS` încercări, fiecare pe **altă** instanță, cu backoff mic și jitter, în deadline.
- **PUT:** la fel ca GET. PUT este idempotent prin definiție: URL-ul conține identificatorul comenzii, iar Order API întoarce aceeași comandă la repetare.
- **POST cu `Idempotency-Key`:** la fel. Contractul Order API garantează că repetarea nu creează o a doua comandă.
- **POST fără cheie:** se reîncearcă doar dacă cererea sigur nu a plecat (conexiune refuzată). Altfel, eroarea ajunge la client. Order API respinge oricum un POST fără cheie (400), dar gateway-ul nu se bazează pe asta.
