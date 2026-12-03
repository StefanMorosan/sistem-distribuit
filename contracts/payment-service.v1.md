# Contract: Payment Service, versiunea 1 (API 1.1.0)

Serviciul extern de plăți, apelat sincron prin HTTP de worker-ul de plăți.

- Implementare: `src/sds/payment_service.py`; client: `src/sds/payment_client.py`.
- Contractul formal (generat din cod și verificat în teste): `contracts/payment-service.v1.openapi.json`.
- Teste: `tests/test_payment_service.py`, `tests/test_payment_client.py`, `tests/test_http_contracts.py`.

## Antete transversale

| Antet | Direcție | Reguli |
|-------|----------|--------|
| `Idempotency-Key` | cerere | **obligatoriu** la `POST`; 1–128 caractere `[A-Za-z0-9._:-]`. Worker-ul folosește `pay-{orderId}`. |
| `X-Correlation-ID` | cerere/răspuns | propagat; dacă lipsește sau este invalid, serverul generează unul și îl întoarce |
| `X-Timeout-Ms` | cerere | bugetul rămas al apelantului, în ms (0–60000). `0` → 504 fără efect. |
| `Idempotent-Replayed: true` | răspuns | răspunsul a fost servit din memoria de idempotență; nu s-a efectuat o plată nouă |
| `Retry-After` | răspuns | la 503 și 409 `IDEMPOTENCY_KEY_IN_PROGRESS` |

## Autentificare (din 1.1.0, increment 4)

Când serviciul are configurat un token (`SDS_PAYMENT_API_TOKEN` sau `SDS_PAYMENT_API_TOKEN_FILE`), toate rutele `/v1` cer `Authorization: Bearer <token>`. În mediul containerizat tokenul este întotdeauna configurat (Docker secret). Fără token, sau cu unul greșit, răspunsul este `401 UNAUTHORIZED` cu `WWW-Authenticate: Bearer`, fără niciun efect. Rutele `/health/*` nu cer token.

Clientul tratează 401/403 ca **eroare de configurare**, nu ca respingere a plății: rezultatul este `unavailable`, circuitul se deschide și worker-ul face pauză. Comenzile nu ajung în dead letter din cauza unui token greșit (`test_wrong_token_does_not_send_valid_orders_to_dead_letter`).

## `POST /v1/payments`

Cerere:

```json
{ "orderId": "ORD-1a2b3c4d5e6f", "amountCents": 1250, "currency": "MDL" }
```

| Câmp | Tip | Reguli |
|------|-----|--------|
| `orderId` | string | 1–64 caractere |
| `amountCents` | int | ≥ 0; tip strict (`"12"`, `12.5`, `true` sunt respinse) |
| `currency` | string | opțional, implicit `"MDL"`, trei litere mari |

Răspuns `201`, identic la repetarea cererii:

```json
{
  "paymentId": "pay-0b6c…", "idempotencyKey": "pay-ORD-1a2b3c4d5e6f", "orderId": "ORD-1a2b3c4d5e6f",
  "amountCents": 1250, "currency": "MDL", "status": "captured", "processedAt": "2026-11-26T14:05:11.204Z"
}
```

`status` este `captured` sau `declined`. Refuzul (`declined`, peste `SDS_PAYMENT_DECLINE_ABOVE_CENTS`) este un **rezultat de business**, nu o eroare. El se memorează și se repetă la fel ca o plată reușită.

### Semantica idempotenței

| Situație | Răspuns | Efect |
|----------|---------|-------|
| cheie nouă | `201` | o plată |
| aceeași cheie, același corp, plată finalizată | `201` + `Idempotent-Replayed: true`, același `paymentId` | niciunul |
| aceeași cheie, alt corp | `409 IDEMPOTENCY_KEY_REUSED` | niciunul |
| aceeași cheie, cererea originală încă în procesare | `409 IDEMPOTENCY_KEY_IN_PROGRESS` + `Retry-After` | niciunul |
| deadline expirat înainte de commit | `504 DEADLINE_EXCEEDED` | niciunul; rezervarea cheii este eliberată |

Amprenta corpului se calculează după aplicarea valorilor implicite. De aceea `{"amountCents": 5, "orderId": "A"}` și `{"amountCents": 5, "orderId": "A", "currency": "MDL"}` sunt aceeași cerere.

## `GET /v1/payments/{idempotencyKey}`

Interogare fără efecte, folosită pentru **reconciliere** după un rezultat necunoscut.

| Răspuns | Semnificație |
|---------|--------------|
| `200` | plata există; același corp ca la `POST` |
| `404 PAYMENT_NOT_FOUND` | nicio plată efectuată cu această cheie (sigur neefectuată) |
| `409 IDEMPOTENCY_KEY_IN_PROGRESS` | o cerere cu această cheie este încă în procesare |

## Erori (forma este comună tuturor serviciilor)

```json
{ "error": { "code": "IDEMPOTENCY_KEY_REUSED", "message": "…", "correlationId": "corr-42", "details": [ … ] } }
```

`details` apare doar la `INVALID_REQUEST` și conține perechi `{field, issue}`. Valorile primite nu sunt întoarse.

| Status | Cod | Retry de către client? | Operația s-a efectuat? |
|--------|-----|------------------------|------------------------|
| 400 | `IDEMPOTENCY_KEY_REQUIRED`, `INVALID_IDEMPOTENCY_KEY`, `INVALID_TIMEOUT` | nu | nu |
| 401 | `UNAUTHORIZED` | nu (configurația trebuie corectată) | nu |
| 409 | `IDEMPOTENCY_KEY_REUSED` | nu | nu (pentru această cerere) |
| 409 | `IDEMPOTENCY_KEY_IN_PROGRESS` | da, aceeași cheie | necunoscut |
| 422 | `INVALID_REQUEST` | nu | nu |
| 503 | `SERVICE_UNAVAILABLE` | da, cu backoff | nu |
| 504 | `DEADLINE_EXCEEDED` | da, dacă mai există buget | nu, garantat de serviciu. Un 504 venit de la un intermediar este tratat de client ca necunoscut. |
| 500 | `INTERNAL_ERROR` | da, aceeași cheie | necunoscut |
| — | timeout / conexiune întreruptă după trimitere | da, aceeași cheie | **necunoscut** |

## Versionare

- Calea conține versiunea majoră (`/v1`). `info.version` din OpenAPI este versiunea semantică a API-ului.
- **Compatibil** (rămâne v1, crește versiunea minoră): câmp nou opțional în cerere, câmp nou în răspuns, cod de eroare nou documentat.
- **Incompatibil** (cere `/v2`, servit în paralel cu `/v1` cât timp există clienți v1): câmp obligatoriu nou, schimbare de tip, câmp eliminat din răspuns, valori noi în enum-ul `status`, semantică schimbată.
- Verificarea este automată: `python scripts/export_openapi.py --check` și `tests/test_http_contracts.py` (reguli în `src/sds/contract_compat.py`).
- Clientul este un cititor tolerant: ignoră câmpurile necunoscute din răspuns (`test_client_tolerates_unknown_response_fields`).
