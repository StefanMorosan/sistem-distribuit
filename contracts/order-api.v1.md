# Contract: Order API, versiunea 1 (API 1.2.0)

Punctul de intrare HTTP al sistemului.

- Implementare: `src/sds/order_api.py`, `src/sds/order_service.py`.
- Contractul formal: `contracts/order-api.v1.openapi.json`.
- Teste: `tests/test_order_api.py`, `tests/test_web_proxy_api.py`, `tests/test_http_contracts.py`.

Antetele transversale (`Idempotency-Key`, `X-Correlation-ID`, `X-Timeout-Ms`, `Idempotent-Replayed`) și forma erorilor sunt aceleași ca în `payment-service.v1.md`.

## `POST /v1/orders`

Cerere (`Idempotency-Key` obligatoriu, generat de client o singură dată pentru o comandă):

```json
{ "amountCents": 1250, "currency": "MDL" }
```

| Câmp | Tip | Reguli |
|------|-----|--------|
| `amountCents` | int | 0 – 100 000 000; tip strict |
| `currency` | string | opțional, implicit `"MDL"` |

Răspuns `202 Accepted` + `Location: /v1/orders/{orderId}`:

```json
{ "orderId": "ORD-1a2b3c4d5e6f", "status": "accepted", "amountCents": 1250, "currency": "MDL",
  "correlationId": "corr-42", "createdAt": "2026-11-26T14:05:11.090Z" }
```

`202` înseamnă că **comanda este înregistrată durabil și evenimentul ei va fi publicat**. Nu înseamnă că plata s-a efectuat. Plata este asincronă; starea ei se citește cu `GET`.

| Situație | Răspuns |
|----------|---------|
| cheie nouă | `202`, comandă nouă, un eveniment `order.submitted` |
| aceeași cheie, același corp | `202` + `Idempotent-Replayed: true`, **același** `orderId` și `correlationId` original; niciun eveniment nou |
| aceeași cheie, alt corp | `409 IDEMPOTENCY_KEY_REUSED` |
| lipsă cheie | `400 IDEMPOTENCY_KEY_REQUIRED` |
| corp invalid | `422 INVALID_REQUEST` cu `details` |
| broker indisponibil | tot `202`: evenimentul rămâne în outbox și este publicat de worker |

## `GET /v1/orders/{orderId}`

```json
{ "orderId": "ORD-1a2b3c4d5e6f", "status": "paid", "amountCents": 1250, "currency": "MDL",
  "createdAt": "2026-11-26T14:05:11.090Z",
  "payment": { "status": "captured", "paymentId": "pay-0b6c…" } }
```

| `status` | Semnificație |
|----------|--------------|
| `accepted` | comanda există; plata nu are încă un rezultat confirmat |
| `paid` | plata confirmată (`payment.status = captured`) |
| `declined` | plata refuzată de serviciul de plăți (rezultat de business) |
| `payment_failed` | serviciul de plăți a respins cererea definitiv (`PAYMENT_REJECTED`); mesajul este în dead letter |
| `needs_reconciliation` | încercările s-au epuizat fără rezultat sigur; mesajul este în dead letter și plata trebuie verificată cu `GET /v1/payments/pay-{orderId}` |

`404 ORDER_NOT_FOUND` dacă comanda nu există.

**Din 1.1.0 (increment 3, modificare compatibilă):** răspunsul `200` conține `Cache-Control: max-age=N`. N este 300 pentru stările finale (`paid`, `declined`, `payment_failed`) și 2 pentru celelalte. Gateway-ul folosește acest antet ca TTL (`contracts/gateway.v1.md`). Clienții care ignoră antetul nu sunt afectați.

## Din 1.2.0: listă, PUT și format XML (indicațiile Web Proxy, modificări compatibile)

Verificate de `python scripts/export_openapi.py --check`: doar operații și coduri de răspuns noi, niciun câmp eliminat.

### Formatul răspunsului: JSON sau XML

Clientul alege formatul prin antetul `Accept` (implementare: `src/sds/representation.py`):

| `Accept` | Răspuns |
|----------|---------|
| lipsă, `*/*`, `application/json` | JSON (implicit, ca în 1.1.0) |
| `application/xml`, `text/xml` | XML: fiecare câmp devine un element; un câmp `null` lipsește |
| `application/json;q=0.5, application/xml` | XML (se respectă `q`; la egalitate câștigă JSON) |
| doar formate nesuportate (de ex. `text/html`) | `406 NOT_ACCEPTABLE`, **fără efect** (formatul se verifică înaintea scrierii) |

Toate răspunsurile de succes au `Vary: Accept`. Erorile rămân JSON.

```xml
<?xml version='1.0' encoding='utf-8'?>
<order><orderId>ORD-1a2b3c4d5e6f</orderId><status>accepted</status><amountCents>1250</amountCents>
<currency>MDL</currency><createdAt>2026-11-26T14:05:11.090Z</createdAt></order>
```

### `GET /v1/orders?offset=0&limit=20`

O pagină de comenzi, în ordinea înregistrării. `offset` ≥ 0 (implicit 0), `limit` 1–100 (implicit 20); altfel `422 INVALID_REQUEST`.

```json
{ "items": [ { "orderId": "ORD-…", "status": "paid", "…": "…" } ], "offset": 0, "limit": 20, "total": 57 }
```

`Cache-Control: no-store`: lista se schimbă la fiecare comandă nouă, deci nu se pune în cache. În XML: `<orders><items><order>…</order>…</items><offset>…</offset>…</orders>`.

### `PUT /v1/orders/{orderId}`

Un nod sursă trimite o comandă cu identificator ales de el (`[A-Za-z0-9._:-]`, maximum 64 caractere). Corpul este același ca la POST. **Nu cere `Idempotency-Key`**: PUT este idempotent prin definiție, iar URL-ul este cheia.

| Situație | Răspuns |
|----------|---------|
| id nou | `201 Created` + `Location`, comandă nouă, un eveniment `order.submitted` |
| același id, același corp | `200` + `Idempotent-Replayed: true`, aceeași comandă, niciun eveniment nou |
| același id, alt corp, sau id creat prin POST | `409 ORDER_ID_CONFLICT`: o comandă acceptată nu se modifică (plata ei poate fi în curs) |
| id sau corp invalid | `422 INVALID_REQUEST` |

Gateway-ul reîncearcă un PUT pe altă instanță la fel ca un GET (`contracts/gateway.v1.md`).

## Evenimentul produs

`order.submitted`, `schemaVersion` 1 (vezi `message-envelope.v1.md`), cu `messageId` derivat determinist din `orderId` (UUID v5). O comandă are un singur `messageId`, indiferent de câte ori este republicat evenimentul.
