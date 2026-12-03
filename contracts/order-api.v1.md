# Contract: Order API, versiunea 1 (API 1.1.0)

Punctul de intrare HTTP al sistemului.

- Implementare: `src/sds/order_api.py`, `src/sds/order_service.py`.
- Contractul formal: `contracts/order-api.v1.openapi.json`.
- Teste: `tests/test_order_api.py`, `tests/test_http_contracts.py`.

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

## Evenimentul produs

`order.submitted`, `schemaVersion` 1 (vezi `message-envelope.v1.md`), cu `messageId` derivat determinist din `orderId` (UUID v5). O comandă are un singur `messageId`, indiferent de câte ori este republicat evenimentul.
