# Diagrame increment 2: RPC, contracte și integrare

## Componente

```mermaid
flowchart LR
    C[Client] -->|"POST /v1/orders<br/>Idempotency-Key, X-Correlation-ID"| API[Order API<br/>FastAPI]
    API -->|"o tranzacție:<br/>order_requests + outbox"| ODB[(orders.db)]
    API -.->|"relay best effort<br/>după commit"| B[(Broker SQLite<br/>lab1)]
    W[Payment worker<br/>process_one + PaymentEffect] -->|"relay_outbox<br/>(evenimente rămase)"| B
    B -->|"lease, ACK/NACK<br/>(ADR-0001)"| W
    W -->|"POST /v1/payments<br/>Idempotency-Key = pay-orderId<br/>X-Timeout-Ms = buget"| PS[Payment Service<br/>FastAPI]
    W -.->|"GET /v1/payments/{key}<br/>reconciliere"| PS
    PS --> PDB[(payments.db<br/>cheie -> rezultat)]
    W -->|payment_results| ODB
    C -->|"GET /v1/orders/{id}"| API
```

## Scenariul critic: răspunsul se pierde după efectuarea plății

```mermaid
sequenceDiagram
    autonumber
    participant B as Broker
    participant W as Worker + PaymentClient
    participant P as Payment Service
    participant DB as payments.db

    B->>W: lease order.submitted (attempt = 1)
    W->>P: POST /v1/payments<br/>Idempotency-Key: pay-ORD-1, X-Timeout-Ms: 500
    P->>DB: rezervă cheia (processing)
    P->>DB: commit plată (completed, captured)
    Note over P,W: răspunsul întârzie / se pierde
    W--xW: timeout după 500 ms -> rezultat NECUNOSCUT
    W->>W: backoff cu jitter (în deadline)
    W->>P: POST /v1/payments, ACEEAȘI cheie
    P->>DB: cheia există, același corp
    P-->>W: 201 + Idempotent-Replayed: true (același paymentId)
    W->>W: payment_results (cheie orderId)
    W->>B: ACK (attempt = 1)
    Note over P,DB: o singură plată
```

Dacă toate încercările se termină fără răspuns, worker-ul întreabă `GET /v1/payments/pay-ORD-1` (reconciliere). Dacă nici reconcilierea nu reușește, face NACK tranzitoriu, iar broker-ul redă mesajul mai târziu, cu aceeași cheie.
