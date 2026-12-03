# Diagrame increment 4: livrare cloud-native și diagnostic

## Sistemul în Docker Compose

```mermaid
flowchart LR
    C[Client] -->|":8000 (singurul port publicat)"| GW
    subgraph backend [rețeaua internă backend]
        GW[gateway<br/>/health/ready: circuite + cache]
        R[(redis)]
        B1[order-api-1<br/>/health/ready: ordersDb, outbox, broker*]
        B2[order-api-2]
        W[payment-worker ×N<br/>:8003 /health/ready: broker, ordersDb, backlog, plăți*]
        P[payment-service<br/>/health/ready: paymentsDb]
        GW --> B1 & B2
        GW --> R
        W --> P
        W --> R
    end
    V1[(volum orders-data<br/>orders.db, broker.db)]
    V2[(volum payments-data)]
    S[/secret payment_api_token<br/>/run/secrets/]
    B1 & B2 & W --- V1
    P --- V2
    S -.-> W & P
```

`*` = dependență opțională: indisponibilitatea ei dă `degraded`, nu `not_ready`.

## Ordinea de pornire (`depends_on: service_healthy`)

```mermaid
flowchart LR
    redis --> gateway
    order-api-1 --> gateway
    order-api-2 --> gateway
    payment-service --> payment-worker
    order-api-1 --> payment-worker
    redis --> payment-worker
```

## Live vs ready

```mermaid
stateDiagram-v2
    [*] --> starting
    starting --> ready: dependențele obligatorii răspund
    ready --> degraded: o dependență opțională cade<br/>(broker, Redis, circuit către plăți deschis)
    degraded --> ready: dependența revine
    ready --> not_ready: o dependență obligatorie cade<br/>(baza de date, toate circuitele deschise)
    not_ready --> ready
    note right of degraded: 200: primește trafic în continuare
    note right of not_ready: 503: containerul devine unhealthy;<br/>/health/live rămâne 200, procesul NU e repornit
```

## CI

```mermaid
flowchart LR
    push[push / PR / tag lab*-v*] --> T311[teste Python 3.11]
    push --> T313[teste Python 3.13]
    T311 & T313 --> CK[config valid + contracte]
    CK --> B[docker compose build]
    B --> U[up --wait]
    U --> S1[smoke test]
    S1 --> F[stop order-api-1 → smoke test]
    F --> D[down -v]
    S1 -. eșec .-> L[ps + trace.py --summary + logs]
```
