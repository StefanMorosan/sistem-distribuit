# Diagrame increment 3: cache, încărcare și reziliență

## Componente

```mermaid
flowchart LR
    C[Clienți] -->|HTTP| GW[API Gateway<br/>limită globală 503 OVERLOADED]
    GW <-->|"GET/SET, TTL din Cache-Control<br/>timeout 100 ms, fail-open"| R[(Redis)]
    GW -->|"least outstanding<br/>timeout + retry + breaker b1<br/>bulkhead b1"| B1[Order API b1]
    GW -->|"breaker b2<br/>bulkhead b2"| B2[Order API b2]
    B1 --> ODB[(orders.db)]
    B2 --> ODB
    B1 -.-> BR[(Broker)]
    B2 -.-> BR
    BR --> W[Payment worker<br/>breaker către plăți]
    W -->|HTTP| PS[Payment Service]
    W -->|"DEL cheia comenzii<br/>după plată"| R
```

## Drumul unei cereri `GET /v1/orders/{id}` prin gateway

```mermaid
flowchart TD
    A[cerere] --> L{loc liber în limita globală<br/>în max 50 ms?}
    L -- nu --> O[503 OVERLOADED + Retry-After]
    L -- da --> H{copie proaspătă în cache?}
    H -- da --> HIT[200, X-Cache: HIT]
    H -- nu --> SF{aceeași comandă deja cerută?}
    SF -- da --> CO[așteaptă rezultatul ei<br/>X-Cache: COALESCED]
    SF -- nu --> P[alege instanța cu cele mai puține cereri în curs<br/>circuit închis/half-open, bulkhead liber]
    P --> T{răspuns în timeout?}
    T -- da, < 500 --> M[200, pune în cache cu TTL<br/>X-Cache: MISS]
    T -- nu / 5xx --> RETRY{mai există încercări,<br/>buget și altă instanță?}
    RETRY -- da --> P
    RETRY -- nu --> S{copie de rezervă în cache?}
    S -- da --> ST[200, X-Cache: STALE, Warning 110]
    S -- nu --> E[503 / 504 + Retry-After]
```

## Circuit breaker (per instanță și pentru Payment Service)

```mermaid
stateDiagram-v2
    [*] --> closed
    closed --> open: eșecuri / apeluri >= 50%<br/>(min. 10 apeluri în ultimele 20)
    open --> half_open: după 5 s
    half_open --> closed: proba reușește
    half_open --> open: proba eșuează
    note right of open: cererile nu mai ajung la instanță<br/>(gateway: altă instanță; worker: pauză)
```
