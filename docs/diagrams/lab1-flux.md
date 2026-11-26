# Diagrama increment 1: flux producer–broker–consumer

```mermaid
flowchart LR
    C[Client] -->|correlationId| P[Producer<br/>build_message + validate]
    P -->|publish: INSERT OR IGNORE<br/>cheie messageId| B[(Broker SQLite<br/>tabela messages)]
    B -->|lease: attempt = N<br/>visibility timeout| K[Consumer<br/>process_one]
    K -->|1. validate contract| K
    K -->|2. apply_once<br/>cheie messageId| E[(Efect local<br/>tabela orders)]
    K -->|3. ack attempt = N| B
    K -.->|eroare permanentă| D[[Dead letter]]
    K -.->|eroare tranzitorie| R[retry cu backoff + jitter]
    R -.-> B
```

Punctul de eșec demonstrat: între pasul 2 și pasul 3 procesul cade. Broker-ul nu primește ACK, expiră lease-ul și redă mesajul cu `attempt = N+1`. Pasul 2 detectează duplicatul și nu mai produce efect.
