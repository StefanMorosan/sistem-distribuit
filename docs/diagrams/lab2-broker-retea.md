# Diagrame: agentul de mesaje în rețea (socket-uri și gRPC)

Decizii: `docs/adr/0005-agent-de-mesaje-socket-grpc.md`. Protocol: `contracts/broker-socket.v1.md`, `contracts/broker_v1.proto`.

## Componente: un nucleu, două transporturi

```mermaid
flowchart LR
    S1[Sender JSON] -->|"TCP, cadre cu lungime<br/>{op: publish}"| SB[socket_broker<br/>un fir per conexiune]
    S2[Sender XML] -->|"TCP<br/>&lt;frame&gt;...&lt;/frame&gt;"| SB
    S3[Sender gRPC] -->|"Publish(Envelope)<br/>cu deadline"| GB[grpc_broker<br/>ThreadPoolExecutor]
    SB --> CORE
    GB --> CORE
    subgraph CORE[BrokerCore]
      V[validare envelope] --> R[rutare după messageType<br/>multicast / unicast to=...]
      R --> Q[coadă per abonat<br/>pending, în zbor, încercări]
      Q --> W[fire de livrare<br/>work jobs]
    end
    CORE --> J[(jurnal JSON Lines<br/>fir writer + fsync)]
    W -->|"deliver, attempt"| R1[receiver-a<br/>order.created]
    W --> R2[receiver-b<br/>order.created + invoice.issued]
    W --> R3[receiver-c<br/>invoice.issued]
    R1 -->|ack / nack| CORE
```

## Scenariul critic: receptorul cade după efect, înainte de ACK

```mermaid
sequenceDiagram
    autonumber
    participant S as Sender
    participant B as Agent
    participant R as receiver-a
    participant F as fișierul --seen

    S->>B: publish (messageId = M)
    B->>B: scrie în jurnal (fsync)
    B-->>S: accepted
    B->>R: deliver M (attempt 1)
    R->>F: adaugă M (efectul)
    Note over R: cade înainte de ACK
    B->>B: conexiunea s-a închis: M se întoarce în coada lui receiver-a
    R->>B: subscribe (aceeași abonare durabilă)
    B->>R: deliver M (attempt 2)
    R->>F: M există deja
    R->>B: ack M (fără al doilea efect)
```
