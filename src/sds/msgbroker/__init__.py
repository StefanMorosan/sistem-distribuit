"""Agentul de mesaje din proiectul nr. 1 (lab 2, enunțul „Agent de mesagerie. Invocarea la distanță”).

Același nucleu (`core.BrokerCore`: validare, stocare, rutare, livrare) este expus prin două transporturi:

- Partea 1: `socket_broker` — socket-uri TCP, cadre JSON cu prefix de lungime, un fir de execuție per conexiune;
- Partea 2: `grpc_broker` — gRPC, mesaje descrise în `contracts/broker_v1.proto`.

Arhitectura rămâne aceeași, se schimbă doar transportul și reprezentarea datelor. Detalii: docs/adr/0005-agent-de-mesaje-socket-grpc.md.
"""
