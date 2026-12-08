# Contract: protocolul agentului de mesaje pe socket-uri TCP, versiunea 1

Partea 1 din indicațiile metodice „Agent de mesagerie”. Partea 2 (gRPC) are același model, descris în `contracts/broker_v1.proto`.

- Implementare: `src/sds/msgbroker/` (`socket_broker.py`, `framing.py`, `xmlcodec.py`, `core.py`).
- Teste: `tests/test_msgbroker_core.py`, `tests/test_msgbroker_transports.py`.
- Demonstrație cu procese separate: `python scripts/run_broker_demo.py` (dovada: `docs/evidence/lab2-broker-demo.md`).
- Decizii: `docs/adr/0005-agent-de-mesaje-socket-grpc.md`.

## Transport și încadrare

- **TCP**, port implicit 7000. O conexiune este bidirecțională: pe ea circulă cererile clientului și răspunsurile sau livrările agentului.
- Fiecare cadru: **4 octeți lungimea corpului** (big-endian, fără semn), apoi **corpul în UTF-8**. Maximum **1 MiB**. Un cadru mai mare închide conexiunea (`FRAME_TOO_LARGE`).
- Corpul este **JSON** (începe cu `{`) sau **XML** (începe cu `<`, rădăcina `<frame>`). Agentul răspunde în formatul cererii. Livrările către un receptor folosesc formatul în care s-a abonat.

## Mesajul (envelope)

Același envelope ca în `message-envelope.v1.md`: `messageId`, `correlationId`, `messageType`, `schemaVersion` (1), `occurredAt` (UTC, cu `Z`), `payload` (obiect). Câmpurile necunoscute sunt ignorate.

- **`messageType` este subiectul** după care se face rutarea: litere mici, cifre, `.`, `_`, `-`, de exemplu `order.created`.
- Agentul nu interpretează `payload`-ul și nu îl modifică.

## Operații

| Cerere (client → agent) | Răspuns | Efect |
|---|---|---|
| `{"op":"publish","message":{…}}` | `{"op":"published","messageId","status":"accepted"\|"duplicate"}` | **multicast**: o copie pentru fiecare abonat la subiect |
| `{"op":"publish","to":"r1","message":{…}}` | la fel | **unicast**: doar receptorul `r1`, care trebuie să fie cunoscut de agent |
| `{"op":"subscribe","subscriberId":"r1","topics":["order.created"]}` | `{"op":"subscribed",…}`, apoi livrări | abonare **durabilă**: mesajele așteaptă receptorul cât e deconectat |
| `{"op":"ack","messageId":"…"}` | fără răspuns | mesajul este confirmat și șters pentru acest receptor |
| `{"op":"nack","messageId":"…","permanent":false}` | fără răspuns | `false`: relivrare; `true`: dead letter imediat |
| `{"op":"stats"}` | `{"op":"stats","stats":{…}}` | diagnostic: abonați, mesaje în așteptare, în zbor, dead letters |
| `{"op":"ping"}` | `{"op":"pong"}` | verificarea conexiunii |

Livrare (agent → receptor): `{"op":"deliver","message":{…},"attempt":1}`. `attempt` > 1 înseamnă relivrare.

`accepted` se trimite **după** ce mesajul a fost scris pe disc (stocarea persistentă).

## Exemplu XML

```xml
<frame>
  <op>publish</op>
  <message>
    <messageId>6f1c2a3e-0000-4000-8000-000000000001</messageId>
    <correlationId>corr-42</correlationId>
    <messageType>invoice.issued</messageType>
    <schemaVersion type="int">1</schemaVersion>
    <occurredAt>2026-12-09T10:00:00.000Z</occurredAt>
    <payload type="object">
      <invoiceId>INV-7</invoiceId>
      <amountCents type="int">990</amountCents>
      <paid type="bool">false</paid>
    </payload>
  </message>
</frame>
```

Atributul `type` (`object`, `list`, `int`, `float`, `bool`, `null`, `str`) păstrează tipurile la conversia XML ↔ JSON. Elementele unei liste se numesc `<item>`.

**Validarea XML**: XML bine format, rădăcina `<frame>`, tipuri cunoscute, valori convertibile la tip, fără elemente duplicate într-un obiect, adâncime maximă 32. Apoi urmează aceeași validare a envelope-ului ca pentru JSON.

## Politici de livrare

| Situație | Comportament |
|---|---|
| receptorul nu trimite ACK în `--ack-timeout` (implicit 5 s) | mesajul se relivrează, cu `attempt` + 1 |
| receptorul se deconectează (cade) | mesajele lui în zbor se întorc în coada lui și se relivrează la reconectare |
| `--max-attempts` livrări fără ACK (implicit 5) sau NACK permanent | dead letter: mesajul nu se mai repetă |
| mesaj fără abonați | așteaptă până la primul abonat al subiectului |
| același `messageId` publicat din nou | `duplicate`, fără o a doua livrare |
| agentul cade și repornește (cu `--data`) | starea se reconstruiește din jurnal; mesajele neconfirmate nu se pierd |

Garanția este **at-least-once**: un receptor poate primi același mesaj de două ori (de exemplu, după o cădere înainte de ACK). Receptorul deduplică după `messageId` (`receiver.py --seen`).

Ordinea este FIFO pentru fiecare receptor, cu excepția relivrărilor, care trec în fața cozii.

## Erori

Forma: `{"op":"error","code","detail","requestOp","messageId"?}`. Conexiunea rămâne deschisă (cu excepția `FRAME_TOO_LARGE`). Toate sunt **permanente**: retrimiterea aceleiași cereri dă același rezultat.

| Cod | Când |
|---|---|
| `INVALID_JSON` / `INVALID_XML` | corpul cadrului nu poate fi citit |
| `INVALID_MESSAGE` | câmp lipsă, tip greșit, subiect invalid, timestamp fără UTC |
| `UNSUPPORTED_SCHEMA_VERSION` | `schemaVersion` diferit de 1 |
| `INVALID_TOPIC` / `INVALID_SUBSCRIBER` | abonare cu subiecte sau nume invalide |
| `UNKNOWN_RECEIVER` | unicast către un receptor necunoscut |
| `NOT_SUBSCRIBED` / `ALREADY_SUBSCRIBED` | ack/nack fără abonare; a doua abonare pe aceeași conexiune |
| `UNKNOWN_OP` | operație necunoscută |
| `FRAME_TOO_LARGE` | cadru peste 1 MiB; conexiunea se închide |

## Evoluție

O schimbare compatibilă (o operație nouă sau un câmp nou opțional) păstrează versiunea 1, pentru că câmpurile necunoscute sunt ignorate. O schimbare incompatibilă înseamnă un protocol nou (`v2`), pe alt port.
