# Dovada: agentul de mesaje pe socket-uri (partea 1) și pe gRPC (partea 2)

Reproducere: `python scripts/run_broker_demo.py` (aproximativ 10 s). Ieșirea completă, cu log-urile JSON ale tuturor proceselor, este în `lab2-broker-demo.log`.

Fiecare componentă este un **proces separat**, conectat prin rețea reală pe `127.0.0.1`:
- un agent (`sds.msgbroker.socket_broker` sau `sds.msgbroker.grpc_broker`), cu stocare persistentă (`--data`);
- trei receptori (`sds.msgbroker.receiver`): `receiver-a` pe `order.created`, `receiver-b` pe `order.created` și `invoice.issued`, `receiver-c` pe `invoice.issued`;
- un sender (`sds.msgbroker.sender`) pornit pentru fiecare trimitere.

Aceiași pași rulează pe ambele transporturi. Doar pasul 3 diferă: pe socket se trimite XML, iar pe gRPC formatul este protobuf.

| Pas | Ce se face | Ce se observă | Rezultat (socket și gRPC) |
|-----|------------|---------------|---------------------------|
| 1. Rutare și multicast | 2 × `order.created`, 1 × `invoice.issued` | a: 2 mesaje; b: 3; c: 1 | fiecare receptor primește exact subiectele lui |
| 2. Unicast | `--to receiver-a` | doar `receiver-a` primește mesajul; `receiver-b` (abonat la același subiect) nu | trece |
| 3. XML (socket) | sender cu `--format xml` și payload cu `int` și `bool` | `receiver-c` (abonat în JSON) primește `{"invoiceId":"INV-7","amountCents":990,"paid":false}` | tipurile se păstrează |
| 4. Mesaj invalid | subiect `Order Created`, trimis fără validare locală | `respins: INVALID_MESSAGE`; în log-ul agentului: `message.rejected`; mesajul următor: `accepted` | agentul nu cade |
| 5. Scenariul critic | `receiver-a` face efectul și se oprește înainte de ACK (`--crash-after 1`, cod de ieșire 3) | la repornire, același `messageId` este livrat din nou cu `attempt: 2`; receptorul îl găsește în fișierul `--seen` și loghează `message.duplicate_ignored` | un singur efect |
| 6. Persistență | `receiver-a` oprit; 3 mesaje publicate; agentul oprit și repornit | `broker.restored` cu `pending: 3`; după reconectare, `receiver-a` primește toate cele 3 mesaje | nicio pierdere |

## Ce garantează și ce nu

- **At-least-once:** un mesaj acceptat ajunge la fiecare abonat cel puțin o dată, chiar dacă receptorul sau agentul cade. Duplicatele (pasul 5) le elimină receptorul, după `messageId`.
- **Nu repetă la infinit:** după `--max-attempts` livrări fără ACK, sau după un NACK permanent, mesajul ajunge în dead letter (testat în `tests/test_msgbroker_transports.py`).
- **Nu acoperă:** căderea discului agentului și mai mulți agenți replicați (limitele din ADR-0005).

Testele automate pentru aceleași comportamente, pe ambele transporturi și în ambele formate: `tests/test_msgbroker_core.py` și `tests/test_msgbroker_transports.py`.
