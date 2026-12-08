# ADR-0005: Agent de mesaje în rețea: socket-uri TCP (partea 1) și gRPC (partea 2)

**Status:** acceptat
**Data:** 2026-12-09

## Context

Indicațiile metodice din tab-ul „Comunicare fiabilă și mesagerie” cer un agent de mesaje la care emițătorul și receptorul se conectează prin rețea: mai întâi peste socket-uri (cu protocol propriu, mesaje JSON/XML, cereri concurente, stocare transientă și persistentă, rutare, Publisher/Subscriber), apoi același sistem peste un RPC (gRPC sau Thrift). Broker-ul din ADR-0001 este o bază SQLite folosită direct de procese de pe aceeași mașină, deci nu acoperă comunicarea prin rețea.

Problema: același comportament de livrare (at-least-once, ACK, relivrare, dead letter) trebuie păstrat când între componente apare rețeaua, unde conexiunile cad, mesajele pot fi invalide, iar agentul însuși poate cădea.

## Decizia

1. **Un singur nucleu, două transporturi.** `BrokerCore` face validarea, stocarea, rutarea și livrarea. `socket_broker.py` și `grpc_broker.py` doar traduc din formatul lor. Arhitectura rămâne aceeași, implementarea diferă, cum cere partea 2.
2. **TCP, nu UDP.** Livrarea cere confirmare și ordine pe conexiune; TCP le dă. Peste TCP, fiecare cadru are prefix de lungime (4 octeți), ca granițele mesajelor să fie sigure.
3. **JSON și XML pe același socket.** Formatul se recunoaște după primul caracter, iar răspunsul pleacă în același format. XML păstrează tipurile prin atributul `type` și este validat structural (DOM cu ElementTree).
4. **Un fir de execuție per conexiune** (`ThreadingTCPServer`) pentru cereri și **fire de livrare** (work jobs) care iau mesajele din cozi. Livrarea se face în afara lock-ului nucleului: un receptor lent nu blochează agentul.
5. **Rutare după subiect = `messageType`.** Fiecare abonat la subiect primește propria copie (multicast la nivel de aplicație). Publicarea cu `to` trimite mesajul unui singur receptor (unicast). Abonarea este durabilă, după `subscriberId`.
6. **Livrare at-least-once:** ACK cu termen, relivrare, cel mult `max_attempts` livrări, apoi dead letter; NACK permanent = dead letter imediat. Publicarea este idempotentă după `messageId`.
7. **Stocare:** transientă (dicționare și `deque` protejate de lock) sau persistentă (`--data`): jurnal JSON Lines scris de un fir dedicat, cu `fsync` pe grup; `accepted` se trimite după scrierea pe disc; la pornire, starea se reconstruiește din jurnal.
8. **gRPC + protobuf** pentru partea 2: contract în `contracts/broker_v1.proto`, cod generat păstrat în repository și verificat în CI (`scripts/gen_grpc.py --check`); abonarea este un flux server → client; fiecare apel unar are deadline.

## Alternative analizate

| Alternativă | De ce nu |
|-------------|----------|
| UDP (inclusiv multicast IP) | Fără confirmare, fără ordine, pachete pierdute în tăcere; multicast IP funcționează doar într-o rețea locală. Ar trebui reconstruit peste UDP exact ce oferă TCP. |
| Un mesaj pe linie (delimitat de `\n`) | Un payload cu `\n` sau un JSON invalid strică granițele mesajelor următoare. |
| Un singur format (doar JSON) | Indicațiile cer XML; recunoașterea după primul caracter le permite pe amândouă fără un câmp suplimentar. |
| I/O asincron (asyncio) în loc de fire | Mai eficient la mii de conexiuni, dar indicațiile cer explicit thread-per-request, iar firele sunt mai ușor de urmărit la susținere. |
| Pull (receptorul întreabă periodic) | Presiune inutilă pe agent când sunt mulți receptori; indicațiile recomandă Publisher/Subscriber (push). |
| Apache Thrift | Echivalent ca model; gRPC are suport mai bun în Python, fluxuri native și deadline-uri incluse în protocol. |
| RabbitMQ / Kafka | Ar rezolva problema, dar scopul lucrării este construirea agentului. |
| SQLite ca stocare persistentă | Funcționează (ADR-0001), dar jurnalul append-only arată direct serializarea asincronă cerută. |

## Ipoteze

- Mesajele sunt mici (sub 1 MiB) și încap în memorie împreună cu toate cozile.
- Un receptor care nu confirmă în `ack_timeout` este căzut sau blocat; prelucrarea normală este mult mai scurtă.
- Receptorii sunt idempotenți după `messageId` (garanția este at-least-once, nu exactly-once).
- Există un singur agent; nu se cere replicare.
- Discul confirmă corect `fsync`.

## Consecințe

- Emițătorul și receptorul nu se cunosc: vorbesc doar cu agentul, prin nume logice (subiecte, `subscriberId`).
- Un mesaj invalid primește un cod de eroare, iar agentul și conexiunea merg mai departe.
- Agentul poate fi repornit fără pierderi; mesajele confirmate nu se mai livrează, iar cele neconfirmate se livrează din nou.
- Codul de rețea scris de mână (încadrare, formate, erori) din partea 1 dispare în partea 2: îl generează gRPC din `.proto`.

## Limita cunoscută

- Agentul este un singur punct de eșec: cât e oprit, nu se pot publica mesaje (emițătorul reîncearcă).
- Jurnalul persistent doar crește; nu există compactare.
- Numărul de livrări (`attempt`) nu se salvează: după repornirea agentului, numărătoarea începe de la 1.
- Un fir per conexiune limitează numărul de clienți simultani la sute, nu la mii.
- Fără autentificare și fără TLS: potrivit doar pentru o rețea de încredere.
