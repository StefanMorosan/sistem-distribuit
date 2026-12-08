# ADR-0001: Livrare at-least-once cu consumator idempotent (increment 1)

**Status:** acceptat
**Data:** 2026-11-26

## Context

Fluxul producer–broker–consumer trebuie să livreze fiecare comandă către efectul ei local (înregistrarea comenzii) fără ca un eșec parțial să producă comenzi duplicate. Scenariul critic al incrementului este: consumatorul cade după realizarea efectului local, dar înainte de ACK. Broker-ul nu știe dacă efectul a fost aplicat, deci trebuie să redea mesajul. Efectul și ACK-ul sunt în stocuri diferite, deci nu pot fi comise atomic.

## Decizia

1. Livrarea este **at-least-once**: broker-ul redă un mesaj dacă nu primește ACK până la expirarea visibility timeout.
2. Efectul local este **idempotent**: tabela efectului are cheia primară `messageId`. Inserarea și detectarea duplicatului sunt o singură instrucțiune SQL atomică.
3. ACK-ul se trimite **după** efect. Dacă procesul cade între cele două, redarea produce un duplicat care este ignorat.
4. ACK/NACK sunt protejate prin **fencing token** (numărul încercării). Un consumator întârziat nu poate confirma o livrare pe care broker-ul a redat-o altcuiva.
5. Retry-ul este **limitat** (`SDS_MAX_ATTEMPTS`), cu backoff exponențial și full jitter. Erorile permanente (contract încălcat) merg direct în dead letter.
6. `publish` este idempotent după `messageId`, deci retry-ul producătorului nu creează duplicate în broker.

## Alternative analizate

| Alternativă | De ce nu |
|-------------|----------|
| **At-least-once fără deduplicare** | Dovedit greșit în scenariul B (`tests/test_failure_scenarios.py::test_without_idempotency...`): două comenzi pentru aceeași solicitare. |
| **Exactly-once declarat** | Nu este demonstrabil în acest increment: efectul și ACK-ul sunt în stocuri diferite. Cerința proiectului cere ca astfel de afirmații să fie delimitate și demonstrate; nu le acceptăm. |
| **Tranzacție comună efect + ACK** (aceeași bază de date pentru broker și efect) | Ar oferi atomicitate, dar cuplează consumatorul de implementarea broker-ului și nu se extinde la un broker extern (ex. RabbitMQ, Kafka) în increment-urile următoare. |
| **Transactional outbox** | Potrivit pentru publicare, nu rezolvă problema consumatorului. Poate fi discutat în increment-ul 2. |
| **Deduplicare numai în broker** | Insuficient: broker-ul nu vede efectul; după căderea de după efect, nu știe că efectul există. |

## Ipoteze

- Efectul local (inserarea comenzii) și deduplicarea se fac în aceeași bază de date, deci pot fi atomice într-o singură instrucțiune SQL.
- Mesajele duplicate sunt rare, iar costul lor este doar o verificare de cheie primară.
- Un consumator care nu confirmă în visibility timeout este considerat căzut; durata prelucrării normale este mult sub acest timp.
- Ordinea mesajelor nu este necesară pentru corectitudine: fiecare comandă este independentă de celelalte.
- Ceasul local este monoton pe durata unui lease.

## Consecințe

- Consumatorii trebuie să fie idempotenți. Orice efect nou trebuie să aibă o cheie de idempotență (aici `messageId`).
- Latența crește cu visibility timeout-ul la o cădere reală (în demonstrație: 10 s; implicit în config: 30 s).
- Broker-ul SQLite are un singur scriitor: este potrivit pentru demonstrație și teste, nu pentru încărcare mare.
- Logurile conțin `correlationId`, `messageId`, rezultat și cod de eroare, dar nu conțin payload-ul.

## Limita cunoscută

- Deduplicarea este după `messageId`. Două mesaje diferite pentru **aceeași comandă de business** (același `orderId`, `messageId` diferit) produc două efecte. Aceasta este o problemă de domeniu, rezolvată prin cheie de business și constrângere unică, și nu este acoperită aici.
- Garanția este valabilă pentru o singură instanță a consumatorului și un singur fișier SQLite. Nu este demonstrată pentru mai mulți consumatori concurenți pe broker-e distribuite.
- Dacă ceasul sistemului sare înapoi, lease-urile pot expira prematur. Nu este tratat.
