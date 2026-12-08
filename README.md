# Sistem distribuit — proiect PAD

Proiectul de semestru la Programarea aplicațiilor distribuite. Am făcut un singur sistem și l-am completat în patru laboratoare:

1. mesaje între servicii (lab1);
2. apeluri HTTP între servicii și contracte (lab2);
3. cache, încărcare și protecție când un serviciu merge greu (lab3);
4. rulare în Docker, health checks și diagnostic (lab4).

Sistemul în sine e simplu: primește comenzi și le plătește. Partea interesantă e ce se întâmplă când ceva se strică: un mesaj vine de două ori, un răspuns se pierde, un server e lent sau cade. Fiecare laborator ia o astfel de problemă, o provoacă intenționat și arată cum o rezolvă sistemul.

## Cum îl pornești

**Fără Docker** (merge direct pe Windows):

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1          # pe Linux/macOS: source .venv/bin/activate
pip install -r requirements-dev.txt
python scripts/run_local_stack.py   # pornește tot; Ctrl+C oprește tot
```

Apoi, într-un al doilea terminal, verifici că totul merge:

```powershell
python scripts/smoke_test.py
```

**Cu Docker:**

```bash
python scripts/generate_secrets.py   # o singură dată
docker compose up -d --build --wait  # pornește toate cele 6 servicii
python scripts/smoke_test.py         # verificare
docker compose down                  # oprire
```

Totul se accesează prin gateway, pe **http://127.0.0.1:8000**. Pașii detaliați (cum pornești, verifici, cauți o problemă și oprești) sunt în `docs/runbook.md`.

## Cum funcționează

Drumul unei comenzi:

```
Client → Gateway → Order API (b1 sau b2) → baza de date + outbox → Broker → Worker → Payment Service
                ↘ Redis (cache)                                            ↘ șterge din cache după plată
```

- **Gateway**: singura intrare. Împarte cererile între cele două instanțe Order API și le ocolește pe cele care merg greu.
- **Order API**: primește comanda, o salvează și pune un mesaj în coadă.
- **Broker**: coada de mesaje (în SQLite).
- **Worker**: ia mesajele din coadă și cere plata.
- **Payment Service**: serviciul „extern” de plăți.

Diagramele pentru fiecare laborator sunt în `docs/diagrams/`.

## Ce face fiecare laborator

**Lab 1 — mesaje.** Dacă worker-ul cade după ce a procesat o comandă, dar înainte să confirme (ACK), mesajul vine din nou. Ca să nu se proceseze de două ori, fiecare mesaj are un ID, iar al doilea e ignorat. Mesajele stricate nu se repetă la nesfârșit, ci ajung într-o coadă separată (dead letter).

**Lab 2 — apeluri între servicii.** Dacă plata se face, dar răspunsul se pierde pe drum, worker-ul nu știe dacă s-a plătit. Soluția e ca fiecare cerere să aibă o cheie (`Idempotency-Key`). Dacă se trimite din nou cu aceeași cheie, serviciul răspunde „deja făcut” și nu plătește a doua oară. Fiecare apel are o limită de timp, iar dacă rezultatul tot nu e clar, worker-ul întreabă serviciul.

**În plus, după indicațiile de pe Moodle (agentul de mesaje):** un broker separat, la care sender-ul și receiver-ul se conectează prin rețea:

- **partea 1, pe socket-uri TCP.** Mesajele merg în JSON sau XML, iar brokerul le trimite după tipul lor. Merge cu mai mulți abonați la același tip (multicast) sau cu un singur receptor ales (unicast). Fiecare client e servit de un fir de execuție separat. Mesajele pot sta doar în memorie sau pe disc, ca să nu se piardă dacă brokerul cade;
- **partea 2, pe gRPC.** Același broker, dar mesajele sunt descrise într-un fișier `.proto`, iar codul de rețea e generat automat.

Și aici, dacă receiver-ul cade înainte de ACK, primește mesajul din nou și îl recunoaște după ID. Un mesaj stricat e refuzat cu un cod de eroare, iar brokerul merge mai departe.

**Lab 3 — încărcare.** Dacă unul din cele două servere devine lent sau cade, gateway-ul:

- trimite cererile la celălalt server;
- nu mai așteaptă la nesfârșit (timeout);
- încetează să mai trimită la serverul cu probleme o vreme (circuit breaker);
- refuză imediat ce trece peste capacitate, în loc să țină cererile la coadă.

Mai e și un cache Redis pentru citiri. Am măsurat totul: cu un server lent, 95% din cereri au durat sub 29 ms cu protecții, față de 818 ms fără.

Tot aici, după indicațiile Web Proxy de pe Moodle, Order API mai are:

- o listă de comenzi cu `offset` și `limit`;
- un `PUT`, cu care trimiți o comandă cu ID-ul ales de tine;
- răspunsuri în XML, dacă le ceri cu `Accept: application/xml`. Cache-ul ține separat varianta JSON și varianta XML.

**Lab 4 — Docker și diagnostic.** Fiecare serviciu rulează în container. Fiecare spune singur dacă e bine (`/health/ready`), iar parola dintre servicii nu e în cod. GitHub Actions rulează testele la fiecare push. Cu `trace.py` poți urmări o comandă prin toate serviciile după ID-ul ei.

## Testele și dovezile

```powershell
python -m pytest -q                          # toate testele (297), cam 25 de secunde
python scripts/run_failure_scenario.py       # lab1: consumatorul cade înainte de ACK
python scripts/run_rpc_failure_scenario.py   # lab2: răspunsul se pierde după plată
python scripts/run_broker_demo.py            # brokerul pe socket-uri și pe gRPC, cu procese separate (~10 s)
python scripts/run_load_scenarios.py --cache memory   # lab3: măsurători sub încărcare (~2 minute)
python scripts/run_container_scenarios.py    # lab4: probleme provocate în Docker (cere Docker)
```

Rezultatele salvate și explicațiile sunt în `docs/evidence/`. De ce am ales fiecare soluție e scris în `docs/adr/`, câte un fișier pe laborator (plus `0005` pentru brokerul pe socket-uri și gRPC). Fiecare ADR spune ce problemă rezolvă, ce alternative am avut, ce am presupus, ce urmează din decizie și unde se oprește soluția.

Ca să pornești brokerul de mână, fiecare comandă în alt terminal (cu `PYTHONPATH=src`):

```powershell
python -m sds.msgbroker.socket_broker --data data/broker.jsonl     # sau grpc_broker pentru gRPC
python -m sds.msgbroker.receiver --id r1 --topics order.created
python -m sds.msgbroker.sender --topic order.created --count 3
```

## Unde e fiecare lucru

```
src/sds/         codul
src/sds/msgbroker/ brokerul pe socket-uri și pe gRPC
tests/           testele
scripts/         scripturi de pornire, verificare și demonstrație
contracts/       descrierea API-urilor și a mesajelor (inclusiv broker_v1.proto)
docs/adr/        de ce am ales fiecare soluție
docs/evidence/   rezultatele scenariilor de eșec
docs/diagrams/   diagrame
docs/runbook.md  cum pornești, verifici și oprești sistemul
compose.yaml     tot sistemul în Docker
```

## Ce îți trebuie

- Python 3.11 sau mai nou.
- Docker e opțional. Fără el folosești `run_local_stack.py`.
- Redis e opțional. Fără el, cache-ul stă în memorie (`SDS_CACHE_URL=memory`).

## Setări

Setările se dau prin variabile de mediu sau într-un fișier `.env`. Lista completă, cu explicații, e în `.env.example`. Cele mai importante:

| Variabilă | Implicit | Ce face |
|-----------|----------|---------|
| `SDS_CACHE_URL` | gol | unde stă cache-ul: gol = fără cache, `memory` sau `redis://...` |
| `SDS_GW_BACKENDS` | `http://127.0.0.1:8001` | serverele Order API din spatele gateway-ului |
| `SDS_GW_PROTECTIONS` | `on` | `off` oprește toate protecțiile gateway-ului (doar pentru comparație) |
| `SDS_MAX_ATTEMPTS` | `5` | de câte ori se încearcă un mesaj înainte de dead letter |
| `SDS_RPC_DEADLINE_S` | `5` | cât poate dura în total o plată, cu tot cu reîncercări |
| `SDS_PAYMENT_API_TOKEN_FILE` | gol | fișierul cu parola dintre worker și Payment Service |
| `SDS_LOG_LEVEL` | `INFO` | cât de detaliate sunt log-urile |
| `SDS_FAULT_LATENCY_MS` | `0` | doar pentru demonstrații: face un server să răspundă încet |

Ca să vezi setările active, cu parolele ascunse: `python -m sds.config` (cu `PYTHONPATH=src`).

## Ce nu face

- Nu garantează că un mesaj vine o singură dată. Garantează doar că efectul lui se aplică o singură dată.
- Totul rulează pe un singur calculator, pentru că baza de date e SQLite.
- Limitele și timeout-urile sunt fixe, alese după teste pe calculatorul meu.
- Docker Compose nu repornește singur un serviciu „bolnav”, doar unul care s-a oprit cu eroare.
- Numărul de worker-i se schimbă manual.

## Versiuni predate

Fiecare laborator are un tag pe GitHub: `lab1-v1.0`, `lab2-v1.0`, `lab3-v1.0`, `lab4-v1.0`. Corecturile se predau cu un tag nou (de exemplu `lab4-v1.1`), fără să muți tag-urile vechi.
