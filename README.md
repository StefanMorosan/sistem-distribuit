# Sistem distribuit reziliент — proiect longitudinal

Același sistem este extins în patru increment-uri. Acest document descrie **increment 1: comunicare fiabilă și mesagerie**.

## Structura

```
src/sds/          cod: contracte, producător, broker, consumator, log-uri, configurație
contracts/        contractele de mesaj (versiunea 1)
tests/            teste: logică locală, contracte, scenarii de eșec
scripts/          scenariul de eșec reprodus automat
docs/adr/         Architecture Decision Records
docs/diagrams/    diagrame
docs/evidence/    dovezile scenariilor de eșec
```

## Cerințe

- Python 3.11 sau mai nou (testat cu 3.13).
- Nicio dependență la rulare. Pentru teste: `pytest` (vezi `requirements-dev.txt`).

## Instrucțiuni de reproducere

```bash
python3 -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
cp .env.example .env                 # opțional; valorile implicite sunt în src/sds/config.py

python -m pytest -q                  # toate testele (49)
python scripts/run_failure_scenario.py   # scenariile de eșec, cu loguri JSON
```

Ieșirea scenariilor salvată ca dovadă: `docs/evidence/lab1-failure-scenario.log`, iar analiza este în `docs/evidence/lab1-failure-scenario.md`.

## Configurare

Toate valorile dependente de mediu vin din variabile de mediu, documentate în `.env.example`:

| Variabilă | Implicit | Rol |
|-----------|----------|-----|
| `SDS_BROKER_DB` | `data/broker.db` | fișierul SQLite al broker-ului |
| `SDS_ORDERS_DB` | `data/orders.db` | fișierul SQLite al efectului local |
| `SDS_VISIBILITY_TIMEOUT_S` | `30` | cât timp un mesaj livrat rămâne invizibil fără ACK |
| `SDS_MAX_ATTEMPTS` | `5` | număr maxim de încercări înainte de dead letter |
| `SDS_BASE_BACKOFF_S` / `SDS_MAX_BACKOFF_S` | `1` / `60` | backoff exponențial cu plafon și full jitter |

## Garanții

- Livrare **at-least-once**, cu efect local **idempotent** după `messageId` (ADR-0001).
- `publish` este idempotent după `messageId`.
- Retry finit, cu backoff și jitter. Erorile permanente merg direct în dead letter.
- ACK-urile sunt protejate prin fencing token: un consumator întârziat nu poate confirma o livrare redată altcuiva.
- Fiecare log conține `correlationId`, `messageId`, rezultat, durată; niciun payload.

## Limite

- **Nu este exactly-once.** Efectul și ACK-ul sunt în stocuri diferite.
- Deduplicarea este după `messageId`. Două mesaje diferite pentru aceeași comandă de business produc două efecte. Necesită cheie de business.
- Broker-ul este SQLite cu un singur scriitor: potrivit pentru demonstrație, nu pentru încărcare mare sau mai multe mașini.
- Nu există încă API HTTP, health checks sau containere: sunt în increment-urile 2 și 4.
- Ceasul este injectabil în teste; în producție se folosește ceasul sistemului.

## Predare (lab1-v1.0)

```bash
git add -A && git commit -m "lab1: comunicare fiabilă și mesagerie"
git tag lab1-v1.0
git push origin main --tags
```

Tag-ul `lab1-v1.0` nu se mută după evaluare. Corecturile se fac cu `lab1-v1.1`.
