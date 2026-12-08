# ADR-0004: Livrare în containere, health checks cu trei stări, secrete din fișiere și CI (increment 4)

**Status:** acceptat
**Data:** 2026-12-02

## Context

Șase procese porneau manual, în terminale separate. Lipseau o procedură reproductibilă de pornire și oprire, un semnal că un serviciu poate primi trafic, un loc pentru secrete și o verificare automată. Scenariul critic: latență injectată, un serviciu indisponibil sau un worker saturat, diagnosticate și recuperate prin proceduri documentate.

## Decizia

1. **O singură imagine** pentru toate serviciile Python (comanda diferă per serviciu), utilizator fără privilegii (uid 10001), fără secrete în imagine, configurație doar prin variabile de mediu.
2. **Docker Compose** descrie întregul sistem: rețea internă, un singur port publicat (gateway), volume pentru date, `depends_on: service_healthy` pentru ordinea de pornire, `restart: on-failure`.
3. **Health checks în trei stări:** `/health/live` (procesul răspunde, fără dependențe) și `/health/ready` (`ready` / `degraded` / `not_ready`). O dependență opțională căzută dă `degraded`, nu `not_ready`: broker-ul pentru Order API (outbox-ul acoperă) sau Payment Service pentru worker (worker-ul face pauză). Verificările sunt ieftine, cu timeout și rezultat reținut 1 s.
4. **Secretul** (tokenul worker → Payment Service) vine din `SDS_X_FILE` (Docker secret montat în `/run/secrets`). E comparat în timp constant și mascat în `python -m sds.config`. Un token greșit este eroare de configurare: worker-ul face pauză, mesajele nu ajung în dead letter.
5. **CI (GitHub Actions):** teste pe Python 3.11 și 3.13, verificarea contractelor, build, `compose up --wait`, smoke test cap la cap, apoi același test cu o instanță oprită.
6. **Diagnostic:** log-uri JSON pe stdout, `scripts/trace.py` (un flux după `correlationId`, prin toate containerele), `/gateway/status`, readiness-ul worker-ului cu backlog-ul din broker.

## Alternative analizate

| Alternativă | De ce nu |
|-------------|----------|
| Kubernetes | Disproporționat pentru un laptop; compose acoperă cerințele. |
| Un singur health check | Repornirea unui serviciu sănătos din cauza unei dependențe căzute nu repară nimic și pierde starea din memorie (circuite, cache). |
| Secrete în variabile de mediu | Vizibile în `docker inspect` și moștenite de procesele copil. Rămân acceptate pentru rularea locală, fără Docker. |
| Câte o imagine per serviciu | Patru build-uri pentru același cod; diferă doar comanda. |

## Ipoteze

- Toate serviciile rulează pe o singură gazdă Docker; scalarea pe mai multe mașini nu este cerută în acest increment.
- Secretul se schimbă rar, deci repornirea serviciului la rotire este acceptabilă.
- O dependență opțională căzută (broker, Payment Service) este o situație temporară, pe care serviciul o poate tolera fără repornire.
- Mediul de CI (GitHub Actions, Ubuntu) poate rula Docker Compose și Redis.
- Log-urile pe stdout sunt colectate de platformă (Docker), deci aplicația nu gestionează fișiere de log.

## Consecințe

- Pornire, verificare și oprire cu trei comenzi (`docs/runbook.md`). Același sistem rulează și fără Docker (`scripts/run_local_stack.py`).
- Docker Compose nu repornește un container `unhealthy`, doar unul care s-a oprit cu eroare. Starea `unhealthy` este o informație de diagnostic, nu o acțiune automată.
- Datele SQLite sunt pe volume partajate de containere de pe aceeași gazdă: sistemul nu se poate întinde pe mai multe mașini fără o bază de date de rețea.

## Limita cunoscută

- Readiness-ul nu detectează lentoarea: o instanță cu 800 ms per cerere rămâne `healthy`. Lentoarea este tratată pasiv de gateway (timeout + circuit).
- Readiness-ul gateway-ului se bazează pe circuite (eșecuri observate), nu pe sonde active către instanțe.
- Secretul nu se rotește fără repornirea serviciilor. Docker Compose (fără Swarm) montează fișierul cu permisiunile gazdei (0644).
