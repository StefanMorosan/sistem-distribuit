# ADR-0002: RPC prin HTTP cu cheie de idempotență, deadline propagat și reconciliere (increment 2)

**Status:** acceptat
**Data:** 2026-11-26

## Context

Worker-ul de plăți apelează sincron serviciul extern Payment Service. Scenariul critic: **plata se efectuează, dar răspunsul se pierde**. Clientul nu poate distinge „neefectuată” de „efectuată, fără răspuns”. Un retry orb poate plăti de două ori, iar lipsa retry-ului lasă comanda neplătită. Un apel fără limită de timp poate depăși lease-ul din broker (ADR-0001), iar atunci mesajul este redat altui worker în timpul apelului.

## Decizia

1. **HTTP/JSON (FastAPI)**, versiune majoră în cale (`/v1`), contract OpenAPI în `contracts/`, verificat automat (`contract_compat.py`).
2. **`Idempotency-Key` obligatoriu la POST.** Serverul rezervă atomic cheia, face commit și memorează rezultatul. Aceeași cheie și același corp întorc același răspuns; alt corp întoarce 409. Cheia plății este de business: `pay-{orderId}`.
3. **Retry finit, numai pentru erori tranzitorii** (conexiune, timeout, 503, 409 „în procesare”, 5xx), cu backoff exponențial și full jitter. Niciun retry la 4xx de contract.
4. **Deadline total** pentru toate încercările, propagat ca buget relativ în `X-Timeout-Ms`. Serverul îl verifică înainte de commit și abandonează fără efect (anulare cooperativă). Este impus `SDS_RPC_DEADLINE_S < SDS_VISIBILITY_TIMEOUT_S`.
5. **Fallback la rezultat necunoscut:** reconciliere cu `GET /v1/payments/{key}`. Dacă nici aceasta nu reușește, worker-ul face NACK, iar broker-ul redă mesajul cu aceeași cheie. Comanda rămâne `accepted`: nu este declarată nici plătită, nici eșuată.
6. **Transactional outbox:** comanda și evenimentul sunt scrise în aceeași tranzacție; publicarea are loc după commit.

## Alternative analizate

| Alternativă | De ce nu |
|-------------|----------|
| Retry fără cheie | Scenariul B din dovezi: două plăți pentru o comandă. |
| Fără retry | O eroare tranzitorie devine eșec, iar clientul nu află dacă plata s-a făcut. |
| gRPC | Are deadline și anulare native, dar ambiguitatea rămâne aceeași (decizia 2 este necesară oricum), iar un contract binar e mai greu de inspectat. |
| Deadline absolut (oră UTC) | Depinde de sincronizarea ceasurilor. |
| Publicare directă în broker din API | O cădere după commit pierde evenimentul. |

## Ipoteze

- Payment Service respectă contractul: aceeași `Idempotency-Key` cu același corp produce cel mult un efect.
- Un 4xx de contract este permanent: retrimiterea aceleiași cereri nu o face validă.
- Rețeaua poate pierde cereri și răspunsuri, dar nu le modifică (fără corupere sau reordonare în interiorul unei cereri HTTP).
- `orderId` identifică unic comanda, deci `pay-{orderId}` este o cheie stabilă între încercări și reporniri.
- Clientul și serverul nu au ceasuri sincronizate; de aceea se transmite un buget relativ, nu o oră absolută.

## Consecințe

- Payment Service păstrează fiecare cheie. Fără retenție, tabela crește (increment 4).
- În caz de eșec, latența crește până la deadline, plus redarea din broker. După `SDS_MAX_ATTEMPTS` livrări, comanda devine `needs_reconciliation`.
- Un 5xx de la un intermediar este tratat ca necunoscut: duce la mai multe reconcilieri, dar la nicio plată dublă.

## Limita cunoscută

- Între verificarea deadline-ului și commit rămâne o fereastră mică: plata se poate face după ce clientul a renunțat. O acoperă cheia de idempotență.
- Bugetul propagat nu scade timpul petrecut în rețea. O cerere aflată în zbor se termină cel târziu la timeout-ul încercării.
- Dacă procesarea depășește lock-ul cheii (cel puțin `SDS_PAYMENT_LOCK_S` și cel puțin cât bugetul cererii), o a doua cerere poate prelua cheia. Tabela păstrează un singur rezultat, dar un efect extern real ar putea fi dublat.
- Garanția acoperă un singur Payment Service cu o singură bază SQLite.
