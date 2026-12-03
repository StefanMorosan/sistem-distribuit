# Dovezi increment 3: degradare controlată sub încărcare

Scenariul critic: **o instanță (backend) devine lentă sau indisponibilă sub încărcare.**

Reproducere: `python scripts/run_load_scenarios.py --output docs/evidence/lab3-load-results.json` (aproximativ 2 minute). Ieșirea completă este în `lab3-load-scenarios.log`, iar cifrele brute, inclusiv distribuția pe secunde și starea gateway-ului la final, în `lab3-load-results.json`.

## Cum s-a măsurat

- **Procese reale**, repornite la fiecare experiment: Redis, două instanțe Order API (`b1`, `b2`, uvicorn, câte 40 de fire), gateway-ul. Serviciile rulează cu `SDS_LOG_LEVEL=WARNING`.
- **Încărcare:** utilizatori virtuali care trimit cereri una după alta, timp de 8 s, fiecare cu conexiunea lui. 95% sunt GET pe 200 de comenzi existente (80% pe 20 de comenzi „fierbinți”), 5% POST cu chei noi. La un 503 cu `Retry-After`, clientul așteaptă (cel mult 1 s), cum cere RFC 9110.
- **Latența** este măsurată la client, de la trimitere până la primirea răspunsului. Percentilele sunt calculate prin metoda nearest rank (`src/sds/stats.py`), deci sunt latențe observate efectiv.
- **Mașina:** Linux, 2 CPU, Python 3.13. Generatorul, gateway-ul, instanțele și Redis împart cele 2 procesoare. Concurența implicită este 8, aleasă sub punctul de saturare a CPU: la 16, latența de referință se dublează doar din cauza procesorului. Valorile absolute depind de mașină; comparațiile dintre experimente sunt cele relevante.

## Rezultate

| Experiment | Concurență | Cereri | Cereri/s | Succes | p50 ms | p95 ms | p99 ms | max ms | Cache hit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline: 2 instanțe sănătoase, fără cache | 8 | 3894 | 487 | 100% | 15,7 | 25,1 | 33,2 | 77,7 | — |
| cache: 2 instanțe sănătoase, cache Redis | 8 | 7458 | 932 | 100% | 7,3 | 18,1 | 26,4 | 56,2 | 89,8% |
| slow-unprotected: b1 lentă (800 ms), **fără protecții** | 8 | 168 | 21 | 100% | 29,7 | **818,4** | **838,2** | 838,9 | — |
| slow-protected: b1 lentă (800 ms), **cu protecții** | 8 | 3470 | 434 | 100% | 15,4 | **29,4** | **42,7** | 571,6 | — |
| slow-protected-cache: b1 lentă, protecții + cache | 8 | 6374 | 797 | 100% | 7,1 | 17,9 | 34,1 | 560,6 | 90,8% |
| crash-unprotected: b1 oprită la t = 3 s, **fără protecții** | 8 | 1476 | 185 | 97,3%* | 15,9 | 25,9 | 41,9 | 61,0 | — |
| crash-protected: b1 oprită la t = 3 s, **cu protecții** | 8 | 3775 | 472 | **100%** | 15,9 | 26,9 | 36,9 | 66,1 | — |
| overload-unprotected: 300 utilizatori, instanțe de 300 ms, **fără limitare** | 300 | 735 | 92 | 99,7% | **2588,5** | 6239,1 | **6468,9** | 6622,3 | — |
| overload-protected: același trafic, **limită 60 / 30 per instanță** | 300 | 2637 | 330 | 45,5%** | **305,1** | 845,2 | 1546,2 | 1648,0 | — |

\* Rata totală ascunde cât de grav este eșecul. Vezi distribuția pe secunde de mai jos.
\** 1436 de respingeri rapide `503 OVERLOADED`. Cele 1200 de cereri servite au p50 344 ms și p99 1575 ms, față de p50 2589 ms și p99 6469 ms fără limitare.

## Scenariul critic A: instanța b1 devine lentă (800 ms) sub încărcare

| Element | Fără protecții | Cu protecții |
|---------|----------------|--------------|
| **Stare inițială** | 2 instanțe, `SDS_GW_PROTECTIONS=off`: round robin, fără timeout scurt, fără retry, fără circuit | 2 instanțe, protecții implicite: least outstanding, timeout 0,5 s, 2 încercări, circuit per instanță |
| **Acțiune de injectare** | `SDS_FAULT_LATENCY_MS=800` pe b1: fiecare GET ocupă un fir 800 ms, ca o bază de date lentă | la fel |
| **Comportament observat** | Jumătate din cereri ajung la b1 (85 față de 84). Fiecare utilizator se blochează la fiecare a doua cerere: debitul scade de la 487 la **21 cereri/s**, p95 **818 ms**. | b1 primește doar 15 cereri. 14 depășesc timeout-ul și sunt reîncercate pe b2, după care circuitul b1 se deschide (`closed->open`). Proba half-open eșuează și circuitul se redeschide. p95 **29 ms**, debit 434 cereri/s. |
| **Mecanism de recuperare** | niciunul | timeout + retry pe altă instanță, circuit deschis, probe periodice half-open |
| **Stare finală** | 100% succes, dar p95 a crescut de peste 30 de ori, iar debitul a scăzut de 23 de ori | 100% succes, latență aproape de referință. Circuitul b1 este deschis; b1 va fi probată din nou după 5 s. |
| **Garanție** | — | o instanță lentă nu poate împinge latența cererilor peste timeout-ul încercării plus o încercare pe altă instanță (max observat: 572 ms, adică cererile din primele momente, înainte de deschiderea circuitului) |
| **Ce nu acoperă** | — | dacă **toate** instanțele sunt lente, retry-ul nu ajută: răspunsul este `504 UPSTREAM_TIMEOUT` în deadline (`test_deadline_is_propagated_and_respected`) |

Cu cache (`slow-protected-cache`), 90,8% din GET-uri nu mai ajung la nicio instanță, iar p50 coboară la 7 ms. În această rulare, o probă half-open reușită a închis circuitul b1 (`half_open->closed`), pentru că latența injectată afectează doar citirile, iar proba a fost un POST. Este limita „circuit per instanță, nu per operație” din ADR-0003.

## Scenariul critic B: instanța b1 cade în timpul încărcării

Cereri reușite / eșuate pe fiecare secundă (b1 oprită cu `kill` la t = 3 s):

| Secunda | 0 | 1 | 2 | **3** | 4 | 5 | 6 | 7 |
|---------|---|---|---|---|---|---|---|---|
| fără protecții | 437/0 | 498/0 | 461/0 | **8/8** | 8/8 | 8/8 | 8/8 | 8/8 |
| cu protecții | 490/0 | 497/0 | 487/0 | **437/0** | 459/0 | 475/0 | 430/0 | 500/0 |

| Element | Fără protecții | Cu protecții |
|---------|----------------|--------------|
| **Comportament observat** | Fiecare a doua cerere ajunge la b1 și primește `503 UPSTREAM_UNAVAILABLE` (conexiune refuzată, fără retry). Clienții respectă `Retry-After`, deci debitul cade la 16 cereri/s, **jumătate erori**. | Primele 10 cereri către b1 eșuează la conectare și sunt reîncercate imediat pe b2; clientul nu vede nicio eroare. Circuitul b1 se deschide, iar b2 preia tot traficul. |
| **Stare finală** | serviciu practic indisponibil cât timp b1 lipsește | **0 erori**, debit neschimbat (~470 cereri/s), p99 37 ms |
| **Ce nu acoperă** | — | capacitatea scade la jumătate. Dacă b2 nu poate duce singură traficul, intră în acțiune limitarea (scenariul C). |

## Scenariul C: suprasarcină (cerere peste capacitate)

Ambele instanțe răspund în 300 ms. Capacitatea totală este de circa 2 × 40 de fire / 0,3 s ≈ 266 cereri/s, iar 300 de utilizatori cer mai mult.

- **Fără limitare:** toate cererile intră și stau la coadă în instanțe. Latența crește pentru toată lumea: p50 **2,6 s**, p99 **6,5 s**. Un client cu timeout de 2 s ar renunța la mai mult de jumătate din cereri, iar acestea ar ocupa în continuare fire în instanțe.
- **Cu limitare (60 global, 30 per instanță):** cererile peste limită primesc imediat `503 OVERLOADED` + `Retry-After: 1` (1436 de respingeri). Cererile acceptate nu mai stau la coadă: **p50 344 ms** (față de 2589 ms), iar cele servite sunt **mai multe** (1200 față de 733), pentru că nu se mai pierde timp cu cozi.
- **Coada p99 de 1,5 s pentru cererile acceptate** este măsurată la client și include așteptarea pe procesor a generatorului: 300 de utilizatori pe 2 CPU, împărțite cu serverele. Într-o rulare separată cu aceeași configurație și log-uri `gateway_request` activate, durata cererilor acceptate **măsurată în gateway** a fost p50 339 ms, p95 490 ms și **p99 587 ms**, adică practic latența instanței (300 ms) plus coada scurtă admisă de limită.
- **Observat la reglare:** cu limita per instanță egală cu numărul de fire (40), răspunsurile de la limită au depășit timeout-ul. Timeout-urile au deschis circuitul pe **ambele** instanțe, deși erau sănătoase, și toate cererile au primit `NO_BACKEND_AVAILABLE`. Limitele trebuie să rămână sub capacitate; este o limită documentată în ADR-0003.

## Teste automate care susțin aceste comportamente

- `tests/test_gateway.py`: balansare, bulkhead, timeout, retry pe altă instanță (GET, POST cu sau fără cheie), deadline, circuit (deschidere, probă, închidere), limitare 503, cache (MISS/HIT/TTL, `no-store`, coalescență, `STALE`, fail-open).
- `tests/test_cache.py`: TTL după stare, Redis (fakeredis), invalidare din worker cap la cap.
- `tests/test_resilience.py`: tranzițiile circuitului cu ceas simulat, limitarea, single-flight, percentile.
- `tests/test_payment_breaker.py`: circuitul worker → Payment Service; worker-ul face pauză și nu consumă încercări de livrare.
- `tests/test_real_network_lab3.py`: gateway, instanțe și Redis reale; instanță oprită, Redis căzut, instanță lentă.
