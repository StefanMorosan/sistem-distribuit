# ADR-0003: Gateway Python cu cache Redis, load balancing și protecții împotriva dependențelor lente (increment 3)

**Status:** acceptat
**Data:** 2026-12-02

## Context

Order API rulează în mai multe instanțe, iar clienții citesc repetat starea comenzilor. Scenariul critic: **o instanță devine lentă sau indisponibilă sub încărcare**. Problema este propagarea eșecului: cererile așteaptă, ocupă conexiuni și fire, iar latența crește pentru toți.

## Decizia

1. **Gateway propriu în Python (FastAPI + httpx async)**, nu nginx: protecții testabile, rulează pe Windows fără Docker.
2. **Load balancing „least outstanding requests”**: o instanță lentă acumulează cereri în curs și primește automat mai puțin trafic.
3. **Timeout per încercare și deadline total**, propagate în `X-Timeout-Ms`. Retry pe **altă** instanță, cu backoff și jitter: GET întotdeauna, POST doar cu `Idempotency-Key`.
4. **Circuit breaker per instanță**, după proporția eșecurilor într-o fereastră glisantă, cu probă half-open. Același mecanism protejează apelul worker → Payment Service. Cât timp acel circuit e deschis, worker-ul nu mai preia mesaje.
5. **Bulkhead per instanță și limită globală de concurență**, cu respingere rapidă `503 OVERLOADED` + `Retry-After`, în loc de o coadă nelimitată.
6. **Cache Redis partajat**, cu TTL din `Cache-Control` (TTL după stare: 300 s pentru stările finale, 2 s pentru celelalte), invalidare din worker, coalescența cererilor identice și copie de rezervă servită doar la eșec (`X-Cache: STALE`). Cache-ul este fail-open: are timeout și circuit propriu.

## Alternative analizate

| Alternativă | De ce nu |
|-------------|----------|
| nginx | Bun ca proxy, dar circuit breaker și retry condiționat de idempotență nu se pot exprima fără module; pe Windows cere Docker din increment 3. Poate sta în fața gateway-ului în increment 4. |
| Round robin | Experimentul `slow-unprotected`: jumătate din cereri așteaptă instanța lentă (p95 818 ms). |
| Cache în memorie | Nu este partajat între instanțe de gateway și nu poate fi invalidat din worker. Rămâne opțiune (`SDS_CACHE_URL=memory`). |
| TTL fix pentru toate | Lung: clientul vede `accepted` mult după plată. Scurt: cache inutil pentru comenzile finalizate, care sunt majoritatea. |
| Coadă nelimitată | Experimentul `overload-unprotected`: p50 2,6 s, p99 6,5 s pentru toți. |

## Ipoteze

- Citirile sunt mult mai frecvente decât scrierile, iar comenzile în stare finală nu se mai schimbă.
- O instanță lentă se vede prin cereri în curs care se acumulează și prin timeout-uri, nu neapărat prin erori explicite.
- Instanțele Order API sunt interschimbabile: orice instanță poate servi orice cerere, pentru că starea este în baza de date comună.
- Redis este o optimizare, nu o sursă de adevăr: când lipsește, sistemul rămâne corect, doar mai lent.
- Încărcarea măsurată pe mașina de test este reprezentativă pentru alegerea limitelor de concurență.

## Consecințe

- Gateway-ul devine punct de trecere unic; redundanța lui ține de increment 4.
- Clientul poate primi `503` cu `Retry-After`. Degradarea este explicită, nu o latență nelimitată.
- Datele din cache pot fi vechi cel mult 2 s pentru stările intermediare (0 s cu invalidare), iar `STALE` este marcat.

## Limita cunoscută

- Circuitul este per instanță, nu per operație: o instanță la care doar citirile sunt lente poate închide circuitul printr-o probă POST reușită (observat în `slow-protected-cache`).
- Sub suprasarcină, timeout-urile pot deschide circuitul pe instanțe sănătoase dacă limitele sunt egale cu capacitatea lor (observat la reglare). Limitele trebuie ținute sub capacitate.
- Limitele și pragurile sunt statice, alese experimental pe mașina de test. Nu există limitare adaptivă.
- Statisticile și circuitele sunt per proces de gateway, nu partajate.
