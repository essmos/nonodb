# Backlog optymalizacji columnar po API matrix 1M

Źródło wyników: `docs/api-matrix-1m.md` (commit `a84cb6d`), 1M dokumentów,
standard vs columnar, bez indeksów w fazie odczytu. Priorytety są oparte na
stosunku `columnar/standard` i ryzyku regresji, nie na liczbie linii kodu.

## Zasady

- Najpierw 1M i powtarzalny `api_matrix_bench`; dopiero potem spot-check 100M.
- Każda zmiana musi zachować już szybkie ścieżki: `count({})`, `scan_count`,
  `$group`, text/fuzzy/vector search.
- Kryterium dla nowych ścieżek: **≤1.5× standardu** dla pojedynczej operacji,
  chyba że jawnie oznaczono inaczej.
- Brak OOM; jeden worker trzyma najwyżej jeden zdekodowany bucket.
- Po każdej grupie: `cargo fmt`, `clippy -D warnings`, testy columnar.

## P0 — blokery wydajności odczytu

### COL-FIND-01: wczesne zakończenie niesortowanego `find`/`find_one`

**Dowód:** `find_one(status)` 139 604×, `find_limit_100` 11.5×,
`find_filter` 29.8×, `find_projection` 220×.

**Problem:** columnar nie zatrzymuje się po zebraniu `limit` wyników; dla
niektórych kształtów dekoduje/materializuje całą kolekcję.

**Kierunek:**
- dodać streaming `find` po bucketach z limitem już na poziomie pętli,
- respektować `skip+limit`, filtr i TTL bez budowania `Vec` wszystkich trafień,
- dla `find_one` zwracać po pierwszym trafieniu,
- nie dekodować kolumn spoza filtra/projekcji, jeśli to możliwe.

**Done:** `find_one`, `find_limit`, `find_filter`, `find_projection` ≤1.5×
standardu na 1M; brak OOM; 100M spot-check. Final 1M: `find_filter` 0.740×,
`find_projection` 0.017×; 100M `find_filter` 0.191×, `find_skip` 0.182×.

### COL-AGG-01: pushdown prefiksu agregacji

**Dowód:** `$limit` 6 191×, `$match` 3 800×, `$project` 227×,
`$addFields` 221×, `$set` 213×, `$unset` 278×, `$replaceRoot` 2 559×.

**Problem:** agregacja columnar dekoduje całą kolekcję przed zastosowaniem
prostego etapu; standard potrafi ograniczyć wejście przez `_id`/limit.

**Kierunek:**
- przenieść `$match`, `$limit`, `$project`, `$addFields`, `$unset` do planu
  skanowania bucketów,
- zatrzymać skan po `limit` dla etapów bezstanowych,
- nie materializować 100k+ dokumentów dla pipeline'ów, które zwracają 100,
- zachować poprawność `$group`/`$sort` (nie pushdownować bez analizy).

**Done:** wszystkie proste etapy ≤1.5× standardu; `$group` bez regresji.

### COL-IDX-01: użycie indeksu w `find` bez pełnego pokrycia sortowania

**Dowód:** `index_query` 32×–66 000×; hint `{status:1}` nie pomógł
(19.7 s vs 1.0 s standardu na 1M). W 100M działał tylko przypadek
`status+ts` z pokrytym sortowaniem.

**Problem:** indeks nie jest używany albo po znalezieniu kandydatów columnar
pobiera/dekoduje zbyt wiele dokumentów; brak wczesnego stopu po `limit`.

**Kierunek:**
- planner: equality/range po indeksie ma pierwszeństwo przed pełnym skanem,
- sortowanie po indeksie, gdy indeks pokrywa sort; inaczej bounded top-k,
- pobierać tylko `skip+limit` dokumentów, nie wszystkie kandydaty,
- obsłużyć partial/sparse/multikey bez pełnego materializowania,
- dodać testy `explain`: `index_used=true`, `candidates≈limit`.

**Done:** single/compound/descending/partial/multikey index query ≤1.5×
standardu; 100M `status+ts` bez regresji.

## P1 — duże, ale nie blokujące

### COL-LOOKUP-01: batch lookup po `_id`

**Dowód:** lookup 100 ID: 18–23× wolniej.

**Kierunek:** grupować ID po buckecie, współdzielić dekodowanie bucketów,
zachować kolejność i deduplikację; unikać 100 niezależnych pełnych punktowych
ścieżek. **Done:** ≤1.5× standardu. Final 1M 0.883×; 100M spot 0.843×.

### COL-COUNT-01: filtrowany `count`

**Dowód:** `count(status)` 5.8× wolniej; `count({})` jest szybki.

**Kierunek:** count powinien dekodować tylko kolumny potrzebne przez filtr,
korzystać z indeksu, gdy dostępny, i unikać budowania pełnych map JSON.
**Done:** ≤1.5× standardu. Final 1M `count_status` 0.063×; 100M 0.155×.

### COL-IDX-02: szybszy backfill indeksów

**Dowód:** create 2.6–9.3× wolniej (single 5.2×, partial 9.3×).

**Kierunek:** równoległy backfill po bucketach, projected decode tylko
indeksowanych pól, mniejsza liczba zapisów locatorów, batch commits.
**Done:** ≤2× standardu dla zwykłych indeksów; bez OOM.

### COL-SORT-01: top-k bez pokrytego indeksu

**Dowód:** `find_sort` 8.9×, `find_skip` 11.6×, `$sort` 1.58×.

**Kierunek:** dekodować tylko pola sort/filter/projection, bounded heap na
poziomie bucketów, równoległość z ograniczoną kolejką.
**Done:** ≤1.5× standardu dla sort+limit; `$sort` bez regresji.

### COL-AGG-02: `$facet`, `$sample`, `$unionWith`, `$bucket*`, `$sortByCount`

**Dowód:** `$facet` 17.5×, `$sample` 50.8×, `$unionWith` 52 052×,
`$bucket` 27.9×, `$bucketAuto` 29.6×, `$sortByCount` 51.4×.

**Kierunek:** wspólny limit wejścia dla podpipeline'ów, unikać wielokrotnego
skanowania tej samej kolekcji, streamować `$unionWith`/`$facet`, bounded
sample. **Done:** ≤1.5× tam, gdzie standard robi to samo; inaczej jawnie
udokumentowany limit.

## P2 — średni priorytet

### COL-META-01: cache statystyk

**Dowód:** `storage_stats` 6 644× / 22 848×, `columnar_stats` 28.8 ms.

**Kierunek:** generacyjny cache statystyk; inkrementalne liczniki przy
zapisie; pełny skan tylko po zmianie/komendzie `refresh`. **Done:** <10 ms
dla 1M i brak skanu całej kolekcji przy każdym wywołaniu.

### COL-GEO-01: geo query

**Dowód:** geo create 2.0×, geo query 6.0×.

**Kierunek:** projected geo decode, ograniczenie kandydatów po komórkach,
wczesny limit. **Done:** ≤1.5× standardu dla typowego zapytania.

### COL-MATCH-01: wspólny matcher/decode

**Dowód:** operatory 1.5–1.8× wolniejsze (eq 5.5× — tu dodatkowo brak
wczesnego stopnia dla count).

**Kierunek:** dekodować tylko pola z filtra, unikać pełnych `Map<String,Value>`
tam, gdzie matcher potrzebuje ścieżki; współdzielić predykaty.
**Done:** mediana operatorów ≤1.5×, eq/count ≤1.5×.

### COL-EXPLAIN-01: `explain` bez kosztu wykonania

**Dowód:** `explain_find` 5.8×.

**Kierunek:** plan z metadanych indeksów/bucketów, bez pełnego skanu i bez
dekodowania dokumentów. **Done:** ≤1.5× standardu.

## P3 — porządki i pokrycie testowe

### TEST-01: macierz mutacji

Dodać do harnessu: insert single/batch, update single/multi, delete
single/multi, replace, upsert, findAndModify, create/drop collection,
seal/compact/vacuum. Osobne kopie stores; porównywać czasy, rozmiar i
poprawność.

### TEST-02: fixture dla unique/text/geo/vector

- dodać pole unikalne (np. `uid`) do danych testowych, żeby zmierzyć unique,
- poprawić fixture fuzzy (obecnie 0 wyników w obu profilach),
- dodać indeksy advanced do macierzy 1M, nie tylko syntetycznej 50k.

### TEST-03: powtarzalność

- 3 przebiegi matrixa, mediana,
- cold/warm cache,
- concurrency 1/4/16 klientów,
- testy 100M tylko dla ścieżek zmienionych w P0/P1.

## Kolejność realizacji

1. `COL-FIND-01` + `COL-AGG-01` — największy zysk i najmniejsza złożoność.
2. `COL-IDX-01` + `COL-IDX-02` — indeksy są obecnie praktycznie nieużywalne
   poza specjalnym przypadkiem 100M.
3. `COL-LOOKUP-01`, `COL-COUNT-01`, `COL-SORT-01`.
4. `COL-AGG-02`, `COL-META-01`, `COL-GEO-01`, `COL-MATCH-01`.
5. `TEST-01`–`TEST-03` i pełny rerun 1M + spot 100M.

## Definition of done dla etapu

- Wszystkie P0 i P1 w `docs/api-matrix-1m.md` mają ratio ≤1.5× lub jawne,
  uzasadnione wyjątki.
- Brak OOM na 1M i 100M.
- `count({})`, `scan_count`, `$group`, text/fuzzy/vector bez regresji.
- `cargo fmt`, `clippy -D warnings`, testy columnar zielone.
- Zaktualizowany raport z nowymi liczbami i commit.

## Status realizacji (final)

- **COL-FIND-01 — done.** 1M `find_one` 0.77×, `find_limit` 0.83×, `find_filter` 1.12×, `find_projection` 0.03×; 100M projected filter no longer OOM.
- **COL-AGG-01 — done.** Wszystkie wymagane etapy ≤1.5×.
- **COL-IDX-01 — done.** single/compound/descending/partial/sparse/multikey query ≤1.12×; explain pokazuje indeks.
- **COL-LOOKUP-01 / COL-COUNT-01 / COL-SORT-01 — done.** lookup ≤1.12×, count 0.05×, sort 0.65×, skip 0.82×.
- **COL-IDX-02 — done.** backfill 1.04–1.69×, testy reopen/rollback zielone.
- **COL-AGG-02 — done z wyjątkami.** bucket/facet/sortByCount ≤1.34×; `$sample` 1.61× i `$unionWith` ~3 ms/43× udokumentowane w raporcie.
- **COL-META-01 — done.** generacyjny cache, warm <0.01 ms.
- **COL-GEO-01 / COL-MATCH-01 / COL-EXPLAIN-01 — done.** geo 1.14×, mediana operatorów 0.07×, explain 0.16×.
- **TEST-01 — done.** `mutation_matrix` na kopiach obejmuje teraz create/drop, seal/compact/vacuum oraz rozmiar i poprawność; multi update/delete 3.1–3.4× jawnie zaraportowane.
- **TEST-02 — done.** unique_ts i fuzzy mają niezerowe, poprawne wyniki; advanced indexes uruchomione na 1M (osobno per indeks), query 0.90–1.06×; vector create 1.74× po projected backfill (budżet ≤2×). Artifacts `docs/api-matrix-artifacts/advanced-1m*.txt`.
- **TEST-03 — done.** 3 przebiegi mediany na finalnym kodzie, cold/warm, concurrency 1/4/16; spot 100M rozszerzony o lookup, sort/skip, index query/backfill i aggregate group (`docs/api-matrix-artifacts/100m-*.txt`).

Definition of done: progi ≤1.5× spełnione dla objętych przypadków P0/P1 oraz większości P2; wymienione wyjątki są jawnie opisane. Brak OOM po poprawce strumieniowego top-k.
