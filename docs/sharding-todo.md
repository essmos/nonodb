# Sharding — co jeszcze zostało

> **Stan po MVP (2026-12-05):** Phase 0 100M **PASS** i porównane z 10M.
> API daemon obsługuje create/drop sharded oraz point CRUD/find/count.
> Testy: core lib **352**, `tests/shard.rs` **12**, `tests/shard_memory.rs`
> **3**, daemon **109**;
> clippy `-D warnings` czysty, GUI `npm run build` OK.
> Otwarte świadomie: pełny 100M przebieg `shard_import` z manifestem
> (smoke 1M/3k OK), cursor/k-way merge, indeksy per shard, agregacje,
> backup/replikacja per shard. Szczegóły w Phase 2–4 i
> `docs/sharding-phase3-import.md`.

> Plik roboczy. Stan na moment zapisu: Phase 0 **PASS**, P0 core/daemon/GUI
> zmergowane do `experiment/ts-general` (testy + clippy zielone).
>
> Legenda: `[x]` = zrobione lub przygotowane; `[ ]` = do zrobienia;
> `[x]` nie oznacza, że test został już uruchomiony — jeśli test nie był
> wykonany, jest to dopisane w treści.

## Aktualna kolejność — decyzja

1. **Wydajność wyszukiwań na 100M (najważniejsze).**
   - baseline cold/warm na `data/shard-phase0`,
   - usunąć przyczynę `find_limit_2000` = 13,5 s,
   - per-shard indeksy `status`/`ts`,
   - TopK + k-way merge bez zbierania całego wyniku,
   - cursor/keyset zamiast offsetu,
   - porównanie z 10M: `find_filter_sort` ~7 s, `find_limit` rzędu setek ms.
2. **Poprawność i API shardingu** (recovery, lock, routing, testy).
3. **Import 100M z manifestem/resume.**
4. **Backup/restore, replikacja, TTL/history/index maintenance per shard.**
5. **Rebalancing/multi-node.**

Import i backup są świadomie na końcu. Nie uruchamiać kolejnego ciężkiego importu,
dopóki bramka wydajności wyszukiwań nie jest zmierzona.

## Priorytety — od najważniejszego

### P0 — teraz / blokuje 100M i dalszą integrację

- [x] Dokończyć Phase 0: import sharda 09, `reencode` 08–09.
- [x] Attach 10 shardów jako `docs`, potwierdzić `count = 100000000`.
- [x] `shard_bench` na 100M i zapisać raport `docs/sharding-phase0-report.md`.
- [x] Ocenić bramkę Phase 0: dysk, RSS, brak OOM, degradacja throughputu.
      **PASS z ryzykami: find_filter_sort 174–185 s, find_limit ~13.5 s, compact RSS do 5.6 GB.**
- [x] Uruchomić zbiorczo testy skip/limit i mapowania błędów.
- [x] P0 backend: `ApiError.details`, `LogicalCollection`, metadata w
      `list_collections`, preflight, point CRUD/find/count i
      `create_collection` sharded.
- [x] P0 GUI: badge sharded, panel shardów, kreator, ukrycie nieobsługiwanych
      sekcji (`npm run build` OK).
- [x] Point routing w API: `insert`, `insert_many`, `find`, `find_one`,
      `count`, `update`, `delete`; cross-shard filtry odrzucane.
- [x] `create_collection` z `sharded` materializuje shardy i publikuje katalog.
- [ ] Minimalny writer per shard z partial commit; teraz point writes idą
      bezpośrednio przez `ShardedCollection` (bez eventów/replikacji).

### P1 — MVP poprawnego shardingu

- [x] Katalog v2: wersjonowanie, walidacja spójności, metadata health.
- [x] Integracja katalogu z `Store`/META_DB i `list_collections`.
- [x] Recovery `building`/stale tmp, blokada `CATALOG.lock`.
- [ ] Rollback poprzedniej wersji i startup reconcile onsite.
- [x] `create_collection` sharded: shardy + rejestr META_DB + walidacja.
- [x] `drop_collection` sharded: usunięcie wpisu META_DB i katalogów shardów.
- [x] Poprawne `find`/`count`/`find_stream` z globalnym `skip` (test + gate).
- [ ] Trusted bulk import 100M: single-pass, manifest, resume, seal+compact
      (**trwa pełny run**).
- [ ] Deferred locator build dla columnar (Phase 3).
- [x] Fan-out ograniczony `MemoryBudget`; test subprocess z 1 KB budżetem.
- [x] Storage/stats core: logical + per shard (`ShardedCollection::stats`).

### P2 — parity zapytań i indeksów

- [ ] Cursor pagination zamiast offsetu.
- [ ] Równoległy scatter-gather i k-way merge.
- [ ] Stabilny sort z tie-breakerem `_id` i obsługą typów.
- [ ] Merge agregacji dla planów mergeowalnych.
- [ ] Per-shard secondary/text/fuzzy/vector indexes + merge TopK.
- [ ] `reindex` i indeksy jako job w tle z progressem.
- [ ] Ustawienia/history/TTL propagowane na shardy.
- [ ] GUI: cursor, bulk po `_id`, async joby, targeted/scatter.
- [ ] SQL i Mongo wire dla logical collection.

### P3 — operations (później, po bramce wydajności)

- [ ] Backup/restore katalogu + wszystkich shardów.
- [ ] Import/restore sharded i weryfikacja checksum/count.
- [ ] Replikacja per shard, lag, failover, split-brain.
- [ ] TTL/history/index maintenance per shard.
- [ ] Metryki i alerty: rows/bytes, lag, fan-out, merge, catalog version, RSS.
- [ ] Procedury recovery po awarii pojedynczego sharda.

### P4 — później

- [ ] Sharding timeseries (`hash(metaField)`, osobny projekt).
- [ ] Split/drain/rebalancing.
- [ ] Multi-node placement.
- [ ] Distributed query planning.

> Szczegóły wykonania są w sekcjach Phase 0–5 poniżej. Macierz funkcji F/P
> jest gate’em dla każdego punktu, a nie osobnym etapem.

## Stan bieżący

- Phase 0: **10/10 importów**, **10/10 compactów**, attach i benchmark 100M **PASS**.
- Raport: `docs/sharding-phase0-report.md`, dane: `data/shard-phase0/phase0-summary.json`.
- Root danych: `data/shard-phase0`.
- Delegate nadzorujący: `20261204204751-nbqa`.
- Log importu: `data/shard-phase0.log`.
- Log compactu: `data/shard-phase0/reencode-XX.log`.
- Nie usuwać `data/shard-phase0` przed attach i benchmarkiem.

## Zrobione

- [x] Fundament `ShardedCollection`: `create`, `open`, `attach_existing`,
      `catalog.json`, atomowy zapis katalogu (`.tmp` + `rename`).
- [x] Routing `hash(_id) % N` oraz testowy `Suffix`.
- [x] `insert`, `insert_many` (równolegle per shard), `find_by_key`,
      `update`/`delete` po dokładnym `_id`.
- [x] Odrzucanie cross-shard writes (`Error::CrossShard`).
- [x] `count` jako suma.
- [x] Scatter-gather `find` z podstawowym globalnym sortem i limitem.
- [x] `find_stream` dla niesortowanych zapytań.
- [x] Poprawiony bug `skip + limit`: shard lokalnie nie aplikuje globalnego
      `skip`; test przechodzi.
- [x] Mapowanie `CrossShard` → `cross_shard`,
      `ResourceExhausted` → `resource_exhausted`, `unsupported_operation`,
      `unavailable_shard`, `partial_commit`; testy przechodzą.
- [x] Trusted bulk path (`NONODB_COLUMNAR_TRUSTED`) — pomija sprawdzanie
      duplikatów w batchu; nadal zapisuje guard/locatory.
- [x] `shard_import` z manifestem, resume, pending-batch repair,
      `IMPORT_LIMIT`/`IMPORT_COMPACT` (smoke 1M i 3k resume).
- [x] `shard_attach`, `shard_bench`, `scripts/shard_phase0.py`.
- [x] Phase 0: 10/10 importów po 10M, 10/10 `reencode`, attach `docs`,
      `count = 100 000 000`, `shard_bench`, raport.
- [x] Dokumentacja: plan shardingu, kontrakt backendu, plan GUI,
      harness testowy, ten TODO.
- [x] Raport Phase 3: `docs/sharding-phase3-import.md` (uczciwie: smoke i
      przerwany pełny run).
- [x] Harness `scripts/shard_parity_gate.py` (dry-run i `py_compile` OK;
      pełny benchmark jeszcze nieuruchomiony).

## W toku

- [ ] Pełny 100M `shard_import` z manifestem — **trwa run**
      `data/shard-import-100m-full` (PID `1573382`, log
      `data/shard-import-100m-full.log`, ~29M/100M). Wcześniejsze próby:
      24,77M i 33,1M (patrz `docs/sharding-phase3-import.md`). Kanoniczny
      100M manifest Phase 0 jest generowany przez
      `scripts/finalize_phase0_manifest.py`.
- [x] Import sharda 09.
- [x] `reencode` shardów 08–09.
- [x] Attach wszystkich shardów jako `docs`, weryfikacja 100M i `shard_bench`.
- [x] Delegates P0: core, daemon, GUI zmergowane; plany ops/query/Mongo gotowe.
- [x] P0 core: katalog v2 + META_DB registry; `tests/shard.rs` 12/12,
      `tests/shard_memory.rs` 3/3, `cargo test -p nonodb-core --lib` 352/352.
- [x] P0 daemon: 109/109 testów; `cargo clippy -D warnings` czysty.
- [x] P0 GUI: TypeScript + Vite build OK.

## Nie zrobione / później

- [ ] Rollback poprzedniej wersji katalogu (recovery i lock już są).
- [x] Integracja point routingu z API (find/count/insert/update/delete).
- [ ] Writery per shard z partial commit i eventami.
- [ ] Cursor pagination i k-way merge.
- [x] `drop_collection` sharded.
- [ ] Indeksy per shard i merge search/vector/fuzzy.
- [ ] Agregacje cross-shard.
- [ ] Backup/restore, import, replikacja per shard.
- [ ] Sharding timeseries.

## Phase 0 — dokończyć measurement spike

- [x] Poczekać na import shardów 06–09.
- [x] Poczekać na `reencode` wszystkich 10 shardów.
- [x] Sprawdzić, że każdy `phase0-import-shard-XX.json` i
      `phase0-reencode-shard-XX.json` ma `exit_code: 0`.
- [x] Sprawdzić wolne miejsce na dysku przed attach/benchmarkiem.
- [x] Zrobić logical attach:

      SHARD_KEY=suffix \
      SHARD_MAP_SIZE=34359738368 \
      ./target/release/examples/shard_attach \
        data/shard-phase0 docs \
        $(pwd)/data/shard-phase0/shard-00 \
        ... \
        $(pwd)/data/shard-phase0/shard-09

- [x] Potwierdzić `count = 100000000`.
- [x] Uruchomić `shard_bench` na logicznej kolekcji 100M.
- [x] Zapisać raport:
      - `docs/sharding-phase0-report.md`
      - `data/shard-phase0/phase0-summary.json`
- [x] Porównać z zatrzymanym single-collection 30M:
      - import docs/s,
      - peak RSS,
      - rozmiar na dysku,
      - degradacja throughputu wraz z rozmiarem.
- [x] Ocenić bramkę Phase 0:
      - czy 100M mieści się w dysku,
      - czy peak RSS mieści się w budżecie,
      - czy nie ma OOM.

## Phase 1 — catalog + logical collection

- [x] Podstawowy katalog `catalog.json` + `create`/`open`/`attach_existing`.
- [x] Deterministyczny `hash(_id) % N`, routing point ops, cross-shard reject.
- [x] Testy point ops, duplicate, cross-shard, reopen (`tests/shard.rs`).
- [x] Udokumentowany kontrakt `ShardedCollection` w
      `docs/sharding-backend-contract.md` (do integracji z daemonem).
- [x] Wersjonowanie katalogu v2:
      - `schema`, `version`, `routing_epoch`, lifecycle state,
      - atomowa publikacja (`catalog.json` + META_DB registry).
- [ ] Zachowanie poprzedniej wersji do rollbacku.
- [x] Dodać recovery:
      - wykrywanie niekompletnego katalogu,
      - wykrywanie brakującego sharda (fail-closed),
      - `recover()` kończy `building`, usuwa stale `.tmp`, raportuje health.
- [x] Dodać blokadę przed dwoma writerami/procesami (`CATALOG.lock`, `flock`).
- [ ] Dodać walidację spójności:
      - liczba shardów,
      - map_size,
      - shard key,
      - count per shard.
- [ ] Ustalić i udokumentować kontrakt `ShardedCollection`.
- [x] Dodać testy:
      - uszkodzony katalog,
      - brakujący shard,
      - przerwane tworzenie/incomplete catalog,
      - reopen po crashu i recovery `building`.

## Phase 2 — query semantics

- [x] `count` jako suma po shardach.
- [x] Scatter-gather `find` z podstawowym sortem i limitem.
- [x] `find_stream` dla niesortowanych zapytań.
- [x] Naprawić bug `skip + limit` (kod + test): per-shard limit uwzględnia
      globalny `skip`, shard nie aplikuje globalnego `skip` lokalnie.
- [x] Test skip+limit i puste shardy (`tests/shard.rs`, 10/10).
- [ ] Dodać równoległy scatter-gather zamiast sekwencyjnego.
- [ ] Dodać k-way merge dla globalnego sortu.
- [ ] Dodać cursor pagination:
      - kursor `(sort_key, shard_id, _id)`,
      - stabilna kolejność,
      - brak offsetowego skanowania.
- [ ] Dodać merge agregacji tylko dla planów mergeowalnych.
- [ ] Dodać per-shard secondary/text/fuzzy/vector indexes.
- [ ] Dodać merge wyników tych indeksów.
- [x] Ograniczyć fan-out przez `MemoryBudget` (find + find_stream + test 1 KB).
- [x] Dodać jasne błędy dla nieobsługiwanych operacji cross-shard.
- [ ] Dodać testy semantyki:
      - sort + skip + limit,
      - puste shardy,
      - różne typy sortowania,
      - duplikaty wyników,
      - anulowanie przy memory budget.

## Phase 3 — trusted bulk import

- [x] Trusted path pomija sprawdzanie duplikatów w batchu.
- [x] `shard_import` z manifestem, resume, `IMPORT_LIMIT` i opcjonalnym
      `IMPORT_COMPACT` — smoke 3k/3 shardy, resume 2k→3k, powtórka idempotentna.
- [x] `shard_attach` dla istniejących shardów.
- [ ] Zrobić single-pass streaming partitioner:
      - czytać źródło raz,
      - routować po `hash(_id) % N`,
      - nie parsować źródła N razy.
- [ ] Ograniczyć `trusted_unique` wyłącznie do pustych staging shardów.
- [ ] Usunąć globalny `NONODB_COLUMNAR_TRUSTED` z ogólnej ścieżki insertu
      albo zrobić go per-import/per-store.
- [ ] Zaimplementować deferred build:
      - sekwencyjny zapis raw/open,
      - późniejsze budowanie guard/locatorów w posortowanej kolejności.
- [x] Crash-safe manifest: pending batch przed commitem; resume rozróżnia
      committed/not-committed i fail-closed przy częściowym batchu.
- [ ] Dalsze Phase 3:
      - pending batch,
      - commit batch,
      - idempotentny retry,
      - brak duplikatów po restarcie.
- [ ] Dodać resume po błędzie.
- [ ] Dodać seal + compact per shard.
- [ ] Dodać atomową publikację nowego katalogu po zakończeniu importu.
- [ ] Dodać równoległych readerów/partitioning dla 100M.
- [ ] Zbenchmarkować 100M single-pass vs 10× osobny import.

## Phase 4 — operations

- [ ] Backup/restore per shard.
- [ ] Replikacja per shard.
- [ ] TTL/history/index maintenance per shard.
- [ ] Metryki:
      - rows/bytes per shard,
      - import lag,
      - fan-out,
      - merge time,
      - catalog version,
      - memory pressure.
- [ ] Procedury recovery po awarii pojedynczego sharda.

## Phase 5 — później

- [ ] Shard split.
- [ ] Drain.
- [ ] Rebalancing.
- [ ] Multi-node placement.
- [ ] Distributed query planning.

## Później — sharding timeseries (osobny projekt)

Status: **nie włączać teraz**. Obecny `ShardedCollection` jest columnar-only
i nie obsługuje bucketów timeseries ani syntetycznych `_id`.

### Dlaczego to nie jest proste rozszerzenie

- Timeseries grupuje wiersze w buckety po `(metaField, time window)`.
- Syntetyczne `_id` koduje fizyczną lokalizację:
  `series_hash | salt | window | serial | seq`.
- `_id` zmienia się przy zmianie `timeField` lub `metaField`.
- Użytkownik może podać własne `_id`; wtedy shard nie da się wyliczyć z `_id`.
- Shardowanie po `hash(_id)` rozbija ten sam bucket na wiele shardów,
  psuje kompresję i bucket index.

### Rekomendowany shard key

- Domyślnie: `hash(metaField) % N`.
- Wymagany niepusty `metaField`.
- Wszystkie buckety jednej serii zostają na jednym shardzie.
- Zapytanie z `metaField` jest targeted.
- Zapytanie o zakres czasu używa bucket index per shard.
- Zapytanie bez `metaField` jest scatter.
- Odrzucić sharding timeseries bez `metaField`.
- Osobno rozważyć time partitioning z dynamicznymi zakresami; nie używać
  statycznego `hash(_id) % N` do czasu.

### Wymagane zmiany w core

- [ ] Dodać profil timeseries do katalogu shardów; obecnie katalog ma tylko
      `ColumnarSettings`.
- [ ] Dodać `create_timeseries_collection` per shard.
- [ ] Dodać `ShardedTimeSeries` albo rozszerzyć `ShardedCollection` o profil.
- [ ] Dodać routing insertu po `metaField`, a nie po `_id`.
- [ ] Dodać helper `timeseries::shard_key_for_doc` i `shard_key_for_id`.
- [ ] Obsłużyć dokumenty bez `_id`; nie wymagać `_id` przed insertem.
- [ ] Zdecydować, co z własnymi `_id`:
      globalna mapa `id -> shard` albo zakaz custom `_id`.
- [ ] Zachować locality bucketów: nie dzielić `(meta, window)` między shardy.
- [ ] Dodać targeted find po `metaField` i zakresie czasu.
- [ ] Dodać prune shardów po czasie, jeśli kiedyś będzie time partitioning.
- [ ] Obsłużyć zmianę `metaField` jako cross-shard move.
- [ ] Obsłużyć zmianę `timeField` bez zmiany serii jako lokalny move.
- [ ] Zapewnić stabilne/remapowane syntetyczne `_id` przy przenoszeniu.
- [ ] TTL `expire_after_seconds`: ten sam cutoff czasu na wszystkich shardach.
- [ ] `retain_timeseries`: fan-out i spójny raport.
- [ ] Bucket index, seal, compact, stats per shard.

### Query semantics

- [ ] `find` po `metaField` — targeted.
- [ ] `find` po czasie — bucket index per shard + merge.
- [ ] `find` po innych polach — scatter + merge.
- [ ] Sort po czasie — k-way merge.
- [ ] `count` — suma; wspólny `now` dla TTL.
- [ ] Agregacje — partial per shard + merge `$group`.
- [ ] Rollupy — partial state i merge.
- [ ] Text/fuzzy/vector — per-shard indeksy + global TopK.
- [ ] `$lookup` cross-shard — odrzucić albo osobny plan.
- [ ] Globalny unique — poza zakresem; unique tylko lokalny.

### History / events / GUI

- [ ] History per shard; route po `_id`.
- [ ] Events/watch per shard; globalna kolejność do zaprojektowania.
- [ ] GUI: opcja sharded timeseries tylko z `metaField`.
- [ ] GUI: pokazać shard key = `hash(metaField)`, nie `hash(_id)`.
- [ ] GUI: ostrzeżenie o hot series.
- [ ] GUI: TTL/retention jako ustawienie globalne.
- [ ] GUI: per-shard bucket stats.
- [ ] GUI: wyłączyć search/aggregate/events do czasu merge.
- [ ] GUI: cursor po `(time, _id)`, nie offset.

### Backup / replication / rebalancing

- [ ] Backup katalogu + wszystkich shardów; nie tylko `data.mdb`.
- [ ] Restore z zachowaniem syntetycznych `_id`.
- [ ] Replikacja per shard.
- [ ] Rebalancing: najpierw zaprojektować remap syntetycznych `_id`.
- [ ] Testy: zmiana `metaField`, zmiana czasu, TTL na granicy okna,
      crash w trakcie importu, restore, brakujące shardy.

### Acceptance criteria

- [ ] 100M wierszy z `metaField` rozłożone równomiernie.
- [ ] Jedna seria nie jest rozbita między shardy.
- [ ] Zapytanie o serię + zakres czasu nie skanuje wszystkich bucketów.
- [ ] Kompresja nie gorsza niż single-store poza naturalnym balansem.
- [ ] TTL/retention spójne na wszystkich shardach.
- [ ] Brak globalnego unique jest jawnie zgłoszone w GUI/API.

## Appendix A — Writerzy: stan obecny i docelowy

### Obecnie

- **Daemon:** jeden `DatabaseRuntime` = jeden `Store` = jedno LMDB `Env`.
  Jest jedna kolejka `write_tx` i jeden wątek `nonodb-writer-{database}`.
  Writer grupuje requesty w jeden batch i robi group commit w jednej transakcji.
- **Phase 0:** każdy shard importowany osobnym procesem `import_jsonl`, więc każdy
  proces ma własny `Store` i własny writer. Obecnie procesy idą `--parallel 1`.
- **`ShardedCollection::insert_many`:** grupuje dokumenty po shardach i tworzy
  doraźny scoped thread na shard. Każdy thread otwiera własny `write_txn`
  i commitnie. To nie są trwałe writery.
- **Brak trwałych writerów per shard w daemonie.**

### Dlaczego jeden writer na shard

LMDB dopuszcza tylko jedną aktywną transakcję zapisu na jedno `Env`.
Wiele wątków piszących do tego samego sharda będzie się blokować.
Różne shardy to różne `Env`, więc mogą pisać równolegle.

### Docelowo

- [ ] `ShardWriter` per shard: własna kolejka, batch, group commit, fsync, metryki.
- [ ] `ShardWriterPool` w `DatabaseRuntime`; nie jeden globalny writer dla całej bazy.
- [ ] Routing zapisu po shard key do właściwej kolejki.
- [ ] `insert_many` dzielony na N niezależnych transakcji, po jednej na shard.
- [ ] Brak atomowości cross-shard; jawny błąd częściowy i idempotentny retry.
- [ ] `write_batch` cross-shard odrzucany do czasu outbox/2PC.
- [ ] Bounded liczba otwartych shardów/writerów; eviction i limit pamięci.
- [ ] Testy: równoległość różnych shardów, serializacja tego samego sharda,
      group commit, fsync, backpressure, częściowy commit, restart, brak deadlocka.

## Appendix B — Macierz wszystkich funkcji: czy działa i czy nie pogarsza parametrów

Dla każdej funkcji obowiązują dwa testy:

- **F — funkcjonalny:** wynik identyczny z single-collection na tym samym zbiorze,
  albo jawny, udokumentowany błąd dla nieobsługiwanego przypadku.
- **P — parametrów:** p50/p95/p99, throughput, CPU, peak RSS, I/O, cold/warm cache;
  brak OOM, timeoutu i niekontrolowanego fan-outu.

Progi do potwierdzenia przed gate’em:

- [ ] targeted single-shard: mediana ≤ 1.10x baseline single-store,
- [ ] scatter/merge: ≤ 1.25x sumy baseline’ów shardów,
- [ ] p95 > 1.50x lub mediana > 1.25x = regresja do wyjaśnienia,
- [ ] > 2.00x = fail, chyba że jawnie zaakceptowany band środowiskowy,
- [ ] każdy OOM, timeout, błędny wynik lub cichy partial commit = fail.

### 1. CRUD i podstawowe zapytania

- [ ] `insert` — F/P.
- [ ] `insert_many` — F/P, w tym wiele shardów i częściowy błąd.
- [ ] `find` — F/P, targeted i scatter.
- [ ] `find_one` — F/P.
- [ ] `update` — F/P, exact `_id`, nested `$set`/`$unset`, upsert.
- [ ] `find_and_modify` — F/P.
- [ ] `delete` — F/P, exact `_id` i multi.
- [ ] `count` — F/P, filtr i bez filtra.
- [ ] `batch` — F/P.
- [ ] `write_batch` — F/P; cross-shard musi być jawnie odrzucony.

### 2. Query, cursor, lookup, watch

- [ ] `lookup` — F/P.
- [ ] `explain_lookup` — F/P.
- [ ] `explain` — F/P; plan musi pokazać targeted/scatter i shardy.
- [ ] `cursor_find` — F/P; stabilna kolejność i brak offsetu.
- [ ] `cursor_aggregate` — F/P.
- [ ] `get_more` — F/P.
- [ ] `close_cursor` — F/P.
- [ ] `watch` — F/P; kolejność zdarzeń i reconnect.

### 3. Agregacje i SQL

- [ ] `aggregate` — F/P; partial merge dla `$match`, `$group`, `$sort`, `$limit`.
- [ ] `sql` — F/P; `SELECT`, `ORDER BY`, `LIMIT`, `OFFSET`.
- [ ] `explain_sql` — F/P.
- [ ] `$lookup` cross-shard — jawny błąd albo osobny plan.
- [ ] rollupy timeseries — tylko po wdrożeniu shardingu timeseries.

### 4. Indeksy i wyszukiwanie

- [ ] `create_index` — F/P; propagacja na wszystkie shardy.
- [ ] `create_indexes` — F/P.
- [ ] `drop_index` — F/P.
- [ ] `list_indexes` — F/P; agregacja wyników.
- [ ] `create_text_index` — F/P.
- [ ] `drop_text_index` — F/P.
- [ ] `list_text_indexes` — F/P.
- [ ] `index_status` — F/P; status per shard.
- [ ] `create_fuzzy_index` — F/P.
- [ ] `drop_fuzzy_index` — F/P.
- [ ] `list_fuzzy_indexes` — F/P.
- [ ] `create_vector_index` — F/P.
- [ ] `drop_vector_index` — F/P.
- [ ] `list_vector_indexes` — F/P.
- [ ] `vector_search` — F/P; global TopK.
- [ ] `search` — F/P; merge i deduplikacja.
- [ ] `search_all` — F/P.
- [ ] `fuzzy` — F/P; global TopK.
- [ ] `hybrid_search` — F/P.
- [ ] `reindex` — F/P; job w tle, partial failure.
- [ ] unique index — jawny komunikat, że jest lokalny per shard.

### 5. Graf

- [ ] `get_graph` — F/P.
- [ ] `traverse` — F/P.
- [ ] `shortest_path` — F/P.
- [ ] `cypher` — F/P.
- [ ] `all_shortest_paths` — F/P.
- [ ] `graph_match` — F/P.
- [ ] `graph_algorithm` — F/P.
- [ ] `start_graph_job` — F/P.
- [ ] `graph_job_status` — F/P.
- [ ] `graph_job_result` — F/P.
- [ ] `cancel_graph_job` — F/P.
- [ ] `export_graph_job` — F/P.
- [ ] `neighbors` — F/P.
- [ ] `set_graph` — F/P.
- [ ] `drop_graph` — F/P.
- [ ] `reindex_graph` — F/P.
- [ ] `graph_rebuild_status` — F/P.
- [ ] `cancel_graph_rebuild` — F/P.
- [ ] Decyzja: graf cross-shard obsługiwany czy jawnie wyłączony.

### 6. History i wersje

- [ ] `history` — F/P; route po `_id`.
- [ ] `get_version` — F/P.
- [ ] `set_collection_history` — F/P; propagacja na shardy.
- [ ] `get_collection_history` — F/P.
- [ ] Historia po zmianie `metaField`/czasu w timeseries — F/P; syntetyczne `_id`.

### 7. TTL, profil i ustawienia kolekcji

- [ ] `get_collection_timeseries` — F/P.
- [ ] `get_collection_columnar` — F/P; settings + stats per shard.
- [ ] `set_collection_columnar` — F/P; propagacja i partial failure.
- [ ] `set_collection_timeseries` — F/P; tylko po wdrożeniu shardingu timeseries.
- [ ] `set_collection_ttl` — F/P.
- [ ] `set_collection_ttl_after` — F/P.
- [ ] `retain_timeseries` — F/P; fan-out i wspólny cutoff.
- [ ] `backfill_collection_ttl` — F/P.
- [ ] `get_collection_ttl` — F/P.
- [ ] `set_collection_events` — F/P.
- [ ] `get_collection_events` — F/P.
- [ ] `get_collection_metrics` — F/P; sumowanie per shard.

### 8. Streams

- [ ] `create_stream` — F/P.
- [ ] `drop_stream` — F/P.
- [ ] `get_stream` — F/P.
- [ ] `list_streams` — F/P.
- [ ] `create_stream_group` — F/P.
- [ ] `reset_stream_group` — F/P.
- [ ] `delete_stream_group` — F/P.
- [ ] `stream_stats` — F/P.
- [ ] `commit_stream_group` — F/P.
- [ ] `claim_stream_group` — F/P.
- [ ] `nack_stream_group` — F/P.
- [ ] `stream_dead` — F/P.
- [ ] `retry_stream_dead` — F/P.
- [ ] `prune_stream` — F/P.
- [ ] `drop_stream_dead` — F/P.
- [ ] Decyzja: streams na sharded collection obsługiwane czy wyłączone.

### 9. Subskrypcje i webhooki

- [ ] `create_subscription` — F/P.
- [ ] `renew_subscription` — F/P.
- [ ] `delete_subscription` — F/P.
- [ ] `list_subscriptions` — F/P.
- [ ] `create_webhook` — F/P.
- [ ] `delete_webhook` — F/P.
- [ ] `list_webhooks` — F/P.
- [ ] `list_webhook_deliveries` — F/P.
- [ ] `retry_webhook_delivery` — F/P.
- [ ] Decyzja: eventy z wielu shardów — kolejność i deduplikacja.

### 10. Administracja bazą i kolekcjami

- [ ] `list_collections` — F/P; logical + metadata + shard health.
- [ ] `database_stats` — F/P; agregacja logical i per shard.
- [ ] `get_quota` — F/P.
- [ ] `set_quota` — F/P; jak liczyć shardy.
- [ ] `create_collection` — F/P; standard/columnar/timeseries/sharded.
- [ ] `drop_collection` — F/P; katalog + wszystkie shardy.
- [ ] `list_databases` — F/P.
- [ ] `create_database` — F/P.
- [ ] `drop_database` — F/P; brak osieroconych shardów.
- [ ] `sync` — F/P; fsync wszystkich shardów.
- [ ] `map_info` — F/P; per shard.
- [ ] `resize_map` — F/P; per shard albo jawny brak wsparcia.

### 11. HTTP, backup, import, restore

- [ ] `/healthz`, `/readyz`, `/readyz/write` — F/P.
- [ ] `/metrics`, `/metrics/prometheus` — F/P; metryki per shard.
- [ ] `/v1/capabilities` — F/P; feature flag sharding.
- [ ] `/v1/server` — F/P.
- [ ] `/v1/network`, firewall — F/P.
- [ ] `/v1/auth` — F/P; uprawnienia logical collection.
- [ ] `/v1/backups` — F/P; katalog + wszystkie shardy.
- [ ] `/v1/backups/jobs` — F/P.
- [ ] `/v1/backups/jobs/:id/run` — F/P.
- [ ] `/v1/backups/keygen`, `/secret` — F/P.
- [ ] `/v1/import` — F/P; sharded target.
- [ ] `/v1/import/browse`, `/run`, `/status` — F/P.
- [ ] `/v1/restore/preflight`, `/v1/restore` — F/P; wszystkie shardy.
- [ ] Backup/restore verification: count, checksum, katalog, brakujące shardy.

### 12. Replikacja i klaster

- [ ] `/v1/replication/status` — F/P; per shard.
- [ ] `/v1/replication/changes` — F/P.
- [ ] `/v1/replication/snapshot` — F/P; wszystkie shardy.
- [ ] `/v1/replication/snapshot-sidecar` — F/P.
- [ ] `/v1/replication/prune` — F/P.
- [ ] `/v1/replication/ack`, `/acks` — F/P.
- [ ] `/v1/replication/primary`, `/vote`, `/lease` — F/P.
- [ ] `/v1/replication/pause`, `/resume`, `/promote`, `/demote` — F/P.
- [ ] `/v1/replication/pair`, `/join`, `/disconnect`, `/source` — F/P.
- [ ] `/gui/cluster/status` — F/P; shardy jako topologia.
- [ ] Failover pojedynczego sharda — F/P.
- [ ] Split-brain, lag, read-your-writes — F/P.

### 13. Mongo wire

- [ ] `listCollections` — F/P; logical sharded.
- [ ] `create`, `drop` — F/P.
- [ ] `find`, `getMore`, `killCursors` — F/P.
- [ ] `insert`, `update`, `delete`, `findAndModify` — F/P.
- [ ] `count`, `distinct`, `aggregate` — F/P.
- [ ] `createIndexes`, `listIndexes`, `dropIndexes` — F/P.
- [ ] `hello`, `buildInfo`, `getParameter` — F/P.
- [ ] `listDatabases`, `dbStats`, `collStats` — F/P.
- [ ] Transakcje cross-shard — jawny błąd lub wsparcie.

### 14. GUI — strony i zakładki

- [ ] Connect / profile / server info — F/P.
- [ ] Dashboard — F/P.
- [ ] Storage — F/P; logical + per shard.
- [ ] Playground SQL — F/P.
- [ ] Playground JSON — F/P.
- [ ] Database settings — F/P; map resize per shard.
- [ ] Database export/import — F/P.
- [ ] Backups — F/P.
- [ ] Import — F/P.
- [ ] Eventing — F/P.
- [ ] Streams — F/P.
- [ ] Graph — F/P.
- [ ] Replication — F/P.
- [ ] Cluster — F/P.
- [ ] Network — F/P.
- [ ] Authorization — F/P.
- [ ] Sidebar / collection list / command palette — F/P.
- [ ] New collection modal — F/P; sharded fields.
- [ ] Collection Documents — F/P; cursor i targeted/scatter.
- [ ] Collection Indexes — F/P; async i unique warning.
- [ ] Collection Changes — F/P.
- [ ] Collection Search — F/P.
- [ ] Collection Aggregate — F/P.
- [ ] Collection Schema — F/P.
- [ ] Collection Metrics — F/P.
- [ ] Collection Settings — F/P.
- [ ] Collection History — F/P.
- [ ] Collection Export JSON/CSV — F/P; bez offsetu.
- [ ] Collection Import JSON/NDJSON/CSV — F/P.
- [ ] Bulk delete / bulk set field — F/P; batch po `_id`.

### 15. Testy regresji single-collection

Sharding nie może pogorszyć obecnego standard/columnar/timeseries.

- [ ] `api_matrix_bench` — standard/columnar/timeseries bez zmian.
- [ ] `parity_ops_bench` — 10M baseline bez regresji.
- [ ] `mutation_matrix` — bez regresji.
- [ ] `point_mutation_bench` — bez regresji.
- [ ] `find_filter_probe` — bez regresji.
- [ ] `parity_gate.py` — gate przechodzi.
- [ ] 338+ testów lib — bez failures.
- [ ] Clippy `-D warnings`, `cargo fmt --check`.

### 16. Testy sharded — funkcjonalne

- [ ] 1 shard: wszystko jak single.
- [ ] 2 shardy: routing, duplicate, cross-shard reject.
- [ ] 10 shardów: scatter, sort, limit, skip, cursor.
- [ ] Puste shardy.
- [ ] Jeden shard niedostępny.
- [ ] Restart i reopen katalogu.
- [ ] Import przerwany i wznowiony.
- [ ] Częściowy commit `insert_many` i retry.
- [ ] Zmiana shard keya — jawny błąd.
- [ ] Dodanie/usunięcie sharda — tylko przez nowy katalog.

### 17. Testy sharded — parametry

Dla 10M i 100M, per shard i logical, cold/warm:

- [ ] point read p50/p95/p99.
- [ ] `find` z limitem, sortem i skipem.
- [ ] cursor kolejne strony.
- [ ] `count` i `aggregate`.
- [ ] `insert` i `insert_many` throughput.
- [ ] `update`/`delete` per `_id` i multi.
- [ ] index build time.
- [ ] search/fuzzy/vector TopK.
- [ ] backup/restore czas i rozmiar.
- [ ] replication lag.
- [ ] CPU, peak RSS, I/O, dysk.
- [ ] brak OOM i timeoutów.
- [ ] porównanie z 10M single i 10×10M shard baseline.

## Znane słabe punkty / ryzyka

- [ ] `insert_many` nie jest atomowe między shardami:
      częściowy commit przy błędzie jednego sharda.
- [ ] Katalog jest widoczny przed zakończeniem importu.
- [ ] Brak globalnej unikalności `_id` poza lokalnym sprawdzaniem.
- [ ] `trusted` jest globalnym env, nie per-import.
- [ ] `Suffix` shard key jest tylko testowy; produkcja = `Hash`.
- [ ] Scatter-gather jest sekwencyjny.
- [ ] Brak cursora i stabilnej paginacji.
- [ ] Brak rebalancingu i splitów.
- [ ] Brak replikacji i failover per shard.
- [ ] Compact jest serializowany i długi.
- [ ] Deferred locator build jeszcze nie istnieje.
- [ ] Testy nie pokrywają crash/recovery i 100M.

## Replikacja — co trzeba sprawdzić

Obecnie replikacja nie jest zaimplementowana per shard. Trzeba ją zaprojektować,
wdrożyć i przetestować oddzielnie dla każdego sharda.

- [ ] Sprawdzić istniejący `replication.rs` pod kątem użycia per shard.
- [ ] Zdefiniować model replikacji sharda: leader/follower, async/sync.
- [ ] Zrobić replikę dla każdego sharda niezależnie.
- [ ] Sprawdzić propagację zapisów: insert/update/delete.
- [ ] Sprawdzić propagację TTL, history, seal i compact.
- [ ] Zmierzyć replication lag: p50/p95/p99, max.
- [ ] Sprawdzić zachowanie przy zerwaniu połączenia i ponownym połączeniu.
- [ ] Sprawdzić promote followera po awarii leadera.
- [ ] Sprawdzić brak split-brain przy dwóch leaderach.
- [ ] Sprawdzić read-your-writes i spójność odczytu z repliki.
- [ ] Sprawdzić odtworzenie repliki po utracie węzła.
- [ ] Sprawdzić checksum/liczbę dokumentów leader vs follower.
- [ ] Sprawdzić backup/restore pojedynczego sharda.
- [ ] Sprawdzić zachowanie katalogu przy failover sharda.
- [ ] Dodać testy: awaria w trakcie importu, awaria w trakcie compactu,
      restart całego klastra, utrata jednego sharda.
- [ ] Dodać metryki: lag, stan replik, ostatni sync, błędy replikacji.

## Czasy wszystkich zapytań — macierz pomiarów

`shard_bench` obecnie mierzy tylko stats, count, find z limitem, point read
i filtrowany find z sortowaniem. Brakuje pełnej macierzy.

Dla każdej operacji mierzyć na 10M i 100M, per shard i logicznie:

- [ ] `find_by_key` — hot cache i cold cache.
- [ ] `find_by_key` — dokument istniejący i nieistniejący.
- [ ] `count` — bez filtra.
- [ ] `count` — z filtrem equality.
- [ ] `count` — z filtrem range.
- [ ] `find` — bez filtra, z limitem.
- [ ] `find` — filtr equality + limit.
- [ ] `find` — filtr range + limit.
- [ ] `find` — sort + limit.
- [ ] `find` — sort + skip + limit.
- [ ] `find` — bez sortu, `skip` + `limit`.
- [ ] `find_stream` — pierwsze N i pełny przebieg.
- [ ] `find` — wiele warunków w filtrze.
- [ ] `find` — projekcja pól.
- [ ] `find` — zapytanie bez shard key (scatter).
- [ ] `find` — zapytanie z shard key (targeted).
- [ ] agregacje — `count`, `sum`, `avg`, `min`, `max`, `group`.
- [ ] text search — create index i query.
- [ ] fuzzy search — create index i query.
- [ ] vector search — create index i query.
- [ ] graph traversal.
- [ ] `insert_one`.
- [ ] `insert_many` — różne rozmiary batchy.
- [ ] `update` po `_id`.
- [ ] `update` nested `$set` / `$unset`.
- [ ] `delete` po `_id`.
- [ ] `delete_many` z filtrem.
- [ ] odrzucenie cross-shard write.
- [ ] backup i reopen.
- [ ] replikacja — opóźnienie zapisu i odczytu z repliki.

Dla każdego pomiaru zapisywać:

- [ ] p50, p95, p99, max,
- [ ] throughput,
- [ ] CPU user/system/total,
- [ ] peak RSS,
- [ ] bytes read/write i IOPS, jeśli dostępne,
- [ ] rozmiar danych i liczbę dokumentów,
- [ ] zimny i ciepły cache,
- [ ] wynik standard vs columnar,
- [ ] wynik single-collection vs sharded.

Wyniki zapisywać w JSON oraz tabeli Markdown, z informacją o wersji
katalogu, liczbie shardów i stanie compactu.

## Kolejność najbliższych prac

Aktualna kolejność znajduje się w sekcji **Priorytety — od najważniejszego**
na początku pliku. Nie duplikować jej tutaj, żeby uniknąć rozjazdu.

Najkrócej: **wydajność wyszukiwań 100M (indeksy per shard, TopK/k-way,
find_limit) → poprawność/API → import 100M z manifestem → backup/replikacja
→ timeseries/rebalancing.** Import i operations są świadomie na końcu.
