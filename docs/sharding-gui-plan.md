# Plan zmian GUI dla shardingu

Status: plan, bez implementacji kodu.
Zakres: `gui/` (React), z wskazaniem zależności od daemona, które trzeba
dostarczyć, żeby GUI mogło być shard-aware. Nie zmieniamy `nonodb-core/src/shard.rs`
ani ścieżek importu/compactu.

Dokument opisuje stan obecny, to co zadziała po samym adapterze w daemonie,
zmiany per ekran, konkretne typy/API, UX, priorytety i ryzyka.

---

## 1. Obecne założenia GUI

### 1.1 `CollectionView.load` — 11 równoległych operacji

`gui/src/App.tsx` (`CollectionView`) przy każdym `load()` wysyła `Promise.all`
jedenastu niezależnych requestów na tę samą kolekcję:

| # | op | wynik |
|---|----|-------|
| 1 | `find` | `docs` (strona `skip`/`limit`, sort) |
| 2 | `count` | `count` dla filtra |
| 3 | `list_indexes` | indeksy secondary |
| 4 | `list_text_indexes` | indeksy text/BM25 |
| 5 | `list_fuzzy_indexes` | indeksy fuzzy |
| 6 | `list_vector_indexes` | indeksy vector |
| 7 | `get_collection_ttl` | TTL |
| 8 | `get_collection_history` | `max_versions` |
| 9 | `get_collection_events` | `enabled` |
| 10 | `get_collection_timeseries` | settings + stats (opcjonalnie, `.catch(() => null)`) |
| 11 | `get_collection_columnar` | settings + stats (opcjonalnie, `.catch(() => null)`) |

Dodatkowo, niezależnie od `load`, `detectFields()` robi `find` z `limit: 500`
(bez sortowania) na potrzeby autouzupełniania pól i zakładki Schema.

Konsekwencja dla shardingu: każda z tych operacji to dziś jedno `Store::collection`,
a po adapterze może oznaczać `1..N` odczytów shardów. `load` na kolekcji
sharded byłby więc teoretycznie `~12 × N` operacji, a `count` i `find` wciąż
skanowałyby wszystkie shardy. To pierwszy kandydat do redukcji.

### 1.2 Domyślny sort `_id`

`sortField` startuje jako `_id`, `sortDir` jako `asc`. `sort` jest wysyłany
zawsze, także dla pierwszej strony. W `ShardedCollection` każdy niepusty sort
wymusza ścieżkę scatter-gather z buforowaniem całego wyniku i sortowaniem
globalnym (`find`), a `find_stream` przy sorcie również spada do `find`.
Czyli domyślne otwarcie kolekcji sharded to od razu najdroższy wariant.

### 1.3 Skip/limit i paginacja offsetowa

GUI trzyma `skip` w stanie i używa przycisków Previous/Next:

- Next: `setSkip(skip + limit)`,
- Previous: `setSkip(max(0, skip - limit))`,
- etykieta `pageStart–pageEnd of count`,
- `limit` input `min=1 max=1000`.

To czysto offsetowa paginacja. `shard.rs` nie ma cursor API; istniejące
`CursorFind`/`GetMore`/`CloseCursor` w protokole nie są używane przez GUI.
W shardingu offset jest niebezpieczny: `find` przekazuje `skip` do każdego
sharda **przed** globalnym skipem, więc strony > 1 mogą gubić dokumenty
(patrz ryzyka, sekcja 7).

### 1.4 Eksport przez offset

`exportCollection()` i `exportCsv()` robią pętlę:

```text
cursor = 0
page = find(filter, sort, skip=cursor, limit=1000)
cursor += page.length
```

Analogicznie `exportDatabase()` w `DatabaseView` iteruje wszystkie kolekcje
z `sort: [["_id", 1]]`, `skip: cursor`, `limit: 1000`.

To ten sam problem: przy shardingu offset rośnie, a każda strona może
wykonać pełny scatter z sortowaniem. Brak gwarancji, że kolejne strony się nie
nakładają ani nie pomijają dokumentów, gdy shardy zmieniają się między
requestami.

### 1.5 Bulk delete / bulk set

`bulkDelete()` i `bulkSetField()` wysyłają jeden request:

```text
delete/update filter: { _id: { $in: [ ...selectedIds ] } }, multi: true
```

`ShardedCollection::update`/`delete` akceptują wyłącznie filtr będący
dokładnie `{ "_id": "<string>" }` (`direct_id` wymaga obiektu o długości 1).
`$in` nie jest rozpoznawane, więc taki bulk kończy się
`CrossShard`/`cross_shard` — mimo że każdy `_id` z listy należy do jednego
sharda. GUI nie ma bulk-by-ids i nie pokazuje częściowych wyników.

### 1.6 Synchroniczne indeksy

`createIndex()`, `reindexIndexes()`, `dropIndex()` wykonują request i czekają
na odpowiedź w `busy`. Nie ma joba ani progresu. Dla sharded kolekcji indeks
musi powstać na każdym shardzie; synchroniczny request oznacza długie
`busy`, ryzyko timeoutu i brak informacji, które shardy zdążyły.

GUI rozróżnia secondary/text/fuzzy/vector, pokazuje badge `unique`, `sparse`,
`geo`, `partial`, `include`, `directions`. `unique` jest dziś interpretowane
jako globalne ograniczenie — w shardingu będzie wyłącznie per-shard.

### 1.7 Ustawienia per kolekcja

Modal `Settings` ma podtytuł „Applies to this collection only” i zapisuje
sekwencyjnie:

- columnar: `set_collection_columnar` + `set_collection_ttl` + `set_collection_history`,
- timeseries: `set_collection_timeseries`,
- standard: `set_collection_ttl` + `set_collection_history`.

Każdy z tych requestów w shardingu musi trafić na wszystkie shardy. Sekwencja
bez transakcji i bez joba oznacza możliwy partial settings (część shardów
zapisana, część nie). GUI nie pokazuje rozjazdu ustawień między shardami.

### 1.8 Storage / backup / import / replication

- `StorageView` czyta `database_stats` (per kolekcja: records, data, index,
  history, TTL, total, traffic). Brak pojęcia sharda; suma shardów musi być
  policzona przez backend, inaczej GUI policzy ją źle lub podwójnie.
- `DatabaseView` czyta `map_info` (jeden LMDB env), `resize_map`, robi
  JSON-owy eksport/import całej bazy oraz listę `list_databases`.
- `BackupsPage` operuje na jobach backupu per database; ma
  `exclude_collections`, `include_search_sidecars`, `verify`, `keep_last`,
  destination local/S3/restic. Nie wie, że jedna logiczna kolekcja to
  katalog z `catalog.json` i wieloma `shard-XXXX/data.mdb`.
- `ImportsPage` obsługuje backup/restore preflight in place i import
  z manifestu; pokazuje joby (`ImportStatus`) i status.
- `ReplicationPage`/`ClusterPage` operują na statusie bazy i węzłów;
  `replicationChanges` po `seq`; brak informacji o wersji katalogu shardów
  i o spójności shardów między węzłami.
- `EventingPage`, `StreamsPage`, `GraphPage`, `PlaygroundView`, `AuthView`
  są w pełni collection/database-scoped i nie mają pojęcia shardingu.

### 1.9 Inne założenia

- `list_collections` zwraca `collections: string[]` oraz
  `collection_info` z `store.collections_info()` (name, profile, columnar,
  timeseries). GUI używa tylko `collections`.
- GUI nie czyta `/v1/capabilities`, więc nie ma mechanizmu feature-gating.
- Sidebar pokazuje płaską listę kolekcji i przycisk „+ New collection”.
- „New collection” obsługuje profile standard/vault/timeseries/columnar,
  TTL, history, compression, buckety. Brak shard count / shard key.
- `QueryBuilder` buduje wyłącznie filtr Mongo-style w GUI; nie wykonuje
  requestów i nie zna pojęcia targeted/scatter.
- `execute` zwraca `payload.result`; GUI nie ma dostępu do metadanych
  odpowiedzi (np. `shards_scanned`, `plan`).

---

## 2. Co zadziała po adapterze w daemonie bez zmian w GUI

Zakładamy adapter, w którym `Store::collection(name)` (lub odpowiednik
używany przez handlery) rozpoznaje logiczną kolekcję sharded i deleguje do
`ShardedCollection`. Bez zmian w GUI zadziałają:

- **Lista kolekcji** — nazwa logiczna nadal pochodzi z `list_collections`.
  Brak badge’a, ale kolekcja jest widoczna i klikalna.
- **Odczyt po `_id`** — filtr dokładnie `{ "_id": "..." }` trafia do jednego
  sharda (`ShardedCollection::find` ma fast path). Działa „Find”, „Lookup”,
  edycja pojedynczego dokumentu.
- **Insert pojedynczego dokumentu** — `insert_one` routuje po `hash(_id)`.
- **Update/Delete pojedynczego dokumentu** — GUI używa dokładnie
  `{ _id: idOf(doc) }`, więc przechodzi przez routed path.
- **InsertMany** — `insert_many` dzieli paczkę per shard i commituje per
  shard; import chunków po 500 nadal „zadziała”, choć bez atomowości.
- **Count** — `ShardedCollection::count` sumuje shardy; liczba będzie
  poprawna, ale koszt = N skanów.
- **Pierwsza strona dokumentów** — `skip=0`, `limit<=1000`, sort `_id asc`
  zwróci poprawny wynik (scatter + sort globalny). Previous/Next z `skip>0`
  **nie są bezpieczne** do naprawy paginacji.
- **`database_stats` / `map_info`** — o ile adapter poprawnie sumuje shardy
  i nie dubluje katalogu; GUI wyświetli liczby, ale bez rozbicia na shardy.
- **Eksport małych kolekcji** — dopóki pierwsza strona się nie wyczerpie;
  pętla offsetowa jest jednak ryzykowna dla dużych sharded.
- **Playground JSON** — surowe `find`/`count`/`insert` po `_id` zadziałają;
  operacje cross-shard zwrócą błąd, który GUI pokaże jako error box.
- **Auth** — uprawnienia collection-level działają bez zmian, bo nazwa
  logiczna się nie zmienia.

Nie zadziałają poprawnie bez nowych opów/zmian GUI:

- bulk `$in` (update/delete),
- paginacja offsetowa > 1,
- eksport przez offset,
- indeksy unique (tylko per-shard) i synchroniczny reindex,
- ustawienia per kolekcja bez fan-outu,
- search/aggregate/SQL/graph na sharded (brak metod w `ShardedCollection`),
- live watch/eventing/streams (brak fan-in),
- backup/restore/replication z pełną wiedzą o shardach.

---

## 3. Zmiany per ekran / zakładka

### 3.1 Sidebar (`Shell`)

- `refreshCollections` czyta `collection_info` (już jest w odpowiedzi
  `list_collections`) i buduje mapę `name -> CollectionInfo`.
- Przy nazwie sharded kolekcji: badge `S`/`sharded` + liczba shardów
  (`S·10`), tooltip z `catalog_version`, `shards`, `rows`.
- Grupowanie/oznaczenie: standardowe, columnar, sharded, timeseries, vault.
  Nie zmieniamy kolejności sortowania bez decyzji UX; minimalnie badge.
- Filtr w sidebarze (jeśli dodawany) musi działać po nazwie i typie, nie
  wymaga requestów per kolekcja.
- Command palette: pozycje „Open shard panel”, „Create sharded collection”
  tylko gdy `capabilities.features.sharding.enabled`.
- `_jobs` i inne kolekcje systemowe bez zmian.

### 3.2 Nowa kolekcja (`createCollection` w `Shell`)

- Dodać sekcję „Sharding (beta)” widoczną tylko dla profilu `columnar`
  i tylko gdy capability aktywne.
- Pola: `shards` (liczba, domyślnie 10, min 1, max z capability),
  `shard_key` (`hash` domyślnie, `suffix` tylko tryb test/import —
  ukryty za „advanced”), `map_size` per shard (opcjonalnie, domyślnie
  dziedziczy `NONODB_MAP_SIZE`).
- `profile` dla sharded w fazie 1: wyłącznie `columnar` (zgodnie z
  `ShardOptions.settings: ColumnarSettings`). `standard`, `timeseries`,
  `vault` — disabled z wyjaśnieniem.
- Nowy request: `create_sharded_collection` z `coll`, `shards`, `key`,
  `map_size`, `columnar`. Po sukcesie odświeżenie listy i otwarcie
  CollectionView z badge’em.
- Ostrzeżenie w modalu: brak transakcji cross-shard, brak globalnego
  unique, brak cross-shard graph/search/aggregate w fazie 1.
- `history` po create: wywołać `set_collection_history` z fan-outem po
  shardach (docelowo job); dziś request jest jeden — trzeba poczekać na
  adapter, inaczej ustawi tylko jeden shard.
- `ttl` dla sharded: dozwolone dopiero po potwierdzeniu fan-outu.

### 3.3 Documents / pagination / cursor

- Zastąpić stan `skip` stosem kursorów:
  `cursorStack: Array<{ token: string; label: string }>`, `nextCursor`.
- Nowy odczyt: `cursor_find` + `get_more` (już w protokole) zamiast
  `find` + `skip`. Token nieprzezroczysty, generowany przez serwer.
- Fallback: dla kolekcji nie-sharded można chwilowo zostawić offset, ale
  kod powinien mieć jedną ścieżkę „page” i drugą „legacy offset” za flagą
  capability/`collection_info.sharded`.
- UI: „Previous” cofa stos tokenów (albo wymaga trzymania poprzednich
  tokenów), „Next” używa `next_cursor`; brak dowolnego „skocz do strony”.
  Etykieta: `strona N · pokazano X · count`.
- Domyślny sort: dla sharded ustawić `_id asc` tylko jeśli serwer wspiera
  cursor po `_id`; w przeciwnym razie domyślnie `[]` (naturalny) i
  ostrzeżenie, że sort scatter jest kosztowny.
- Filtr z dokładnym `_id` → badge `targeted` i informacja „1 shard”.
- Filtr bez `_id` → badge `scatter` i licznik `shards_scanned` z metadanych.
- Zachować edytor, wybór dokumentu, saved views. Saved view powinien
  zapisywać `filter/sort/limit/projection` (bez `skip`), żeby nie utrwalać
  offsetu.
- `togglePage`/zaznaczanie strony działa na aktualnej stronie tokenu; nie
  zakłada offsetu.

### 3.4 Bulk (zaznaczone dokumenty)

- Nowe opy `bulk_delete_by_ids` i `bulk_update_by_ids` (chunking po stronie
  GUI, np. 500–1000 ids), z wynikiem per shard.
- Alternatywa przejściowa: GUI dzieli `selectedIds` na paczki i wysyła
  pojedyncze `delete/update` po `_id`; wolne, ale poprawne. Docelowo
  bulk-by-ids z jednym requestem na paczkę.
- UI: po wykonaniu pokazać `deleted/updated`, `partial`, listę shardów z
  błędem; nie chować częściowego sukcesu w jednym notice.
- Bulk set field: to samo, z walidacją, że update nie zmienia `_id`
  (zmiana `_id` wymaga relocate — poza fazą 1).
- Zaznaczanie między stronami kursorowymi: przechowywać `id -> true`,
  czyścić przy zmianie filtra/sortu/kolekcji; ostrzec, że bulk jest
  scatter i może być częściowy.
- Dla sharded: przycisk „Select all matching” **nie** dodawać w P0
  (wymaga bulk-by-filter, którego shard.rs nie wspiera).

### 3.5 Indexes

- `list_*_indexes` → jeden `collection_info.indexes` z polem
  `shards_present/shard_total` i `global_unique: false`.
- `create_index`/`create_indexes` dla sharded ma zwracać **job**:
  `{ job_id, kind: "index_build" }`; GUI pokazuje progress per shard,
  możliwość anulowania (jeśli backend doda), blokadę drugiego joba.
- Badge `unique` zmienić na `unique / shard`; tooltip: „unikalność tylko
  w obrębie sharda, nie globalna”.
- `sparse`, `geo`, `partial`, `include`, `directions` — nadal per shard;
  UI bez zmian pól, ale dodać notkę o zasięgu.
- `Reindex all` → job; `Drop` → fan-out, pokazać shardy, na których się
  nie udało.
- `text/fuzzy/vector` w fazie 1: zależą od adaptera; jeśli brak, przyciski
  disabled z powodem z capability. Search per shard + merge score to
  osobny etap.
- Dodać link/panel „Shard coverage” w liście indeksów.

### 3.6 Settings

- `saveSettings` dla sharded: jeden request `set_collection_settings`
  (nowy, zbiorczy) albo job `apply_settings` z fan-outem; wynik per shard.
- Po zapisie odświeżyć `collection_info` i pokazać `uniform: true/false`.
  Jeśli shardy mają różne ustawienia — żółty warning i przycisk
  „Wyrównaj na wszystkich shardach”.
- Columnar buckety/compression: dozwolone, ale jako fan-out job; zmiana
  wymaga seal/compact na shardach — pokazać ostrzeżenie.
- TTL i history: fan-out; TTL na sharded jest sumą per shard, nie globalnym
  zegarem.
- Timeseries structural fields: tylko puste shardy; dla sharded i tak
  wyłączone w fazie 1.
- Dodać sekcję „Shards” w modalu: tabela `id, rows, data, open/sealed,
  map_size, catalog_version`, przycisk „Seal”, „Compact”, „Resize map”
  (job per shard, z limitem współbieżności).

### 3.7 Changes (tab `events`)

- `get_collection_events` musi być zagregowane; GUI pokazuje `enabled`
  tylko gdy `enabled` na wszystkich shardach, inaczej `partial` + lista.
- Subskrypcje nadal po nazwie logicznej; backend musi fan-outować lub
  odrzucać. GUI: badge `sharded` przy subskrypcji.
- Live watch (`/v1/watch`): w fazie 1 albo fan-in po stronie serwera, albo
  przycisk disabled z komunikatem „live watch niedostępny dla kolekcji
  sharded”. Nie udawać, że działa.
- `saveEvents` analogicznie do settings: fan-out lub job; partial error.

### 3.8 Search

- Tryb text/fuzzy/vector wymaga indeksów na shardach. Jeśli capability
  `search.sharded === false`, formularz disabled z powodem.
- Jeśli wspierane: wynik ma `shards_scanned`, `score_normalized` i
  ewentualne `partial`; GUI pokazuje te metadane. Normalizacja score
  między shardami musi być udokumentowana — inaczej TopK jest mylący.
- Limit wyników nadal max z capability; bez offsetu, tylko cursor/limit.

### 3.9 Aggregate

- `ShardedCollection` nie ma `aggregate`. Do czasu adaptera zakładka
  Aggregate dla sharded: disabled + wyjaśnienie, że pipeline musi być
  shard-local i mergeable.
- Docelowo: `$match` po shard key może być targeted; `$group`/`$sort`
  wymagają merge po stronie serwera; `$out`/`$merge` do sharded —
  zabronione w fazie 1 (cross-shard write).
- GUI: pokazać plan (`targeted|scatter`), ostrzec przy `$out`/`$merge`,
  dodać walidację pipeline przed wysłaniem.

### 3.10 Schema

- `detectFields` nie może robić jednego `find limit 500` na całej logicznej
  kolekcji, jeśli to scatter po N shardach. Nowy odczyt:
  `collection_info.sample` z próbką per shard (limit na shard + limit
  globalny) albo próbka z pierwszego sharda z oznaczeniem „sample scope”.
- UI: pokazać „próbka z X/Y shardów”; coverage liczone względem próbki,
  nie całej kolekcji.
- Kliknięcie pola → filtr `$exists` bez zmian; dla pól `_id` dodać skrót
  „dokładny _id = targeted”.

### 3.11 Metrics

- `get_collection_metrics` dla sharded: suma liczników + rozbicie per shard
  (`requests, reads, writes, errors, avg_us`) i wykrywanie skew
  (max/avg).
- Dodać kafelek `shards`, `rows`, `open/sealed buckets`, `catalog_version`.
- Wykresy: sumaryczne; opcjonalnie per-shard lista/top wolniejszych.
- Ostrzeżenie, gdy jeden shard dominuje (hot shard).

### 3.12 Storage (`StorageView`)

- `database_stats` musi zwracać per kolekcja `sharded: true`, `shards`,
  `catalog_bytes`, `shard_stats[]`; GUI dodaje kolumnę „Shards” i wiersz
  rozwijany z tabelą shardów.
- Nie dublować `records`/`bytes`: katalog nie jest kolekcją danych.
- Dla sharded suma `data/index/history/ttl` z shardów + rozmiar katalogu.
- Klik w wiersz otwiera Shard panel (obecnie otwiera metrics — zachować
  jako akcję secondary).
- Kolumny traffic/min i avg/s: sumaryczne; per-shard w rozwinięciu.

### 3.13 Database (`DatabaseView`)

- `map_info` dotyczy jednego env. Dodać `map_info` w wariancie
  `collection_info`/`database_shards`: suma i lista `shard -> map_size,
  used, free`, plus katalog.
- `resize_map`: dla sharded nie ma sensu jeden rozmiar — dodać job
  „Resize all shards” z wartością docelową i raportem per shard.
- `exportDatabase`: dla sharded używać cursor/keyset po `_id` (nie offsetu)
  albo — lepiej — kierować do `BackupsPage`/manifestu. Jeśli zostaje JSON,
  plik musi zawierać `sharded: { key, shards, catalog_version }`, żeby
  import umiał odtworzyć topologię. W przeciwnym razie import stworzy
  płaską kolekcję standardową i dane będą niekompletne/niezgodne.
- `importDatabase`: jeśli payload ma `sharded`, wymagać `create_sharded_collection`
  i importu per shard; bez tego ostrzeżenie i brak możliwości.
- Drop database bez zmian, ale potwierdzenie musi wymienić shardy, które
  zostaną usunięte (katalog + wszystkie `shard-*`).

### 3.14 Backups

- `BackupsPage` musi pokazywać, że job obejmuje `catalog.json` + wszystkie
  aktywne shardy. Nowe pola w `BackupItem`/`BackupsView` (read-only):
  `sharded_collections`, `shards_expected`, `shards_included`,
  `catalog_versions`, `complete: boolean`.
- `exclude_collections` z nazwą sharded kolekcji wyklucza całą logiczną
  kolekcję — GUI ostrzega, że backup będzie niekompletny, i nie pozwala
  oznaczyć joba jako zweryfikowanego.
- `runBackupJob`: pokazać progress per kolekcja/shard, jeśli backend
  wystawi status; w P0 wystarczy blokada + jasny komunikat.
- Preflight/verify: jeśli manifest nie zawiera wszystkich shardów lub
  wersje katalogu się różnią — czerwony błąd i blokada restore.
- Defaulty i destination bez zmian.

### 3.15 Import (`ImportsPage`)

- `ImportOverview`/`ImportStatus` rozszerzyć o fazy: `staging`,
  `partition`, `build_locators`, `seal`, `compact`, `publish`, oraz
  `shards_total`, `shards_done`, `catalog_version`, `partial`.
- GUI: progress bar per faza i per shard; `publish` jako atomowy krok z
  ostrzeżeniem, że do publikacji stare dane pozostają aktywne.
- `browseImports`: pokazać, czy backup zawiera sharded zestaw i czy
  manifest jest kompletny.
- `restorePreflight`: pokazać `shards`, `catalog_version`, `safety_root`;
  blokada, gdy backup niekompletny.
- Import JSON z Documents/Database: dla sharded nie używać offsetowego
  eksportu; przy dużych zbiorach kierować do manifestu/backupu.
- Błędy częściowe: nigdy nie raportować „Imported N” bez informacji,
  które shardy się udało opublikować.

### 3.16 Eventing (`EventingPage`)

- Lista źródeł pokazuje sharded kolekcję raz; badge `sharded`.
- Subskrypcje i webhooki: backend musi fan-outować; GUI pokazuje
  `shards_covered` lub `partial`.
- Raw outbox `_events` — bez zmian, ale przy sharded kolekcji eventy mogą
  być per shard; pokazać to w opisie.
- „Enable events”/„Disable” na sharded: job lub disabled do czasu
  adaptera.

### 3.17 Streams (`StreamsPage`)

- Strumienie są powiązane z kolekcją. Dla sharded w fazie 1: disabled z
  komunikatem albo per-shard streamy widoczne jako osobne wpisy.
- Group offsets/commit/claim/nack są per shard; jeśli backend tego nie
  scala, GUI nie może pokazywać jednego globalnego offsetu.
- Decyzja P1: albo jedna logiczna stream abstraction w daemonie, albo
  jawny podział per shard w UI. Nie mieszać obu.

### 3.18 Graph (`GraphPage`)

- Cross-shard graph traversal jest poza fazą 1. Dla wybranej sharded
  kolekcji: panel disabled z powodem; jeśli kolekcja jest standardowa, bez
  zmian.
- `GetGraph`/`Traverse`/`Cypher`/`GraphAlgorithm`/`StartGraphJob` na
  sharded — odrzucane przez backend; GUI ma to komunikować przed
  wysłaniem, nie po błędzie.
- Graph rebuild/vector seed/hybrid — disabled dla sharded.

### 3.19 Replication

- Status replikacji jest database-level; dodać sekcję „Shard catalog”:
  `catalog_version` per sharded kolekcja, `uniform`/`drift`, `read_only`,
  `epoch`.
- `replicationChanges` pokazuje `collection` (logical) — bez zmian, ale
  GUI może oznaczyć, że zmiana dotyczy sharded.
- PITR: cross-shard tylko do wspólnej wersji katalogu; pokazać ostrzeżenie
  w UI zamiast sugerować globalny snapshot.
- Promote/demote/pause/resume: bez zmian, ale przed promote sprawdzić
  spójność katalogu i pokazać warning, jeśli shardy się różnią.

### 3.20 Cluster

- `ClusterStatus` z `/gui/cluster/status`: dla fazy 1 (single node)
  pokazać shardy jako lokalne, z `catalog_version`.
- Przy wielu węzłach docelowo: rozkład shardów per node, `rows`,
  `lag`, `epoch`. W P0 tylko ostrzeżenie, że cluster nie jest
  shard-aware.
- Nie zmieniać mechanizmu testów/`testProgress`.

### 3.21 Playground SQL/JSON

- `exec` w playgroundzie pozostaje surowy. Dodać panel metadanych wyniku:
  `plan: targeted|scatter`, `shards_scanned`, `catalog_version`,
  `partial`.
- Szablony JSON: `find` po `_id` (targeted), `find` scatter, `cursor_find`,
  `bulk_delete_by_ids`.
- SQL: `SELECT` po sharded zależy od adaptera; jeśli brak — ostrzeżenie
  przed wykonaniem. `$out`/`$merge` i SQL DML na sharded — zablokowane.
- Historia playgrounda bez zmian.

### 3.22 Auth

- Brak per-shard ACL: uprawnienie do nazwy logicznej obejmuje wszystkie
  shardy. UI: notka w Principal/Scope edytorze.
- `AuthSummary` bez zmian; ewentualnie pokazać, że scopes nie rozróżniają
  shardów.
- Nie dodawać zarządzania shardami do auth w P0.

### 3.23 Network

Bez zmian funkcjonalnych. `ServerInfo`/`NetworkInfo` może zyskać
`sharding: {enabled, shards_total}` w P2.

---

## 4. Konkretne typy / API

### 4.1 `CollectionInfo` i metadane sharded

Rozszerzyć `collection_info` w `list_collections` (bez nowego requestu na
każdą kolekcję) oraz dodać `get_collection_info` dla pojedynczej kolekcji.

```ts
export type ShardState = 'building' | 'active' | 'draining' | 'failed';

export type ShardInfo = {
  id: number;
  path?: string;            // tylko dla admina, opcjonalnie
  state: ShardState;
  rows: number;
  buckets: number;
  data_bytes: number;
  id_bytes: number;
  open_bytes: number;
  sealed_bytes: number;
  map_size?: number;
  catalog_version: number;
  last_update_ms?: number;
};

export type ShardedInfo = {
  enabled: true;
  key: 'hash' | 'suffix';
  shards: number;
  catalog_version: number;
  target_docs_per_shard?: number | null;
  stats: {
    rows: number;
    buckets: number;
    data_bytes: number;
    id_bytes: number;
    open_bytes: number;
    sealed_bytes: number;
  };
  shard_list: ShardInfo[];
  consistency: {
    uniform_settings: boolean;
    uniform_events: boolean;
    indexes: Array<{
      name: string;
      kind: 'secondary' | 'text' | 'fuzzy' | 'vector';
      unique: boolean;
      global_unique: false;
      shards_present: number;
      shard_total: number;
    }>;
  };
};

export type CollectionInfo = {
  name: string;
  profile: 'standard' | 'vault' | 'timeseries' | 'columnar';
  columnar?: ColumnarSettings;
  timeseries?: TimeSeriesSettings;
  sharded?: ShardedInfo;      // brak = kolekcja nie-sharded
};
```

`list_collections` zwraca:

```ts
{ collections: string[], collection_info: CollectionInfo[] }
```

— zgodne wstecznie; GUI zaczyna używać `collection_info`.

### 4.2 Cursor token

Token jest **nieprzezroczysty dla GUI**. Serwer koduje m.in.:

```json
{
  "v": 1,
  "catalog_version": 3,
  "coll": "docs",
  "filter_hash": "…",
  "sort": [["_id", 1]],
  "last": { "_id": "…" },
  "shard": 4,
  "shards_done": [0, 1, 2, 3, 4]
}
```

API:

```ts
export type PageMeta = {
  plan: 'targeted' | 'scatter';
  shards: number[];
  shards_scanned: number;
  catalog_version: number;
  partial: boolean;
};

export type CursorPage<T> = {
  items: T[];
  next_cursor: string | null;
  has_more: boolean;
  meta: PageMeta;
};

cursorFind(connection, body): Promise<CursorPage<Doc>>      // op: cursor_find
getMore(connection, cursor): Promise<CursorPage<Doc>>       // op: get_more
closeCursor(connection, cursor): Promise<void>              // op: close_cursor
```

Reguły:

- `cursor_find` przyjmuje `filter`, `projection`, `sort`, `limit`,
  `batch_size`, `hint`; **nie** przyjmuje `skip` dla sharded.
- `next_cursor = null` oznacza koniec; `has_more` jest redundantne, ale
  wygodne w UI.
- Cursor wygasa po TTL / restarcie; GUI pokazuje „odśwież stronę” i czyści
  stos.

### 4.3 Bulk-by-ids

```ts
export type BulkFailure = { shard: number; ids: string[]; code: string; message: string };

export type BulkResult = {
  requested: number;
  affected: number;
  partial: boolean;
  per_shard: Array<{ shard: number; requested: number; affected: number }>;
  failures: BulkFailure[];
};

bulkDeleteByIds(connection, coll, ids, opts?): Promise<BulkResult>
  // op: bulk_delete_by_ids, { coll, ids }
bulkUpdateByIds(connection, coll, ids, update, opts?): Promise<BulkResult>
  // op: bulk_update_by_ids, { coll, ids, update }
```

GUI chunkuje po `BULK_CHUNK = 500` i sumuje wyniki; każdy chunk pokazuje
`partial`. Wariant przejściowy bez nowego opa: pętla po `delete/update`
z dokładnym `_id`.

### 4.4 Async job / progress

Wspólny kształt dla indeksów, ustawień, seal/compact, backupu, importu:

```ts
export type JobKind =
  | 'index_build' | 'index_drop' | 'settings_apply'
  | 'seal' | 'compact' | 'resize_map'
  | 'backup' | 'restore' | 'import' | 'reshard';

export type JobState = 'queued' | 'running' | 'done' | 'failed' | 'cancelled';

export type JobProgress = {
  done: number;
  total: number;
  shards_done: number;
  shards_total: number;
  current_shard?: number | null;
  message?: string;
};

export type JobStatus = {
  id: string;
  kind: JobKind;
  state: JobState;
  coll?: string | null;
  database?: string | null;
  progress: JobProgress;
  error?: { code: string; message: string } | null;
  started_at_ms: number;
  updated_at_ms: number;
  finished_at_ms?: number | null;
};

jobStatus(connection, id): Promise<JobStatus>   // op: job_status
cancelJob(connection, id): Promise<JobStatus>   // op: cancel_job
```

Odpowiedzi `create_index*`/`set_collection_*` dla sharded zwracają
`{ job_id: string }`; GUI przechodzi w tryb progressu i nie blokuje
całego ekranu poza danym modalem.

### 4.5 `capabilities.features.sharding`

Daemon powinien wystawić w `/v1/capabilities`:

```ts
export type ShardingCapabilities = {
  enabled: boolean;
  profiles: Array<'columnar'>;
  shard_keys: Array<'hash' | 'suffix'>;
  max_shards: number;
  cross_shard_writes: boolean;
  global_unique_indexes: boolean;
  global_sort: boolean;
  cursor_pagination: boolean;
  offset_pagination: 'unsupported_for_scatter' | 'supported';
  bulk_by_ids: boolean;
  async_index_jobs: boolean;
  backup_includes_shards: boolean;
  restore_validates_catalog: boolean;
  replication_catalog_metadata: boolean;
  search: boolean;
  aggregate: boolean;
  sql: boolean;
  graph: boolean;
  streams: boolean;
};
```

GUI ładuje capability raz na sesję (`Connection`/`Shell`) i używa do
feature-gatingu. Brak capability = traktować jak `enabled: false` i nie
pokazywać opcji shardingowych.

### 4.6 Metadane odpowiedzi

Bez łamania `exec`: do `ApiResponse` dodać opcjonalne `meta` i nowy helper:

```ts
export type ResponseMeta = {
  plan?: 'targeted' | 'scatter';
  shards?: number[];
  shards_scanned?: number;
  catalog_version?: number;
  partial?: boolean;
  job_id?: string;
};

export function execWithMeta<T>(connection, body): Promise<{ result: T; meta: ResponseMeta }>;
```

`exec` pozostaje `meta`-agnostyczny (zwraca `payload.result`), więc stare
wywołania nie wymagają zmian.

### 4.7 Nowe/rozszerzone opy (kontrakt dla daemona)

| op | przeznaczenie |
|----|---------------|
| `get_collection_info` | pojedyncza kolekcja z `sharded` |
| `create_sharded_collection` | `coll`, `shards`, `key`, `map_size`, `columnar` |
| `cursor_find` / `get_more` / `close_cursor` | paginacja bez offsetu |
| `bulk_delete_by_ids` / `bulk_update_by_ids` | bulk po `_id` |
| `job_status` / `cancel_job` | async index/settings/maintenance |
| `seal_collection` / `compact_collection` | per shard, jako job |
| `resize_collection_map` | fan-out resize |
| `get_shards` | lista shardów + statystyki (jeśli nie w `collection_info`) |
| `set_collection_settings` | zbiorczy zapis TTL/history/columnar z fan-outem |
| `database_stats` | rozszerzone o `sharded` i `shard_stats[]` |
| `list_collections` | `collection_info` z `sharded` |
| `import/status` | fazy i shardy w `ImportStatus` |
| `backups` | `sharded_collections`, `shards_included`, `complete` |

---

## 5. UX

### 5.1 Badge `sharded`

- Sidebar: mały badge `S` lub `sharded` z liczbą shardów; kolor neutralny,
  nie alarmowy.
- Nagłówek CollectionView: `docs · 10 shards · v3` obok `· N docs`.
- Lista indeksów, subskrypcje, backup items, import jobs: ten sam badge,
  żeby użytkownik nie musiał zgadywać, czy operacja jest scatter.

### 5.2 Panel shardów

Nowy komponent `ShardPanel` (modal lub sekcja w Settings/Storage):

- tabela: `id, state, rows, buckets, data, open/sealed, map_size,
  catalog_version`;
- sumy i wykrywanie skew (max/avg rows, max/avg bytes);
- akcje: Seal, Compact, Resize (job), „Copy shard id”;
- link do Storage/Metrics;
- stan pusty i błąd bez wywalania całego widoku.

### 5.3 Targeted vs scatter

- W Documents i Playground: chip `targeted` (zielony) tylko dla filtra
  dokładnie `{ "_id": "..." }` — bez dodatkowych pól, bez `$in`.
- `$in` po `_id`, `_id` + inne pole, `$or` → chip `scatter`.
- Chip `scatter` pokazuje `shards_scanned` z metadanych po wykonaniu.
- W Explain: sekcja „Shard plan” z listą shardów i informacją, czy query
  było routed.
- `QueryBuilder`: dodać hint „exact `_id` = targeted; `$in` = scatter”,
  bez zmiany generowanego filtra.

### 5.4 Ostrzeżenia unique / global

- `unique` w indeksach: badge `unique / shard` + tooltip.
- Formularz create index: checkbox `unique` z dopiskiem „per shard,
  nie globalne”; jeśli użytkownik oczekuje globalnej unikalności — link
  do dokumentacji i disabled „global unique”.
- Settings/create collection: lista ograniczeń fazy 1 (brak transakcji
  cross-shard, brak global unique, brak cross-shard graph/search).
- Bulk i delete: ostrzeżenie, że operacja dotyka wielu shardów i może być
  częściowa.

### 5.5 Disabled features

- Każdy disabled przycisk ma `title`/tooltip z powodem z capability
  (np. „search na sharded niedostępne w tej wersji”).
- Nie ukrywać całych zakładek bez wyjaśnienia; pokazać panel z komunikatem
  i linkiem do capability/docs.
- Gdy `capabilities.features.sharding.enabled === false`, nie pokazywać
  w ogóle opcji shardingowych (żadnych szarych teaserów w P0).

### 5.6 Spójność i błędy

- `CrossShard` / `cross_shard_transaction_unsupported` mapować na czytelny
  komunikat: „Ta operacja dotyka wielu shardów. Użyj bulk-by-ids lub
  filtru po dokładnym `_id`.”
- `catalog_version` w metadanych: przy rozjeździe między requestami
  pokazać „dane zmieniły się w trakcie odczytu; odśwież”.
- Partial success zawsze widoczny; nie zamykać modala z samym „OK”.

---

## 6. Priorytety i pliki do zmiany

### P0 — bez tego GUI jest mylące lub psuje dane

1. `collection_info` + `sharded` w `list_collections`; sidebar badge.
2. Capability `/v1/capabilities` + feature-gating (sharding, cursor,
   bulk-by-ids, async jobs).
3. Cursor pagination w Documents (zastąpienie `skip`) i blokada offsetu
   dla scatter.
4. Eksport JSON/CSV i eksport bazy bez offsetu (cursor/keyset) dla sharded.
5. Bulk-by-ids (lub przejściowa pętla po `_id`) + partial result UI.
6. Guard na `unique` (per shard) i jasne błędy cross-shard.
7. `load` CollectionView: jedno `collection_info` zamiast 11 requestów;
   `detectFields` z próbką per shard lub ograniczoną.
8. Backup/import: ostrzeżenie o niekompletności i blokada restore bez
   wszystkich shardów (frontend + kontrakt backendu).

### P1 — poprawne, ale jeszcze nie krytyczne

9. Panel shardów (Settings/Storage) z seal/compact/resize jobami.
10. Async joby dla indeksów i ustawień; progress per shard.
11. `database_stats` i `map_info` z rozbiciem na shardy.
12. Changes/eventing/streams: fan-out lub jawne disabled z powodem.
13. Metrics per shard + skew; Schema sample scope.
14. Replication/Cluster: catalog_version, drift, ostrzeżenia PITR.
15. Import: fazy i per-shard progress.
16. Aggregate/SQL/Search: targeted/scatter plan i walidacja `$out`/`$merge`.

### P2 — wygoda i pełna obsługa

17. Reshard/rebalance UI (split/drain/publish) — dopiero gdy backend
    wystawi katalog wersjonowany i joby.
18. Globalny unique index (jeśli kiedykolwiek) i UI konfliktu.
19. Zaawansowane hinty shard key, shard selector w Documents.
20. Search score normalization UI i porównanie per shard.
21. Graph/streams w pełni shard-aware.
22. Network/Dashboard kafelki shardingowe.

### Pliki do zmiany

GUI:

- `gui/src/api.ts` — typy `CollectionInfo`, `ShardedInfo`, `ShardInfo`,
  `CursorPage`, `BulkResult`, `JobStatus`, `ShardingCapabilities`,
  `ResponseMeta`; funkcje `collectionInfo`, `capabilities`,
  `createShardedCollection`, `cursorFind`, `getMore`, `closeCursor`,
  `bulkDeleteByIds`, `bulkUpdateByIds`, `jobStatus`, `cancelJob`,
  `execWithMeta`.
- `gui/src/App.tsx` — `Shell` (sidebar, create collection, capability),
  `CollectionView` (load, documents/cursor, bulk, indexes, settings,
  changes, search, aggregate, schema, metrics), `Dashboard`,
  `StorageView`, `DatabaseView`, `BackupsPage`, `ImportsPage`,
  `PlaygroundView`, `ReplicationPage`, `ClusterPage`, `AuthView`
  (notka o scope).
- `gui/src/QueryBuilder.tsx` — hint targeted/scatter i walidacja `_id`
  (bez zmiany formatu filtra).
- `gui/src/EventingPage.tsx` — badge sharded, partial/fan-out.
- `gui/src/StreamsPage.tsx` — disabled albo per-shard.
- `gui/src/GraphPage.tsx` — disabled dla sharded.
- `gui/src/styles.css` — `.badge-shard`, tabela shardów, chip
  targeted/scatter, progress joba.
- nowe: `gui/src/sharding.ts` — czyste helpery (detekcja targeted,
  formatowanie shardów, stos kursorów, gating capability).
- nowe: `gui/src/ShardPanel.tsx` — tabela i akcje shardów.
- `docs/gui.md` — opis nowych ekranów i ograniczeń.

Zależności daemona (poza zakresem tego planu, ale blokujące):

- `nonodb-daemon/src/protocol.rs` — nowe `Request`/`WriteReq`/nazwy opów.
- `nonodb-daemon/src/main.rs` — handlery `collection_info`,
  `cursor_find/get_more`, bulk-by-ids, joby, backup/import metadata.
- `nonodb-core/src/store.rs` — adapter logiczna kolekcja → `ShardedCollection`,
  `collections_info`, `storage_stats`.
- `nonodb-daemon/src/server_info.rs` — `features.sharding`.
- moduły backup/import/replication — katalog i per-shard manifesty.
- `nonodb-core/src/shard.rs` — **nie w tym zadaniu**; ale cursor, bulk,
  aggregate i poprawki `skip` muszą powstać przed P0 GUI.

---

## 7. Ryzyka

### 7.1 Backup niekompletny

Backup operuje na katalogu bazy i może pominąć `catalog.json` albo część
`shard-*`. Manifest bez per-shard snapshot ID i bez `catalog_version` da
pozornie poprawny backup, który nie da się odtworzyć spójnie.
**Mitigacja:** walidacja kompletności w preflight, `complete: false`
blokuje restore i oznaczenie joba jako verified; test na kolekcji z
shardem `failed`/`draining`.

### 7.2 Partial settings / partial index

Sekwencyjne `set_collection_*` i synchroniczny `create_index` mogą zapisać
zmianę tylko na części shardów (timeout, błąd sharda, restart). GUI dziś
pokazuje „saved”/„created” bez rozróżnienia.
**Mitigacja:** job z wynikiem per shard, `uniform_settings`,
`shards_present/shard_total`, warning i akcja „wyrównaj”. Nie zamykać
modala przed `done`; przy `partial` zostawić otwarty z listą błędów.

### 7.3 Skip bug w `ShardedCollection::find`

`find` przekazuje `skip` i `limit` do każdego sharda, a potem sortuje
globalnie i dopiero na końcu robi globalny `skip`. Dla `skip > 0`:
- niesortowane: każdy shard pomija `skip` dokumentów, więc wynik gubi
  początek i może zwrócić za mało,
- sortowane: per-shard `skip` obcina kandydatów przed globalnym mergem,
  więc globalna strona jest niepoprawna.

Dodatkowo wczesne `break` dla braku sortu zakłada, że shardy są
przeskanowane w kolejności globalnej, co nie jest prawdą.
**Mitigacja:** GUI przechodzi na cursor; dopóki backend nie naprawi
`find`, nie wysyłać `skip > 0` dla sharded. Test regresyjny: strona 2 i 3
na 3 shardach z dokumentami w różnych shardach.

### 7.4 Offset export

Pętla `skip += page.length` przy sortowanym scatterze korzysta z tego
samego buga, a przy równoległych zapisach może dublować/pomijać dokumenty.
Dla 100M eksport przez offset jest też niepraktyczny wydajnościowo.
**Mitigacja:** keyset po `_id` (`filter: {_id: {$gt: last}}`) lub cursor;
docelowo eksport przez backup/manifest, nie JSON z GUI.

### 7.5 11-op load

`Promise.all` 11 requestów × N shardów = skok obciążenia przy każdym
otwarciu kolekcji i każdym Refresh. `count` i `find` mogą skanować
wszystkie shardy równolegle; przy `timeseries`/`columnar` dochodzą
dodatkowe odczyty. Ryzyko timeoutów, memory pressure i fałszywego
„błędu kolekcji”, gdy padnie jeden opcjonalny request.
**Mitigacja:** jedno `collection_info` (P0), opcjonalne sekcje ładowane
leniwie per zakładka, `Promise.allSettled` z rozróżnieniem błędu
krytycznego i opcjonalnego.

### 7.6 Cross-shard bulk i częściowy sukces

`update/delete` z `$in` jest odrzucane; jeśli GUI przejdzie na pętlę po
`_id`, część dokumentów może zostać usunięta/zaktualizowana przed
błędem. UI nie może pokazać „Deleted N” bez `partial`.
**Mitigacja:** bulk-by-ids z raportem per shard, idempotentne retry,
zablokowanie „Select all matching” do czasu wsparcia po stronie serwera.

### 7.7 Mylący globalny unique

Indeks `unique` na sharded jest unikalny tylko w obrębie sharda. GUI z
badge `unique` sugeruje globalny constraint; użytkownik może zaakceptować
duplikaty w różnych shardach.
**Mitigacja:** badge `unique / shard`, tooltip i notka w formularzu;
`global_unique_indexes: false` w capability.

### 7.8 Niespójny snapshot między shardami

`count`, `find` i `collection_info` czytają shardy w różnych momentach.
Wynik może być mieszanką wersji katalogu (maintenance, publish nowego
sharda). GUI pokazujące jedną liczbę „docs” bez `catalog_version` może
wprowadzać w błąd.
**Mitigacja:** `catalog_version` w metadanych, ostrzeżenie przy zmianie
między requestami, blokada edycji podczas `building`/`draining` w panelu
shardów.

### 7.9 Podwójne liczenie w Storage/Database

Jeśli `database_stats` policzy katalog jako kolekcję albo zsumuje
`data_bytes` shardów razem z ich skopiowanym katalogiem, GUI pokaże
conajmniej dwukrotność.
**Mitigacja:** kontrakt `sharded.stats` liczy tylko shardy danych,
`catalog_bytes` osobno; test na kolekcji 3-shardowej.

### 7.10 Import/restore bez topologii

JSON-owy eksport/import z GUI nie przenosi `catalog.json`, `shards`,
`key`. Import stworzy płaską kolekcję standardową albo odrzuci dane;
użytkownik straci topologię.
**Mitigacja:** format JSON z `sharded`, blokada importu bez manifestu,
kierowanie dużych zbiorów do `ImportsPage`/backupu.

### 7.11 Hot shard / skew

`hash(_id)` daje zwykle równy rozkład, ale `suffix` (test/import) i
nierówne `_id` mogą stworzyć hot shard. GUI bez metryk per shard tego nie
pokaże.
**Mitigacja:** panel shardów, skew w metrics, ostrzeżenie przy `suffix`
w UI (tryb zaawansowany/testowy).

### 7.12 Replication/cluster bez spójności katalogu

Promote/replica przy różnych `catalog_version` może dać węzeł z
niekompletnym zestawem shardów. GUI dziś pokazuje tylko status bazy.
**Mitigacja:** sekcja „Shard catalog” w Replication/Cluster, blokada
promote przy drift, ostrzeżenie o PITR do wspólnej wersji katalogu.

### 7.13 Wydajność UI przy dużej liczbie shardów

Renderowanie tabeli shardów i progressu dla 100+ shardów może zamulić
modal. **Mitigacja:** wirtualizacja/agregacja, limity, paginacja listy
shardów, domyślnie tylko top N + „pokaż wszystkie”.
