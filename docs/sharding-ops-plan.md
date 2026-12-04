# Sharding Phase 4 — plan operacyjny

> Status: **plan, bez implementacji**. Ten dokument opisuje, jak doprowadzić
> sharding kolumnowych kolekcji do stanu operacyjnego: backup/restore,
> import, replikację, maintenance, metryki, procedury awaryjne i testy
> akceptacyjne.
>
> Dokument nie zmienia kontraktu API ani kodu. Jest wejściem dla kolejnych
> zmian implementacyjnych i dla runbooków operatorskich.

## 0. Założenia, zakres i nie-cele

### 0.1 Założenia wejściowe

Phase 4 zaczyna się dopiero po domknięciu Phase 1–3 z
[`docs/columnar-sharding-plan.md`](columnar-sharding-plan.md) i kontraktu z
[`docs/sharding-backend-contract.md`](sharding-backend-contract.md). W
szczególności wymagane są:

- katalog logiczny w metadanych LMDB bazy (`collection:<name>:sharded`),
  z `catalog_version`, stanem `active|building|dropping|failed` i ścieżkami
  względnymi do katalogu bazy;
- `ShardedCollection` / `LogicalCollection` z routingiem po `_id` i jawnym
  `CrossShard` dla operacji bez jednoznacznego shard key;
- per-shard writery z grupowym commitem i idempotencją (`request_id`,
  tabela `shard_ops`);
- staging + atomowa publikacja katalogu dla `create_collection`;
- trusted bulk import z manifestem i resume;
- health per kolekcja (`ok|degraded|building|dropping|failed`).

Jeżeli którykolwiek punkt nie jest gotowy, Phase 4 **nie może** być reklamowana
jako wspierana. Ops musi umieć powiedzieć „nie”: brak pokrycia backupem,
replikacją albo PITR musi być jawnym błędem lub `health.wal_covered: false`,
nigdy milczącym założeniem.

### 0.2 Stan obecny na branchu `shard/ops-plan`

To ważne dla planowania, nie dla API docelowego:

- `nonodb-core/src/shard.rs` trzyma katalog w `<root>/<coll>/catalog.json`;
  `Catalog` ma `version`, `shards`, `map_size`, `key`, ale brakuje stanu,
  health, relative paths, manifestów backupu i tabeli barrierów.
- `ShardedCollection::open` otwiera wszystkie shardy eagerly i nie ma
  `ShardPool` z LRU; to nie spełnia jeszcze kontraktu daemonowego.
- `nonodb-daemon/src/backups.rs` kopiuje pojedynczy `data.mdb` bazy; nie zna
  shardów, `catalog_version` ani barrierów.
- `nonodb-daemon/src/imports.rs` importuje cały backup bazy (`import_database`)
  albo robi restore-in-place; nie ma importu logicznego do sharded collection.
- `nonodb-core/examples/shard_import.rs` ma prosty `import-manifest.json`
  (`docs`, `status`, `source`) i nie jest crash-safe ani atomowy. To narzędzie
  benchmarkowe, nie produkcyjny importer.
- `nonodb-core/src/replication.rs` ma log per baza (`REPLICATION_DB`), bez
  wymiaru sharda.
- `nonodb-daemon/src/maintenance.rs` działa na jednym `Store` bazy i nie
  iteruje po shardach.
- Metryki w `nonodb-daemon/src/metrics.rs` są per
  `database`/`collection`/`origin`, bez `shard`.

### 0.3 Nie-cele Phase 4

- shard split, drain, rebalancing i multi-node placement (Phase 5),
- sharding timeseries i graph (osobne projekty),
- cross-shard transakcje i globalna atomowość zapisów,
- globalny snapshot całej instancji,
- automatyczne „naprawianie” przez utworzenie pustego sharda,
- implementacja kodu w ramach tego dokumentu.

### 0.4 Zasady nadrzędne

1. **Brak pustego sharda z automatu.** Brakujący shard to utrata danych albo
   błąd konfiguracji; nigdy nie wolno utworzyć pustego środowiska i udawać
   `ok`.
2. **Jeden `catalog_version` na odczyt/zapis.** Operacja pinuje wersję
   katalogu; shard, który jej nie potwierdza, jest `degraded` lub
   `unavailable_shard`.
3. **Każdy artefakt ma checksumę.** Manifest, katalog, każdy `data.mdb`,
   sidecary i WAL. Checksumy są liczone na stagingu i weryfikowane przed
   publikacją.
4. **Publikacja jest jedną transakcją LMDB w env bazy.** Publikacja katalogu,
   manifestu importu albo nowej wersji po restore nigdy nie jest serią
   niezależnych rename’ów bez punktu commit.
5. **Wszystkie zadania maintenance są idempotentne.** Powtórzenie po crashu,
   lease expiry albo retry nie może zdublować skutku.
6. **Fail closed.** Przy niepewności co do spójności backupu, WAL albo
   replikacji operacja kończy się błędem i `repair_required`, nie „best
   effort”.

### 0.5 Słownik

| Pojęcie | Znaczenie |
|---|---|
| `catalog_version` | Monotoniczna wersja logicznego katalogu kolekcji. |
| `snapshot_barrier` | Zapisany punkt, w którym wszystkie shardy mają znane LSN i wspólną wersję katalogu. |
| `shard_lsn` / `last_seq` | Pozycja w per-shard logu/WAL, do której shard jest trwale doprowadzony. |
| `manifest` | JSON opisujący artefakt backupu/importu, z checksumami i zakresem. |
| `COMPLETE` | Znacznik publikacji manifestu; tylko on czyni backup/import użytecznym. |
| `quiesce` | Krótki okres, w którym koordynator nie przyjmuje zapisów i czeka na opróżnienie kolejek. |
| `seal` | Zamknięcie otwartych bucketów kolumnowych przed snapshotem/weryfikacją. |
| `trusted import` | Import z jawnym zaufaniem do unikalności `_id`, dozwolony tylko dla pustych staging shardów. |

## 1. Backup i restore

### 1.1 Co obejmuje backup sharded

Backup sharded collection to **logiczny katalog + wszystkie aktywne shardy +
opcjonalny WAL potrzebny do wyrównania do wspólnego barrieru**. Nie jest to
backup pojedynczego `data.mdb`.

Zakres:

- metadane katalogu: nazwa, `catalog_version`, `shard_key`, `shard_count`,
  `map_size`, ustawienia columnar/TTL/history, ścieżki względne, stan;
- każdy `shard-NNNN/data.mdb` wraz z `lock.mdb` pomijanym (odtwarzany);
- sidecary wyszukiwania/wektorów, jeśli istnieją (kopiowane lub odtwarzane);
- per-shard LSN, liczba wierszy, liczba bucketów, checksumy;
- opcjonalnie segmenty per-shard WAL od LSN snapshotu do barrieru;
- `backup-info.txt` / metadane joba, ale bez sekretów.

Poza zakresem backupu: `auth.json`, audit log, klucze vault, konfiguracja
węzła, konfiguracja backup jobów.

### 1.2 Układ katalogu backupu

```text
<backup>/<database>/
├── manifest.json                    # manifest logiczny, status "complete"
├── catalog.json                     # eksport katalogu na barrierze
├── catalog.sha256
├── shards/
│   ├── shard-0000/
│   │   ├── data.mdb
│   │   ├── shard.json               # id, path, rows, lsn, checksumy
│   │   └── search/ vector-ann/      # opcjonalne sidecary
│   ├── shard-0001/
│   └── ...
├── wal/                             # opcjonalnie, tylko tryb WAL-assisted
│   └── shard-0000/...
├── backup-info.txt
└── COMPLETE                         # zapisywany jako ostatni, fsync katalogu
```

`manifest.json` w wersji 2 (szkic pól, nie finalny schemat):

```json
{
  "version": 2,
  "kind": "sharded-database",
  "database": "app1",
  "created_at_ms": 1770000000000,
  "source": "/var/lib/nonodb/app1",
  "catalog_version": 7,
  "catalog_sha256": "…",
  "shard_key": "hash",
  "shard_count": 10,
  "map_size": 34359738368,
  "consistency": "quiesced",
  "barrier": {
    "id": "b-0000000007-000000000042",
    "started_at_ms": 1770000000000,
    "completed_at_ms": 1770000002500,
    "catalog_version": 7,
    "shards": [{"shard": 0, "lsn": 42}, {"shard": 1, "lsn": 39}]
  },
  "shards": [
    {
      "shard": 0,
      "path": "shards/shard-0000",
      "data_file": "data.mdb",
      "bytes": 1073741824,
      "sha256": "…",
      "rows": 10000000,
      "buckets": 19532,
      "last_lsn": 42,
      "state": "ok"
    }
  ],
  "sidecars": [],
  "encryption": null,
  "compression": null,
  "manifest_sha256": "…",
  "status": "complete"
}
```

`manifest_sha256` liczymy po kanonicznej serializacji manifestu bez tego pola;
dodatkowo `catalog.sha256` i checksumy shardów są niezależne, żeby wykryć
częściowy upload. `COMPLETE` jest ostatnim plikiem i jego obecność jest
warunkiem akceptacji backupu.

### 1.3 Tryby spójności

Nie da się atomowo zrobić snapshotu N niezależnych env LMDB. Dlatego plan
definiuje dwa jawnie nazwane tryby; nigdy „prawie spójny”.

#### A. `quiesced` — domyślny dla małych/średnich kolekcji

1. Koordynator przejmuje katalogowy fence (blokuje `create`, `drop`,
   `set_collection_*`, import publish; zapisy danych mogą być odrzucane).
2. Czeka na opróżnienie per-shard kolejek i zakończenie in-flight commitów.
3. Opcjonalnie `seal` każdego sharda (jeśli backup ma być od razu
   zweryfikowany bez otwartych bucketów).
4. `sync`/fsync każdego env; zapisuje `snapshot_barrier` z `catalog_version`
   i `last_lsn` każdego sharda.
5. Kopiuje każdy shard `copy_to_file(CompactionOption::Enabled)` do stagingu,
   fsync plików; liczy SHA-256 i statystyki.
6. Zapisuje manifest, `catalog.json`, checksumy, `COMPLETE`; fsync katalogu.
7. Zwalnia fence.

Czas blokady = czas kopiowania wszystkich shardów. Dla 100M+ to może być zbyt
długie; wtedy tryb B.

#### B. `wal-assisted` — dla dużych kolekcji

1. Przez cały backup trzymany jest **tylko katalogowy fence**, nie blokada
   zapisów danych. `catalog_version` nie może się zmienić.
2. Każdy shard jest kopiowany online w swoim czasie; manifest zapisuje
   `snapshot_lsn` każdego sharda (pozycję WAL odpowiadającą snapshotowi).
3. Po skopiowaniu wszystkich shardów krótki `quiesce` (jak w A, punkty 2–4)
   zapisuje `barrier` z docelowymi LSN.
4. Backup zawiera segmenty per-shard WAL od `snapshot_lsn` do `barrier.lsn`.
   Restore odtwarza każdy shard do wspólnego barrieru.
5. Jeżeli WAL nie pokrywa zakresu (segment usunięty, luka, `wal_full`),
   backup **failuje**; nie wolno opublikować `COMPLETE`.

Wymagania dla B: per-shard WAL (patrz §1.6), retencja co najmniej na czas
backupu, wspólny rejestr barrierów w env bazy. Tryb B jest opt-in
(`NONODB_SHARD_BACKUP_MODE=wal-assisted`), ponieważ zwiększa zużycie dysku i
komplikuje restore.

### 1.4 Quiesce, seal i barrier — protokół

Barrier jest rekordem w env bazy, w sub-bazie katalogowej, np.
`_shard_barriers/<barrier_id>`:

```json
{
  "id": "b-0000000007-000000000042",
  "created_at_ms": 1770000000000,
  "catalog_version": 7,
  "reason": "backup",
  "shards": [{"shard": 0, "lsn": 42}, {"shard": 1, "lsn": 39}]
}
```

Zasady:

- barrier zapisuje się **po** fsync wszystkich shardów i **przed** kopiowaniem
  (tryb A) albo po krótkim quiesce (tryb B);
- `catalog_version` w barrierze musi być równa wersji aktywnej; inaczej backup
  jest odrzucany (`catalog_stale`);
- barrier jest niezmienny; nowy backup tworzy nowy wpis;
- `seal` nie jest obowiązkowy dla spójności LMDB, ale jest zalecany, gdy backup
  ma być poddany deep verify bez ponownego otwierania zapisów;
- `seal` i `compact` nie mogą działać równolegle z barrierem tego samego
  sharda; maintenance respektuje ten sam lock co snapshot.

### 1.5 Checksumy i weryfikacja

Poziomy weryfikacji:

| Poziom | Co sprawdza | Kiedy |
|---|---|---|
| L1 | SHA-256 każdego `data.mdb`, rozmiar, `catalog_sha256`, `manifest_sha256` | zapis backupu i preflight restore |
| L2 | otwarcie LMDB read-only, `verify_data_dir_allow_missing_search`, liczba kolekcji i wpisów | preflight restore |
| L3 | `count({})` per shard = `manifest.rows`; suma = oczekiwana liczba; opcjonalnie `id_set_digest` | przed publikacją restore/importu |
| L4 | porównanie `last_lsn` z barrierem; brak luk WAL; `catalog_version` wszystkich shardów | tryb B i PITR |
| L5 | deep verify po starcie, smoke query, health collection | po restore, przed cutover |

`id_set_digest` (propozycja): per-shard, order-independent XOR 128-bit hashy
`_id`, liczony podczas importu i skanowania. Wykrywa brakujące/zdublowane ID
bez sortowania całego zbioru. Dla małych kolekcji można dodatkowo liczyć
posortowany SHA-256 listy ID.

### 1.6 Restore — procedura

#### 1.6.1 Restore całej bazy sharded

1. **Preflight bez zmiany danych:** odczyt manifestu, `COMPLETE`, checksumy L1,
   deep verify staging (L2), sprawdzenie `shard_count`, `shard_key`,
   `map_size`, obecności każdego sharda.
2. **Staging:** rozpakuj/odszyfruj do
   `<data>/.restore-staging/<db>-<ts>/`, zachowaj ścieżki względne z manifestu.
3. **WAL (tryb B):** dla każdego sharda odtwórz WAL od `snapshot_lsn` do
   `barrier.lsn`. Luka = błąd, nie „best effort”.
4. **Weryfikacja L3/L4:** count i digesty; `catalog_version` wszystkich shardów
   równa wersji z manifestu.
5. **Safety snapshot:** obecny katalog bazy przenieś do
   `<data>/restore-safety/<db>-<ts>-<pid>/` (nie kopiuj pojedynczego pliku pod
   żywym env).
6. **Publikacja:** atomowy rename stagingu na katalog bazy albo instalacja przez
   `Databases::install_restored`; katalog LMDB jest źródłem prawdy, a
   `catalog.json` jest eksportem zgodnym wersją.
7. **Post-check:** start runtime, health `ok|degraded`, count, sample point
   reads, sidecary, metryki. Przy błędzie automatyczny rollback do safety
   snapshotu.
8. **Cleanup:** safety snapshot zostaje do decyzji operatora; staging i
   niekompletne manifesty są GC-owane po `NONODB_SHARD_STAGING_TTL`.

#### 1.6.2 Restore pojedynczego sharda

Dozwolony tylko jako operacja naprawcza, gdy:

- manifest i katalog są spójne,
- pozostałe shardy są na tym samym `catalog_version` i LSN barrierze,
- docelowy shard jest zatrzymany i nie ma na nim in-flight zapisów,
- operator poda dokładny `shard_id` i potwierdzenie.

Procedura: preflight pojedynczego `shard.json`, podmiana env, WAL do
`barrier.lsn`, count/digest, publikacja **nowego `catalog_version`** przez env
bazy. Nie wolno podmieniać pliku pod otwartym `Store`; najpierw zamknij shard,
potem rename, potem reopen.

#### 1.6.3 Brakujący shard w backupie

- manifest nie zawiera sharda, ale `shard_count` go oczekuje → backup jest
  niekompletny, restore failuje (`missing_shard`);
- shard jest w manifeście, ale plik nie istnieje lub checksum się nie zgadza →
  restore failuje;
- opcja `--allow-missing-shard` może **tylko** oznaczyć kolekcję jako
  `degraded` po restorze i wymaga pisemnego potwierdzenia; nie tworzy danych;
- po restorze `health.repair_required=true`, `shards_missing>0`; punktowe
  operacje na ID z brakującego sharda zwracają `unavailable_shard`.

### 1.7 PITR / WAL dla shardów

Obecny PITR (`docs/pitr.md`) jest per baza. Phase 4 dodaje per-shard WAL i
wspólny rejestr barrierów.

Zasady:

- Każdy shard ma własny katalog WAL (`<db>/<coll>/shard-NNNN/wal`) i własny
  monotoniczny `lsn`; nie istnieje jeden globalny `txn_id`.
- W env bazy zapisujemy `_shard_barriers`: `barrier_id`, czas, `catalog_version`,
  per-shard `lsn`. Barrier jest tworzony przy backupie, jawnym checkpointcie i
  przed zmianą katalogu wymagającą wszystkich shardów.
- PITR dla sharded jest gwarantowany **tylko do barrieru**, nie do dowolnego
  milisekundowego timestampu. Dla targetu wybieramy najnowszy barrier
  `created_at_ms <= target`; jeżeli target jest przed najstarszym barrierem w
  oknie retencji → błąd.
- Odtwarzanie: snapshot każdego sharda + WAL do `barrier.lsn`, nie do
  timestampu per shard. To eliminuje sytuację, w której shardy są w różnych
  „czasach”.
- `NONODB_SHARD_PITR_ENABLED=1` wymaga `NONODB_PITR_ENABLED=1` w env bazy;
  brak WAL chociaż jednego sharda = `health.wal_covered=false` i PITR
  niedostępny.
- Metryki WAL per shard: `nonodb_shard_wal_bytes`, `..._oldest_age_seconds`,
  `..._last_lsn`; alerty jak dla PITR, ale z etykietą `shard`.
- Restore do timestampu: najpierw wybierz barrier, potem restore bazy z
  manifestu, potem replay każdego sharda do barrieru, potem publish.

Ograniczenia do udokumentowania w `docs/pitr.md`:

- brak gwarancji „dokładnie tego milisekundy” dla sharded;
- brak atomowości między shardami poza barrierem;
- WAL nie zawiera sidecarów wyszukiwania/wektorów — są odtwarzane z danych.

### 1.8 S3 / Cloudflare R2 / restic

#### S3/R2

- Klucze: `<prefix>/<database>/manifest.json`, `catalog.json`,
  `shards/shard-NNNN/data.mdb`, `.../shard.json`, `COMPLETE`.
- Kolejność uploadu: shardy i sidecary → `catalog.json` → `manifest.json` →
  `COMPLETE`. Reader akceptuje backup tylko z `COMPLETE` i zgodnym
  `manifest_sha256`.
- `manifest.json` zawiera checksumy wszystkich obiektów; przy pobieraniu
  weryfikujemy je ponownie.
- Zalecane: bucket versioning i object lock na czas retencji; lifecycle nie
  może usuwać `COMPLETE` przed shardami.
- Przy błędzie uploadu pozostaje „partial prefix”; GC i `inspect` muszą go
  oznaczyć jako niekompletny, nigdy nie restorować.

#### restic

- restic backupuje cały staging katalogu backupu jako jeden snapshot; tagi:
  `nonodb`, `sharded`, `<database>`, `catalog:<version>`.
- restic nie gwarantuje atomowości między snapshotami; dlatego publikujemy
  `COMPLETE` wewnątrz backupowanego drzewa dopiero po zweryfikowaniu stagingu.
- restore: `restic restore` do stagingu, potem ten sam preflight i instalacja
  co dla lokalnego backupu. Nie restorujemy bezpośrednio do żywego katalogu.
- hasło restic i klucze age są poza backupem; ich utrata = brak restore.

### 1.9 Macierz błędów backup/restore

| Objaw | Wykrycie | Zachowanie |
|---|---|---|
| brak `COMPLETE` | odczyt manifestu | backup nieużyteczny; GC stagingu |
| zły `sha256` sharda | L1 | restore fail; wskaż shard i plik |
| brak sharda | L1/lista katalogu | restore fail; `missing_shard` |
| `catalog_version` != barrier | L4 | restore fail; `catalog_stale` |
| luka WAL | L4 | restore fail; nie odtwarzaj częściowo |
| shard otwiera się, ale collection brak | L2 | restore fail; nie twórz pustej |
| crash po publikacji katalogu | restart | katalog wygrywa; staging GC |
| crash przed `COMPLETE` | restart/GC | backup odrzucony |
| `wal_full` w trakcie backupu B | metryka/błąd WAL | backup fail; retencja/WAL wymaga interwencji |

### 1.10 Acceptance criteria — backup/restore

- Backup `quiesced` 10 shardów: manifest i wszystkie checksumy poprawne;
  restore odtwarza `count({})` równy źródłu co do wiersza.
- Backup `wal-assisted` przy ciągłym zapisie: restore do barrieru daje
  identyczne count per shard i `id_set_digest`; brak luk WAL.
- `kill -9` w każdym z punktów: przed barrierem, po barrierze, w trakcie
  kopiowania sharda, po `manifest.json`, przed `COMPLETE`, po publikacji —
  każdy przypadek kończy się albo brakiem backupu, albo backupem kompletnym;
  nigdy „połowa”.
- Brakujący shard: restore failuje bez utworzenia pustego env; `health`
  pokazuje `degraded` dopiero po świadomej decyzji operatora.
- S3: przerwany upload nie jest akceptowany; `COMPLETE` last-write.
- restic: restore z repozytorium przechodzi L1–L4.
- PITR: restore do barrieru T daje wszystkie shardy na `catalog_version=T` i
  wspólnym LSN; target przed oknem retencji failuje jawnie.
- Czas backupu i rozmiar są raportowane per shard; brak OOM przy 100M.

## 2. Import i restore sharded

### 2.1 Dwa różne przepływy

| Przepływ | Wejście | Wynik | Charakter |
|---|---|---|---|
| Backup restore | native sharded backup (`manifest.json` v2) | cała baza/kolekcja | odtworzenie istniejącego stanu |
| Logical import | NDJSON/JSONL/JSONL.gz + manifest importu | nowa sharded collection | zbudowanie nowego stanu |

Nie mieszamy ich w jednym API. Restore nie robi deduplikacji ani partycjonowania
na nowo. Import nie podmienia istniejącej kolekcji bez atomowej publikacji.

### 2.2 Manifest importu (wersja 2, sharded)

Nowy plik `sharded-import-manifest.json` obok lub zamiast obecnego
`import-manifest.schema.json` (obecny schema opisuje NDJSON do zwykłych
kolekcji; nie rozszerzamy go w sposób niekompatybilny):

```json
{
  "version": 1,
  "kind": "sharded-logical-import",
  "collection": "docs",
  "source": {
    "kind": "ndjson",
    "path": "events.jsonl.gz",
    "sha256": "…",
    "bytes": 123456789,
    "estimate_docs": 100000000
  },
  "shard_key": "hash",
  "shard_count": 10,
  "map_size": 34359738368,
  "catalog_version_target": 8,
  "settings": {"columnar": {"bucketMaxDocs": 512}},
  "trusted": false,
  "staging": {
    "root": "<db>/<coll>/.import-<id>",
    "created_at_ms": 1770000000000
  },
  "batches": {
    "size": 50000,
    "last_committed": 1200,
    "last_source_offset": 60000000
  },
  "shards": [
    {
      "shard": 0,
      "state": "complete",
      "rows": 10000000,
      "bytes": 1073741824,
      "sha256": "…",
      "id_set_digest": "…",
      "last_batch": 1200,
      "last_source_offset": 60000000
    }
  ],
  "status": "running|incomplete|complete|failed",
  "manifest_sha256": "…"
}
```

Pola `state` sharda: `pending|running|complete|failed|quarantined`.
Manifest jest zapisywany atomowo (`tmp` + rename + fsync katalogu). Stan
`complete` jest ustawiany dopiero po weryfikacji i publikacji katalogu.

### 2.3 Staging

- Katalog: `<db>/<coll>/.import-<id>/shard-NNNN/` (poza finalnym
  `<db>/<coll>/shard-NNNN`).
- Każdy staging shard jest pusty i ma zapisany `catalog_version_target`.
- Nie wolno importować do niepustego stagingu; resume jest dozwolony tylko dla
  tego samego `manifest_sha256` i tego samego `source.sha256`.
- Staging ma własny limit miejsca i jest widoczny w metrykach; brak miejsca =
  `resource_exhausted` przed rozpoczęciem batcha, nie w połowie.
- Po publikacji staging jest usuwany asynchronicznie; `NONODB_SHARD_KEEP_STAGING=1`
  zostawia go do diagnostyki.

### 2.4 Single-pass streaming partitioner

1. Otwórz źródło raz; czytaj rekord po rekordzie.
2. Waliduj `_id` (string), oblicz `shard = hash(_id) % N`.
3. Buforuj per-shard do `batch_size`; nie parsuj źródła N razy.
4. Dla każdego batcha nadaj `batch_id = (import_id, batch_seq)` i wyślij do
   per-shard writerów.
5. Zbierz ack z każdego sharda; zapisz checkpoint dopiero, gdy **wszystkie**
   shardy batcha potwierdzą commit.
6. Po źródle: seal, compact, policz statystyki, `count`, `id_set_digest`.
7. Publikuj katalog jednym commitem; dopiero wtedy `manifest.status=complete`.

`batch_size` jest ograniczony przez memory budget, nie tylko przez liczbę
dokumentów. Partitioner musi respektować backpressure per shard: wolny shard
zatrzymuje cały batch, ale nie blokuje innych collection.

### 2.5 Resume i crash safety

- Każdy shard zapisuje w swoim env `_import_state`:
  `(import_id, batch_id) -> {rows, first_id, last_id, committed_at}` w tej samej
  transakcji LMDB co dane.
- Po crashu importer czyta manifest + `_import_state` każdego sharda i wznawia
  od najniższego niepotwierdzonego batcha.
- Powtórzenie batcha jest idempotentne: jeśli `batch_id` już jest w
  `_import_state`, shard zwraca zapisany wynik bez ponownego wstawiania.
- `last_source_offset` jest zapisywany dopiero po ack wszystkich shardów; przy
  rozbieżności wybierany jest minimalny offset i batch jest odtwarzany.
- Brak `request_id`/`batch_id` = brak bezpiecznego resume; importer musi
  failować na starcie, nie udawać „at-least-once”.
- Cleanup po `incomplete`: staging zostaje, ale nie jest widoczny w API; GC po
  TTL albo ręczne `import discard`.

### 2.6 Atomowa publikacja

Publish point = jedna transakcja w env bazy:

```text
collection:<name>            = "1"
collection:<name>:profile    = "columnar"
collection:<name>:sharded    = ShardCatalog { version: V+1, shards, settings }
collection:<name>:state      = "active"
collection:<name>:import     = manifest_sha256, rows, id_set_digest
```

Warunki przed commitem:

- wszystkie shardy `state=complete`,
- suma `rows` = `source.estimate_docs` (jeśli znana) = `count`,
- każdy shard ma `id_set_digest` i checksumy,
- katalog tymczasowy jest w pełni zapisany i fsynced,
- stara wersja katalogu pozostaje czytelna do rollbacku,
- snapshot/backup nie trzyma locka wykluczającego publish (albo publish czeka).

Po commicie: rename staging → final (lub finalne ścieżki już w katalogu),
fsync katalogu, invalidacja cache, metryka `catalog_version`.

Crash przed commitem: stara kolekcja działa, staging do GC.
Crash po commicie: nowa kolekcja działa; ewentualny stary staging jest
sprzątany, a `repair_required` tylko przy niezgodności ścieżek.

### 2.7 Partial import

Partial import jest **dozwolonym stanem przejściowym**, ale nie jest widoczny
jako kolekcja:

- odpowiedź API: `status: "incomplete"`, per-shard rows, brak `catalog_version`
  finalnej;
- błąd jednego sharda nie przerywa commitów już wykonanych, ale blokuje
  publikację;
- retry wznawia brakujące batche; nie duplikuje;
- operator może `import discard` (usuwa staging) albo `import repair`
  (weryfikuje i wznawia);
- jeżeli źródło się zmieniło (inny `sha256`), resume jest zabroniony.

### 2.8 Trusted mode

Trusted mode (`trusted_unique`) jest opt-in i tylko dla pustych staging
shardów:

- wymagane: `trusted: true` w manifeście, wszystkie shardy `rows=0`,
  źródło wstępnie zwalidowane (JSON, wymagane `_id`, brak duplikatów w
  sprawdzeniu po stronie importera lub jawna deklaracja),
- dozwolone: pominięcie per-`_id` probe przy insertach,
- nadal obowiązkowe: finalne `count`, `id_set_digest`, opcjonalny sampling,
  checksumy i deep verify,
- jeżeli po imporcie count/digest się nie zgadza, publikacja failuje i
  wymagany jest pełny (nie-trusted) re-import,
- `trusted` i wynik weryfikacji są zapisane w manifeście i w metadanych
  katalogu; audyt musi widzieć, że kolekcja powstała w trybie trusted.

Nie wolno używać trusted mode do dopisywania do istniejącej kolekcji ani do
resume po częściowym imporcie, jeśli jakikolwiek shard ma już dane.

### 2.9 Weryfikacja liczby wierszy

Trzy niezależne źródła:

1. licznik źródła (jeśli znany) — `estimate_docs` / `source.rows`;
2. `columnar_stats(rows)` per shard po seal/compact;
3. `count({})` logicznej kolekcji po publikacji.

Warunki akceptacji:

- `sum(rows_per_shard) == count({}) == source_rows` (jeśli znane);
- per-shard `rows` zgodne z manifestem;
- `id_set_digest` zgodny z zapisanym;
- brak duplikatów `_id` w obrębie sharda (globalnie gwarantowane routingiem);
- opcjonalny sampling 0.1–1% punktowych odczytów.

### 2.10 Acceptance criteria — import

- 100M dokumentów: single-pass, brak OOM, pamięć w budżecie, czas w budżecie.
- `kill -9` po każdym batchu: resume nie duplikuje i nie gubi wierszy;
  count po resume równy źródłu.
- Błąd jednego sharda: import `incomplete`, stara kolekcja nadal działa;
  retry kończy i publikuje.
- Zmiana źródła między resume: jawny błąd.
- Trusted na niepustym shardzie: odrzucone przed zapisem.
- Publikacja: crash przed commitem = brak kolekcji; po commicie = pełna
  kolekcja.
- Manifest i checksumy niezgodne: import failuje bez publikacji.
- Import nie może zablokować backupu/restore innej kolekcji.

## 3. Replication per shard

### 3.1 Topologia

```text
primary node
  database app1
    catalog stream          (env bazy, metadane katalogu)
    shard-0000 stream       (env sharda 0)
    shard-0001 stream       (env sharda 1)
    ...
        │  per-stream ordered log + ack
        ▼
replica node(s)
  database app1
    catalog applier
    shard-0000 applier
    shard-0001 applier
```

- `ReplicationTxn` dostaje `scope: {Catalog | Shard(u16)}` i `seq` per scope.
- Katalog jest replikowany jako strumień metadanych w env bazy; zmiana
  `catalog_version` musi być zastosowana **przed** pierwszym shardowym
  zapisem, który jej wymaga.
- Każdy shard ma własny `head`, `applied`, `ack`; brak globalnego `seq` dla
  danych. Wspólny punkt odniesienia to `barrier` z §1.4.
- Bootstrap: snapshot katalogu + snapshot każdego sharda + `barrier`; replica
  startuje od `barrier.lsn` per shard. Nie ma „prawie pełnego” bootstrapu.
- Apply jest atomowy per shard i idempotentny po `(origin, epoch, scope, seq)`.
  Duplikat = no-op; luka = błąd `replication_gap`.
- Replica nie przyjmuje zapisów klienta; `writable()` zależy od roli i lease.

### 3.2 Per-shard stream, ack i lag

Dla każdego sharda zbieramy:

- `head_lsn` — ostatni zapis w logu primary,
- `applied_lsn` — ostatni zastosowany na replice,
- `ack_lsn` — potwierdzony przez replikę,
- `ack_age_seconds` — wiek najstarszego niepotwierdzonego,
- `lag = head_lsn - applied_lsn` (w liczbie transakcji i w bajtach),
- `barrier_lag` — czy wszystkie shardy doszły do ostatniego barrieru.

Ack jest per `(replica, database, scope)`. `min_ack` liczony per shard, nie
globalnie. Dopiero `barrier` może być uznany za bezpieczny, gdy wszystkie
shardy mają `ack_lsn >= barrier.lsn`.

### 3.3 Failover jednego sharda

Nie ma bezpiecznego „promuj tylko shard” bez zmiany katalogu. Procedura:

1. Wykryj awarię primary dla sharda (lease wygasł, brak heartbeatu).
2. Sprawdź, czy replika sharda jest `applied >= barrier.lsn` i ma aktualny
   `catalog_version`.
3. Zbierz quorum/lease dla **nowego epoch sharda**; stary primary musi zostać
   ogrodzony (fencing token).
4. Zapisz w env bazy nowy `catalog_version` z:
   `shard_epoch[id] = new_epoch`, `primary_url[id] = new_primary`.
5. Nowy primary otwiera shard jako writable dopiero po commicie katalogu i
   potwierdzeniu epoch.
6. Stary primary po powrocie widzi wyższy epoch i przechodzi w read-only;
   odrzuca zapisy `stale_epoch`.
7. Health kolekcji: `ok`, jeśli wszystkie shardy mają primary i katalog;
   `degraded`, jeśli którykolwiek shard nie ma lease.

Ograniczenia:

- failover jednego sharda jest dozwolony tylko wtedy, gdy pozostałe shardy
  mają ważny lease i katalog nie jest w `building|dropping`;
- nie wolno promować sharda, jeśli replika nie ma całego WAL do barrieru;
- brak quorum = brak failover; shard pozostaje `unavailable_shard` do czasu
  interwencji.

### 3.4 Split-brain i fencing

- Każdy zapis do sharda niesie `(catalog_version, shard_epoch, writer_id,
  lease_id)`; env sharda odrzuca zapis z niższym epoch lub wygaszonym lease.
- Lease jest per `(database, shard)`, z TTL i monotonicznym epoch; nie ma
  „ostatni wygrywa”.
- Dwa primary jednocześnie są możliwe tylko przy błędzie quorum; wykrywamy je
  po rozbieżnych `shard_epoch` w katalogu i blokujemy zapisy na obu
  (`split_brain`), dopóki operator nie wskaże zwycięzcy.
- Reconcile po split-brain: zatrzymaj oba, wybierz primary z wyższym epoch i
  pełnym WAL, odtwórz replikę z backupu/barrieru, opublikuj nowy katalog.
- Nie wolno automatycznie „scalać” dokumentów z dwóch primary.

### 3.5 Catalog drift

Drift = rozjazd między `catalog_version` w env bazy a wersją zastosowaną na
shardzie/replice.

| Stan | Wykrycie | Zachowanie |
|---|---|---|
| shard `applied < catalog` | porównanie w health | wstrzymaj zapisy do sharda; czytaj starą wersję; `degraded` |
| shard `applied > catalog` | niemożliwe bez błędu | kwarantanna sharda; `repair_required` |
| replica catalog < primary | lag katalogu | replika nie jest gotowa do failover |
| replica shard > catalog | apply poza kolejnością | `replication_gap`; zatrzymaj apply sharda |
| brak wpisu sharda w katalogu | startup/reconcile | `failed`; nie otwieraj danych |

Katalog ma pierwszeństwo. Nowy shardowy zapis wymaga, by shard potwierdził
`catalog_version`; w przeciwnym razie `catalog_stale`/`unavailable_shard`.

### 3.6 Read-your-writes

Dla klienta, który właśnie zapisał:

- odpowiedź zapisu zawiera `write_token`:
  `{catalog_version, shards: [{shard, lsn, epoch}]}`;
- klient może przekazać `read_after` (token) przy odczycie;
- odczyt punktowy routowany do sharda musi trafić do primary albo repliki z
  `applied_lsn >= token.lsn`; jeśli replika nie nadąża, czekaj do
  `read_timeout_ms`, potem `stale_read` albo przekieruj na primary;
- odczyt scatter wymaga spełnienia tokenu dla **wszystkich** shardów w
  zakresie; w przeciwnym razie `stale_read` (albo `degraded` przy jawnym
  `consistency: "eventual"`);
- sesja może być sticky per shard, ale nie może omijać fence/epoch;
- token jest nieprzezroczysty dla klienta; zawiera `catalog_version` i epoch,
  więc token z poprzedniego katalogu daje `catalog_stale`, nie błędne dane.

Domyślnie `read_your_writes` jest włączone dla zapisów punktowych; dla
scatter można wybrać `consistency: "eventual"` jawnie w API.

### 3.7 Promote/demote

Promote (per shard lub cała baza):

1. Sprawdź lease/quorum, epoch, WAL do barrieru, health.
2. Zatrzymaj przyjmowanie zapisów na starym primary; dokończ in-flight.
3. Poczekaj na `ack_lsn >= barrier.lsn` wszystkich replik w grupie.
4. Opublikuj nowy `catalog_version` z nowym `shard_epoch`/`primary`.
5. Nowy primary startuje writable; stare primary przechodzi w read-only.
6. Health, metryki, audit; klienci dostają nowy `write_token`.

Demote:

1. Nowy primary przejmuje katalog/epoch.
2. Stary primary kończy in-flight, fsync, przechodzi w read-only.
3. Odmawia zapisów z niższym epoch; nadal może serwować odczyty, jeśli
   `applied` dogania.
4. Nie usuwaj WAL ani shardów do potwierdzenia nowego primary.

Rollback nieudanego promote: nowy katalog nie może zostać opublikowany, jeśli
nowy primary nie potwierdził otwarcia wszystkich shardów; w przeciwnym razie
stary primary wraca jako writable po podniesieniu epoch.

### 3.8 Failure matrix — replikacja

| Awaria | Wpływ | Reakcja |
|---|---|---|
| padł jeden shard primary | punktowe operacje na ID tego sharda failują | failover sharda (§3.3) lub `unavailable_shard` |
| padł cały primary | brak zapisów | failover bazy z quorum, potem reconcile shardów |
| replika sharda laguje | `stale_read` dla RYW | czytaj z primary lub czekaj |
| replika ma lukę WAL | nie może awansować | resync z backupu/barrieru |
| catalog drift | `degraded` | wstrzymaj zapisy sharda, napraw katalog |
| split-brain | dwa primary | fence + reconcile, nie auto-merge |
| replika zapisuje lokalnie | błąd | odrzuć; replica jest read-only |

### 3.9 Acceptance criteria — replikacja

- Każdy shard ma niezależny `head/applied/ack/lag`; suma lagów nie ukrywa
  jednego zapóźnionego sharda.
- Failover jednego sharda: punktowe zapisy i odczyty wracają w zdefiniowanym
  czasie; pozostałe shardy nie tracą dostępności.
- Brak quorum: failover odrzucony; brak dwóch primary.
- Split-brain: zapisy zablokowane do reconcile.
- `read_your_writes`: po zapisie odczyt z repliki albo czeka, albo zwraca
  `stale_read`, nigdy stary dokument bez sygnału.
- Catalog drift wykryty w health i metrykach; zapisy do zdryfowanego sharda
  odrzucone.
- Promote/demote w crashu w każdym kroku: albo stary, albo nowy katalog, nigdy
  częściowy.

## 4. TTL, history i index maintenance per shard

### 4.1 Model zadań

Zadania maintenance są rekordami w env bazy:

```text
maintenance:<collection>:<shard>:<kind> -> {
  job_id, kind, params_hash, desired_catalog_version,
  state: pending|running|done|failed|dead,
  attempts, lease_owner, lease_until_ms,
  checkpoint, last_error, updated_at_ms
}
```

`job_id = hash(catalog_version, collection, shard, kind, params_hash)`.
Dzięki temu powtórzenie po crashu jest idempotentne, a stara wersja zadania nie
koliduje z nową.

### 4.2 Schedulery

- Jeden scheduler per database, ale wykonanie per shard przez `ShardPool` i
  per-shard writer.
- `NONODB_SHARD_MAINTENANCE_WORKERS` (domyślnie `min(shards, 4)`) ogranicza
  równoległość; `NONODB_SHARD_MAINTENANCE_INTERVAL` ustawia tick.
- Sprawiedliwość: round-robin po shardach; jeden job na shard w danym ticku.
- Backpressure: gdy `metrics::QUEUE_LEN > 32`, maintenance nie enqueue’uje
  nowych zadań (jak obecny `maintain_columnar`).
- Maintenance respektuje `snapshot_lock`/barrier: nie startuje seal/compact w
  trakcie backupu tego sharda.
- Na replice maintenance nie wykonuje zapisów; dostaje je logiem. Lokalne
  zadania są tylko dla derived indexes, jeśli są odtwarzalne.

### 4.3 TTL per shard

- Wartość logiczna TTL/history żyje w katalogu; shardy dostają ją w tej samej
  wersji katalogu.
- `sweep_ttl` działa dla każdego sharda: `WriteReq::Expire` z `shard_id` albo
  nowy `WriteReq::ShardExpire`; usuwanie po `_id` jest idempotentne.
- Backfill TTL: kursor `(shard, last_id)`; checkpoint w katalogu; resume po
  crashu; brak duplikatów (set TTL jest idempotentny).
- TTL czyta absolutny `ttl_at`, więc wyścig z zapisem nie wskrzesza dokumentu;
  dokument z nowym `ttl_at` w przyszłości nie jest usuwany.
- Po zmianie TTL w katalogu health jest `degraded`, dopóki wszystkie shardy
  nie potwierdzą nowej wersji; odczyt używa wartości logicznej z katalogu.

### 4.4 History per shard

- `PruneHistory` jest per shard, z limitem i checkpointem; retention z
  katalogu.
- Prune jest idempotentny: usunięcie już usuniętych wersji nie jest błędem.
- Nie ma globalnego „najstarszego” history; per-shard prune może chwilowo
  różnić się zakresem. `get_collection_history` zwraca wartość katalogową.
- Crash w trakcie prune: przy starcie job `running` wraca do `pending`;
  checkpoint ogranicza zakres.

### 4.5 Index maintenance per shard

- `create_index`/`drop_index`/`reindex`/`create_text_index` itd. są zapisywane
  w katalogu jako `index_generation` + desired state.
- Scheduler tworzy job per shard; publikacja nowej generacji dopiero, gdy
  wszystkie shardy `done`.
- Częściowo zbudowany indeks nie może być używany: `list_indexes` pokazuje
  per-shard presence i `building`; planner używa tylko generacji potwierdzonej
  przez wszystkie shardy.
- `index_status` musi mieć `shard_id` w rekordach progress (obecny
  `progress::snapshot()` jest process-wide i koliduje po nazwie kolekcji).
- Reindex po restore/import: deferred build, sortowany `_id`, per shard;
  memory budget i limit czasu.
- Drop indeksu jest idempotentny; crash w trakcie zostawia `building` do
  wznowienia, nie „pół indeksu” w planie.

### 4.6 Kolejność i spójność

1. Zmiana desired state w jednej transakcji katalogu (`catalog_version+1`).
2. Health → `degraded` dla affected collection.
3. Joby per shard startują dopiero po commicie katalogu.
4. Każdy shard raportuje `done` + `catalog_version`.
5. Gdy wszystkie `done`, katalog → `converged`; health → `ok`.
6. Dopiero wtedy nowa generacja jest widoczna dla planera/klienta.

Nie wolno publikować nowej generacji indeksu przed wszystkimi shardami, bo
scatter użyłby mieszanki starych i nowych wyników.

### 4.7 Failure recovery

- Lease wygasa → job wraca do `pending`, `attempts+1`, backoff wykładniczy.
- `attempts > N` → `dead`; alert i runbook `maintenance retry`.
- Crash po commicie danych, przed commitem stanu joba → job powtarza; efekt
  idempotentny.
- Błąd jednego sharda nie blokuje innych shardów, ale blokuje publikację
  generacji.
- `drop_collection` anuluje joby i czeka na in-flight; nie usuwa env pod
  otwartym jobem.
- `repair` po awarii: `nonodb-cli shard maintenance status/retry/verify`.

### 4.8 Acceptance criteria — maintenance

- TTL: dokumenty wygasają per shard; count po sweep zgodny z oczekiwaniem;
  restart nie duplikuje usunięć.
- History: prune per shard nie usuwa nowszych wersji; checkpoint wznawia.
- Index: częściowy build nie jest używany; `list_indexes` pokazuje
  `building`; po wszystkich shardach planer widzi nową generację.
- Crash w każdym kroku joba: stan `pending`/`done`, bez duplikatów i bez
  „pół indeksu”.
- Memory budget: seal/compact/reindex dużego sharda nie powoduje OOM.
- Backup w trakcie maintenance: barrier czeka lub maintenance czeka; brak
  niekompletnego backupu.

## 5. Metryki i alerty

### 5.1 Zasady

- Wszystkie metryki shardowe mają etykiety `database`, `collection`, `shard`;
  metryki katalogowe `database`, `collection`.
- Kardynalność: maks. `shard_count` (domyślnie 64) × liczba kolekcji; nie
  dodajemy `_id` ani dowolnych wartości do etykiet.
- Metryki procesu są process-wide; health i `/metrics` muszą być spójne.
- Każdy alert ma runbook w `docs/operations.md` lub w tym dokumencie.

### 5.2 Metryki wymagane

| Metryka | Typ | Etykiety | Znaczenie |
|---|---|---|---|
| `nonodb_shard_rows` | gauge | db, coll, shard | liczba wierszy |
| `nonodb_shard_bytes` | gauge | db, coll, shard, kind=`data`, `id`, `open`, `sealed`, `map_used` | rozmiary |
| `nonodb_shard_buckets` | gauge | db, coll, shard | liczba bucketów |
| `nonodb_shard_open_envs` | gauge | db | otwarte env shardów |
| `nonodb_shard_queue_depth` | gauge | db, coll, shard | kolejka per-shard |
| `nonodb_shard_missing` | gauge | db, coll, shard | 0/1 brak lub failed |
| `nonodb_shard_fanout_requests_total` | counter | db, coll, operation | scatter |
| `nonodb_shard_fanout_shards` | histogram | db, coll, operation | ile shardów na żądanie |
| `nonodb_shard_merge_seconds` | histogram | db, coll, operation | czas merge |
| `nonodb_shard_merge_rows` | histogram | db, coll, operation | rozmiar merge |
| `nonodb_shard_catalog_version` | gauge | db, coll, state=`desired`, `active`, `applied` | wersje |
| `nonodb_shard_catalog_drift` | gauge | db, coll | 0/1 |
| `nonodb_shard_partial_commits_total` | counter | db, coll, operation | partial commit |
| `nonodb_shard_errors_total` | counter | db, coll, code | błędy shardowe |
| `nonodb_shard_memory_bytes` | gauge | db, coll, shard, kind=`dirty`, `map`, `reserved` | pamięć |
| `nonodb_shard_memory_rejections_total` | counter | db, coll, operation | budżet |
| `nonodb_shard_replication_lag` | gauge | db, coll, shard, origin | lag |
| `nonodb_shard_replication_ack_age_seconds` | gauge | db, coll, shard, origin | wiek ack |
| `nonodb_shard_replication_applied_seq` | gauge | db, coll, shard, origin | applied |
| `nonodb_shard_replication_apply_errors_total` | counter | db, coll, shard | błędy apply |
| `nonodb_shard_import_rows_total` | counter | db, coll | postęp importu |
| `nonodb_shard_import_staging_bytes` | gauge | db, coll | staging |
| `nonodb_shard_import_resume_total` | counter | db, coll | resume |
| `nonodb_shard_import_lag_seconds` | gauge | db, coll | wiek postępu |
| `nonodb_shard_backup_duration_seconds` | histogram | db, coll | backup |
| `nonodb_shard_backup_last_success_timestamp` | gauge | db, coll | świeżość |
| `nonodb_shard_backup_missing_shards` | gauge | db, coll | kompletność |
| `nonodb_shard_manifest_verify_failures_total` | counter | db, coll, kind | checksumy |
| `nonodb_shard_maintenance_jobs` | gauge | db, coll, kind, state | joby |
| `nonodb_shard_maintenance_duration_seconds` | histogram | db, coll, kind | czas |
| `nonodb_shard_maintenance_failures_total` | counter | db, coll, kind, code | błędy |
| `nonodb_shard_wal_bytes` | gauge | db, coll, shard | WAL |
| `nonodb_shard_wal_oldest_age_seconds` | gauge | db, coll, shard | retencja |
| `nonodb_shard_wal_last_lsn` | gauge | db, coll, shard | postęp |
| `nonodb_shard_wal_full` | gauge | db, coll, shard | blokada zapisów |
| `nonodb_shard_epoch` | gauge | db, coll, shard | epoch |

Health `list_collections.health` musi być wyprowadzany z tych samych danych,
nie z osobnego cache. `catalog_version` z API i metryki `active` muszą być
równe.

### 5.3 Alerty

Przykładowe reguły (do `deploy/prometheus-alerts.yml`):

```promql
# brakujący / failed shard
max by (database, collection, shard) (nonodb_shard_missing) > 0

max by (database, collection) (nonodb_shard_catalog_drift) > 0

# lag replikacji per shard
max by (database, collection, shard) (nonodb_shard_replication_lag) > 100

# wiek ack
max by (database, collection, shard) (nonodb_shard_replication_ack_age_seconds) > 300

# partial commit
increase(nonodb_shard_partial_commits_total[5m]) > 0

# WAL
max by (database, collection, shard) (nonodb_shard_wal_full) == 1
max by (database, collection, shard) (nonodb_shard_wal_bytes) > 16 * 1024^3
max by (database, collection, shard) (nonodb_shard_wal_oldest_age_seconds) > 7 * 24 * 3600

# backup
time() - max by (database, collection) (nonodb_shard_backup_last_success_timestamp) > 86400
max by (database, collection) (nonodb_shard_backup_missing_shards) > 0
increase(nonodb_shard_manifest_verify_failures_total[15m]) > 0

# import
increase(nonodb_shard_import_resume_total[10m]) > 3
max by (database, collection) (nonodb_shard_import_lag_seconds) > 1800

# maintenance
max by (database, collection, kind) (nonodb_shard_maintenance_jobs{state="dead"}) > 0
max by (database, collection, kind) (nonodb_shard_maintenance_jobs{state="running"}) > 0
  and time() - max by (database, collection, kind) (nonodb_shard_maintenance_last_success) > 3600

# pamięć / kolejka
max by (database, collection, shard) (nonodb_shard_queue_depth) > 512
max by (database, collection) (nonodb_shard_memory_bytes{kind="reserved"}) > 0.8 * 20 * 1024^3
```

Progi są punktem startowym; przed włączeniem alertów trzeba je oprzeć na
budżecie (`NONODB_SHARD_QUEUE_DEPTH`, memory budget, `NONODB_WAL_MAX_BYTES`).

### 5.4 Dashboardy

1. **Shard overview:** rows/bytes per shard, health, catalog version, drift.
2. **Backup/restore:** ostatni sukces, missing shards, checksum failures,
   duration per shard.
3. **Replication:** lag/ack per shard, epoch, apply errors, split-brain flag.
4. **Maintenance:** joby per state, dead jobs, czas seal/compact/reindex,
   TTL backlog.
5. **Import:** rows/s, staging bytes, resume count, per-shard progress.
6. **Capacity:** map_used vs map_size, open envs, memory rejections.

### 5.5 Acceptance criteria — observability

- Każdy shard ma widoczne rows/bytes/lag/queue/memory.
- `catalog_version` w API, metryce i health jest spójny.
- Alerty testowane przez wywołanie sztucznych stanów (failed shard, drift,
  wal_full, missing backup).
- Dashboard pozwala wskazać konkretny shard bez zgadywania.
- Brak eksplozji kartynalności przy 64 shardach.

## 6. Procedury awaryjne

Wszystkie procedury zakładają zatrzymanie zapisów do dotkniętej kolekcji.
Nie wykonuj „naprawy” na żywym env pod writerem.

### 6.1 Brakujący shard

Objawy: `health.shards_missing>0`, `unavailable_shard` dla części ID,
`repair_required=true`.

1. Zatrzymaj zapisy do kolekcji (fence).
2. Ustal `shard_id`, `catalog_version` i `barrier` z katalogu.
3. Sprawdź, czy shard istnieje w backupie/replice:
   - backup: restore pojedynczego sharda + WAL do barrieru;
   - replica: skopiuj env z repliki, jeśli `applied >= barrier` i epoch się
     zgadza;
   - brak obu: incydent danych; nie twórz pustego sharda.
4. Zweryfikuj checksumy, count, `id_set_digest`.
5. Opublikuj nowy `catalog_version` z shardem `ok`.
6. Uruchom smoke queries i health.
7. Jeśli dane są nieodwracalnie utracone, jawnie oznacz kolekcję `degraded`
   z `data_loss: true` w raporcie; dopiero po akceptacji właściciela danych
   można utworzyć pusty shard i ogłosić częściową utratę.

### 6.2 Uszkodzony katalog

Objawy: `health.state=failed`, brak możliwości otwarcia katalogu,
`repair_required`.

1. Zatrzymaj daemon/writery; nie pozwól, by recovery auto-naprawiał.
2. Zabezpiecz kopię env bazy i `catalog.json`.
3. Wybierz źródło prawdy:
   - LMDB meta, jeśli czytelne;
   - backup katalogu (`catalog.json` + manifest);
   - rekonstrukcja z katalogów shardów tylko jeśli `shard_count`, `shard_key`,
     `map_size` i wersje się zgadzają.
4. Odtwórz katalog do stagingu, porównaj z shardami (count, checksumy,
   `catalog_version`).
5. Publikuj nowy katalog jednym commitem; nigdy nie nadpisuj shardów.
6. Uruchom `verify` i health; jeśli shardy są w różnych wersjach, najpierw
   doprowadź je do wspólnego barrieru.
7. Jeśli nie da się ustalić prawdy: przywróć bazę z backupu; nie zgaduj.

### 6.3 Częściowy commit

Objawy: `partial_commit`, różne count per shard, klient nie wie, co się udało.

1. Odczytaj `request_id` i `shard_ops`; tabela mówi, które shardy
   zacommitowały.
2. Jeśli `request_id` istnieje: retry tego samego żądania; idempotencja
   pominie zacommitowane shardy.
3. Jeśli nie ma `request_id`: policz dokumenty po `_id`/batchu, porównaj z
   żądaniem; nie wysyłaj blind retry.
4. Dla duplikatów: `duplicate_key` jest oczekiwany; nie usuwaj danych bez
   dowodu, że są nadmiarowe.
5. Jeżeli klient wymaga all-or-nothing: użyj backupu/snapshotu do rollbacku
   całej kolekcji; nie próbuj „cofać” pojedynczych shardów bez barrieru.
6. Zapisz incydent w audit logu i raporcie; dodaj wpis do `request_id` na
   przyszłość.

### 6.4 Rollback katalogu / wersji

Rollback jest dozwolony tylko, gdy:

- nowa wersja nie opublikowała nieodwracalnych danych, albo
- wszystkie shardy można cofnąć do snapshotu/barrieru tej wersji.

Procedura:

1. Zatrzymaj zapisy i nowe joby.
2. Wskaż `catalog_version` docelową (starsza, wciąż znana).
3. Sprawdź, czy każdy shard ma dane w wersji docelowej; jeśli nie, restore z
   backupu/barrieru.
4. Opublikuj katalog jako nową wersję `V+1` wskazującą na stary layout (albo
   przywróć stary wpis, jeśli format na to pozwala); nie zmieniaj numeru w
   shardach bez ich odtworzenia.
5. Uruchom verify, health, smoke test.
6. Nie usuwaj nowych shardów, dopóki rollback nie jest potwierdzony.

### 6.5 Repair

`nonodb-cli shard repair` (planowane) ma być offline i raportować, nie
naprawiać po cichu:

```text
shard repair inspect   <data>/<db> --coll docs
shard repair verify    <data>/<db> --coll docs --shard 3
shard repair attach    <data>/<db> --coll docs --shard 3 --path ...
shard repair publish   <data>/<db> --coll docs --from-manifest ...
```

Zasady:

- `inspect` tylko czyta i wypisuje rozbieżności;
- `verify` sprawdza checksumy, count, digest, wersję;
- `attach` podłącza istniejący env, ale nie tworzy danych;
- `publish` wymaga pełnego manifestu i wszystkich shardów;
- każda operacja jest audytowana i wymaga potwierdzenia dla destrukcyjnych
  kroków;
- po repair zawsze `health` + backup + smoke test.

### 6.6 Macierz decyzyjna

| Sytuacja | Pierwsza akcja | Rollback | Utrata danych |
|---|---|---|---|
| brak sharda | fence + znajdź kopię | restore sharda | możliwa |
| zły katalog | stop + backup env | restore katalogu | nie, jeśli backup |
| partial commit | retry z `request_id` | snapshot całej kolekcji | nie |
| split-brain | fence obu | wybór primary | możliwa |
| zły backup | nie publikuj | nowy backup | nie |
| `wal_full` | snapshot/prune | brak | nie, jeśli WAL cały |

## 7. Testy operacyjne i acceptance criteria

### 7.1 Warstwy testów

1. **Unit/core** (`nonodb-core/tests/shard*.rs`): katalog, manifest,
   checksumy, routing, idempotencja, barrier, WAL, recovery matrix.
2. **Integracja daemon** (`nonodb-daemon/tests/shard_ops.rs`): backup/restore,
   import, maintenance, metryki, API health.
3. **Replication/failover** (`nonodb-daemon/tests/shard_replication.rs`):
   per-shard stream, lag, failover jednego sharda, split-brain, RYW.
4. **Fault injection**: `kill -9`, przerwany upload S3, lease expiry, luka WAL,
   uszkodzony plik, brak miejsca.
5. **Operational drills**: restore z backupu, failover, repair, rollback —
   ćwiczone na środowisku staging, nie tylko w CI.
6. **Performance gate**: `scripts/shard_parity_gate.py` rozszerzony o backup,
   import i maintenance; bez regresji względem baseline.

### 7.2 Macierz scenariuszy

| ID | Scenariusz | Oczekiwany wynik |
|---|---|---|
| B1 | backup quiesced 3 shardy, restore | count/digest równe |
| B2 | backup wal-assisted przy zapisie | restore do barrieru równe |
| B3 | kill -9 w trakcie kopiowania sharda | brak `COMPLETE`, stara baza działa |
| B4 | brakujący shard w backupie | restore fail, brak pustego env |
| B5 | zły checksum | restore fail, raport sharda |
| B6 | S3 przerwany upload | backup odrzucony |
| B7 | restic restore | L1–L4 przechodzą |
| I1 | import 1M, crash po batchu | resume bez duplikatów |
| I2 | import, błąd jednego sharda | `incomplete`, stara kolekcja działa |
| I3 | trusted na niepustym | odrzucone |
| I4 | zmiana źródła przy resume | odrzucone |
| I5 | publish crash przed/po | brak albo pełna kolekcja |
| I6 | 100M import | budżet pamięci/czasu, count OK |
| R1 | replika laguje jeden shard | lag widoczny, RYW czeka/error |
| R2 | failover jednego sharda | pozostałe działają, nowy epoch |
| R3 | brak quorum | brak failover, brak dwóch primary |
| R4 | split-brain | zapisy zablokowane |
| R5 | catalog drift | `degraded`, zapisy wstrzymane |
| M1 | TTL per shard + restart | brak duplikatów, count OK |
| M2 | history prune + crash | checkpoint wznawia |
| M3 | index build częściowy | nieużywany, `building` |
| M4 | maintenance + backup | brak niekompletnego backupu |
| O1 | missing shard repair | restore/attach + verify |
| O2 | corrupt catalog | odbudowa z backupu, bez zgadywania |
| O3 | partial commit retry | idempotentny wynik |
| O4 | rollback katalogu | stara wersja działa, nowa nieużywana |
| O5 | repair po split-brain | jeden primary, audyt |

### 7.3 Kryteria akceptacji Phase 4

Phase 4 jest gotowa dopiero, gdy **wszystkie** poniższe są spełnione:

- **Backup:** każdy aktywny shard jest w manifeście; restore 100% wierszy;
  checksumy L1–L4; `COMPLETE` last-write; S3 i restic przechodzą drill.
- **Spójność:** backup `quiesced` ma wspólny barrier; `wal-assisted` nie
  publikuje przy luce WAL; PITR tylko do barrieru.
- **Restore:** brak automatycznego pustego sharda; missing shard jest jawnym
  błędem; safety snapshot i rollback działają.
- **Import:** single-pass, resume idempotentny, atomowa publikacja, partial
  import niewidoczny, trusted tylko na pustych stagingach, count/digest
  zweryfikowane.
- **Replication:** per-shard lag/ack; failover jednego sharda; brak
  split-brain; catalog drift wykryty; RYW gwarantowane lub jawny `stale_read`.
- **Maintenance:** TTL/history/index per shard; częściowe buildy nieużywane;
  crash-safe joby; memory budget respektowany.
- **Metryki:** wszystkie wymagane serie z etykietą sharda; alerty przetestowane;
  `/metrics` i health spójne.
- **Runbooki:** procedury z §6 mają ćwiczenia na stagingu; MTTR zmierzony.
- **Brak regresji:** istniejące testy sharding/columnar/backup/replication
  przechodzą; `scripts/shard_parity_gate.py` bez regresji.
- **Dokumentacja:** `docs/backup.md`, `pitr.md`, `replication.md`,
  `monitoring.md`, `operations.md`, `cli.md`, ten dokument i
  `sharding-backend-contract.md` opisują te same ograniczenia.

### 7.4 Kryteria jakościowe

- Każdy błąd ops ma stabilny kod (`missing_shard`, `catalog_stale`,
  `split_brain`, `replication_gap`, `wal_gap`, `import_incomplete`) i
  `details` z `shard`, `catalog_version`, `barrier`.
- Każda operacja destrukcyjna ma dry-run/preflight i potwierdzenie.
- Każdy raport backupu/importu ma `manifest_sha256` i listę brakujących
  elementów.
- Każdy runbook kończy się weryfikacją, nie tylko „uruchom ponownie”.

## 8. Pliki i komponenty do zmiany (bez implementacji)

### 8.1 Core

| Plik | Zmiana |
|---|---|
| `nonodb-core/src/shard.rs` | katalog v2: `state`, `health`, relative paths, `barrier`, `shard_epoch`, manifest helpers; `write_catalog`/`read_catalog` fsync + checksum; `ShardedCollection` health i per-shard LSN. |
| `nonodb-core/src/store.rs` | metadane katalogu w env bazy: `collection:<name>:sharded`, `_shard_barriers`, `_shard_manifests`, `maintenance:*`, `shard_ops`; wersjonowanie i recovery. |
| `nonodb-core/src/verify.rs` | `BackupManifest` v2 dla sharded; `verify_sharded_backup`, checksumy per shard, `manifest_sha256`, `COMPLETE`; L1–L4. |
| `nonodb-core/src/backup_info.rs` | raport `backup-info.txt` z listą shardów, barrierem i brakującymi elementami. |
| `nonodb-core/src/pitr.rs` | per-shard WAL: `WalWriter` z `scope`, `barrier` metadata, replay do `lsn`, luka = błąd. |
| `nonodb-core/src/replication.rs` | `ReplicationTxn { scope, seq }`, `ReplicationOp` dla katalogu/shardów, idempotencja `(origin, epoch, scope, seq)`. |
| `nonodb-core/src/columnar.rs` | statystyki rows/bytes per shard, `id_set_digest` hook, trusted insert marker. |
| `nonodb-core/src/error.rs` | kody: `missing_shard`, `catalog_stale`, `catalog_corrupt`, `replication_gap`, `split_brain`, `wal_gap`, `import_incomplete`, `stale_read`. |

### 8.2 Daemon

| Plik | Zmiana |
|---|---|
| `nonodb-daemon/src/backups.rs` | `BackupManager`/`BackupJob` dla sharded; `run_database_job` → `run_sharded_database_job`; quiesce/barrier; staging per shard; S3/restic; manifest v2; wal-assisted. |
| `nonodb-daemon/src/imports.rs` | `ImportManager` dla logical import; staging, resume, partial, trusted, atomic publish; preflight/restore sharded. |
| `nonodb-daemon/src/databases.rs` | `import_database`/`restore_database`/`install_restored` dla sharded; `start_runtime` z `ShardPool`; safety snapshot; recovery. |
| `nonodb-daemon/src/writer.rs` | `ShardWriteOp`, per-shard `WriteReq` (`ShardExpire`, `ShardPruneHistory`, `ShardMaintainColumnar`, `ShardIndexBuild`), idempotencja, fence/epoch, partial commit. |
| `nonodb-daemon/src/maintenance.rs` | scheduler per shard, job table, lease/checkpoint, TTL/history/index, backpressure, snapshot lock. |
| `nonodb-daemon/src/metrics.rs` | serie `nonodb_shard_*`, etykiety shard, health, histogramy fanout/merge, WAL/import/backup. |
| `nonodb-daemon/src/replicator.rs` | per-shard stream/ack/lag, lease/epoch/fencing, failover jednego sharda, catalog drift. |
| `nonodb-daemon/src/replication_api.rs` | endpointy status/ack/failover per shard, `read_after`/`write_token`, błędy. |
| `nonodb-daemon/src/wal.rs` | per-shard WAL state, barrier, pruned coverage, `wal_full` per shard. |
| `nonodb-daemon/src/cache.rs` | invalidacja cache po publish/restore/import per `catalog_version`. |
| `nonodb-daemon/src/quota.rs` | sumowanie bytes shardów; decyzja o egzekwowaniu kwoty per shard. |
| `nonodb-daemon/src/protocol.rs` | `sharded` options, `request_id`, `read_after`, `consistency`, nowe kody/detale. |
| `nonodb-daemon/src/main.rs` | resolucja sharded w handlerach backup/restore/import/metrics/health; `sync` wszystkich shardów. |

### 8.3 CLI, GUI i narzędzia

| Plik | Zmiana |
|---|---|
| `nonodb-cli/src/main.rs` | `backup`/`backup-all`/`restore`/`restore-all`/`verify-backup`/`inspect` dla sharded; `shard` subkomendy; `--to`/`--barrier`. |
| `nonodb-cli/src/branch.rs` | branch sharded: snapshot katalogu + wszystkie shardy, bez łamania relative paths. |
| `nonodb-core/examples/shard_import.rs` | docelowo zastąpiony produkcyjnym importerem; na czas przejściowy używać tylko do benchmarku, nie do operacji. |
| `nonodb-core/examples/shard_attach.rs` | attach z walidacją manifestu/checksum; bez auto-create. |
| `gui/src/App.tsx` | widok shardów: health, backup/restore, import progress, lag, maintenance, potwierdzenia. |
| `scripts/shard_parity_gate.py` | rozszerzyć o backup/restore/import/maintenance checks (bez uruchamiania cargo). |
| `scripts/restore_drill.py` | drill dla sharded; weryfikacja L1–L4 i raport. |
| `deploy/prometheus-alerts.yml` | alerty z §5.3. |
| `deploy/prometheus.yml` | scrape bez zmian, jeśli endpoint ten sam. |

### 8.4 Testy i dokumentacja

| Plik | Zmiana |
|---|---|
| `nonodb-core/tests/shard.rs` | katalog v2, barrier, manifest, WAL, recovery. |
| `nonodb-core/tests/shard_backup.rs` (nowy) | quiesced/wal-assisted, checksumy, missing shard, PITR. |
| `nonodb-core/tests/shard_import.rs` (nowy) | resume, partial, trusted, publish, count/digest. |
| `nonodb-daemon/tests/shard_ops.rs` (nowy) | backup/restore/import API, health, metryki. |
| `nonodb-daemon/tests/shard_replication.rs` (nowy) | per-shard lag, failover, split-brain, RYW. |
| `nonodb-daemon/tests/shard_maintenance.rs` (nowy) | TTL/history/index, lease, crash. |
| `docs/backup.md` | sekcja sharded, manifest v2, quiesce, S3/restic, missing shard. |
| `docs/pitr.md` | PITR tylko do barrieru, per-shard WAL, ograniczenia. |
| `docs/replication.md` | per-shard stream/ack/lag, failover, fencing, RYW. |
| `docs/monitoring.md` | metryki i alerty shardowe. |
| `docs/operations.md` | runbooki, repair, rollback, capacity. |
| `docs/cli.md` | nowe komendy i potwierdzenia. |
| `docs/sharding-backend-contract.md` | odwołania do ops i jawne `wal_covered`/backup coverage. |
| `docs/sharding-test-harness.md` | zakres ops poza harnessem; co wymaga testów Rust. |
| `CHANGELOG.md` | wpis o Phase 4 i ograniczeniach. |

### 8.5 Kolejność wdrożenia

Każdy krok ma być niezależnie merge’owalny i zielony; bez implementacji w tym
dokumencie.

1. **P4.0 — fundamenty:** katalog v2, barrier, manifest schema, kody błędów,
   testy jednostkowe. Bez zmiany API backupu.
2. **P4.1 — backup `quiesced`:** manifest, checksumy, staging, restore,
   missing shard, safety snapshot. Acceptance B1/B3/B4/B5.
3. **P4.2 — WAL-assisted i PITR:** per-shard WAL, barrier journal, restore do
   barrieru, `wal_full` per shard. Acceptance B2.
4. **P4.3 — S3/restic:** upload w kolejności, `COMPLETE`, preflight, drill.
5. **P4.4 — logical import:** staging, single-pass, resume, partial, trusted,
   atomic publish. Acceptance I1–I6.
6. **P4.5 — maintenance:** job table, TTL/history/index per shard, lease,
   recovery. Acceptance M1–M4.
7. **P4.6 — metryki i alerty:** serie, dashboardy, alerty, health mapping.
8. **P4.7 — replikacja per shard:** stream/ack/lag, bootstrap, catalog drift.
9. **P4.8 — failover i RYW:** epoch/fencing, failover jednego sharda,
   promote/demote, `read_after`. Acceptance R1–R5.
10. **P4.9 — runbooki i odbiór:** ćwiczenia, dokumentacja, audyt, release
    sign-off.

Zależności: P4.1 wymaga P4.0; P4.2 wymaga P4.1; P4.4 może iść równolegle z
P4.2, ale publish wymaga P4.0; P4.5 po P4.1 (snapshot lock); P4.7/P4.8 po
P4.0 i stabilnym P4.5; P4.9 na końcu.

### 8.6 Ryzyka i otwarte decyzje

| Ryzyko / decyzja | Wpływ | Rekomendacja |
|---|---|---|
| brak globalnego snapshotu LMDB | backup może być tylko barrierowy | przyjąć barrier + WAL-assisted; nie obiecywać „atomic instance snapshot” |
| per-shard WAL zwiększa dysk | koszt i złożoność | retencja per shard, `wal_full` per shard, monitoring |
| `catalog.json` vs LMDB | rozjazd źródeł prawdy | LMDB źródłem prawdy, JSON eksportem; wersja + checksum |
| replica bez pełnego WAL | niebezpieczny failover | fail closed, `replication_gap`, resync z backupu |
| S3 eventual consistency | częściowy upload | `COMPLETE` last-write + weryfikacja checksum |
| trusted import | ryzyko duplikatów | tylko puste stagingi, finalny count/digest, audyt |
| maintenance na replice | konflikt z apply | brak lokalnych zapisów, tylko derived rebuild |
| kardynalność metryk | przeciążenie Prometheus | limit shardów i kolekcji, brak etykiet o wysokiej kardynalności |

### 8.7 Poza zakresem tego planu

- faktyczna implementacja wymienionych funkcji,
- zmiany w danych `/home/docker/nono-ts-general/data`,
- shard split/rebalance (Phase 5),
- multi-node placement i distributed query planning (Phase 5),
- sharding timeseries i graph,
- obietnica pełnej zgodności z MongoDB sharding.

## 9. Podsumowanie wykonawcze

Phase 4 to nie „dodać backup”, ale ustanowić **wspólny punkt prawdy i
barrier** dla niezależnych env LMDB. Najważniejsze decyzje:

1. backup jest logiczny (katalog + wszystkie shardy + manifest) i ma jawny
   tryb spójności `quiesced` albo `wal-assisted`;
2. restore i import publikują katalog jedną transakcją, a brakujący shard jest
   błędem, nie pustym env;
3. replikacja jest per shard, ale katalog i epochy są globalne; failover
   jednego sharda wymaga nowego `catalog_version` i fence;
4. maintenance jest idempotentna, per shard, z job table i lease;
5. health, metryki i runbooki muszą mówić prawdę o pokryciu: brak backupu,
   WAL albo repliki jest jawnym stanem, nie domysłem.

Dopiero po przejściu acceptance criteria z §7 można ogłosić, że sharding jest
„operacyjny”.
