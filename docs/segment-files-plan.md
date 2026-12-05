# Plan: przeniesienie zamkniętych bucketów kolumnowych do plików segmentowych

Status: propozycja (niezatwierdzona). Autor: analiza zewnętrzna, 2026-12-05.

## Problem

Kolumnowe buckety (zamknięte, niezmienne) są dziś trzymane jako wartości LMDB
pod kluczem `KEY_BUCKET (0x01) + u64`. Konsekwencje widoczne w praktyce:

| objaw | miara |
|---|---|
| brak zwrotu miejsca po usunięciu danych | COW LMDB, trzeba przepisywać kolekcję |
| własne narzędzia `purge_unsealed` / `purge_keys` | obejście braku zwrotu miejsca |
| kompakcja | 1 150 s i peak RSS 7,4 GB przy 10M |
| rozmiar katalogu | 68 GB dla 100M (w tym 29,6 GB payloadu bucketów) |
| brak natywnej kompresji bloków | własny zlib w `bucket_codec` |
| równoległość odczytu | ograniczona przez LMDB i strony 4 KB |

Żaden z tych problemów nie wynika z tego, że LMDB jest złym B+tree. Wynika z
tego, że niezmienne bloki kolumnowe są trzymane w transakcyjnym drzewie, które
przy każdej zmianie przepisuje strony i nie potrafi oddać miejsca.

## Cel

Trzymać w LMDB tylko dane mutowalne; niezmienne buckety przenieść do własnych,
append-only plików `.seg` z kompresją blokową i checksumami. Kodowanie kolumn
(`bucket_codec.rs`) pozostaje bez zmian.

**Zakres zmian:** ~1 700 nowych linii, ~400 zmienionych, ~6% codebase.
Pliki nietknięte: `collection.rs`, `shard.rs`, `bucket_codec.rs`, cały daemon,
backup, replikacja.

## Podział odpowiedzialności

| dane | gdzie |
|---|---|
| dokumenty (kolekcje standard) | LMDB |
| otwarte/raw buckety (≤512 dok.) | LMDB |
| indeksy wtórne, katalog, liczniki | LMDB |
| rejestr segmentów (`KEY_SEG = 0x02`) | LMDB |
| zamknięte buckety kolumnowe | pliki `.seg` |

## Format pliku `.seg`

```
HEADER (128 B)
  magic "NSEG" | ver u16 | flags u16 | coll_id u32 | shard_id u32
  first_bucket u64 | last_bucket u64 | bucket_count u32 | row_count u64
  created_unix u64 | codec_id u8 | reserved | header_crc32 u32

BUCKET DIRECTORY (bucket_count × 48 B, posortowane po bucket_id)
  bucket_id u64 | offset u64 | len u32 | rows u32
  min_ts i64 | max_ts i64 | min/max indeksowanych kolumn | crc32 u32

BUCKET BODIES
  dokładnie wynik bucket_codec::encode() — bez zmian w kodowaniu

FOOTER (64 B)
  directory_offset u64 | directory_len u32 | body_crc32 u32
  "NSEGEND" | footer_crc32 u32
```

Zasady:

1. Plik niezmienny po zamknięciu. Zakaz zapisu w środku i zakaz `truncate`.
2. CRC na trzech poziomach: nagłówek, każdy bucket, całe body.
3. Directory posortowany po `bucket_id` → odczyt = binary_search + pread/mmap.
4. `min/max` per indeksowana kolumna w directory → pruning segmentów bez I/O.
5. Bucket dzielony na bloki 16–64 KB, kompresja zstd-1/lz4 per blok.
6. Rozmiar segmentu: 128–512 MB (64–256 bucketów po 512 KB).

## Układ katalogów

```
<db>/<coll>/
  data.mdb
  shard-0000/
    data.mdb
    seg/
      0000000000-00000000ff.seg
      ...
```

Rejestr w LMDB: `KEY_SEG (0x02) + seg_id u64` →
`{ path (względna), first_bucket, last_bucket, rows, bytes, min/max, state: active|sealed|retired|orphan, crc }`.

Rejestr jest autorytatywny; pliki są odtwarzalne. Ścieżki względne (przenoszenie
datasetu). Przy otwarciu: walidacja `size`, `rows`, `crc`.

## Ścieżka zapisu (seal)

```
insert → open bucket w LMDB (bez zmian, 512 dok.)
seal:
  1. encode(bucket)  (bucket_codec, bez zmian)
  2. append do aktywnego .seg + fsync pliku
  3. LMDB txn: + directory entry, + KEY_SEG rows/bytes, − KEY_BUCKET
```

Reguła crash-safety: **najpierw fsync danych, potem commit rejestru.**
Crash w środku → w pliku bucket, w rejestrze brak → sierota zbierana przy
starcie. Nigdy odwrotnie.

Rollover: `bucket_count == 256` lub plik ≥ limit → nowy `seg_id`, fsync,
rejestr `active`, poprzedni → `sealed`.

## Ścieżka odczytu

```
zapytanie
  → planista: rejestr z LMDB, pruning po min/max (bez otwierania plików)
  → mmap MAP_PRIVATE read-only (gorące) / pread (zimne)
  → directory[bucket_id] → offset/len
  → dekoduj tylko żądane kolumny
```

Zakaz `truncate` na otwartym pliku (SIGBUS). Rotacja = nowy plik; stary jest
zamykany po przejściu w `retired`. Dla zimnych segmentów `pread` zamiast mmap,
żeby nie brudzić page cache przy PB.

## Kompakcja i zwrot miejsca

| dziś | po |
|---|---|
| compact_columnar 1 150 s, RSS 7,4 GB | przepisanie jednego segmentu ≤512 MB, RSS ~50 MB |
| miejsce wraca tylko przez przepisanie kolekcji | `rm plik` → miejsce wraca natychmiast |
| purge_unsealed / purge_keys | niepotrzebne |

Oczekiwany rozmiar 100M: 29,6 GB payloadu → **18–22 GB** (overhead stron LMDB
15–25% + zlib→zstd/lz4 10–30%), cały katalog 68 GB → **~45–50 GB**.

## Refaktor: `BucketSource`

```rust
pub trait BucketSource {
    fn get(&self, id: u64) -> Result<Option<Bucket>>;
    fn iter(&self, from: u64, to: u64) -> Result<Box<dyn Iterator<Item = Result<Bucket>>>>;
    fn last_id(&self) -> Result<Option<u64>>;
    fn stats(&self) -> Result<BucketStats>;
}
```

`KEY_BUCKET` występuje w 54 miejscach w `columnar.rs`, ale sprowadzają się do
dwóch wzorców (`get`, `prefix_iter`) w ~25 funkcjach: `for_each`, `compact`,
`visible_rows`, `stats`, `scan_count`, `reencode_compact`, `locate_filter_sealed`,
`group_parallel_inner`, `for_each_parallel`, `find_top_k_columns`,
`find_projected_parallel`, `find_parallel`, `find_natural_limit_cached`,
`find_limited_sequential`, `distinct_field_values`, `decode_fields_item` i pochodne.

## Kolejność commitów (każdy osobno testowalny i cofalny)

| # | zakres | czas | kryterium akceptacji |
|---|---|---|---|
1 | `BucketSource` + jedyna implementacja `LmdbBuckets`, 54 wystąpienia przełączone | 1–2 dni | wszystkie testy zielone **bez zmian**, benchmarki ±2% |
2 | `segment.rs`: format, writer, reader, CRC, fuzz target | 4–5 dni | testy jednostkowe, fuzz 1 h bez crasha |
3 | `SegmentBuckets` + `seal` pisze do plików + dual-read | 5–7 dni | nowe kolekcje w segmentach, brak regresji odczytu |
4 | migrator online + parytet na 100M | 4–5 dni | rows/data_bytes/checksumy równe, bench ±5% |
5 | kompakcja segmentu, `nonodb seg verify`, docs | 3–4 dni | `rm` segmentu zwraca miejsce, verify wykrywa korupcję |

Razem: **3–4 tygodnie jednej osoby**, bez downtime.

## Migracja danych

1. Dual-read (czytnik obsługuje LMDB i segmenty).
2. Migrator per shard, w kolejności `bucket_id`, batch 256: encode → append →
   fsync → commit rejestru + `del KEY_BUCKET`. Wznawialny (`migration_next_bucket`).
3. Parytet: `rows`, `data_bytes`, checksumy per kolumna, sumy wyników
   `find`/`aggregate` na reprezentatywnych zapytaniach.
4. Przełączenie domyślne dla nowych kolekcji: `storage: "segment"`.
   Rollback: `storage: "legacy"`.

## Testy

| test | co sprawdza |
|---|---|
crash-injection `kill -9` między fsync a commit | sierota odzyskana, zero utraty |
torn write / ucięty plik | CRC wykrywa, bucket nazwany |
bit flip w bloku | CRC per bucket |
restart z sierotami | startup GC |
segment 0/1 bucket, rollover w trakcie seal | brzegi |
migracja przerwana i wznowiona | idempotencja |
`zfs rollback` po zapisie | spójność rejestru i plików |
odczyt `retired` przy długim snapshocie | brak SIGBUS |
matryca 100M (point/find/agg) | brak regresji |

Fuzzing: parser nagłówka i directory (jedyne miejsce, gdzie czytamy dane z dysku).

## Ryzyka

| ryzyko | mitygacja |
|---|---|
błąd fsync/ordering | append-only, CRC, commit rejestru po fsync, crash testy |
SIGBUS na mmap po usunięciu | zakaz truncate, zamknięcie przed rm, pread |
podwójna kompresja na ZFS | `compression=off` na katalogu `seg/` |
za dużo plików przy PB | segment 512 MB → ~2 000 plików/węzeł dla 1 PB |
rozjazd rejestru z dyskiem | `seg verify` + `seg repair` |

## Czego to nie rozwiązuje

- multi-writer (LMDB nadal jeden writer per shard),
- replikacji/WAL (ale segmenty są niezmienne → replikacja = kopia pliku + wpis),
- pełnego skanu całego dokumentu przy PB (to planista + pre-agregacja).
