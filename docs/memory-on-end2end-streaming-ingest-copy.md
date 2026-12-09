# Memory & throughput: end-to-end streaming ingest (azure → csv/xlsx → COPY)

An upload streams into blob storage. A background worker then streams it back, converts xlsx to
CSV on the way through `libxcsv`, maps columns against a job payload, and `COPY FROM STDIN`s the
rows into PostgreSQL. At no point does it hold a whole file, worksheet or result set in memory.
This doc measures what that costs.

The upload half (`POST /api/upload/{contract_id}`) has its own doc:
[memory-on-end2end-streaming-upload-to-azure-store.md](memory-on-end2end-streaming-upload-to-azure-store.md).

## TL;DR

- **An ingest peaks at 105–125 MiB of process RSS**, framework, allocator, Postgres client and
  Azurite traffic included. File size barely moves it: 100 KiB and 146 MiB csv files differ by
  allocator retention, not buffering.
- **xlsx with `SharedStringsMode::Streaming` (the default) peaks below ingesting the same data as
  csv**: 105 vs 124 MiB for a workbook with 200 MB of unique strings. `InMemory` costs ~194 MiB
  more on that workbook.
- **Streaming costs no time for strided string access; random refs to tiny strings cost ~2x in
  conversion.** That cost shows up end to end only when conversion dominates the ingest.
- **The spill file must not live on `tmpfs`.** If it does, the strings are still in RAM, just not
  counted in the process RSS. `/tmp` is `tmpfs` on the bench machine, so these runs show the RSS
  saving, not a RAM saving. See [The spill file and tmpfs](#the-spill-file-and-tmpfs).

## The pipeline

```
upload:   multipart ──256 KiB blocks──▶ azure (raw file)

ingest:   azure range-GETs (256 KiB window, seek = jump to a range)
            │
            ├─ csv ────────────────▶ pump thread ──┐
            │                                      │  chunk channel (cap 1)
            └─ xlsx ─▶ libxcsv (spawn_blocking) ───┤
                       │  shared strings:          │
                       │   Streaming: temp file    │
                       │     + 4 B/string index    ▼
                       │   InMemory: whole table  blocking csv parser (spawn_blocking)
                       │                           │ record channel (cap 64)
                       └─ tee: stage {name}.csv    ▼
                              ──▶ azure        map headers → encode COPY text
                                                   │ 256 KiB flush buffer
                                                   ▼
                                               COPY chuds (...) FROM STDIN
                                               (one transaction, commit at the end)
```

- **xlsx goes through blob storage first.** `libxcsv` needs `Read + Seek` because the ZIP central
  directory is at the end of the file, and an HTTP body can't seek. The raw workbook is committed,
  then re-read through range GETs, which can.
- **The conversion is teed.** Every CSV chunk is staged into a `{name}.csv` blob *and* handed to
  the parser in the same pass, so the converted CSV lands in storage without a second conversion.
- **Shared strings stream by default.** Most real workbooks keep text cells in one table
  (`xl/sharedStrings.xml`). libxcsv 0.3.0's `Streaming` mode decodes it once into a
  self-deleting temp file and keeps only a 4-byte offset per string in memory; lookups read from
  the file through a 16 KiB read-ahead window. Set in `pg_copy::Config::defaults`
  (`shared_strings`). `InMemory` loads the whole table, as libxcsv did before 0.3.0.

| Piece | Location |
| --- | --- |
| CSV parse | `src/services/csv_reader.rs` |
| Header/column mapping + COPY SQL | `src/services/mapping.rs` |
| Row → COPY text encoding | `src/services/transform.rs` |
| Seekable blob reader (`Read + Seek`) | `src/services/blob_reader.rs` |
| Orchestration + COPY | `src/services/pg_copy.rs` |
| Background worker + status | `src/services/ingest.rs` |
| Endpoints | `POST /api/ingest`, `GET /api/ingest/{id}` (`src/http/handlers/ingest.rs`) |
| End-to-end tests | `tests/ingest.rs` (Azurite + real Postgres) |

## What bounds memory

Nothing accumulates. Every hand-off is a bounded channel or a fixed buffer:

| Stage | Bound |
| --- | --- |
| Upload → azure | 256 KiB block buffer + 2 blocks in flight |
| Blob read-back | one 256 KiB range buffer per `BlobReader` |
| Source → parser | chunk channel, **cap 1** |
| libxcsv internals | ~3 × 256 KiB (zip read, xml scratch, csv writer) |
| libxcsv shared strings (`Streaming`) | 4 bytes per unique string + 16 KiB read window; strings in a temp file |
| Conversion → tee | conversion channel **cap 2** + one 256 KiB chunk |
| Tee → azure | 256 KiB staged block + 2 blocks in flight |
| Parser → COPY | record channel **cap 64** + 256 KiB flush buffer + 8 KiB row buffer |
| Status event tail | 128 KiB of NDJSON |

When Postgres slows down, the record channel fills, the parser blocks, the chunk channel fills and
the pump or conversion blocks. The read from blob storage slows instead of memory growing. The
header mapping is resolved before the database is opened, so a bad job fails without side
effects, and the COPY runs in one transaction: any error rolls everything back.

## Results

### Setup

- CachyOS Linux, release build, mimalloc, libxcsv 0.3.0. Azurite and Postgres run in the local
  k3s cluster (`development` namespace) on the same machine, reached over loopback through their
  LoadBalancer services (Azurite `:9991`, Postgres `:5432`).
- Generated workbooks (libxcsv's `gen_xlsx`), each in a strided and a `--random-refs` variant.
  Random refs reference strings in pseudo-random order: the worst case for on-demand lookups.

  | Profile | Shared strings | Sheet | `.xlsx` | As `.csv` |
  | --- | --- | --- | --- | --- |
  | strings-heavy | 200,000 × 1 KiB (~200 MB) | 50,000 rows × 4 cols, half strings | 2.3 MB (random refs 2.5 MB) | 102.9 MB |
  | many-small | 1,000,000 × 24 B | 200,000 rows × 8 cols, all strings | 9.0 MB (random refs 14.1 MB) | 35.2 MB |

- Three paths per workbook, all ingesting the same rows: **csv** (the workbook's own converted
  CSV; no libxcsv, no tee), **xlsx `InMemory`** and **xlsx `Streaming`** (two binaries that differ
  only in the `shared_strings` default).
- Each run starts a fresh server, waits 0.5 s, reads idle RSS, then samples `VmRSS` every 100 ms.
  RSS below is the run peak (upload + conversion + tee + parse + COPY). It matched the server's
  own `peak_rss_kib` (`VmHWM`) within 1%.
- Medians of three runs. Every run copied exactly the expected rows into `chuds`; bench rows were
  deleted afterwards. `chuds.name` is `varchar(255)`, so strings-heavy maps a numeric column into
  it. The conversion still resolves and tees every 1 KiB string.

### Full pipeline

| Phase | RSS | Throughput |
| --- | --- | --- |
| Release startup / idle | 37,600 KiB (36.7 MiB) | — |
| Upload 102.9 MB csv → azure | 69,920 KiB (68.3 MiB) | 38.6 MiB/s (2.54 s) |
| Upload 35.2 MB csv → azure | 71,296 KiB (69.6 MiB) | 36.8 MiB/s (0.91 s) |
| **strings-heavy**: csv | 127,224 KiB (124.2 MiB) | ~61.5k rows/s (0.81 s) |
| strings-heavy: xlsx `InMemory` | 306,232 KiB (299.1 MiB) | ~19.4k rows/s (2.58 s) |
| strings-heavy: xlsx `Streaming` | **107,824 KiB (105.3 MiB)** | ~18.7k rows/s (2.68 s) |
| strings-heavy, random refs: csv | 130,408 KiB (127.4 MiB) | ~65.7k rows/s (0.76 s) |
| strings-heavy, random refs: xlsx `InMemory` | 307,528 KiB (300.3 MiB) | ~19.0k rows/s (2.63 s) |
| strings-heavy, random refs: xlsx `Streaming` | **105,728 KiB (103.3 MiB)** | ~18.6k rows/s (2.68 s) |
| **many-small**: csv | 123,676 KiB (120.8 MiB) | ~654k rows/s (0.31 s) |
| many-small: xlsx `InMemory` | 165,780 KiB (161.9 MiB) | ~146k rows/s (1.37 s) |
| many-small: xlsx `Streaming` | **113,552 KiB (110.9 MiB)** | ~146k rows/s (1.37 s) |
| many-small, random refs: csv | 119,900 KiB (117.1 MiB) | ~656k rows/s (0.31 s) |
| many-small, random refs: xlsx `InMemory` | 167,548 KiB (163.6 MiB) | ~120k rows/s (1.67 s) |
| many-small, random refs: xlsx `Streaming` | **112,340 KiB (109.7 MiB)** | ~59k rows/s (3.39 s) |

Rows/s is ingest only (`POST /api/ingest` to `completed`). xlsx uploads (0.08–0.34 s) are too
short for the 100 ms sampler to catch a peak, so they have no row of their own; their run peaks
include them.

### Conversion alone

The same workbooks through libxcsv's `bench_convert` example: conversion only, output discarded,
no network. Peak RSS of the process.

| Phase | RSS | Throughput |
| --- | --- | --- |
| strings-heavy: `InMemory` | 211,508 KiB (206.6 MiB) | ~152k rows/s (0.33 s) |
| strings-heavy: `Streaming` | **12,568 KiB (12.3 MiB)** | ~122k rows/s (0.41 s) |
| strings-heavy, random refs: `InMemory` | 212,392 KiB (207.4 MiB) | ~152k rows/s (0.33 s) |
| strings-heavy, random refs: `Streaming` | **12,812 KiB (12.5 MiB)** | ~122k rows/s (0.41 s) |
| many-small: `InMemory` | 58,548 KiB (57.2 MiB) | ~153k rows/s (1.31 s) |
| many-small: `Streaming` | **12,568 KiB (12.3 MiB)** | ~171k rows/s (1.17 s) |
| many-small, random refs: `InMemory` | 58,748 KiB (57.4 MiB) | ~132k rows/s (1.52 s) |
| many-small, random refs: `Streaming` | **12,776 KiB (12.5 MiB)** | ~69k rows/s (2.89 s) |

### Scale check: file size vs memory

An earlier run of the csv path (no libxcsv) on the same machine, with larger and smaller files.
Its build idled at 46.7 MiB, so compare rows within this table.

| Phase | RSS | Throughput |
| --- | --- | --- |
| Ingest a 100 KiB csv (2,395 rows) | 68,572 KiB (67.0 MiB) | — |
| Ingest a 146 MiB csv (3.5M rows) | 139,704 KiB (136.4 MiB) | ~769k rows/s (4.6 s) |
| Same ingest again on the same server | 146,384 KiB (143.0 MiB) | ~804k rows/s (4.3 s) |
| Same ingest with `MIMALLOC_PURGE_DELAY=0` | **119,144 KiB (116.4 MiB)** | ~804k rows/s |

## Findings

- **`Streaming` makes xlsx as cheap as csv.** Run peaks with `Streaming` are 103–111 MiB against
  117–127 MiB for the csv of the same data. `InMemory` adds the string table on top: ~194–197 MiB
  more for strings-heavy and ~51–54 MiB more for many-small. With `Streaming`, memory depends on
  how *many* strings there are (4 bytes each), never on how large they are. Conversion alone
  sits at ~12.5 MiB for every workbook.
- **What `Streaming` costs depends on the access pattern.** For strided access there's no cost (strings-heavy
  0.41 vs 0.33 s converting, the same end to end; many-small slightly faster). Random refs to
  tiny strings cost ~1.9x in conversion (2.89 vs 1.52 s), and because many-small's ingest is
  dominated by conversion, that shows end to end too (3.39 vs 1.67 s). Times were stable: within
  ~0.05 s across runs.
- **xlsx ingests are slower than csv because of the tee, not the conversion.** strings-heavy converts in
  ~0.4 s, but its ingest also writes the full 103 MB converted CSV back to Azurite. The csv path
  pays that same transfer as its upload instead (2.54 s), so end to end the two come out close:
  2.75 s for xlsx `Streaming` vs 3.41 s for csv.
- **File size doesn't move memory much.** A 100 KiB and a 146 MiB csv run through the same
  pipeline machinery; the gap between their peaks (67 → 136 MiB) is allocator retention, not
  buffering. Live buffers at any instant are a few MiB.
- **The remaining growth is mimalloc holding freed pages.** The parser clones one `ByteRecord` per
  row. mimalloc keeps the freed pages in thread-local arenas for reuse and hands them back over
  tens of seconds. `MIMALLOC_PURGE_DELAY=0` returns them eagerly and takes ~20 MiB off the peak at
  no throughput cost. The same retention is why the csv path, which never touches libxcsv, still
  peaks around 120 MiB.

### The spill file and tmpfs

The spill file lives in the OS page cache, not in the process, which is why it doesn't show up in
RSS. On a disk-backed temp directory those pages are reclaimable. On `tmpfs` they're RAM, and in a
pod they count against its memory limit, so the saving goes away.

libxcsv spills to `std::env::temp_dir()`. On the bench machine `/tmp` is `tmpfs`, so the ~200 MB
of strings-heavy strings sat in RAM during the `Streaming` runs even though the process RSS was
105 MiB. Before relying on these numbers in k3s, check the pod's `/tmp`; point the spill at a
disk-backed volume with `SpillFile::new_in(dir)` if it's `tmpfs`.

## Caveats and limits

- **The converted CSV commits before the COPY outcome is known.** If the COPY fails, the CSV blob
  stays. It's valid data (a cached conversion), not a side effect to roll back. An aborted
  conversion leaves uncommitted blocks for the service to garbage-collect.
- **Run status is in memory.** A restart loses history and in-flight work. Use the queue when that
  matters.
- **12.5 GiB per blob**, the same ceiling as uploads (50,000 × 256 KiB blocks).
- **`chuds` is a stand-in table.** The job's column mapping drives the COPY column list, and
  Postgres validates it: an unknown column fails the COPY and rolls back.

## Optimization paths

In rough order of value. Today the pipeline's allocations are *bounded*, not *zero*: steady state still allocates per
row and per chunk, and mimalloc turns that churn into transient RSS.

1. **Spill shared strings to disk in deployment.** If the pod's `/tmp` is `tmpfs`, build a
   `StreamingSharedStrings` on `SpillFile::new_in(<disk-backed volume>)` and install it with
   `Workbook::with_shared_strings`. Without this, `Streaming` saves RSS but not RAM.
2. **Encode rows on the parser thread.** Send finished COPY lines (`Bytes`) over the record channel
   instead of cloned `ByteRecord`s: no per-row clone, one less copy per row.
3. **Reuse records instead of cloning them.** A fixed pool of `cap + 1` `ByteRecord`s that the
   parser refills and the consumer returns: zero steady-state allocation.
4. **Recycle staged block buffers** between in-flight `PutBlock`s instead of allocating one per
   block (see the upload doc).
5. **Zero-copy csv pump.** Hand the range response's own `Bytes` to the parser instead of copying
   each 256 KiB range out of the blocking reader.
6. **Make allocator purging a deployment setting.** `MIMALLOC_PURGE_DELAY=0` took the peak from
   136 to 116 MiB at the same throughput; purge eagerly in memory-constrained pods.
7. **Shrink libxcsv's buffers** (3 × 256 KiB → 64 KiB) if RSS matters more than conversion speed.

## Reproducing

Bench workbooks and conversion alone, from a libxcsv checkout at 0.3.0:

```sh
cargo build --release --examples && cargo build --release
G=target/release/examples/gen_xlsx
$G --rows 50000  --cols 4 --strings 200000  --cell-bytes 1024 --string-every 2 [--random-refs] --out strings-heavy.xlsx
$G --rows 200000 --cols 8 --strings 1000000 --cell-bytes 24   --string-every 1 [--random-refs] --out many-small.xlsx

target/release/examples/bench_convert strings-heavy.xlsx [--stream]   # wrap in a max-RSS timer
target/release/xcsv strings-heavy.xlsx export -o strings-heavy-csv/  # csv baseline
```

Full pipeline, with the k3s cluster running (Azurite and Postgres are reachable on loopback
through their LoadBalancer services):

```sh
cargo build --release && target/release/laravel-rs serve

# 1. upload: returns the blob path
curl -F "file=@strings-heavy.xlsx" "http://127.0.0.1:8000/api/upload/bench?type=xlsx"

# 2. ingest: 202 + ingest id, runs in the background
curl -s -X POST -H 'Content-Type: application/json' -d '{
  "blob": "<blob from step 1>",
  "job": {
    "tenantId": "t", "fileUploadId": "u", "fileId": "f",
    "targetTable": "chuds", "entityTargetColumns": ["name"],
    "columns": [{ "source": "<header text>", "target": "name" }]
  }
}' http://127.0.0.1:8000/api/ingest/

# 3. poll until "completed": status, rows, duration_ms, peak_rss_kib
curl http://127.0.0.1:8000/api/ingest/<ingest_id>
```

The header row is made of shared strings (`str_00000000_aaaa…`), so `source` must be that exact
text: column 0 for many-small, column 1 for strings-heavy. Use a fresh server per run, read
`VmRSS` from `/proc/<pid>/status` before the upload (idle) and keep the max until the ingest
completes (run peak). To measure `InMemory`, set `shared_strings` in `pg_copy::Config::defaults`
to `SharedStringsMode::InMemory` and rebuild.

The e2e suite covers the same flow against Azurite and a real Postgres:

```sh
cargo test --test ingest
```
