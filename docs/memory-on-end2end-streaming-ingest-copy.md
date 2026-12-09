# Memory & throughput profile: end-to-end streaming ingest (azure → csv/xlsx → COPY)

The full ingest path: a multipart upload streams into blob storage, then a background worker
streams the blob back — converting xlsx to CSV on the way through `libxcsv` — parses it, maps
columns against a job payload, and `COPY FROM STDIN`s the rows into PostgreSQL, all without ever
holding a whole file, a whole worksheet, or a whole result set in memory. This doc measures how
much memory that totality actually costs, and why.

Companion to [the upload doc](memory-on-end2end-streaming-upload-to-azure-store.md), which covers
the upload half (`POST /api/upload/{contract_id}`) in detail; that path is unchanged.

## The pipeline

```
upload:   multipart ──256 KiB blocks──▶ azure (raw file)            [already existed]

ingest:   azure range-GETs (256 KiB window, seek = jump to a range)
            │
            ├─ csv ────────────────▶ pump thread ──┐
            │                                      │  chunk channel (cap 1)
            └─ xlsx ─▶ libxcsv (spawn_blocking) ───┤   one chunk in flight
                       Read+Seek over ranges       │
                       tee: stage chunk to azure   ▼
                            AND feed parser    blocking csv parser (spawn_blocking)
                                                   │ record channel (cap 64)
                                                   ▼
                                               map headers → encode COPY text
                                                   │ 256 KiB flush buffer
                                                   ▼
                                               COPY chuds (...) FROM STDIN
                                               (one transaction, commit at the end)
```

The xlsx path exists because `libxcsv` needs `Read + Seek` (the ZIP central directory sits at the
end of the file) and an HTTP body can't be seeked. The raw workbook is committed to blob storage
first, then re-read through range GETs, which *are* seekable. The conversion output is **teed**:
every CSV chunk is staged into a `{name}.csv` blob *and* handed to the parser in the same pass,
so the converted CSV lands in blob storage without a second conversion pass.

Where the new code lives:

| Piece | Location |
| --- | --- |
| CSV parse (port of ingestr's parser) | `src/services/csv_reader.rs` |
| Header/column mapping + COPY SQL | `src/services/mapping.rs` |
| Row → COPY text encoding | `src/services/transform.rs` |
| Seekable Azure blob reader (`Read + Seek`) | `src/services/blob_reader.rs` |
| Pipeline orchestration + COPY | `src/services/pg_copy.rs` |
| Background worker + pollable status | `src/services/ingest.rs` |
| Endpoints | `POST /api/ingest`, `GET /api/ingest/{id}` (`src/http/handlers/ingest.rs`) |
| End-to-end tests | `tests/ingest.rs` (Azurite + real Postgres) |

## What bounds memory at every stage

Nothing in the pipeline accumulates. Each hand-off is a bounded channel or a fixed buffer:

| Stage | Bound |
| --- | --- |
| Upload → azure | 256 KiB block buffer + 2 blocks in flight (upload doc) |
| Blob read-back | one 256 KiB range buffer per `BlobReader` (`chunk_bytes`) |
| Source → parser | chunk channel **cap 1** — the parser takes each chunk before the next is produced |
| libxcsv internals | ~3 × 256 KiB (zip read, xml scratch, csv writer) |
| libxcsv shared strings | 4 bytes per unique string + a 16 KiB read window; the strings themselves are spilled to a temp file (`SharedStringsMode::Streaming`, see [below](#shared-strings-in-memory-vs-streaming-libxcsv-030)) |
| Conversion → tee | conversion channel **cap 2** + one 256 KiB `ChannelWriter` chunk |
| Tee → azure | staged block buffer 256 KiB + 2 blocks in flight |
| Parser → COPY | record channel **cap 64** + 256 KiB COPY flush buffer + 8 KiB row buffer |
| Event tail (status polls) | capped at 128 KiB of NDJSON, line-aligned |

The two channels are what keep the pipeline honest: when Postgres slows down, the record channel
fills, the parser blocks, the chunk channel fills, the pump (or the conversion) blocks — the HTTP
upload slows instead of memory growing. `drive` resolves the header mapping *before* opening the
database, so a bad job fails before any side effects, and the COPY runs inside one transaction:
any error aborts the COPY and rolls everything back.

## How the numbers were measured

- Release build (`cargo build --release`), server standalone (`target/release/laravel-rs`),
  mimalloc allocator, default tuning unless noted.
- Postgres: the k3s cluster over LAN (`192.168.1.107:5432`); Azurite on loopback.
- Payloads: `big.csv` — 146,234,987 bytes, 3,500,000 rows; `big.xlsx` — 6,451,396 bytes,
  300,000 rows, one sheet, inline strings.
- RSS sampled every 100 ms externally (`ps -o rss=`) while a phase ran, plus the process's own
  `VmHWM` (the `peak_rss_kib` the pipeline reports in its `completed` event). Server restarted
  between phases to reset the high-water mark. The two agreed exactly in every phase.
- Integrity: rows counted in `chuds` by name prefix and compared against the exact expected count.

## Which strategy was used where

This doc holds two measurement sets on different machines. Every table below says which path it
measured and, for xlsx, which libxcsv version and shared-string strategy.

| Measurement set | Section | Machine and services | libxcsv | Shared-string strategy |
| --- | --- | --- | --- | --- |
| Original pipeline profile | [Results](#results) | Linux; Azurite on loopback; Postgres over LAN | 0.2.1 | `InMemory` (the only option in 0.2.1). Never exercised: `big.xlsx` uses inline strings, so it has no shared-string table. The csv rows don't use libxcsv at all. |
| Full process, csv vs xlsx (canonical) | [Full process](#results-full-process-csv-vs-xlsx-inmemory-vs-xlsx-streaming) | Apple M3 Pro, macOS; Azurite + Postgres in local k3s via `kubectl port-forward` | 0.3.0 | csv baseline (no libxcsv), `InMemory` and `Streaming` on the same data |
| Full process, first batch | [Raw runs](#raw-runs) | same as above | 0.3.0 | `InMemory` and `Streaming` (no csv baseline, no per-phase peaks) |
| Conversion alone | [libxcsv alone](#results-libxcsv-conversion-alone) | Apple M3 Pro, macOS; no services | 0.3.0 | `InMemory` and `Streaming` via `bench_convert [--stream]` |

What ships: `pg_copy::Config::defaults` sets `shared_strings: SharedStringsMode::Streaming`.

## Results

Original pipeline profile: Linux, libxcsv 0.2.1. See [How the numbers were measured](#how-the-numbers-were-measured).

| Phase | Path / strategy | RSS | Throughput |
| --- | --- | --- | --- |
| Release startup / idle | — | 47,832 KiB (46.7 MiB) | — |
| Upload 146 MiB csv → azure | csv (no libxcsv) | **83,544 KiB (81.6 MiB)** | 36.1 MiB/s (3.9 s) |
| Ingest csv (146 MiB, 3.5M rows) | csv (no libxcsv) | **139,704 KiB (136.4 MiB)** | **~769k rows/s** (4.6 s, ~30 MiB/s) |
| Ingest again on the same server | csv (no libxcsv) | 146,384 KiB (+4.7% — plateau, no slope) | ~804k rows/s (4.3 s) |
| Ingest a 100 KiB csv (2,395 rows) | csv (no libxcsv) | 68,572 KiB (67.0 MiB) | — |
| Ingest with `MIMALLOC_PURGE_DELAY=0` | csv (no libxcsv) | **119,144 KiB (116.4 MiB)** | ~804k rows/s |
| xlsx end-to-end (upload + convert + tee + COPY, 300k rows) | xlsx, libxcsv 0.2.1 `InMemory`; inline strings, so no shared-string table | **101,288 KiB (98.9 MiB)** | ~557k rows/s (0.5 s); 6.27 MB csv teed to the second blob |
| ~1 min idle after a big ingest | csv (no libxcsv) | 111,176 KiB, still decaying | — |

Integrity: across all measurement runs, `chuds` accumulated exactly
`3,500,000 × 7 + 2,395 + 300,000 = 24,802,395` probe rows — every row the parser emitted was
copied, none twice. (Test data deleted afterwards.)

## Findings

- **The totality of one upload peaks at ~136 MiB — with the framework, allocator, Postgres client
  and Azurite traffic included.** That is the same order of magnitude as a single idle Node.js
  runtime process costs before it does any ingest work at all. One busy streaming ingest costs
  about one idle Node process; the win over the Node ingest stack is the *flatness*, not the
  absolute floor.
- **Memory does not scale with file size.** A 146 MiB file and a 100 KiB file run through the same
  ~68 MiB of pipeline machinery; the difference between their peaks (67 → 136 MiB) is not buffering
  — it is allocation churn retention (below). Live buffers at any instant are a few MiB at most:
  ~1.5 MiB of pipeline buffers + framework + connection state.
- **The growth that remains is allocator churn retention, not buffering.** The parser clones one
  `ByteRecord` per row (~3 allocations × 3.5M rows). mimalloc's own stats show the arenas
  committed up to 180 MiB across the run and purged 177 MiB of it — freed pages sitting in
  thread-local arenas waiting to be reused, decaying back over tens of seconds of idle.
  `MIMALLOC_PURGE_DELAY=0` returns them eagerly and trims ~20 MiB off the peak for free.
- **The xlsx path is cheap.** Conversion, tee-to-blob and COPY in one pass peak ~99 MiB for a
  300k-row workbook; the seekable range reader costs one HTTP GET per 256 KiB (and one per seek —
  libxcsv does a handful at open, then reads sequentially).
- **Back-pressure behaves as designed.** Slow Postgres → record channel fills → parser stops
  draining → chunk channel (cap 1) blocks the pump/conversion → the upload source slows. Nothing
  queues up unbounded anywhere in between.

(The `big.xlsx` above uses inline strings, so it has no shared-string table and the strategy
doesn't matter for it. The next section covers workbooks that do have one.)

## Shared strings: in-memory vs streaming (libxcsv 0.3.0)

Most real `.xlsx` files store text cells in one shared table (`xl/sharedStrings.xml`), referenced
by index. Before libxcsv 0.3.0 that table was loaded whole into memory, which made it the one part
of the pipeline whose memory grew with the input: a workbook with 200 MB of unique strings cost
~200 MB of RSS no matter how carefully everything else streamed.

libxcsv 0.3.0 adds `SharedStringsMode::Streaming`. The table is decoded once and its strings are
written to a self-deleting temp file. Only a 4-byte offset per string stays in memory, and each
lookup seeks into the file and reads the string, served from a 16 KiB read-ahead window when
nearby. The pipeline uses it by default: `pg_copy::Config::shared_strings`, set in
`Config::defaults`. `SharedStringsMode::InMemory` restores the old behaviour.

Where the shared-string strategy sits in the process. Only the conversion step changes; upload,
tee, parse and COPY are identical for both strategies:

```
csv:    upload csv ──▶ azure ──range GETs──▶ parser ──▶ COPY

xlsx:   upload xlsx ──▶ azure ──range GETs──▶ libxcsv ──┬──▶ tee: stage {name}.csv ──▶ azure
                                                │       └──▶ parser ──▶ COPY
                                                ▼
                                     shared strings:
                                       InMemory:  whole table in RAM
                                       Streaming: temp file + 4 B/string index
```

### Method

- Apple M3 Pro, macOS 26.0.1, release build, mimalloc. Azurite and Postgres run as pods in the
  local colima k3s cluster (`development` namespace), reached through `kubectl port-forward`
  (Azurite on `9991`, Postgres on `5432`). That is a different setup from [Results](#results)
  (Linux, Azurite on loopback, Postgres over LAN), so compare rows within these tables, not
  against the original profile.
- Workbooks generated with libxcsv's `gen_xlsx` example (see [Reproducing](#reproducing-the-shared-string-bench)):

  | Profile | Shared strings | Sheet | `.xlsx` | Converted `.csv` |
  | --- | --- | --- | --- | --- |
  | strings-heavy | 200,000 × 1 KiB (~200 MB) | 50,000 rows × 4 cols; cols 0 and 2 are strings, 1 and 3 numbers | 2.3 MB (random refs: 2.5 MB) | 102.9 MB |
  | many-small | 1,000,000 × 24 B | 200,000 rows × 8 cols, all strings | 9.0 MB (random refs: 14.1 MB) | 35.2 MB |

  Each comes in a strided variant and a `--random-refs` variant (strings referenced in
  pseudo-random order, the worst case for on-demand lookups).
- Three paths per profile, all ingesting the same rows with the same header:
  - **csv**: the workbook's own converted CSV (made with `xcsv export`), uploaded as `.csv`. This
    path never touches libxcsv and writes no second blob. It is the baseline.
  - **xlsx `InMemory`** and **xlsx `Streaming`**: the workbook, uploaded as `.xlsx`. Two release
    binaries, identical except for the `shared_strings` default.
- `chuds.name` is `varchar(255)`, so strings-heavy maps a numeric column (column 1) into it. The
  conversion still resolves every 1 KiB string cell, since it converts the whole sheet and tees
  it to blob storage; only the COPY payload is smaller. many-small maps column 0.
- For every run: start a fresh server, wait 0.5 s, read idle RSS, then sample RSS every 100 ms
  with `ps -o rss=`. **Upload peak** is the highest RSS during `POST /api/upload`. **Run peak**
  is the highest RSS over the whole run (upload + conversion + tee + parse + COPY); it was always
  reached during ingest. **Ingest** runs from `POST /api/ingest` to the `completed` status.
- Three runs per profile and path; the summary shows medians. Every run copied exactly the
  expected rows into `chuds` (checked with `count(*)` before and after); bench rows were deleted
  afterwards.

### Results: full process (csv vs xlsx `InMemory` vs xlsx `Streaming`)

Medians of three runs. "Above idle" is the median of each run's run peak minus its own idle.

| Profile | Path / strategy | Upload file | Idle | Upload peak | Run peak | Above idle | Upload | Ingest | Total | Rows/s (ingest) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| strings-heavy | csv upload (no libxcsv) | 102.9 MB | 22.3 MiB | 32.0 MiB | 40.2 MiB | 17.9 MiB | 5.74 s | 1.97 s | 7.71 s | ~25.4k |
|  | xlsx, libxcsv 0.3.0 `InMemory` | 2.3 MB | 22.2 MiB | 31.1 MiB | 234.7 MiB | 212.5 MiB | 0.35 s | 5.83 s | 6.19 s | ~8.6k |
|  | xlsx, libxcsv 0.3.0 `Streaming` | 2.3 MB | 22.3 MiB | 30.2 MiB | **36.1 MiB** | **13.8 MiB** | 0.34 s | 5.30 s | 5.70 s | ~9.4k |
| strings-heavy, random refs | csv upload (no libxcsv) | 102.9 MB | 22.3 MiB | 30.3 MiB | 41.3 MiB | 19.0 MiB | 5.38 s | 1.96 s | 7.57 s | ~25.5k |
|  | xlsx, libxcsv 0.3.0 `InMemory` | 2.5 MB | 22.2 MiB | 30.5 MiB | 235.1 MiB | 215.8 MiB | 0.36 s | 5.57 s | 5.93 s | ~9.0k |
|  | xlsx, libxcsv 0.3.0 `Streaming` | 2.5 MB | 22.3 MiB | 30.3 MiB | **36.1 MiB** | **13.9 MiB** | 0.33 s | 5.59 s | 5.92 s | ~8.9k |
| many-small | csv upload (no libxcsv) | 35.2 MB | 22.3 MiB | 32.3 MiB | 39.8 MiB | 17.6 MiB | 2.27 s | 0.80 s | 3.02 s | ~250.0k |
|  | xlsx, libxcsv 0.3.0 `InMemory` | 9.0 MB | 22.2 MiB | 30.4 MiB | 99.7 MiB | 80.5 MiB | 0.65 s | 2.60 s | 3.25 s | ~76.9k |
|  | xlsx, libxcsv 0.3.0 `Streaming` | 9.0 MB | 17.3 MiB | 26.5 MiB | **43.6 MiB** | **26.3 MiB** | 0.76 s | 3.12 s | 3.87 s | ~64.1k |
| many-small, random refs | csv upload (no libxcsv) | 35.2 MB | 17.5 MiB | 25.4 MiB | 40.3 MiB | 23.7 MiB | 2.46 s | 1.01 s | 3.79 s | ~198.0k |
|  | xlsx, libxcsv 0.3.0 `InMemory` | 14.1 MB | 22.2 MiB | 30.2 MiB | 96.4 MiB | 74.2 MiB | 1.43 s | 5.00 s | 6.43 s | ~40.0k |
|  | xlsx, libxcsv 0.3.0 `Streaming` | 14.1 MB | 19.8 MiB | 25.8 MiB | **41.8 MiB** | **21.8 MiB** | 1.20 s | 3.76 s | 4.97 s | ~53.2k |

### Results: libxcsv conversion alone

The exact same workbooks through libxcsv 0.3.0's `bench_convert` example: conversion only, output
discarded, no network. Peak RSS from `/usr/bin/time -l` (whole process). Medians of three runs.

| Profile | `InMemory` | `Streaming` |
| --- | --- | --- |
| strings-heavy | 0.30 s / 208.8 MB | 0.46 s / **7.9 MB** |
| strings-heavy, random refs | 0.31 s / 208.8 MB | 0.43 s / **7.9 MB** |
| many-small | 1.22 s / 61.6 MB | 1.23 s / **12.7 MB** |
| many-small, random refs | 1.60 s / 61.6 MB | 2.78 s / **12.7 MB** |

### Findings

- **With `Streaming`, an xlsx ingest costs the same memory as ingesting its CSV directly.** Run
  peaks: strings-heavy 36.1 MiB (xlsx `Streaming`) vs 40.2 MiB (csv); many-small 43.6 MiB vs
  39.8 MiB. `InMemory` adds the table on top: 234.7 MiB for strings-heavy (~195 MiB more than
  csv) and 99.7 MiB for many-small. The streaming peak depends on how many strings there are
  (4 bytes each, so 1M strings is a 4 MB index), never on how large they are.
- **The upload phase is the same for every path** (25–32 MiB peak). The strategy only matters
  once conversion starts.
- **Between the two strategies, the timing differences are within this setup's noise.** The same
  configuration varied a lot between batches: many-small with random refs in `InMemory` took a
  median 2.74 s in the first batch and 5.00 s in the second (see [Raw runs](#raw-runs)). Memory
  was stable across runs and batches; only the memory result is solid here. The libxcsv-alone
  numbers, with no network involved, show the real conversion cost of `Streaming`: none for
  strided access, ~1.5x for 1 KiB strings, ~1.7x for random refs to tiny strings.
- **Over the whole process, conversion is not the bottleneck.** An xlsx ingest also writes the
  full converted CSV back to blob storage (the tee), which the csv path doesn't. strings-heavy
  tees 103 MB through the port-forward at ~18–19 MB/s, the same rate the csv path uploads at
  (103 MB in ~5.7 s). So a small xlsx upload plus a slow ingest roughly cancels out a large csv
  upload plus a fast ingest: strings-heavy totals 5.7–6.2 s as xlsx vs 7.7 s as csv; many-small
  totals 3.3–3.9 s as xlsx vs 3.0 s as csv.
- **The spill file lives in the OS page cache, not in the process.** Those pages are reclaimable
  under memory pressure and don't count toward process RSS, unless the temp directory is
  RAM-backed (`tmpfs`, common for `/tmp` in containers). Then the spilled strings count against
  the pod's memory again and the saving disappears. Check the pod's `/tmp` before relying on these
  numbers in k3s; libxcsv's `SpillFile::new_in(dir)` points the spill at a disk-backed volume.

### Raw runs

Every run behind the tables above, in run order. RSS in KiB, times in seconds.

<details>
<summary>Full process, second batch (canonical): 36 runs, csv / <code>InMemory</code> / <code>Streaming</code>, per-phase peaks</summary>

| Profile | Path / strategy | Run | Idle KiB | Upload peak KiB | Ingest peak KiB | Upload s | Ingest s | Rows | Copied |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| strings-heavy | csv upload (no libxcsv) | 1 | 22,800 | 26,944 | 41,136 | 5.72 | 1.74 | 50,000 | 50,000 |
| strings-heavy | csv upload (no libxcsv) | 2 | 22,816 | 33,072 | 42,976 | 5.74 | 1.97 | 50,000 | 50,000 |
| strings-heavy | csv upload (no libxcsv) | 3 | 22,816 | 32,720 | 40,688 | 6.15 | 2.31 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `InMemory` | 1 | 22,768 | 30,832 | 240,352 | 0.35 | 5.98 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `InMemory` | 2 | 22,752 | 31,840 | 238,224 | 0.22 | 4.99 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `InMemory` | 3 | 22,752 | 32,192 | 242,432 | 0.36 | 5.83 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `Streaming` | 1 | 22,816 | 30,464 | 35,760 | 0.34 | 5.16 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `Streaming` | 2 | 22,816 | 30,928 | 39,232 | 0.40 | 5.30 | 50,000 | 50,000 |
| strings-heavy | xlsx, libxcsv 0.3.0 `Streaming` | 3 | 22,832 | 32,160 | 36,960 | 0.33 | 5.48 | 50,000 | 50,000 |
| strings-heavy, random refs | csv upload (no libxcsv) | 1 | 22,848 | 31,040 | 40,912 | 5.72 | 1.96 | 50,000 | 50,000 |
| strings-heavy, random refs | csv upload (no libxcsv) | 2 | 22,800 | 32,240 | 42,304 | 5.38 | 1.95 | 50,000 | 50,000 |
| strings-heavy, random refs | csv upload (no libxcsv) | 3 | 17,280 | 26,848 | 43,248 | 5.16 | 2.41 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 1 | 19,792 | 28,960 | 240,752 | 0.58 | 4.73 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 2 | 22,752 | 32,096 | 248,048 | 0.31 | 5.80 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 3 | 22,752 | 31,280 | 239,072 | 0.36 | 5.57 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 1 | 22,800 | 31,056 | 36,960 | 0.33 | 5.59 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 2 | 22,816 | 31,280 | 37,072 | 0.33 | 5.07 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 3 | 15,600 | 24,720 | 36,656 | 0.55 | 6.00 | 50,000 | 50,000 |
| many-small | csv upload (no libxcsv) | 1 | 22,816 | 33,072 | 39,984 | 1.87 | 0.80 | 200,000 | 200,000 |
| many-small | csv upload (no libxcsv) | 2 | 22,800 | 33,264 | 41,760 | 2.43 | 0.81 | 200,000 | 200,000 |
| many-small | csv upload (no libxcsv) | 3 | 22,800 | 29,584 | 40,800 | 2.27 | 0.75 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `InMemory` | 1 | 19,632 | 31,136 | 102,064 | 0.55 | 2.40 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `InMemory` | 2 | 22,768 | 32,032 | 112,384 | 0.65 | 2.60 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `InMemory` | 3 | 22,768 | 26,656 | 90,912 | 0.68 | 2.72 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `Streaming` | 1 | 22,816 | 27,104 | 42,576 | 0.76 | 2.51 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `Streaming` | 2 | 17,696 | 27,872 | 44,672 | 0.75 | 3.12 | 200,000 | 200,000 |
| many-small | xlsx, libxcsv 0.3.0 `Streaming` | 3 | 16,208 | 25,120 | 45,600 | 1.09 | 3.43 | 200,000 | 200,000 |
| many-small, random refs | csv upload (no libxcsv) | 1 | 14,832 | 25,264 | 41,312 | 2.88 | 0.91 | 200,000 | 200,000 |
| many-small, random refs | csv upload (no libxcsv) | 2 | 17,936 | 26,032 | 42,208 | 2.46 | 1.01 | 200,000 | 200,000 |
| many-small, random refs | csv upload (no libxcsv) | 3 | 22,800 | 30,656 | 35,616 | 2.37 | 1.85 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 1 | 22,768 | 30,944 | 98,720 | 1.29 | 4.05 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 2 | 22,816 | 32,512 | 104,432 | 1.43 | 5.00 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `InMemory` | 3 | 17,584 | 25,264 | 93,424 | 1.61 | 5.24 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 1 | 17,504 | 25,936 | 42,832 | 1.32 | 3.65 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 2 | 20,256 | 26,448 | 42,560 | 1.20 | 3.76 | 200,000 | 200,000 |
| many-small, random refs | xlsx, libxcsv 0.3.0 `Streaming` | 3 | 22,816 | 26,768 | 43,952 | 1.18 | 4.02 | 200,000 | 200,000 |

</details>

<details>
<summary>Full process, first batch: 24 runs, <code>InMemory</code> / <code>Streaming</code>, run peak only</summary>

The first batch recorded one peak per run (upload + ingest together), shown here as the ingest
peak; it had no csv baseline.

| Profile | Path / strategy | Run | Idle KiB | Upload peak KiB | Ingest peak KiB | Upload s | Ingest s | Rows | Copied |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| strings-heavy | xlsx, `InMemory` | 1 | 22,768 | — | 242,704 | 0.81 | 4.83 | 50,000 | 50,000 |
| strings-heavy | xlsx, `InMemory` | 2 | 22,752 | — | 248,576 | 0.31 | 4.55 | 50,000 | 50,000 |
| strings-heavy | xlsx, `InMemory` | 3 | 22,768 | — | 250,448 | 0.30 | 4.80 | 50,000 | 50,000 |
| strings-heavy | xlsx, `Streaming` | 1 | 22,832 | — | 45,104 | 0.41 | 4.83 | 50,000 | 50,000 |
| strings-heavy | xlsx, `Streaming` | 2 | 22,800 | — | 46,192 | 0.36 | 4.61 | 50,000 | 50,000 |
| strings-heavy | xlsx, `Streaming` | 3 | 22,832 | — | 46,256 | 0.26 | 5.20 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `InMemory` | 1 | 22,768 | — | 249,856 | 0.32 | 4.88 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `InMemory` | 2 | 22,768 | — | 248,080 | 0.53 | 4.77 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `InMemory` | 3 | 22,752 | — | 248,384 | 0.55 | 5.19 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `Streaming` | 1 | 22,800 | — | 46,512 | 0.33 | 4.70 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `Streaming` | 2 | 22,816 | — | 38,560 | 0.33 | 5.10 | 50,000 | 50,000 |
| strings-heavy, random refs | xlsx, `Streaming` | 3 | 22,848 | — | 36,656 | 0.49 | 5.13 | 50,000 | 50,000 |
| many-small | xlsx, `InMemory` | 1 | 18,432 | — | 93,312 | 0.75 | 2.46 | 200,000 | 200,000 |
| many-small | xlsx, `InMemory` | 2 | 22,768 | — | 91,424 | 0.64 | 2.68 | 200,000 | 200,000 |
| many-small | xlsx, `InMemory` | 3 | 22,752 | — | 98,144 | 0.70 | 2.71 | 200,000 | 200,000 |
| many-small | xlsx, `Streaming` | 1 | 22,800 | — | 44,848 | 0.76 | 2.51 | 200,000 | 200,000 |
| many-small | xlsx, `Streaming` | 2 | 22,832 | — | 43,920 | 0.61 | 2.70 | 200,000 | 200,000 |
| many-small | xlsx, `Streaming` | 3 | 22,832 | — | 44,256 | 0.68 | 2.46 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `InMemory` | 1 | 17,728 | — | 93,760 | 1.13 | 2.74 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `InMemory` | 2 | 22,768 | — | 99,520 | 1.12 | 2.54 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `InMemory` | 3 | 22,752 | — | 97,040 | 0.84 | 3.14 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `Streaming` | 1 | 22,800 | — | 43,600 | 1.07 | 3.26 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `Streaming` | 2 | 22,832 | — | 43,520 | 1.11 | 3.29 | 200,000 | 200,000 |
| many-small, random refs | xlsx, `Streaming` | 3 | 22,800 | — | 43,088 | 1.14 | 3.21 | 200,000 | 200,000 |

</details>

<details>
<summary>libxcsv alone: 24 runs (elapsed / peak RSS)</summary>

| Profile | Strategy | Run 1 | Run 2 | Run 3 |
| --- | --- | --- | --- | --- |
| strings-heavy | `InMemory` | 0.36 s / 208.7 MB | 0.30 s / 208.9 MB | 0.30 s / 208.8 MB |
| strings-heavy | `Streaming` | 0.53 s / 7.9 MB | 0.46 s / 7.9 MB | 0.44 s / 7.9 MB |
| strings-heavy, random refs | `InMemory` | 0.32 s / 208.8 MB | 0.30 s / 208.9 MB | 0.31 s / 208.8 MB |
| strings-heavy, random refs | `Streaming` | 0.42 s / 7.9 MB | 0.45 s / 7.9 MB | 0.43 s / 7.9 MB |
| many-small | `InMemory` | 1.18 s / 61.6 MB | 1.25 s / 61.6 MB | 1.22 s / 61.6 MB |
| many-small | `Streaming` | 1.23 s / 12.7 MB | 1.19 s / 12.7 MB | 1.24 s / 12.7 MB |
| many-small, random refs | `InMemory` | 1.54 s / 61.6 MB | 1.60 s / 61.6 MB | 1.83 s / 61.5 MB |
| many-small, random refs | `Streaming` | 2.74 s / 12.7 MB | 2.81 s / 13.2 MB | 2.78 s / 12.7 MB |

</details>

## Caveats and limits

- **The converted csv blob commits before the COPY outcome is known.** If the COPY fails, the
  converted CSV is still committed (it is valid data — a cache of the conversion, not an ingest
  side effect that needs rolling back). An aborted conversion leaves uncommitted blocks for the
  service to garbage-collect, same as abandoned uploads.
- **Run status is in-memory.** `task::background` + a process-local registry: a restart loses
  history and in-flight work. The queue is the production path when that matters (the doc's
  warning about background work applies verbatim).
- **libxcsv's shared strings are spilled to a temp file** (`SharedStringsMode::Streaming`). Memory
  still grows with the *number* of unique strings (4 bytes each), not their size. The spill goes
  to the system temp directory; if that is `tmpfs` in a pod, the saving disappears (see the
  shared-strings findings above).
- **Same 12.5 GiB ceiling per blob** as the upload path (50,000 × 256 KiB blocks).
- **tokio channels have no rendezvous mode** — capacity 1 is the smallest buffer, used where
  ingestr used a rendezvous.
- **Chuds is a stand-in table.** The job payload's column mapping drives the COPY column list;
  Postgres validates targets (an unknown column fails the COPY and rolls back — covered by a test).

## Optimization paths (later)

In rough order of value. The theme: today the pipeline is *bounded*-alloc, not *zero*-alloc —
steady-state still allocates per row/chunk, and mimalloc turns that churn into transient RSS.

1. **Move row encoding onto the parser thread.** The parser owns the record; `transform::encode_row`
   could run there and the record channel would carry finished COPY text lines (`Bytes`) instead of
   cloned `ByteRecord`s. Removes the per-row clone *and* one memcpy per row, and the async side
   reduces to flushing bytes into COPY. The header message would carry the resolved mapping.
2. **A record/chunk ring instead of clone-per-row.** A fixed pool of `cap + 1` reusable
   `ByteRecord`s that the parser refills and the consumer returns — bounded, zero steady-state
   allocation, no channel type changes.
3. **Two-slot ring for staged blocks** (from the upload doc's "how close to zero-alloc" section):
   recycle the 256 KiB slot buffers between in-flight `PutBlock` requests instead of one
   allocation per block; also generates block ids at commit time and drops the `staged` vector.
4. **Zero-copy pump.** The csv pump currently `Bytes::copy_from_slice`s each 256 KiB range out of
   the blocking reader. An async range-download stream (like ingestr's) could hand the response
   body's own `Bytes` to the parser via a ring-backed `Read` — no copies on the csv path.
5. **Allocator policy as a deployment knob.** `MIMALLOC_PURGE_DELAY=0` measured **119 MiB vs
   140 MiB** peak on the same run — decide the default per environment (purge eagerly in
   memory-constrained pods, lazily for throughput).
6. **Tune libxcsv's buffers** for the xlsx path (3 × 256 KiB defaults → 64 KiB) if RSS matters more
   than conversion throughput. The shared-string table already streams; its remaining cost is the
   4-byte-per-string index (see caveats).
7. **Pick the shared-string spill location per deployment.** In pods with a `tmpfs` `/tmp`, install
   a `StreamingSharedStrings` built on `SpillFile::new_in(<disk-backed volume>)` via
   `Workbook::with_shared_strings` so the spill stays out of the pod's memory.

## Reproducing

```sh
cargo build --release && target/release/laravel-rs &    # .env → Azurite + Postgres
PID=$(pgrep -x laravel-rs | head -1)

# peak sampler for a phase (write running max to a file)
( max=0; while [ -f /tmp/sampling ]; do rss=$(ps -o rss= -p $PID) || break
    [ "${rss:-0}" -gt "$max" ] && max=$rss; sleep 0.1; done; echo $max > /tmp/peak ) &

# 1. upload — returns the blob path
dd if=/dev/urandom of=big.bin bs=1M count=146        # or generate a real csv
curl -F "file=@big.csv;type=text/csv" "http://127.0.0.1:8000/api/upload/contract-42?type=csv"

# 2. ingest — returns 202 + ingest id, worker runs in the background
curl -s -X POST -H 'Content-Type: application/json' -d '{
  "blob": "<blob path from step 1>",
  "job": {
    "tenantId": "t", "fileUploadId": "u", "fileId": "f",
    "targetTable": "chuds", "entityTargetColumns": ["name"],
    "columns": [{ "source": "name", "target": "name" }]
  }
}' http://127.0.0.1:8000/api/ingest

# 3. poll
curl http://127.0.0.1:8000/api/ingest/<ingest_id>     # NDJSON tail + status + stats
```

The e2e suite covers the whole flow against Azurite and a real Postgres:

```sh
cargo test --test ingest        # csv + xlsx + failure paths, asserts chuds rows
```

## Reproducing the shared-string bench

```sh
# Workbooks, from a libxcsv checkout (0.3.0)
cargo build --release --examples
G=target/release/examples/gen_xlsx
$G --rows 50000  --cols 4 --strings 200000  --cell-bytes 1024 --string-every 2 [--random-refs] --out strings-heavy.xlsx
$G --rows 200000 --cols 8 --strings 1000000 --cell-bytes 24   --string-every 1 [--random-refs] --out many-small.xlsx

# libxcsv alone, same workbooks
/usr/bin/time -l target/release/examples/bench_convert strings-heavy.xlsx [--stream]

# Full pipeline: Azurite + Postgres from the k3s development namespace
colima start k3s
kubectl -n development port-forward svc/azurite 9991:10000 &
kubectl -n development port-forward svc/postgres 5432:5432 &
cargo build --release && target/release/laravel-rs serve

# csv baseline: the workbook's own converted csv, uploaded with ?type=csv
target/release/xcsv strings-heavy.xlsx export -o strings-heavy-csv/   # from the libxcsv checkout
```

The workbook's header row is its first shared strings (`str_00000000_aaaa…`), so the ingest job
maps that exact header text to `name`: column 0 for many-small, column 1 (numeric) for
strings-heavy. Then upload, ingest and poll as in [Reproducing](#reproducing), with a fresh server
per run: read RSS once before the upload (idle), keep the max during the upload (upload peak), and
keep the max until the ingest completes (run peak). To measure `InMemory`, change
`shared_strings` in `pg_copy::Config::defaults` and rebuild.
