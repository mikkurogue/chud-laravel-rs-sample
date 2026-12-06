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

## Results

| Phase | RSS | Throughput |
| --- | --- | --- |
| Release startup / idle | 47,832 KiB (46.7 MiB) | — |
| Upload 146 MiB csv → azure | **83,544 KiB (81.6 MiB)** | 36.1 MiB/s (3.9 s) |
| Ingest csv (146 MiB, 3.5M rows) | **139,704 KiB (136.4 MiB)** | **~769k rows/s** (4.6 s, ~30 MiB/s) |
| Ingest again on the same server | 146,384 KiB (+4.7% — plateau, no slope) | ~804k rows/s (4.3 s) |
| Ingest a 100 KiB csv (2,395 rows) | 68,572 KiB (67.0 MiB) | — |
| Ingest with `MIMALLOC_PURGE_DELAY=0` | **119,144 KiB (116.4 MiB)** | ~804k rows/s |
| xlsx end-to-end (upload + convert + tee + COPY, 300k rows) | **101,288 KiB (98.9 MiB)** | ~557k rows/s (0.5 s); 6.27 MB csv teed to the second blob |
| ~1 min idle after a big ingest | 111,176 KiB, still decaying | — |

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

## Caveats and limits

- **The converted csv blob commits before the COPY outcome is known.** If the COPY fails, the
  converted CSV is still committed (it is valid data — a cache of the conversion, not an ingest
  side effect that needs rolling back). An aborted conversion leaves uncommitted blocks for the
  service to garbage-collect, same as abandoned uploads.
- **Run status is in-memory.** `task::background` + a process-local registry: a restart loses
  history and in-flight work. The queue is the production path when that matters (the doc's
  warning about background work applies verbatim).
- **libxcsv's shared-string table is held in memory** (`InMemorySharedStrings`). It is bounded per
  entry by libxcsv's limits but grows with the workbook's unique strings; libxcsv accepts a custom
  `SharedStringResolver` if that ever needs to stream.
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
   than conversion throughput; the shared-string resolver is the one table that grows with the
   workbook (see caveats).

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
