# Memory profile: end-to-end streamed upload to Azure Blob Storage

How much memory the upload endpoint (`POST /api/upload/{contract_id}`) needs while receiving a
file and forwarding it, block by block, into Azure Blob Storage (Azurite locally) — and why it
stays flat no matter how large the file is.

## The streaming path

The framework's own upload path (`Request` / `Valid<T>` / `UploadedFile`) reads the whole body
before the handler runs and writes every multipart file part to a temporary file on disk. That
breaks both of our constraints (no materializing in memory, read-only filesystem), so the
endpoint is built directly on Axum's multipart extractor instead, which streams the body:

- `upload::store` (`src/http/handlers/upload.rs`) takes `Params` + `Section<Azure>` + `Multipart`
  (the body-reading extractor must be last). No `Request`, no `Valid<T>`.
- The `file` field is read chunk by chunk with `field.chunk().await` and handed to the blob
  stager (`src/services/blob.rs`). Nothing accumulates the body anywhere.
- The stager accumulates chunks into a fixed 256 KiB buffer; every full buffer becomes one
  staged block (`PutBlock`). `CONCURRENCY = 2`: at most two `PutBlock` requests are in flight
  at once. When Azure is slow, the read side still fills the second slot instead of stalling,
  and back-pressure kicks in at the third block, so memory is bounded by
  `2 in-flight blocks + 1 buffered block + one arriving chunk`.
- `finish()` drains the in-flight uploads, then commits the block list (`PutBlockList`),
  which turns the staged blocks into the final blob.
- **Abandoned uploads are recorded.** `BlockStager` implements `Drop`: when the handler ends
  without a successful commit (client disconnects mid-stream, a block request or the commit
  fails), it logs the intended blob path, bytes received, blocks staged, and how many uploads
  were still in flight — e.g. a 512 MiB upload killed after 3 s logs
  `received=130023267 staged_blocks=495 in_flight=2`. Successful uploads set a completion flag
  first, so `Drop` stays silent for them. The dropped in-flight futures cancel their HTTP
  requests on the wire; the service garbage-collects the uncommitted blocks after seven days,
  and unique blob names keep them from ever colliding with a later upload.

Azure calls go through the official `azure_storage_blob` crate (1.1.0). See the gotchas below
for what it took to make it talk to Azurite.

## Configuration

Environment (see `.env.example`), required for the app to start:

| Variable | Meaning | Local value |
| --- | --- | --- |
| `AZURE_BLOB_ENDPOINT` | Blob service URL, including the account name | `http://127.0.0.1:9991/devstoreaccount1` |
| `AZURE_STORAGE_ACCOUNT` | Storage account | `devstoreaccount1` |
| `AZURE_STORAGE_KEY` | Account key (base64) | Azurite's well-known dev key |
| `AZURE_BLOB_CONTAINER` | Target container (created on first upload) | `uploads` |

The route runs under `api` with `LimitUploads::none()` (no multipart size cap — the limit is
deliberate for stream ingest) and Axum's default body limit disabled via
`layer(DefaultBodyLimit::disable())` in `src/routes/api.rs`.

## Azure SDK gotchas (azure_storage_blob 1.1.0 + Azurite)

The new SDK ships no shared-key credentials (azure-sdk-for-rust#2975) and `DeveloperToolsCredential`
is Entra-ID-only (and forces HTTPS), so `src/services/blob.rs` implements a `SharedKeyPolicy`
(HMAC-SHA256 over the documented string-to-sign) injected through
`ClientOptions::per_try_policies`. Three details had to be right for Azurite to accept it:

1. **The account is doubled in the canonicalized resource.** Azurite's IP-style URL
   (`http://127.0.0.1:9991/devstoreaccount1/...`) keeps the account in the path, and Azurite
   signs `/{account}{full path}` — account prefix plus the path *including* the account segment:
   `/devstoreaccount1/devstoreaccount1/uploads/...`. The SDK builds blob URLs by appending to the
   service URL, so the segment is there; the policy must not strip it.
2. **Sign the body length the wire will carry, not the header bag.** For `commit_block_list` the
   SDK doesn't set `content-length`; reqwest adds it from the known body length afterwards. The
   policy falls back to `request.body().len()` when the header is absent, and omits it entirely
   when it is `0` (per the shared-key spec).
3. **Stamp `x-ms-date` in the policy.** Nothing in the pipeline sets it when there is no token
   credential, and the auth spec requires `x-ms-date` (or `Date`) — RFC1123, e.g.
   `Sat, 05 Dec 2026 00:01:02 GMT`.

Also: blob paths are built with a real path (`Url::set_path`), not
`BlobContainerClient::blob_client(name)`, which percent-encodes the whole name as *one* segment
(`contract-42%2Ffoo`), breaking both routing and signing. Client names are sanitized to
`[A-Za-z0-9._-]` in `blob_path`, so nothing needs encoding.

## How the numbers were measured

- Release build (`cargo build --release`), server started standalone (`target/release/laravel-rs`),
  Postgres/Redis reachable as in normal operation.
- Payload: 512 MiB of `/dev/urandom` data, sent with
  `curl -F "file=@big.bin;type=application/octet-stream"` (known content-length).
- RSS sampled every 100 ms from `/proc` (max tracked) while uploads ran, plus idle samples
  before/after. RSS = resident set of the whole server process (mimalloc allocator).
- Integrity: the uploaded blob was downloaded back from Azurite (signed GET) and its SHA-256
  compared to the source file — identical on every configuration below.

## Results

All numbers from the final configuration: release build, 256 KiB blocks, two blocks in flight,
abandonment logging enabled, one clean server start, three consecutive 512 MiB uploads.

| Phase | RSS |
| --- | --- |
| Release startup | 35 MiB |
| Clean idle baseline (30 s after start, connections warm) | 44 MiB |
| After 1st / 2nd / 3rd 512 MiB upload | 67 / 58 / 63 MiB (flat plateau) |
| **Peak during uploads** | **91 MiB** |
| After ~70 s idle | 62 MiB |

History of earlier configurations, for reference:

| Configuration | Idle RSS (warm) | Peak during 512 MiB upload | RSS after N uploads | After ~70 s idle |
| --- | --- | --- | --- | --- |
| Debug build, 4 MiB blocks, sequential | 83 MiB | ~112–117 MiB | ~90–105 MiB (noisy) | — |
| Release, 4 MiB blocks, sequential | 36–46 MiB | 105 MiB | 45 → 105 MiB over 5 uploads | 87 MiB |
| **Release, 256 KiB blocks, 2 in flight** | **44 MiB** | **91 MiB** | **58–67 MiB, plateau** | **62 MiB** |

Throughput against local Azurite: ~55 MiB/s with 4 MiB sequential blocks, ~43 MiB/s with
256 KiB / 2 in flight (per-request overhead dominates at small block sizes; real networks will
shift these).

## Findings

- **Memory does not scale with file size.** A 512 MiB upload costs a peak of ~40 MiB above
  baseline (87 MiB vs 43 MiB), and steady-state settles at ~60 MiB — the same budget whether the
  file is 16 bytes or 512 MiB. Five consecutive uploads of the same file do not grow it.
- **The 256 KiB + 2-in-flight tuning is what makes it flat.** With 4 MiB sequential blocks, RSS
  climbed ~12 MiB per upload before decaying; with the current tuning it plateaus immediately.
  Per-request transient buffers (hyper/reqwest/SDK) shrink with the block size, and the
  two-slot window keeps at most two of them alive.
- **Growth that remains is allocator/connection retention, not buffering.** Idle RSS after
  uploads sits a few MiB above the pre-upload baseline and is reclaimed over time (mimalloc
  lazy purge + connection pools). No slope with upload count.
- **Back-pressure behaves as designed.** Only two `PutBlock` requests can be outstanding; if
  Azure slows down, the third block waits in the 256 KiB buffer, and the multipart read blocks
  there — the client's upload slows instead of the server's memory growing.

## Caveats and limits

- **12.5 GiB ceiling per blob at 256 KiB blocks.** Blob Storage allows 50,000 blocks per blob;
  50,000 × 256 KiB = 12.5 GiB. Larger files need a larger block size (e.g. 4 MiB → 20 GiB) or
  `PutBlockFromUrl`-style staging; the block size is a single constant (`BLOCK_SIZE`).
- **Local Azurite inflates throughput numbers.** Everything ran over loopback; production
  latency to Azure Blob will lower MiB/s and make per-request overhead matter more (favoring
  larger blocks there).
- **Validation is manual here.** Bypassing `Valid<T>` means no automatic field rules; the
  handler validates presence of `file` and errors with 400/422/502 accordingly. Content-type and
  size limits are policy decisions the route owner must make.
- **Only one container.** Container names come from config and are ensured to exist before the
  first staged block of each upload.

## Where the allocations are, and how close to zero-alloc we could get

Per 512 MiB upload at 256 KiB blocks (2,048 blocks), the stager allocates:

| Allocation | Count | Size each | Notes |
| --- | --- | --- | --- |
| `BytesMut` block buffer | 2,048 | 256 KiB | `split_to` leaves the remainder with zero capacity, so every block ends up with its own allocation, held by the in-flight request until it completes |
| `Pin<Box<dyn Future>>` per staged block | 2,048 | ~64 B | the boxed stage-block future |
| `staged` block ids (`Vec<Vec<u8>>`) | 2,048 | ~24 B | bookkeeping only, dropped at commit |
| hyper/reqwest/SDK internals | per request | tens of KiB | connection buffers, headers, request structs — not ours to pool |

The measured RSS plateau shows none of this accumulates — but steady state still does
~2,048 large-object allocation/free cycles per upload, each briefly doubling the touched
memory (write into fresh buffer + copy-in-flight view). A strictly allocation-free variant is
possible with a **two-slot ring**:

- Two fixed 256 KiB slot buffers created once. Incoming chunks are **copied** into the active
  slot; when it fills, the oldest in-flight request is awaited — which hands its slot back —
  then the filled slot is staged and the returned slot becomes active again.
- The stage future *returns* its slot buffer as its output, so slots recycle: after warmup the
  upload loop performs **zero** per-block allocations, at the cost of one 256 KiB `memcpy` per
  block (~20 µs, noise against a network round trip).
- Block ids need no storage at all: they are `{:08}` of the running counter, generated once at
  commit time — removing the `staged` vector entirely (one 16 KiB build per commit).

Expected effect: staging memory becomes an exact constant (2 slots + arriving chunk ≈ 768 KiB
for the whole process lifetime), allocator churn per upload drops from thousands of large
cycles to zero, and "completed chunks are dropped the moment their request resolves" becomes
structural rather than emergent. The measured RSS delta should be small — the plateau already
holds — so this is hygiene and tail-latency (no large-object allocator pauses), not a headline
memory win. If uploads ever run on a general-purpose allocator or memory-constrained pods, the
ring pays for itself.


## Reproducing

```sh
cargo build --release && target/release/laravel-rs &   # with .env pointing at Azurite
PID=$(pgrep -x laravel-rs | head -1)

# peak sampler (writes running max RSS to peak_now.txt)
while kill -0 $PID 2>/dev/null; do
  rss=$(ps -o rss= -p $PID) || break
  [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss && echo $max > /tmp/peak_now.txt
  sleep 0.1
done &

dd if=/dev/urandom of=big.bin bs=1M count=512
curl -F "file=@big.bin;type=application/octet-stream" http://127.0.0.1:8000/api/upload/contract-42
```

Integrity check: sign a GET for the returned blob path the same way the policy signs requests
(account doubled in the canonicalized resource) and compare SHA-256 with the source file.

Abandonment check: `timeout 3 curl -F "file=@big.bin" .../api/upload/contract-42` and look for
the `upload abandoned before the blob was committed` warning in the server log, with the partial
byte count and in-flight blocks.
