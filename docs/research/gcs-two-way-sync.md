---
search:
  exclude: true
---

# Lightweight GCS two-way delta sync for offline HPC and a low-resource VM

This note evaluates how to sync a paper store and its metadata across three environments using Google Cloud Storage (GCS) as the sole shared backend, with no hosted database server: an offline CPU HPC cluster (internet on the login node only, compute restricted to compute nodes, shared filesystem mounted on both), optional internet-enabled batch Slurm cluster workers, and a low-resource LIMS server VM running Docker Compose.

Every factual claim carries an evidence tag: **read** (verified directly in official documentation or repository source files) or **inferred** (derived from those primary facts, including cost arithmetic and architectural trade-offs). No live cluster or cloud benchmarks were run for this note.

## Recommendation summary

Use a **split-plane hub-and-inbox protocol** over GCS instead of `rclone bisync` or a full local mirror on the LIMS server VM (**inferred**):

| Concern | Recommended design | Why |
| --- | --- | --- |
| Multi-writer coordination | Append-only per-site inbox prefixes (`inbox/<site>/<batch_id>/`) finalized by `_READY.json` with `ifGenerationMatch=0`, compacted by one canonical compactor that flips `current/head.json` via `ifGenerationMatch=<expected_gen>` | Eliminates `rclone bisync` file-level Parquet conflicts, avoids GCS's 1-write/sec per-object limit, and closes the single-writer TOCTOU race in `liulab-data` (**inferred**). |
| Control plane vs data plane | Python `google-cloud-storage` client for preconditions, conditional GETs, and signed URLs; `rclone copy --files-from-raw --no-traverse` for bulk object movement | `rclone`'s GCS backend does not expose `ifGenerationMatch` flags (**read**), while `--files-from-raw --no-traverse` avoids bucket-wide listings (**read**). |
| Authentication | Least-privilege Service Account JSON keys scoped with GCS IAM Conditions (or GCE attached service account with `env_auth` if the LIMS VM runs on GCP) | Replaces daily-expiring human OAuth sessions (1 to 24 hour reauthentication window) with unattended 1-hour auto-refreshed tokens (**read**). |
| LIMS server VM footprint | Metadata-only local store (tens to a few hundred MB) plus short-lived GCS V4 signed URLs (5 to 15 minutes) for PDFs, figures, and supplements | Keeps Gunicorn's 8 worker threads free, avoids a ~0.5 TB disk mirror, and cuts egress from $60 to $115 per full restore down to ~$1 to $2 per month (**inferred**). |
| Offline CPU HPC cluster | Three-phase split: login node pulls explicit delta lists to shared storage, Slurm compute job runs all merges and indexing offline, login node pushes explicit outputs and executes one CAS commit | Satisfies the login-node no-compute rule and compute-node no-internet constraint without a distributed lock (**inferred**). |

## 1. GCS mechanisms for safe async multi-writer sync

### 1.1 Object preconditions, consistency, and rate limits

GCS provides four core guarantees that enable atomic coordination without a database server:

- **Strong global consistency.** GCS guarantees strong global consistency for read-after-write, read-after-metadata-update, read-after-delete, and bucket or object listing (**read**, [GCS consistency](https://docs.cloud.google.com/storage/docs/consistency)). Once an upload or pointer flip returns HTTP 200, any reader at any site sees the new object immediately (**read**).
- **Atomic single-object compare-and-swap (CAS).** GCS request preconditions check an object's immutable `generation` (content version) or `metageneration` (metadata version) on the server before applying a write or delete (**read**, [GCS request preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions)):
  - `ifGenerationMatch=0` (JSON query parameter, or `x-goog-if-generation-match: 0` in the XML API) creates an object only if no live object exists at that path, returning `412 Precondition Failed` otherwise (**read**). This makes batch commit markers and lock-claim objects atomic create-if-absent operations (**inferred**).
  - `ifGenerationMatch=<expected_gen>` replaces or deletes an object only if its live generation still equals `<expected_gen>`, returning `412 Precondition Failed` on concurrent modification (**read**). This turns a single small JSON manifest pointer (`current/head.json`) into an optimistic lock-free CAS register (**inferred**).
  - `ifGenerationNotMatch=<local_gen>` on a read returns `304 Not Modified` when the object has not changed, letting polling sites check for new releases with near-zero transfer (**read**).
  - `ifMetagenerationMatch` guards metadata-only patches in the same way, returning `412 Precondition Failed` on mismatch (**read**).
- **Per-object mutation rate limit.** GCS caps writes and metadata updates to the **same object name** at **one write per second**; exceeding this limit triggers throttling errors such as `429 Too Many Requests` (**read**, [GCS quotas](https://docs.cloud.google.com/storage/quotas)). Because of this limit, sites must never append to or overwrite a single shared log or status object at high frequency; writers should create uniquely named immutable objects and only advance a single `current/head.json` pointer at compaction cadence (minutes to hours, never sub-second) (**inferred**).
- **Soft delete backstop.** GCS enables soft delete by default on supported buckets with a 7-day retention window, preventing permanent deletion and allowing object recovery during that period (**read**, [GCS soft delete](https://docs.cloud.google.com/storage/docs/soft-delete)).

### 1.2 Gap in the existing `liulab-data` GCS protocol

Reading `liulab-data`'s current GCS implementation (`src/labdata/_gcs.py`, `src/labdata/papers/copy.py`, ADR 0011, and ADR 0013) shows a strong single-writer foundation with two concrete gaps for multi-site sync:

1. **No server-side CAS on commit.** `_gcs.check()` compares the MD5 of `.copied-files.parquet` from `rclone lsjson` against the local copy record, then `_gcs.copy()` uploads changed files, top-level Parquet tables, deletes, `.copied-files.parquet`, and `paper-status.json` via `rclone copyto` (**read**, `liulab-data/src/labdata/_gcs.py`). Because `rclone`'s GCS backend does not expose `ifGenerationMatch` or `ifMetagenerationMatch` flags (**read**, [rclone GCS backend](https://rclone.org/googlecloudstorage/)), a time-of-check to time-of-use (TOCTOU) race exists between `_check()` and `_put()`: two concurrent sites can both pass the MD5 check, and the slower uploader silently overwrites the first site's tables and copy record (**inferred**).
2. **In-place table overwrites.** Uploading `papers.parquet`, `paper_info.parquet`, and `files.parquet` directly to fixed top-level paths means a reader fetching metadata mid-copy can observe a torn set of tables before `.copied-files.parquet` lands (**inferred**, from `_gcs._send` upload ordering in `liulab-data/src/labdata/_gcs.py`). Publishing immutable release snapshots under `releases/<release_id>/` and flipping a single `current/head.json` pointer with `ifGenerationMatch=<expected_gen>` fixes both tearing and the TOCTOU race (**inferred**).

### 1.3 Service account authentication and IAM prefix scoping

`liulab-data` currently relies on interactive user OAuth in `rclone`, which fails with `invalid_grant` or `expired or revoked` once the Google session expires (**read**, `liulab-data/src/labdata/_rclone.py` and `docs/how-to/store-gcs.md`). Google Cloud Session Control limits human OAuth sessions to 1 to 24 hours (default 16 hours) and forces interactive reauthentication via password, security key, or identity provider login (**read**, [Google Cloud session control](https://cloud.google.com/beyondcorp-enterprise/docs/securing-console-and-apis)). That model breaks unattended Slurm chains and VM cron jobs (**read**, `docs/how-to/papers-run.md`).

`rclone`'s GCS backend supports three non-interactive alternatives (**read**, [rclone GCS backend](https://rclone.org/googlecloudstorage/)):

| Auth mode | `rclone` setting / env var | Token lifecycle | Best fit |
| --- | --- | --- | --- |
| Service account JSON file | `service_account_file` / `RCLONE_GCS_SERVICE_ACCOUNT_FILE` | Automatically mints 1-hour access tokens locally with no interactive prompt (**read**) | External LIMS VM and HPC clusters without a cloud OIDC issuer (**inferred**). |
| Inline service account JSON | `service_account_credentials` / `RCLONE_GCS_SERVICE_ACCOUNT_CREDENTIALS` | Same automatic 1-hour refresh, stored in secret env var instead of a mounted file (**read**) | Containerized services that inject secrets via env files (**inferred**). |
| Runtime / ADC / Workload Identity (`env_auth`) | `env_auth = true` / `RCLONE_GCS_ENV_AUTH=true` | Reads `GOOGLE_APPLICATION_CREDENTIALS`, Workload Identity Federation config, or GCE instance metadata server (**read**) | GCP-hosted VMs (keyless attached service account) or CI runners with OIDC (**inferred**). |

**Limiting blast radius with IAM Conditions.** When a standalone VM or HPC cluster must hold a service account JSON key (`chmod 600`, stored outside git and rotated periodically), GCS IAM Conditions can confine each site's credentials to its own inbox prefix using Common Expression Language (CEL) (**read**, [GCS IAM Conditions](https://docs.cloud.google.com/storage/docs/access-control/iam-conditions)):

```cel
resource.type == 'storage.googleapis.com/Object' &&
resource.name.startsWith('projects/_/buckets/<bucket>/objects/inbox/<site>/')
```

Assigning each producer site `roles/storage.objectCreator` under that condition plus `roles/storage.objectViewer` on `current/` and `releases/` prevents a compromised producer key from modifying or deleting canonical data or another site's inbox (**inferred**). Only the canonical compactor service account holds write and delete rights on `releases/` and `current/head.json` (**inferred**).

### 1.4 Comparing `rclone bisync` vs append-only inbox prefixes and canonical compactor

| Dimension | `rclone bisync` | Append-only `inbox/<site>/<batch_id>/` + canonical compactor + `--files-from-raw --no-traverse` |
| --- | --- | --- |
| Multi-site topology (3+ sites) | Supports only two paths (`Path1` and `Path2`); 3+ sites require daisy-chained 2-way pairs through GCS, where overlapping runs race (**read**, [rclone bisync](https://rclone.org/bisync/); **inferred**). | Native N-writer, N-reader design; every site writes only under its own unique `<batch_id>` prefix (**inferred**). |
| Binary Parquet table updates | File-level conflict detection only; concurrent edits on `papers.parquet` or `files.parquet` create unmergeable `.conflict1` files or overwrite losers during `--resync` (**read**, [rclone bisync](https://rclone.org/bisync/); **inferred**). | Sites emit small row-level delta files (`delta.parquet` or `delta.jsonl`); the compactor deterministically merges rows by primary key and writes a new canonical snapshot (**inferred**). |
| Listing cost and RAM footprint | Lists both sides recursively on every run; `rclone` uses roughly 1 KB of RAM per listed object (500,000 files takes ~500 MB RAM and 500 Class A `objects.list` pages per scan) (**read**, [rclone bisync](https://rclone.org/bisync/), [rclone docs](https://rclone.org/docs/)). | `--files-from-raw` with `--no-traverse` skips destination directory traversal and touches only explicitly named paths; inbox scanning lists only tiny pending `_READY.json` prefixes (**read**, [rclone filtering](https://rclone.org/filtering/), [rclone docs](https://rclone.org/docs/#no-traverse); **inferred**). |
| State fragility and recovery | Depends on local prior listing files (`~/.cache/rclone/bisync`); lost cache or interrupted runs force `--resync` (default `--resync-mode path1`, which overwrites losers) (**read**, [rclone bisync](https://rclone.org/bisync/)). | All authoritative state lives in GCS (`current/head.json` plus immutable batches); any site recovers cleanly from scratch by reading `current/head.json` (**inferred**). |
| Accidental delete guard | Default `--max-delete` is 50%, ten times looser than `liulab-data`'s 5% guard (**read**, [rclone bisync](https://rclone.org/bisync/), `liulab-data/src/labdata/_gcs.py`). | Compactor enforces the existing 5% (or 1 file) delete limit before advancing `current/head.json`, never running mirror deletes (**read**, ADR 0011; **inferred**). |
| GCS S3-interop caveat | `rclone bisync` integration tests list `TestS3GCS` (S3 backend against GCS) under unfixable extended-filename issues; native `google cloud storage` backend is required (**read**, [rclone bisync limitations](https://rclone.org/bisync/#limitations)). | Uses native `google cloud storage` backend for bulk transfers and `google-cloud-storage` Python SDK for CAS control plane (**inferred**). |

**Recommended bucket layout** (**inferred**):

```text
gs://<bucket>/<store>/
  current/
    head.json                      # Small JSON pointer flipped via ifGenerationMatch
  releases/
    <release_id>/
      papers.parquet               # Canonical sorted metadata tables
      paper_info.parquet
      files.parquet
      catalog.sqlite               # Optional pre-built read-only FTS5 index for the LIMS VM
      manifest.parquet             # Complete object inventory (replaces .copied-files.parquet)
      delta-from-<prev>.txt        # Exact relative paths added/changed since previous release
  objects/
    <paper_prefix>/<file>          # Immutable content objects (or content-addressed blobs)
  inbox/
    <site>/<batch_id>/
      delta.jsonl                  # Row additions/updates (e.g., manual PDFs, tags, fetches)
      payload/<file>               # Newly fetched or uploaded files
      _READY.json                  # Written LAST with ifGenerationMatch=0
```

Because `objects/` holds immutable payloads (or versioned paths) and `releases/<release_id>/` is never modified after publication, readers can download metadata and payloads concurrently with a compaction run without ever seeing half-written tables (**inferred**). Garbage collection deletes objects unreferenced by the last N releases after a grace period, reusing `liulab-data`'s 5% delete safety cap (**inferred**).

## 2. LIMS server VM resource footprint and cost model

### 2.1 Existing LIMS VM service footprint

Reading `liulab-lims/deploy/compose.yaml` and `deploy/Caddyfile` shows five containers sharing one low-resource VM (**read**):

- `web`: Django behind Gunicorn (`--workers 2 --worker-class gthread --threads 4`), giving **8 concurrent request threads** total (**read**).
- `db`: PostgreSQL 18 (`postgres:18`) holding LIMS relational state (**read**).
- `feishu-events`: persistent Feishu event listener (**read**).
- `labllm-gateway`: LLM proxy sharing the `feishu-events` network namespace (**read**).
- `caddy`: Caddy 2 handling TLS termination, static assets, and `forward_auth` checks to `web:8000` for member-only static files (**read**).

### 2.2 Metadata-only + V4 signed URLs vs a ~0.5 TB local mirror

The paper store holds roughly 0.5 TB of files, dominated by supplementary files and figures (**read**, `liulab-data/docs/how-to/papers-run.md`). Mirroring that full payload on the LIMS VM forces a 1 TB block volume, bloats VM backups, and burns internet egress on every initial seed or disk rebuild (**inferred**).

Holding **metadata only** on the LIMS VM (tens to a few hundred MB for `papers.parquet`, `paper_info.parquet`, `files.parquet`, and an optional search index; `attempts.parquet` is job-internal and omitted on the VM) and serving full files via **GCS V4 signed URLs** solves all three bottlenecks (**inferred**):

- **Zero VM bandwidth and zero Gunicorn thread tie-up.** When an authenticated user requests a paper PDF or supplement, Django verifies access (matching the existing `forward_auth` security boundary in `Caddyfile`) and returns a `302 Found` redirect to a short-lived V4 signed URL (for example, 5 to 15 minutes; GCS allows up to 7 days / 604,800 seconds) (**read**, [GCS V4 signed URLs](https://docs.cloud.google.com/storage/docs/access-control/signed-urls); **inferred**). The browser downloads directly from `storage.googleapis.com` without holding one of Gunicorn's 8 threads (**inferred**).
- **Local signing vs `signBlob`.** With a read-only service account JSON key (`roles/storage.objectViewer` on `objects/`), `google-cloud-storage` signs V4 URLs locally using RSA with zero network round-trip (**read**, [GCS V4 signed URLs](https://docs.cloud.google.com/storage/docs/access-control/signed-urls)). Under keyless Workload Identity or an attached GCE service account, signing calls the IAM Credentials `signBlob` API, which requires `roles/iam.serviceAccountTokenCreator` and adds one RPC per download redirect (**read**).
- **Compression caveat for `.zst` paper files.** In `liulab-data/src/labdata/papers/tables.py`, binary formats (`.pdf`, `.jpg`, `.png`, `.gif`, `.zip`, `.xlsx`, `.docx`) are stored uncompressed, while text and XML formats in `COMPRESSED` (`.xml`, `.tsv`, `.csv`, `.txt`, `.json`, `.svg`, `.html`) carry a `.zst` suffix (**read**). Uncompressed PDFs, figures, and zip supplements work directly over V4 signed URLs with `response_disposition` (**inferred**). For `.zst` files, browsers do not transparently decompress raw `.zst` objects unless `Content-Encoding` matches a negotiated encoding, so LIMS should either serve the `.zst` file as an attachment or stream-decompress small `.xml.zst` / `.tsv.zst` files on demand in Django (**inferred**).

### 2.3 Metadata storage options on the LIMS VM

| Option | Disk & RAM footprint on VM | Search & joins | Sync complexity | Trade-offs |
| --- | --- | --- | --- | --- |
| **PostgreSQL 18 (existing `db`)** | Reuses running Postgres `shared_buffers`; stores metadata rows plus `tsvector` GIN index (~200 to 600 MB disk) (**inferred**). | Native Django ORM joins with LIMS projects, samples, and user notes; built-in `tsvector` + GIN full-text search (**read**, [PostgreSQL 18 GIN indexes](https://www.postgresql.org/docs/18/textsearch-indexes.html)). | Daily sync pulls only changed rows (`delta.parquet` or changed release) and runs staged `COPY` + upsert (**read**, [PostgreSQL 18 COPY](https://www.postgresql.org/docs/18/sql-copy.html); **inferred**). | Heavy bulk loads into a GIN-indexed table can spike CPU/RAM on a small VM unless applied as small daily deltas (dropping/rebuilding GIN is only needed on rare full backfills) (**read**, [PostgreSQL 18 GIN indexes](https://www.postgresql.org/docs/18/textsearch-indexes.html); **inferred**). |
| **Compactor-built read-only SQLite + FTS5** | ~100 to 350 MB single file; ~2 MB default page cache per connection; WAL `-shm` index is ~32 KB and independent of DB size (**read**, [SQLite WAL](https://www.sqlite.org/wal.html), [SQLite FTS5](https://www.sqlite.org/fts5.html)). | Fast BM25 full-text search with zero indexing CPU on the VM (**read**; **inferred**). | Download new `catalog.sqlite` when `current/head.json` changes and atomically swap via `os.replace()` (open with `?mode=ro&immutable=1` for read-only snapshots) (**read**, [SQLite WAL](https://www.sqlite.org/wal.html); **inferred**). | No SQL foreign keys to Django's PostgreSQL tables; cross-referencing requires application-level joins by paper key (**inferred**). |
| **DuckDB on local Parquet** | ~50 to 200 MB compressed Parquet on disk; **must** set `SET memory_limit = '256MB'` because DuckDB defaults to ~80% of host RAM (ignoring container limits) (**read**, [DuckDB configuration](https://duckdb.org/docs/stable/configuration/overview)). | Fast analytical filters and column projection directly over Parquet, no ETL step (**read**). | Pull updated Parquet files on release flip (**inferred**). | No lightweight persistent inverted text index comparable to SQLite FTS5 or Postgres GIN; remote `gs://` queries add GCS latency and Class B ops per page load (**inferred**). |

**Practical choice for the LIMS VM** (**inferred**): Keep LIMS-authored state (annotations, manual PDF uploads, project-to-paper links) in the existing **PostgreSQL 18** database and queue LIMS-originated uploads/edits out to `inbox/lims/<batch_id>/`. For the bulk read-only paper catalog, **upsert daily deltas into PostgreSQL 18** if tight Django ORM joins matter most, or serve the catalog from a **compactor-built read-only SQLite FTS5 snapshot** if you want zero indexing CPU/memory spikes on the VM during monthly full-catalog refreshes.

### 2.4 GCS pricing and monthly cost comparison

Published GCS Standard-class rates for a US regional bucket (for example, `us-central1`) (**read**, [GCS pricing](https://cloud.google.com/storage/pricing)):

| Cost component | Published rate (US regional, Standard) | Notes |
| --- | --- | --- |
| Storage | ~$0.020 per GB-month (~$0.026 US multi-region) (**read**) | Soft-deleted objects also bill storage during their 7-day retention window (**inferred**). |
| Class A ops (`insert`, `list`, `update`, `compose`) | $0.05 per 10,000 ops ($0.005 per 1,000) (**read**) | Full bucket listings cost 1 Class A op per 1,000 objects (**inferred**). |
| Class B ops (`get`, metadata `get`) | $0.004 per 10,000 ops ($0.0004 per 1,000) (**read**) | Signed URL downloads and conditional `head.json` GETs are Class B (**inferred**). |
| Ingress and Deletes | $0 (free) (**read**) | Uploading deltas and pruning old files incur zero transfer/delete fees (**read**). |
| Egress: same-region GCP VM | $0 (free) (**read**) | Applies only if the LIMS VM runs in the same GCP region (**read**). |
| Egress: Internet (Premium Tier, 0 to 1 TiB) | $0.12 per GiB (Americas/EMEA/Asia ex-China); $0.23 per GiB (China) (**read**) | Default GCS egress tier for external VMs and user browsers (**read**). |
| Egress: Internet (Standard Tier) | First 200 GiB free, then $0.085 per GiB (200 GiB to 10 TiB) (**read**) | Lower rate over public internet where supported (**read**). |

**Estimated monthly cost for a ~500 GB paper store (500,000 objects, ~500 changed files/day, external LIMS VM, 500 user PDF downloads/month at 5 MB average)** (**inferred**):

| Scenario | Storage | Operations | Egress (Premium Tier) | Total GCS / month (excl. VM disk) |
| --- | --- | --- | --- | --- |
| **Metadata-only LIMS VM + V4 signed URLs + delta inbox** (daily delta pull ~20 MB/day or 300 MB/day full metadata; ~510 Class A + ~2,000 Class B ops/day) | $10.00 (500 GB) | ~$0.08 (15.3k Class A) + ~$0.02 (60k Class B) = ~$0.10 | 0.6 to 9 GB metadata + 2.5 GB user PDFs = $0.37 to $1.38 (Americas/EMEA/Asia) or $0.71 to $2.65 (China) | **~$10.50 to $12.75** |
| **Full ~500 GB local mirror on external LIMS VM** (initial seed or rebuild + ongoing ~2 GB/day payload mirror) | $10.00 (500 GB) | ~$0.15 (delta sync) or ~$0.55 (`bisync` listing 500k objects 2x/day across sites) | **$60.00** (Americas/EMEA/Asia) or **$115.00** (China) per full seed/restore, plus ~$7.20 to $13.80/month for 60 GB/month payload delta | **~$17.50 to $24.50/month**, plus **$60 to $115** per rebuild, plus 1 TB VM disk cost |

Operation costs are negligible under `--files-from-raw --no-traverse` (~$0.10/month); **egress and VM block storage dominate**, making metadata-only plus V4 signed URLs dramatically cheaper than mirroring payloads onto the LIMS VM (**inferred**).

## 3. Transfer pattern for offline CPU HPC and batch Slurm workers

### 3.1 Three-phase split-plane workflow for the offline CPU HPC cluster

An offline CPU HPC cluster enforces two constraints: compute nodes have no internet access, and the shared login node has internet access but forbids compute or heavy I/O, while both mount the same shared filesystem (**read**, prompt and lab HPC policy). Splitting each sync cycle into three bounded phases honors both rules cleanly (**inferred**):

```text
[GCS Bucket]
    |  Phase 1 (Login node, network-only, seconds to minutes)
    |  - Conditional GET current/head.json (ifGenerationNotMatch)
    |  - Prefix list inbox/*/*/_READY.json (compactor only)
    |  - rclone copy --files-from-raw --no-traverse --transfers 4 --checkers 4
    v
[Shared Filesystem: <store>/sync/in/<run_id>/]
    |  Phase 2 (Slurm compute node, 100% offline, heavy CPU/RAM/disk)
    |  - Decompress/parse/extract/index, merge deltas by key
    |  - Verify MD5/size checksums and enforce 5% delete guard
    |  - Build canonical Parquet + optional SQLite FTS5 snapshot
    |  - Write immutable outputs + upload-paths.txt + commit.json
    v
[Shared Filesystem: <store>/sync/out/<run_id>/]
    |  Phase 3 (Login node, network-only, bounded concurrency)
    |  - rclone copy --files-from-raw upload-paths.txt --no-traverse --transfers 4 --checkers 4
    |  - Single Python GCS API call:
    |      * producer mode: put inbox/<site>/<batch_id>/_READY.json (if_generation_match=0)
    |      * compactor mode: put current/head.json (if_generation_match=<expected_gen>)
    v
[GCS Bucket]  (412 Precondition Failed -> abort commit, re-run from Phase 1)
```

Key operational safeguards on the login node (**inferred**):

1. **Zero compute on the login node.** The login-node helper never opens Parquet files, runs zstd compression, hashes large trees, or builds indexes. It only runs one tiny Python control-plane script (`google-cloud-storage`) and bounded `rclone copy --files-from-raw --no-traverse`.
2. **Bounded network and memory footprint.** Cap `--transfers 4 --checkers 4` (and `--bwlimit` if shared-node NIC etiquette warrants it) and chunk `--files-from-raw` lists if a backfill ever exceeds ~100,000 files so login-node RAM stays under ~100 to 200 MB (**read**, [rclone docs](https://rclone.org/docs/); **inferred**).
3. **Crash-safe retries.** Because Phase 3 uploads only to immutable paths (`inbox/<site>/<batch_id>/...` or `releases/<release_id>/...` and `objects/...`) before the final CAS write, an interrupted SSH or VPN drop leaves no corrupt canonical state and retries idempotently (**inferred**).

### 3.2 Combining offline CPU HPC, internet-enabled batch Slurm workers, and the LIMS VM

| Site | Role in GCS protocol | Network path | Writes to | Reads from |
| --- | --- | --- | --- | --- |
| **Internet-enabled batch Slurm cluster** | Primary fetcher and preferred canonical compactor (runs Phases 1 to 3 inside one compute job, zero login-node work) (**inferred**) | Direct from compute nodes | `objects/`, `releases/<id>/`, `current/head.json` (CAS), or `inbox/<site>/` | `current/head.json`, `inbox/*/*/_READY.json`, delta payloads |
| **Offline CPU HPC cluster** | Bulk offline processing (text/figure extraction, embeddings, heavy indexing) or backup compactor via 3-phase login/compute handoff (**inferred**) | Login node (Phases 1 and 3) + shared FS + offline compute node (Phase 2) | `inbox/<site>/<batch_id>/` (or `releases/` + CAS `head.json` if acting as compactor) | `current/head.json`, explicit delta lists via `--files-from-raw --no-traverse` |
| **LIMS server VM** | Metadata reader + signed-URL issuer + lightweight manual-upload / annotation producer (**inferred**) | Direct from Docker Compose service / cron | `inbox/lims/<batch_id>/` (manual PDFs, curator overrides) | `current/head.json` (`ifGenerationNotMatch`), metadata Parquet or `catalog.sqlite` only |

Running the **canonical compactor** on the internet-enabled batch Slurm cluster (when available) keeps the offline CPU HPC cluster strictly in producer/consumer mode, minimizing login-node traffic to delta transfers only (**inferred**). If the offline cluster must run heavy compaction, the CAS check on `current/head.json` still prevents lost updates even across multi-hour Slurm queue waits (**inferred**).

## Primary sources

1. Google Cloud Storage, Request preconditions: [https://docs.cloud.google.com/storage/docs/request-preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions)
2. Google Cloud Storage, Consistency: [https://docs.cloud.google.com/storage/docs/consistency](https://docs.cloud.google.com/storage/docs/consistency)
3. Google Cloud Storage, Quotas and limits: [https://docs.cloud.google.com/storage/quotas](https://docs.cloud.google.com/storage/quotas)
4. Google Cloud Storage, Soft delete overview: [https://docs.cloud.google.com/storage/docs/soft-delete](https://docs.cloud.google.com/storage/docs/soft-delete)
5. Google Cloud Storage, Pricing: [https://cloud.google.com/storage/pricing](https://cloud.google.com/storage/pricing)
6. Google Cloud Storage, Signed URLs (V4): [https://docs.cloud.google.com/storage/docs/access-control/signed-urls](https://docs.cloud.google.com/storage/docs/access-control/signed-urls)
7. Google Cloud Storage, IAM Conditions: [https://docs.cloud.google.com/storage/docs/access-control/iam-conditions](https://docs.cloud.google.com/storage/docs/access-control/iam-conditions)
8. Google Cloud, Session control for Google Cloud console and APIs: [https://cloud.google.com/beyondcorp-enterprise/docs/securing-console-and-apis](https://cloud.google.com/beyondcorp-enterprise/docs/securing-console-and-apis)
9. rclone, Google Cloud Storage backend: [https://rclone.org/googlecloudstorage/](https://rclone.org/googlecloudstorage/)
10. rclone, Bisync and Limitations: [https://rclone.org/bisync/](https://rclone.org/bisync/)
11. rclone, Filtering (`--files-from-raw`): [https://rclone.org/filtering/](https://rclone.org/filtering/)
12. rclone, Global flags (`--no-traverse`): [https://rclone.org/docs/](https://rclone.org/docs/)
13. DuckDB, Configuration overview (`memory_limit`): [https://duckdb.org/docs/stable/configuration/overview](https://duckdb.org/docs/stable/configuration/overview)
14. SQLite, Write-Ahead Logging: [https://www.sqlite.org/wal.html](https://www.sqlite.org/wal.html)
15. SQLite, FTS5 Extension: [https://www.sqlite.org/fts5.html](https://www.sqlite.org/fts5.html)
16. PostgreSQL 18, Full Text Search Indexes (GIN): [https://www.postgresql.org/docs/18/textsearch-indexes.html](https://www.postgresql.org/docs/18/textsearch-indexes.html)
17. PostgreSQL 18, `COPY`: [https://www.postgresql.org/docs/18/sql-copy.html](https://www.postgresql.org/docs/18/sql-copy.html)
18. `liulab-data` repository sources: `docs/adr/0011-gcs-holds-the-paper-store.md`, `docs/adr/0013-finalized-when-gcs-holds-it.md`, `src/labdata/_gcs.py`, `src/labdata/_rclone.py`, `src/labdata/papers/copy.py`, `src/labdata/papers/tables.py`, `docs/how-to/store-gcs.md`, `docs/how-to/papers-run.md`.
19. `liulab-lims` repository sources: `deploy/compose.yaml`, `deploy/Caddyfile`.
