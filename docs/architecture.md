# Architecture

Public Banking Complaints Data Platform, option 2 (checking and savings accounts). Course 020IABDM2 Big
Data Frameworks, USJ, Group 11.

This page explains what each component does, where each boundary is, why each technology was chosen and
what was rejected, and what would change on a cluster. The binding rules (paths, schemas, exit codes) are
in [`docs/design/platform-contract.md`](design/platform-contract.md); this page explains them.

All figures are from the run of 2026-11-28 on the real data and are saved in
[`docs/evidence/`](evidence/).

## 1. System context

The platform serves a policy analyst or operations manager of a public-interest organisation who needs to
know what consumers complain about in checking and savings accounts, how that changes, and how companies
respond, without writing code. Its sources are two public CFPB endpoints and one Census file.

![Architecture overview](assets/architecture.svg)

The same view as a Mermaid diagram (rendered by GitHub):

```mermaid
flowchart LR
    subgraph sources["Public sources"]
        zip["CFPB bulk archive<br/>complaints.csv.zip, rebuilt daily"]
        api["CFPB complaint API<br/>search/api/v1"]
        census["US Census Bureau<br/>state population 2012-2025"]
    end

    subgraph platform["Platform: Docker Compose project cfpb"]
        ingest["ingestion<br/>Python: historical load,<br/>incremental collector, scheduler"]
        lake[("MinIO bucket cfpb-lake<br/>raw, state, staging,<br/>curated, quality")]
        spark["processing<br/>PySpark: stage, curate,<br/>quality gate, aggregates"]
        load["database.load<br/>pymongo + pyarrow"]
        mongo[("MongoDB database cfpb<br/>complaints, 4 aggregates,<br/>run log, freshness")]
        analytics["analytics<br/>reproducible analysis"]
        dash["dashboard<br/>Streamlit"]
    end

    user(["Policy analyst or<br/>operations manager"])

    zip -->|"streaming GET"| ingest
    api -->|"bounded windows, search_after"| ingest
    ingest -->|"original bytes + manifests"| lake
    lake -->|"raw CSV and JSON"| spark
    census -.->|"config/reference CSV"| spark
    spark -->|"Parquet + quality report"| lake
    lake -->|"published dataset only"| load
    load -->|"diff upserts, atomic swaps"| mongo
    mongo --> analytics
    mongo -->|"aggregates only"| dash
    dash --> user
```

Component boundaries:

| Component | Owns | Never does |
|---|---|---|
| `ingestion/` | fetching bytes, storing them unchanged with a manifest, the high-water mark, the schedule | parse for meaning, filter, deduplicate |
| MinIO (`cfpb-lake`) | every byte the platform ever received and every derived dataset | serve the dashboard |
| `processing/` | all business rules: scope, validation, harmonisation, deduplication, quality gate, aggregates | talk to MongoDB or the CFPB |
| `database/` | the document model, the idempotent load, indexes, named queries | apply business rules (it copies what curation published) |
| `analytics/` | questions, metric definitions, saved outputs | change data |
| `dashboard/` | presentation of aggregates, freshness and limitations | read the lake, show individual complaints |
| `scripts/pipeline.py` | ordering the steps, timing them, recording the run, exit codes | contain rules of its own |

## 2. Data flow and object layout

```mermaid
flowchart TB
    subgraph raw["RAW: immutable, exactly as received"]
        r1["raw/cfpb/full_load/ingest_date=YYYY-MM-DD/<br/>complaints.csv.zip, extracted/complaints.csv, manifest.json"]
        r2["raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=RUN/<br/>response_00001.json ..., run_manifest.json"]
        st["state/cfpb_api/high_water_mark.json"]
    end

    subgraph staging["STAGING: in-scope rows of one archive, values unmodified"]
        s1["staging/full_load_scoped/option=2/ingest_date=YYYY-MM-DD/<br/>Parquet, 15 string columns, _stage_manifest.json"]
    end

    subgraph quality["QUALITY: one folder per curation run"]
        q1["quality/run_id=RUN/quality_report.json"]
        q2["quality/run_id=RUN/rejected/ (Parquet, with reasons)"]
    end

    subgraph curated["CURATED: published only when the gate passes"]
        c1["curated/complaints/option=2/year=YYYY/month=MM/<br/>Parquet, curated schema"]
        c2["curated/aggregates/option=2/NAME/ (4 aggregates)"]
        c3["curated/complaints/option=2/_CURRENT.json<br/>pointer: written last"]
    end

    subgraph serving["SERVING: MongoDB database cfpb"]
        m1[("complaints")]
        m2[("agg_monthly_cube, agg_issue_monthly,<br/>agg_company_monthly, agg_state_summary")]
        m3[("pipeline_runs, quality_reports, platform_meta")]
    end

    dash["Streamlit dashboard"]

    r1 -->|"stage_full_load: scope filter only"| s1
    s1 -->|"curate"| g{"quality gate"}
    r2 -->|"curate: successful runs only"| g
    g -->|"always"| q1
    g -->|"always"| q2
    g -->|"no fail check violated"| c1
    g -->|"no fail check violated"| c2
    c1 --> c3
    c2 --> c3
    c3 -->|"database.load reads the pointer first"| m1
    c3 --> m2
    q1 --> m3
    m2 --> dash
    m3 --> dash
```

What belongs in each layer:

| Layer | Content | Rule |
|---|---|---|
| Raw | The archive as downloaded, its extracted CSV, every API response body, one manifest per run | Never modified, never overwritten. A second, different archive on the same day goes to a `run_id=` sub-prefix. Kept in full (19,514,116 rows), independent of the project scope |
| Staging | The 503,228 in-scope rows of one archive as Parquet, values untouched | A cache, not a source of truth: derived once per archive (same SHA-256: skipped), can be rebuilt from raw |
| Curated | One typed, validated, harmonised row per complaint; four aggregates | Fully rewritten by each curation; valid only when `_CURRENT.json` exists |
| Quality | Report and quarantined rows of every curation run, including failed ones | Append-only by run id |
| Serving | The current curated state and the aggregates, in the shape the dashboard queries | Disposable: `python -m database.load` rebuilds it from the lake |

Measured on 2026-11-28: archive 373,082,280 bytes (5,922,091,985 bytes extracted); staging 4 Parquet
files, 8.3 MB; curated 177 year/month partitions, 46.6 MB; MongoDB `complaints` 652.6 MB of BSON (114.5 MB
on disk) plus 47.7 MB of indexes.

### Lineage of one number

A count on the dashboard can be traced back without reading code:

1. The dashboard reads `agg_monthly_cube`; `platform_meta.curation_run_id` names the curation run served.
2. `quality_reports` (same run id) holds the reconciliation: in-scope inputs, rejected, duplicates removed,
   curated rows, and the list of inputs with their fingerprint.
3. Every `complaints` document carries `source_system`, `source_object` (the lake key of the archive or the
   API page it was read from), `ingest_run_id` and `record_hash`.
4. The manifest next to that object holds the source URL, the ETag, the SHA-256 and the record count.
5. `python -m scripts.pipeline status` prints the row count of every layer and the two equalities that
   must hold (`raw_in_scope_equals_staged`, `curated_equals_serving`).

## 3. Incremental collection

The API has no "updated since" filter and published records change later (an "In progress" response
becomes a closed one; a public response may be added). The collector therefore re-reads a recent window
on every run and relies on deduplication downstream.

```mermaid
sequenceDiagram
    autonumber
    participant S as Scheduler (APScheduler, every 12 h)
    participant C as Collector (ingestion.incremental)
    participant A as CFPB API
    participant L as MinIO (raw + state)
    participant P as Pipeline (curate, load)

    S->>C: run()
    C->>L: read state/cfpb_api/high_water_mark.json
    L-->>C: HWM (date_received, complaint_id), or none
    Note over C: Window = [HWM date - 60 days, today UTC],<br/>split into sub-windows of at most 31 days
    loop each sub-window
        loop each page (size 1000)
            C->>A: GET product x2, date_received_min/max,<br/>sort=created_date_asc, search_after
            alt 200
                A-->>C: response body
                C->>L: put response_NNNNN.json (before parsing)
                Note over C: parse, collect IDs,<br/>next search_after from the last hit
            else 429, 424, 5xx or timeout
                A-->>C: error
                Note over C: backoff with jitter, honour Retry-After,<br/>at most 5 retries
            end
        end
        Note over C: validate: unique IDs >= hits.total.value of page 1
    end
    alt every sub-window succeeded
        C->>L: put run_manifest.json (success or success_empty)
        C->>L: advance HWM to the greatest (date_received, complaint_id),<br/>never backwards
        C-->>S: IncrementalResult ok
        S->>P: run_post_ingestion(result)
    else a request failed after all retries
        C->>L: put run_manifest.json (failed), raw pages kept
        Note over C,L: HWM unchanged, curation ignores this run
        C-->>S: IncrementalResult failed
    end
```

Design points:

- **Date field.** `date_received` is the only field the API can both filter and sort on deterministically,
  so it defines the windows and the high-water mark.
- **Pagination.** The live API ignores `frm`; only `search_after` (the sort key of the last hit) paginates.
  A run stops a sub-window when a page has fewer hits than the page size.
- **Bounded requests.** Inclusive date bounds, at most 31 days per sub-window, page size 1,000, at least
  1.5 s between requests (the settings refuse a lower value outside tests), at most 5 retries.
- **Empty versus failed.** A response with `hits.total.value = 0` is stored and logged as `success_empty`.
  A request that still fails after the retries marks the run `failed`.
- **High-water mark.** Advanced only after the whole run succeeded, to the greatest
  (`date_received`, `complaint_id`) collected, and only forwards. The initial value is computed from the
  archive's `Last-Modified` minus one day.
- **Overlap.** Each run re-reads the 60 days before the mark, because publication lag keeps the latest days
  thin and response fields change for weeks.
- **Replay.** `--from`/`--to` re-collects a bounded window. It stores new raw pages and a new manifest but
  does not move the mark backwards, and it cannot inflate any count, because curation keeps one row per
  complaint ID. Shown on real data: the 392 records collected on 2026-11-28 for 2026-11-20..28 were all
  exact duplicates of archive rows, and the curated count stayed 503,228. The same window was collected a
  second time on 2026-11-29: 392 records again, 0 documents inserted or updated, 503,228 unchanged
  (`docs/evidence/incremental_replay_manifest.json`).
- **Older revisions.** A change to a record older than the overlap is not seen by the collector. The
  reconciliation path is to re-run the historical load: the archive is rebuilt daily at the source and the
  load is gated on the archive identity (ETag, SHA-256), so a new archive is ingested once and becomes the
  newest version of every record, while the archive that is already the newest one is never stored or
  staged a second time, whatever the day.
- **Bounds.** A scheduled window longer than `MAX_SCHEDULED_WINDOW_DAYS` (180) is refused before any
  request: a mark that old is caught up with bounded replays. A replay on a lake that has no stored mark
  does not set one unless it collected something later than the initial mark, so an old replay cannot
  make the next scheduled run ask for years of data. The mark is written after the run manifest, never
  before.
- **Schedule.** `COLLECT_EVERY_HOURS` (12 by default), counted from the start of the scheduler process, one
  instance at a time; runs missed while the host slept are folded into one that runs on wake-up. A manual
  `python -m scripts.pipeline incremental` runs the same collector and the same post-processing.

## 4. Publication and load atomicity

Neither S3-compatible storage nor MongoDB gives a multi-object transaction across a whole dataset, so the
two hand-overs use explicit protocols.

```mermaid
sequenceDiagram
    autonumber
    participant J as curate (Spark)
    participant T as Local scratch (/tmp/spark)
    participant L as MinIO (curated/)
    participant D as database.load
    participant M as MongoDB

    J->>T: write curated Parquet and 4 aggregates
    J->>T: verify: row counts, every aggregate sums to curated rows
    J->>L: write quality/run_id=RUN/ (report, rejected)
    alt a fail check is violated
        Note over J,L: stop, exit code 2.<br/>Previous publication and pointer untouched
    else gate passed
        J->>L: delete _CURRENT.json
        J->>L: empty the published prefixes
        J->>L: upload new partitions and aggregates
        J->>L: write _CURRENT.json (last)
    end

    D->>L: read _CURRENT.json
    Note over D: refuse if missing, empty,<br/>or row count differs from the pointer
    D->>M: pipeline_runs: status running
    D->>M: stage 4 aggregates in NAME__tmp, with indexes
    Note over D: staged cube must sum to curated rows
    D->>M: per batch: fetch stored (record_hash, mapping_version) by _id,<br/>bulk upsert only new and changed documents
    D->>M: delete documents absent from the curated set
    D->>M: renameCollection NAME__tmp to NAME, dropTarget
    Note over D: reconcile: Parquet rows = complaints = sum of cube
    D->>M: platform_meta, quality_reports, pipeline_runs: success
```

- **Lake publication.** The pointer is deleted first and written last, so its presence means "complete and
  consistent". During the swap (about 11 s measured) the prefix is empty or partial and has no pointer;
  every reader must read the pointer first, and `database.load` does. Because everything an earlier run
  published is deleted before the upload, no stale partition can survive. All failures observed during the
  build happened before the pointer swap and left the previous publication intact.
- **Aggregate swap.** `renameCollection` with `dropTarget` is atomic per collection: a dashboard query sees
  the old or the new aggregate, complete and indexed.
- **Idempotent upserts.** Every write is keyed on `_id` = complaint ID, so an interrupted load converges
  when re-run. Unchanged documents are not rewritten: a repeat load of 503,228 unchanged rows wrote 0
  documents.
- **Visible in-flight runs.** The load and the orchestrator record `status: "running"` at the start and
  replace it at the end, so a killed process leaves a trace. The next orchestrator command sets such a
  leftover to `abandoned`.
- **One flow at a time.** An orchestrator command takes a lock document in MongoDB (`pipeline_locks`)
  before its first step. A second command, or a scheduler cycle, started meanwhile stops with "another
  pipeline run is in progress" before Spark starts. The lock expires after two hours and `--break-lock`
  takes it over after a crash.

Known limits, stated plainly: the lock covers the orchestrator and the scheduler, not a job module started
directly (`python -m processing.jobs.curate`, `python -m database.load`), and it stops the second run, it
does not stop a second container from starting. A failure during the lake swap itself leaves the lake
without a pointer until `curate` is run again (the serving layer is not affected). Between the complaint
upserts and the aggregate swap, `complaints` is a few seconds ahead of the aggregates.

## 5. Technology choices

Each row gives the reason tied to this project and the alternative that was rejected.

| Decision | Reason | Rejected alternative |
|---|---|---|
| **Python collector** (`requests`, `tenacity`, `boto3`, APScheduler) | The brief allows Python or NiFi. The collector needs custom logic that is easiest to test as code: `search_after` chaining, per-window validation against `hits.total.value`, a high-water mark that only moves forwards. 134 tests cover it with mocked HTTP | Apache NiFi: a second JVM service next to Spark inside the 8 GB that Docker has on this laptop, and flow definitions that are harder to unit-test and review in Git than a Python module |
| **Default `python-requests` User-Agent** | Akamai in front of the CFPB returns 403 for browser-like, empty and arbitrary custom User-Agents. The library default is accepted and is honest about what the client is | Spoofing a browser User-Agent: blocked, and misrepresents an automated client |
| **MinIO, image `pgsty/minio`** | The brief asks for MinIO. The upstream `minio/minio` image is no longer on Docker Hub; `pgsty/minio` is the maintained community build of the same server, pinned to a release tag. It ships `curl`, which the health check uses | Building MinIO from source in the project (slow, unpinned); a local directory instead of object storage (loses the S3 API that Spark, boto3 and pyarrow share) |
| **Raw layer keeps the whole archive** | The brief requires the raw archive to be kept separate from the analysis scope. The manifest count (19,514,116) is checked against the count Spark reads, which proves the file was read completely | Storing only in-scope rows: no way to prove completeness, and the scope could not be changed without a new download |
| **Staging Parquet per archive** | Reading the 5.9 GB CSV takes about 139 s; curation runs many times (every incremental cycle). Staging the 503,228 in-scope rows once per archive SHA-256 makes each later curation read 8.3 MB | Re-reading the CSV in every curation (about 2 minutes wasted per cycle); storing only staging (breaks "preserve the original") |
| **Spark in local mode**, `local[*]` with 3 task attempts, 4 GB driver in a 5 GB container, 64 MB splits, 8 shuffle partitions | The machine is a 16 GB laptop with 8 GB for Docker. A standalone master plus workers would spend that memory on JVM overhead for no parallelism gain on one host. 64 MB splits keep the 5.9 GB CSV streaming in about 90 small tasks; after the scope filter the data is half a million rows, so 8 shuffle partitions avoid hundreds of tiny files | A Compose Spark cluster (master + 2 workers): three JVMs in 8 GB, slower and less stable; pandas: cannot stream the 5.9 GB CSV in the memory available and is not what the brief asks for |
| **No `multiLine` CSV parsing** | A full CSV-parser pass over the archive found 0 rows with a line break inside a field, so the file can be read splittably. The job does not trust that: it compares rows read with the manifest count and checks for wrong field counts, and falls back to `multiLine` if either fails | Always `multiLine`: forces a single-task, non-splittable read of 5.9 GB |
| **Explicit schemas and a drift check** | The brief requires an explicit or validated schema. Header names and API keys are compared with the expected 15 before any row is read; a difference stops the job (`SchemaDriftError`) instead of silently shifting columns | Schema inference: types would depend on the data of the day, and a renamed column would become nulls |
| **Curation as a pure function of raw** (full rewrite) | Re-running with the same raw inputs gives identical rows and hashes, so replays, retries and overlap windows cannot inflate counts, and a rule change (new `mapping_version`) re-derives the whole history. At this size a full curation takes about 142 s | Incremental merge into the curated dataset (Delta Lake or Iceberg `MERGE`): another dependency and jar set, state that can drift from raw, and rule changes that would still need a full rewrite |
| **Write and verify on local scratch, then upload** | Partitioned writes through S3A were slow (rename emulation per file): the same curation of the sample took about 60 s through S3A and about 25 s through scratch. Scratch also lets the job verify the output before the published copy is touched | Writing straight to the published prefix (readers see half-written data; a failure leaves a mixed dataset); an S3A committer (more configuration for a single-writer job) |
| **Pointer file `_CURRENT.json`** | Object storage has no atomic directory swap. A pointer written last is the simplest way to tell "complete" from "in progress" | Versioned prefixes with a pointer to the newest (keeps old copies and needs clean-up logic); a table format (see above) |
| **Deduplication key and order** | `complaint_id` is the stable source identifier. Latest `ingested_at` wins because the newest fetch reflects the latest state at the source; `api` over `full_csv` and then the greatest `record_hash` make ties deterministic | "Last row read wins": depends on file and partition order, so not reproducible |
| **`record_hash` over the 15 normalised source fields** | One value detects any change of content, makes "exact" and "conflicting" duplicates countable, and lets the MongoDB load skip unchanged documents. An API timestamp is reduced to its date first, so the CSV row and the API hit of the same record hash identically (15,872 of 15,872 API rows on real data) | Comparing 15 columns in every join; hashing raw text (CSV and API formats would never match) |
| **Quality gate before publication** | A `fail` check stops the job before the published dataset and MongoDB are touched, so a bad run cannot reach the dashboard. Thresholds are in a YAML file fixed before results were inspected | Publishing and flagging afterwards: the dashboard would show data known to be wrong |
| **MongoDB with pre-aggregated collections** | The dashboard shows aggregates only. A cube at the grain of the dashboard filters (167,403 documents) is a third of the documents and a tenth of the bytes of `complaints`; a filtered cube query took a median of about 7 ms. Measures are additive counts and sums, so any filter combination is a sum and rates are computed at read time | Aggregating `complaints` on every interaction (hundreds of milliseconds without an index, and one index per filter combination); embedding complaints in company or month documents (the largest company has 63,921 complaints: about 87 MB, above the 16 MB document limit) |
| **`_id` = complaint ID, BSON dates at 00:00 UTC** | Every write is an idempotent upsert on the primary key; range filters and date operators work without conversion | ObjectId plus a unique secondary index (a second lookup per write); ISO strings (no date operators, no typed validation) |
| **pymongo diff upserts** (fetch stored hash and mapping version per batch, write only the difference) | A repeat load with nothing changed took 7 to 20 s in the write phase against 89 to 115 s for a blind replace of all 503,228 documents (4.3 to 15.8 times faster); the common case after an incremental run is a few hundred changed documents | The MongoDB Spark connector: another jar to pin and a JVM to copy a 47 MB dataset, and no way to skip unchanged documents by comparing a stored hash first; `--full-refresh` remains available as the simple fallback |
| **pyarrow to read the lake in the load** | The load needs no Spark: it streams Parquet record batches straight from S3. The serving refresh therefore also runs in the small image | Starting a Spark session to copy 503,228 rows |
| **Indexes only for real filters, measured** | Each index follows the equality-then-range rule for one dashboard filter. `database/benchmark_indexes.py` records `explain("executionStats")` before and after on the same data and queries, including one index that does not help for the dominant category, which is reported as such | Indexing every field: the indexes on `complaints` already total 47.7 MB; write cost and cache pressure for no query that exists |
| **Streamlit reading only MongoDB** | The brief names Streamlit; reading only the serving layer keeps the dashboard independent of Spark and the lake, and it runs in the 1 GB image without a JVM | Reading Parquet from the dashboard: couples the UI to the lake layout and to publication timing |
| **Docker Compose with profiles and two image targets** | `docker compose up -d` starts only MinIO and MongoDB; jobs, tests, scheduler and dashboard are opt-in profiles, so the memory in use matches what is running. One Dockerfile builds `base` (Python, 1.04 GB) and `spark` (plus JRE 17, PySpark and the S3A jars, 3.31 GB) | One image for everything (the dashboard would carry a JVM); Kubernetes or Airflow (operational weight far beyond one scheduled job) |
| **Pinned versions and checksummed jars** | Every Python dependency and image tag is pinned; the Dockerfile fails if PySpark does not ship Hadoop client 3.4.1 and verifies `hadoop-aws` 3.4.1 and the AWS SDK bundle 2.24.6 against Maven Central's SHA-1 | `--packages` at run time: downloads on every start and can resolve a different version |
| **APScheduler in a container** | One job every 12 hours with `max_instances=1` and coalescing is all that is needed, and it calls exactly the function the manual command calls | Airflow (a scheduler, a web server and a metadata database for one task); host cron (not reproducible across Windows, macOS and Linux) |
| **Environment-only configuration with a test guard** | `Settings` reads environment variables only. With `CFPB_ENV=test` it refuses a bucket not ending in `-test` or a database not ending in `_test`, and the test configuration forces both, so a test cannot touch real data | A `.env` parser in Python plus conventions: nothing would stop a test from writing to `cfpb` |

## 6. Runtime topology

| Service | Image | Memory limit | Started by |
|---|---|---|---|
| `minio` | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | 1 GB | `docker compose up -d` |
| `minio-init` | `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` | - | same (creates `cfpb-lake` and `cfpb-lake-test`, then exits) |
| `mongo` | `mongo:8.0.38`, WiredTiger cache 1 GB | 2 GB | same |
| `app` | `cfpb-platform-spark:1.0.0` | 5 GB | `docker compose run --rm app python -m ...` (profile `jobs`) |
| `tests` | `cfpb-platform-spark:1.0.0` | 5 GB | `docker compose run --rm tests` (forces the test bucket and database) |
| `scheduler` | `cfpb-platform-spark:1.0.0` | 5 GB | `docker compose --profile scheduler up -d scheduler` |
| `dashboard` | `cfpb-platform-base:1.0.0` | 1 GB | `docker compose --profile dashboard up -d dashboard` |

Data lives only in named volumes (`minio-data`, `mongo-data`, `spark-tmp`). The repository is bind-mounted
read-only at `/app`; only `analytics/outputs` and `docs/evidence` are writable in the `app` service.
The application containers run as the non-root user `app` (uid 1000). Published ports are bound to `127.0.0.1`.

One consequence of the memory budget is an operating rule: **run one Spark job at a time.** Two 5 GB Spark
containers do not fit in 8 GB of Docker memory; when it was tried during the build, runs died with a DNS
failure, a killed container and a socket error ([defects-log.md](defects-log.md), D-04).

## 7. Measured behaviour (2026-11-28, one laptop, shared with other containers)

| Step | Input | Time | Source |
|---|---|---|---|
| Historical load (archive from local cache to raw, counted and hashed while streaming) | 373 MB ZIP, 5.9 GB CSV | 335.8 s | `docs/evidence/full_load_manifest.json` |
| Same command again | same archive | 8.7 s (`already_ingested`, nothing written) | acquisition report |
| Stage full load | 19,514,116 rows read, 503,228 kept | 138.9 s | `docs/evidence/stage_manifest.json` |
| Curate | 503,620 in-scope inputs (archive plus one API run), 503,228 curated | 141.8 s | curation summary of 2026-11-28. The committed `docs/evidence/quality_report.json` is the report of the latest curation (2026-11-29, three API runs, 519,100 in-scope inputs, 503,228 curated) |
| MongoDB first load | 503,228 inserts | 142 to 198 s | `database/schema.md` |
| MongoDB repeat load, nothing changed | 0 writes | 20 to 51 s | `database/schema.md` |
| Incremental collection, 9 days | 1 request, 392 records | 1.8 s | `docs/evidence/incremental_run_manifest.json` |
| Cube query, state and period, indexed | 167,403 documents | 6 to 8 ms median (four recorded runs) | `docs/evidence/index_benchmark.md` |

Timings come from one shared laptop and should be read as orders of magnitude.

## 8. Scaling notes: what changes on a cluster

The scope of this option is 503,228 complaints (2.58 % of the archive). The design is sized for that and
for one machine. What would and would not carry over:

| Area | Carries over unchanged | Would change |
|---|---|---|
| Object storage | Key layout, manifests, the pointer protocol, all code that uses the S3 API | Endpoint and credentials (distributed MinIO or a cloud object store). Path-style access and single-node settings go away |
| Spark | The transforms (pure DataFrame functions), schemas, quality logic, aggregates | `spark.master` (YARN, Kubernetes or standalone) and executor sizing replace `local[*]`. Shuffle partitions and split size become data-dependent. The 5.9 GB CSV would be split across executors as it already is across tasks |
| Publication | The pointer written last | Writing through local scratch only works with one driver that holds the whole output. On a cluster the job would write to a run-specific prefix in the lake with an S3A committer (magic or directory) and then switch the pointer to that prefix, which also removes the short window without a pointer |
| Curated storage | Partitioning by year and month | At the size of the whole archive (19.5 million rows, and every product) a full rewrite per cycle stops being cheap. A table format with `MERGE` (Iceberg or Delta) on `complaint_id` would replace the full rewrite, at the cost of giving up "pure function of raw" as the default path; a periodic full rebuild would remain the reconciliation |
| Deduplication | The rule and the hash | The window function over `complaint_id` shuffles all in-scope rows; with the whole archive it would be bounded by processing only partitions touched by new data |
| Serving | Document model, aggregates, indexes, the diff load | A replica set for availability. The load's per-batch `_id` lookup stays valid; batches could run in parallel. Sharding is not needed for aggregates of this size at any realistic scope; the cube grows with the number of distinct filter combinations, not with the number of complaints |
| Collection | The collector | The API rate limit (about 60 requests per minute), not compute, bounds collection; more machines would not help. For all products the windows would need to be smaller, because a window is paginated sequentially |
| Orchestration | The step functions and exit codes | A lock or a single-writer guarantee for curation and load (today: one scheduler instance and a rule for operators). A workflow engine would be justified once there are several pipelines; the run log already records each step |
| Concurrency | - | Today one Spark job at a time is a hard limit of the machine, not of the design |

What was deliberately not built because the scope does not need it: streaming, a table format, a Spark
cluster, sharding, and a workflow engine.

## 9. Related documents

- [data-dictionary.md](data-dictionary.md): every field and measure.
- [taxonomy-mapping.md](taxonomy-mapping.md): the legacy-to-current harmonisation with row counts.
- [data-quality.md](data-quality.md): checks, thresholds, results, the quality gate.
- [testing.md](testing.md) and [defects-log.md](defects-log.md): tests and the defects found.
- [requirements-traceability.md](requirements-traceability.md): the brief mapped to the repository.
- [`database/schema.md`](../database/schema.md) and
  [`database/example_queries.md`](../database/example_queries.md): the serving layer.
