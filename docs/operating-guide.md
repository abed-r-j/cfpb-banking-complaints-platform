# Operating guide

Public Banking Complaints Data Platform, option 2 (checking and savings accounts). Course 020IABDM2 Big
Data Frameworks, USJ, Group 11.

## 1. Purpose and audience

This guide is for the person who has to start, run, check and recover the platform without having written
it: a team member on another machine, the lecturer, or an operator during the demonstration period. It
covers setup, the schedule, every command, monitoring, recovery and troubleshooting. The design is
explained in [architecture.md](architecture.md); the binding rules are in
[design/platform-contract.md](design/platform-contract.md).

Commands are given for Windows PowerShell first (`.\scripts\tasks.ps1 <task>`), then for Linux and macOS
(`make <task>`). Both wrap the same `docker compose` calls. Run them from the repository root. All
figures quoted are from the run of 2026-11-28 and are saved in [`docs/evidence/`](evidence/).

If PowerShell answers "running scripts is disabled on this system", run
`Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` once in that window (it changes nothing
outside it), or call `powershell -ExecutionPolicy Bypass -File .\scripts\tasks.ps1 <task>`.

## 2. Prerequisites and resource limits

| Need | Value |
|---|---|
| Docker | Docker Desktop, or Docker Engine with Compose v2 |
| Memory given to Docker | 8 GB |
| Free disk | about 25 GB for the full load |
| Operating system | Windows 11 with PowerShell, or Linux or macOS with `make` |
| Network | needed for the image build, the archive download and the API; not for the sample |

No local Python is needed. Everything runs in containers.

Memory limits per container, from `docker-compose.yml`: MinIO 1 GB, MongoDB 2 GB, each Spark container
(`app`, `tests`, `scheduler`) 5 GB, dashboard 1 GB.

**Rule: never run two pipeline jobs, or a pipeline job and a test run, at the same time.** Two Spark
containers of up to 5 GB each, next to MongoDB and MinIO, exhaust the 8 GB of the Docker virtual
machine. When this happened during the build, runs died with `UnknownHostException: minio`, a killed
container and `CANNOT_OPEN_SOCKET` ([defects-log.md](defects-log.md), D-04). The orchestrator enforces
part of the rule: `historical`, `incremental`, `curate` and `load` take a lock in MongoDB, and a second
command or a scheduler cycle started meanwhile stops with "another pipeline run is in progress" before
Spark starts. If the run that held the lock was killed, the lock stays for up to two hours: repeat the
command with `--break-lock` (for example `.\scripts\tasks.ps1 curate --break-lock`). The lock does not
cover test runs or job modules started directly, so the rule above still applies to them.

## 3. Configuration

### 3.1 `.env`

Copy `.env.example` to `.env`. Compose injects the variables into the containers; the Python code reads
environment variables only. `.env` is git-ignored.

| Variable | Default | Meaning | Change it? |
|---|---|---|---|
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | placeholders | MinIO credentials (password of at least 8 characters) | **Yes, required** |
| `CFPB_ENV`, `MINIO_ENDPOINT`, `LAKE_BUCKET`, `MONGO_URI`, `MONGO_DB`, `OPTION_NUMBER`, `CFPB_API_BASE`, `CFPB_ZIP_URL` | `dev`, `http://minio:9000`, `cfpb-lake`, `mongodb://mongo:27017`, `cfpb`, `2`, official CFPB URLs | Environment, storage, serving layer, option and sources | No |
| `API_PAGE_SIZE` | `1000` | Records per API page | Rarely |
| `API_MIN_INTERVAL_SECONDS` | `1.5` | Pause between requests; values below 1.5 are refused outside tests | Only upwards |
| `API_MAX_RETRIES`, `API_TIMEOUT_SECONDS` | `5`, `120` | Retry limit; time allowed for a response (a connection must open within 10 s) | `2` and `30` for a live demonstration (D-21) |
| `OVERLAP_DAYS` | `60` | Days before the high-water mark that every run re-reads | With care (section 6) |
| `MAX_WINDOW_DAYS` | `31` | Longest request window | Rarely |
| `MAX_SCHEDULED_WINDOW_DAYS` | `180` | Longest window a scheduled run may ask for; a longer one is refused before any request (section 6) | For one catch-up run |
| `COLLECT_EVERY_HOURS` | `12` | Scheduler interval | Yes (12 or 24) |
| `RUN_ON_START` | `false` | Scheduler only: `true` runs a first cycle at start-up | Yes |
| `SPARK_DRIVER_MEMORY` | `4g` | Spark driver memory inside the 5 GB container | Not above 4g on 8 GB |
| `DASHBOARD_MONGO_TIMEOUT_MS` | `2500` | Wait before the dashboard shows "database is not available" | Rarely |

### 3.2 `config/*.yaml`

| File | Content | Changing it |
|---|---|---|
| `config/scope.yaml` | The product labels in scope | Changes which rows are staged; needs a new staging and curation |
| `config/taxonomy_mapping.yaml` | Legacy-to-current sub-product and issue-group mapping, with `mapping_version` | An analytical decision: bump the version, then `curate` and `load` (every document is rewritten) |
| `config/quality_thresholds.yaml` | The fail and warn checks of the quality gate, with `version` | Bump the version, then `curate`. Thresholds are never adjusted to make a failing run pass |
| `config/reference/` | State codes and Census population | Regenerated by script; see `SOURCE.md` |

Changes to the mapping or the thresholds need the review described in
[`CONTRIBUTING.md`](../CONTRIBUTING.md).

## 4. First start

```powershell
Copy-Item .env.example .env        # then edit the two MinIO credentials
.\scripts\tasks.ps1 build          # images cfpb-platform-spark and cfpb-platform-base
.\scripts\tasks.ps1 up             # MinIO, bucket creation, MongoDB; waits until healthy
.\scripts\tasks.ps1 status         # containers and the pipeline status summary
```

```sh
cp .env.example .env
make build
make up
make status
```

- The first `build` downloads PySpark (434 MB). It took 39 minutes on the development laptop on a slow
  connection (D-13) and is cached afterwards.
- `up` creates the buckets `cfpb-lake` and `cfpb-lake-test`. It refuses to start without `.env`.
- On an empty stack, `status` reports no manifest, `"published": false` and zero documents.

To check the installation without any download, run the committed sample (4,430 real rows, 3,926 in
scope): `.\scripts\tasks.ps1 historical --sample` (`make historical ARGS="--sample"`). It ended with
3,926 curated and 3,926 loaded rows in 172 s in the test environment ([testing.md](testing.md)).

**Do not mix the sample and the full data in one environment.** Staging always takes the newest archive
in the raw layer, so loading the sample after a full load would rebuild the curated dataset and the
serving layer from the sample. The command therefore refuses: when the raw layer already holds a real
archive, `historical --sample` stops at its first step with exit code 1 and writes nothing. Use a fresh
stack, or `reset` first (section 11). `historical --sample --replace-full-dataset` does it on purpose;
to come back, run `historical` again (the full archive is stored again, staged, curated and loaded).

To see the curation rules reject bad records without any stack, run `.\scripts\tasks.ps1 bad-records`
(`make bad-records`): it curates the 17 rows of `tests/fixtures/bad_records.csv` in a temporary directory
in about a minute and prints the rejected rows with their reasons. It never opens the lake or MongoDB.

## 5. Full historical load

```powershell
.\scripts\tasks.ps1 historical
```

```sh
make historical
```

The task downloads the official archive with a streaming `GET`. If `data/cache/complaints.csv.zip`
exists (a copy of the official file placed there by hand), the task passes it as `--cache-file` and no
download takes place; the source headers are then probed and recorded in the manifest.

| Step | What happens | Measured on 2026-11-28 | Evidence |
|---|---|---|---|
| `ingest` | The ZIP and its extracted CSV are streamed into `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/`, hashed and counted on the way; `manifest.json` is written | 335.8 s from the local cache (373 MB ZIP, 5.9 GB CSV) | `full_load_manifest.json` |
| `stage` | Spark reads all 19,514,116 rows, checks the count against the manifest and writes the 503,228 in-scope rows as Parquet | 138.9 s | `stage_manifest.json` |
| `curate` | Spark unions staging with every successful API run, applies the rules, runs the quality gate, writes the curated dataset and four aggregates, and writes the pointer `_CURRENT.json` last | 141.8 s | `quality_report.json`, `curated_pointer.json` |
| `load` | The published dataset is upserted into MongoDB and the aggregates are swapped in atomically | 142 to 198 s for the first load | [`database/schema.md`](../database/schema.md) |

Allow about 13 minutes in total from a local copy. The download time of the 373 MB archive depends on
the connection and has not been measured through the collector.

Expected output: structured JSON log lines, then one summary line of this shape (values of the real
run):

```json
{"command": "historical", "run_id": "...", "status": "success", "duration_seconds": ...,
 "steps": {"ingest": {...}, "stage": {...}, "curate": {...}, "load": {...}},
 "raw_records": 19514116, "staged_rows": 503228, "curated_rows": 503228,
 "quality_status": "warn", "serving": {...}, "error": null}
```

`quality_status` is `warn` on the real data by design: five source rows have an empty issue and cannot
be mapped (D-07). A warning does not stop anything.

Running the command again with the same archive stores nothing, on the same day or on a later one: the
ingestion compares the SHA-256 (and, for a download, the ETag) with the newest archive in the raw layer
and reports `already_ingested` (8.7 s measured on the same day), and staging is skipped because that
archive is already staged. A different archive on the same day goes to a `run_id=` sub-prefix; nothing is
overwritten.

After loading an archive from a local cache, run one incremental collection (section 6) before relying
on the latest days (D-09).

## 6. Incremental collection

### 6.1 What the collector does

- It filters and sorts on `date_received`, the only field the API can filter and sort deterministically.
- The **high-water mark** is the latest (`date_received`, `complaint_id`) successfully collected, stored
  at `state/cfpb_api/high_water_mark.json`. It advances only after a run ends as `success` or
  `success_empty`, and never moves backwards. If it does not exist yet, the starting point is computed
  from the archive's `Last-Modified` date minus one day.
- The **overlap window**: each run reads from the mark minus `OVERLAP_DAYS` (60) to today (UTC), in
  consecutive sub-windows of at most 31 days. Recent days are thin because of publication lag, and
  response fields keep changing for weeks; the overlap re-reads them. Re-reading cannot inflate counts,
  because curation keeps one row per complaint ID.
- Every page is stored in `raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<run_id>/` before it is parsed. A
  response with zero hits is a stored, successful empty run. A request that still fails after 5 retries
  marks the run `failed`: the stored pages are kept, the mark is unchanged, and curation ignores the run.
- A change to a record older than the overlap is not seen by the collector. To reconcile, run
  `historical` again: the archive is rebuilt daily at the source and becomes the newest version of every
  record.

### 6.2 Manual run

```powershell
.\scripts\tasks.ps1 incremental
```

```sh
make incremental
```

Steps: `collect`, `curate`, `load`. This is exactly what the scheduler runs. On the full data, expect
the collection to take seconds to a few minutes (at least 1.5 s per page of 1,000 records), curation
about 142 s and a load with few changes 20 to 51 s.

### 6.3 Date-bounded replay

```powershell
.\scripts\tasks.ps1 incremental --from 2026-11-20 --to 2026-11-28
```

```sh
make incremental ARGS="--from 2026-11-20 --to 2026-11-28"
```

Both dates are required together and are inclusive. A replay stores new raw pages and a new manifest
but does not move the mark backwards. The run of 2026-11-28 over this window was the first bounded
collection, not a second one (`incremental_run_manifest.json`): 1 request, 392 records in 1.8 s; all
392 were exact duplicates of archive rows and the curated count stayed at 503,228.
The same window was collected a second time on 2026-11-29 through this command
(`docs/evidence/incremental_replay_manifest.json`): 392 records again, 0 documents inserted or updated,
503,228 unchanged, the mark not moved, 187 s in total.

### 6.4 Scheduler

```powershell
.\scripts\tasks.ps1 scheduler            # start in the background
.\scripts\tasks.ps1 logs scheduler       # follow its log
docker compose --profile scheduler stop scheduler
```

```sh
make scheduler
make logs ARGS=scheduler
```

The scheduler runs the incremental pipeline every `COLLECT_EVERY_HOURS` (12), one instance at a time,
with missed runs folded into one. It waits one interval before the first cycle unless `RUN_ON_START=true`.
A failed cycle is logged and the schedule continues. Stop the scheduler before a manual job or a test
run. The cycle function is unit-tested, and one real cycle was observed in the container on 2026-11-29
with `RUN_ON_START=true` ([`evidence/scheduler_cycle.log`](evidence/scheduler_cycle.log)): 18 pages and
15,088 records over the 60-day overlap, 0 documents inserted or updated, 503,228 unchanged, next run set
12 hours later. A cycle after a real 12-hour wait has not been observed.

## 7. Curation and the quality gate

```powershell
.\scripts\tasks.ps1 curate
```

```sh
make curate
```

Curation is a pure function of the raw layer: the same raw inputs give the same rows and hashes, so it
is always safe to re-run. It writes the quality report and the quarantined rows to
`quality/run_id=<run_id>/` for every run, passed or failed. Checks and thresholds are listed in
[data-quality.md](data-quality.md).

| Exit code | Meaning |
|---|---|
| 0 | Published |
| 1 | Error |
| 2 | **The quality gate refused to publish.** A `fail` check was violated |

On exit code 2 the previously published dataset, its pointer and MongoDB are untouched, the load is not
run, and the dashboard keeps serving the last good dataset. The task runner prints the JSON summary and
then reports that `docker compose` failed with exit code 2 (`make` reports `Error 2`).

What to do when the gate fails:

1. Read `error` in the summary line: it names the failed checks and the report key.
2. Open `quality/run_id=<run_id>/quality_report.json` in the MinIO console (<http://localhost:9001>) and
   read the `checks` and `validity` sections. Rejected rows are in `rejected/` with their
   `reject_reasons`.
3. Fix the cause: a parsing or mapping rule, or, after a source change, the expected schema
   (a changed CSV header or API key set stops the job with `SchemaDriftError`).
4. Run `curate` again, then `load`.

Fail checks: duplicate curated IDs, null complaint ID or date received, unbalanced reconciliation,
rejected share above 0.5 %, zero curated rows.

## 8. MongoDB load and index benchmark

```powershell
.\scripts\tasks.ps1 load
.\scripts\tasks.ps1 load --full-refresh     # rewrite every document
```

```sh
make load
make load ARGS="--full-refresh"
```

The load reads only a published dataset: it refuses to run when the pointer is missing, the dataset is
empty or the Parquet row count differs from the pointer. It writes only new and changed documents
(compared by `record_hash` and mapping version), deletes documents that left the curated set, rebuilds
the four aggregates in temporary collections and swaps them in atomically. It exits non-zero unless
curated rows = `complaints` documents = sum of `agg_monthly_cube.complaints`. A repeat load with nothing
changed wrote 0 documents in 20 to 51 s.

The serving layer is disposable. If MongoDB is lost, `up` and `load` rebuild it from the lake.

Index benchmark (drops and recreates the query indexes, so do not run it during a demonstration or
while a job is running):

```sh
docker compose run --rm app python -m database.benchmark_indexes
```

Results of the recorded run are in [`evidence/index_benchmark.md`](evidence/index_benchmark.md).
`docker compose run --rm app python -m database.queries --list` lists the ten named queries.

## 9. Analysis and dashboard

```powershell
.\scripts\tasks.ps1 analysis        # rewrites analytics/outputs
.\scripts\tasks.ps1 dashboard       # http://localhost:8501
```

```sh
make analysis
make dashboard
```

`analysis` answers the five questions from MongoDB and exits 1 when a table that covers every complaint
does not sum to the curated row count. Re-run it after every load.

The dashboard needs no restart after a load: results are cached for 10 minutes under a key that contains
the serving refresh timestamp, so a new load invalidates everything at once. After a code change, restart
it with `docker compose --profile dashboard restart dashboard`. It shows a full-page message with the
start command when MongoDB is unreachable, and one with the load command when nothing is loaded.

## 10. Monitoring and status

```powershell
.\scripts\tasks.ps1 status --pretty
```

```sh
make status ARGS="--pretty"
```

`status` is read-only. After the container list it prints one JSON document
(saved example: [`evidence/pipeline_status.json`](evidence/pipeline_status.json)):

| Key | What to check |
|---|---|
| `freshness` | `latest_date_received`, `latest_serving_refresh_at`, `quality_status` |
| `high_water_mark` | Where the next incremental run resumes |
| `reconciliation` | `raw_in_scope_equals_staged` and `curated_equals_serving` must both be `true` |
| `lake` | Newest archive manifest, number of API runs, staging and curated row counts |
| `mongo.latest_runs` | Latest run of every type with its status and duration |

Other places to look:

- **Run log.** MongoDB collection `pipeline_runs`, one document per run. For the five most recent:

  ```sh
  docker compose exec mongo mongosh cfpb --quiet --eval "db.pipeline_runs.find({}, {run_type: 1, status: 1, started_at: 1, duration_seconds: 1}).sort({started_at: -1}).limit(5).toArray()"
  ```

- **Manifests.** In the MinIO console (<http://localhost:9001>, credentials of `.env`), bucket
  `cfpb-lake`: `manifest.json` next to each archive, `run_manifest.json` in each API run folder,
  `_stage_manifest.json`, `_CURRENT.json` and `quality_report.json`.
- **Logs.** Jobs log JSON lines with the `run_id` on every line to the terminal. For services:
  `.\scripts\tasks.ps1 logs mongo` (`make logs ARGS=mongo`).
- **Dashboard.** The page "Data quality and lineage" shows freshness, the reconciliation, the quality
  checks, the high-water mark and the latest runs.

## 11. Routine operations

| Action | PowerShell | make | Effect |
|---|---|---|---|
| Stop | `.\scripts\tasks.ps1 down` | `make down` | Stops every container; volumes and data are kept |
| Start again | `.\scripts\tasks.ps1 up`, then `dashboard` and `scheduler` if wanted | `make up` | Data is as it was |
| Logs | `.\scripts\tasks.ps1 logs` or `logs <service>` | `make logs ARGS=<service>` | Follows the last 100 lines |
| Rebuild images | `.\scripts\tasks.ps1 build` | `make build` | Needed after a change to `requirements/` or `docker/` |
| Check the code | `.\scripts\tasks.ps1 lint`, then `test` | `make lint`, `make test` | `ruff check`, `ruff format --check`; the test suite on the test bucket and database ([testing.md](testing.md)) |
| Reset | `.\scripts\tasks.ps1 reset` | `make reset` | See the warning below |

**Warning: `reset` deletes the volumes `minio-data`, `mongo-data` and `spark-tmp`**, that is the raw
archive copies, every stored API response, the curated dataset and the MongoDB database. It asks you to
type `reset` and deletes nothing on any other answer. The archive can be loaded again (a file in
`data/cache/` on the host survives a reset), but stored API responses of past runs cannot be fetched
again as they were.

## 12. Backup and restore

What matters is the raw layer (MinIO); everything else is derived from it. These plain Docker commands
are not wrapped by the task runner and were not part of a recorded run: try them once before relying on
them. The volume names carry the Compose project prefix `cfpb_`.

Back up MongoDB while the stack is running:

```powershell
docker compose exec mongo mongodump --db cfpb --gzip --archive=/tmp/cfpb.archive.gz
docker compose cp mongo:/tmp/cfpb.archive.gz .\backup\cfpb.archive.gz
```

Restore it:

```powershell
docker compose cp .\backup\cfpb.archive.gz mongo:/tmp/cfpb.archive.gz
docker compose exec mongo mongorestore --gzip --archive=/tmp/cfpb.archive.gz --drop
```

Back up the lake volume with the stack stopped (`down` first):

```powershell
docker run --rm -v cfpb_minio-data:/data:ro -v "${PWD}\backup:/backup" alpine tar czf /backup/minio-data.tgz -C /data .
```

Restore it into an empty volume, then start the stack:

```powershell
docker run --rm -v cfpb_minio-data:/data -v "${PWD}\backup:/backup" alpine tar xzf /backup/minio-data.tgz -C /data
```

Without any backup, recovery is still possible: `up`, `historical`, `incremental` rebuild everything
except the exact API responses of past runs.

## 13. Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| `error during connect` or "cannot connect to the Docker daemon" | Docker Desktop is not running | Start Docker Desktop, wait until it is ready, then `up` |
| PowerShell refuses to run `tasks.ps1` | Script execution policy | Section 1; after a ZIP download also `Unblock-File .\scripts\tasks.ps1` |
| `No .env file` | `.env` missing | `Copy-Item .env.example .env` and set the credentials |
| `port is already allocated` on 9000, 9001, 27017 or 8501 | Another program uses the port | Find it with `netstat -ano \| findstr :8501` and stop it, or change the left-hand port in `docker-compose.yml` (the containers still talk to each other on the internal ports) |
| A job cannot reach MinIO (`UnknownHostException: minio`, connection refused) | MinIO not started, or memory pressure from a second job | `status`; `up`; `logs minio`; make sure only one job runs |
| HTTP 403 from the CFPB | The CDN rejects browser-like, empty or custom User-Agents; `HEAD` on the archive is always 403 | Keep the default `python-requests` User-Agent; never spoof a browser. A 403 is not retried. Try again later or from another network |
| HTTP 429 from the API | Rate limit (about 60 requests per minute) | The collector honours `Retry-After` (up to 120 s) and retries up to 5 times. If the run still fails, it is marked `failed`, the mark is unchanged; run `incremental` again later. Do not lower `API_MIN_INTERVAL_SECONDS` |
| Exit code 2 from `historical`, `incremental` or `curate` | The quality gate failed | Section 7. Nothing was published; the dashboard still serves the previous dataset |
| `load` refuses to run | No published dataset, or its row count differs from the pointer | Run `curate` first; if a curation was interrupted during publication, run it again |
| Dashboard shows old figures | Curation ran without a load, or the browser tab is stale | Run `load`; reload the page. Cached results expire after 10 minutes and are invalidated by every load |
| Dashboard shows "The database is not available" | MongoDB stopped | `up`, then press Retry |
| A run stays `running` in `pipeline_runs` | The process was killed (Docker stall, closed terminal) | Check with `status` that no job container is still running, then run the command again: every step is idempotent, and the new command marks the old document `abandoned` |
| "another pipeline run is in progress" | Another orchestrator command or a scheduler cycle holds the lock, or a killed run left it behind (it expires after two hours) | Wait for the other run. If no job container is running (`status`), repeat the command with `--break-lock` |
| `historical --sample` fails with "refusing to ingest the sample" | The raw layer holds a real archive; the sample would replace the full dataset | Nothing was written. Use a fresh stack for the sample, or add `--replace-full-dataset` if that is what you want |
| "the scheduled window ... spans N days, more than MAX_SCHEDULED_WINDOW_DAYS" | The high-water mark is very old (the stack was off for months) | Catch up with bounded runs, oldest first: `incremental --from D --to D`; each one advances the mark. Or set `MAX_SCHEDULED_WINDOW_DAYS` higher for one run |
| Job killed, Docker returns HTTP 500, `CANNOT_OPEN_SOCKET` | Out of memory: two heavy containers, or Docker has less than 8 GB | Stop the other job or the scheduler; give Docker 8 GB; keep `SPARK_DRIVER_MEMORY=4g`; run the job again. Every failure observed left the published dataset intact |
| Disk full | Several dated copies of the 5.9 GB extracted CSV, or Spark scratch space | `docker system df` shows what uses the space. Free space outside the lake first (unused images, `docker builder prune` for the build cache). The raw layer is meant to be kept: do not load the same archive again on a later day without need |

## 14. Security notes

- The published ports (MinIO 9000 and 9001, MongoDB 27017, dashboard 8501) are bound to `127.0.0.1`.
  The platform is not hardened for a network.
- The only credentials are the MinIO root user and password in the git-ignored `.env`. Replace the
  placeholders of `.env.example`.
- **MongoDB runs without authentication**, and the dashboard is read-only by its code, not by a database
  role. Do not bind the ports to `0.0.0.0` or reuse the Compose file on a shared host without adding
  authentication and TLS. More in [`SECURITY.md`](../SECURITY.md).
## 15. Known limitations

- The lock (section 2) does not cover test runs or job modules started directly.

- During the lake publication (about 11 s) the curated prefix has no pointer; a load started in that
  window refuses to run and can simply be repeated. If curation is killed inside that window the lake has
  no published dataset until `curate` is run again; MongoDB and the dashboard keep the previous load.

- The scheduler counts its interval from the start of its container. A container restarted more often
  than every `COLLECT_EVERY_HOURS` hours never reaches a cycle unless `RUN_ON_START=true`.
- Revisions of records older than the 60-day overlap arrive only with a new historical load.
- The real HTTP download of the archive and retries against the live API have been tested with mocked
  HTTP only ([testing.md](testing.md), section 5).
- On Linux the containers run as uid 1000; another host uid needs
  `chmod -R a+rwX analytics/outputs docs/evidence data/sample` first. `make` was checked with dry runs.
- Timings are from one shared laptop.

More detail: [defects-log.md](defects-log.md) and the open items of
[requirements-traceability.md](requirements-traceability.md).
