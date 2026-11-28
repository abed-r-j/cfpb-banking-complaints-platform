# Platform contract (single source of truth for all modules)

Project: **Public Banking Complaints Data Platform** — course 020IABDM2 Big Data Frameworks, USJ (Saint Joseph University of Beirut), Group 11, **option 2: Checking and savings accounts**.
Every module must follow this contract so the pieces integrate. If code and this file disagree, fix one of them in the same change.

## 1. Verified source facts (probed live on 2026-11-28)

- Bulk archive: `https://files.consumerfinance.gov/ccdb/complaints.csv.zip` (373 MB, one ZIP64 member `complaints.csv`, 5.92 GB, rebuilt daily about 10:17 UTC; the archive of 2026-11-28 has exactly 19,514,116 data rows, SHA-256 `3198e6ae7591fdd6006938491f88a87c8c01a5efde9846d7b23b6f9746561cbe`, full profile in `docs/evidence/full_archive_profile.json`). `HEAD` returns 403; use a streaming `GET`. Read `ETag` and `Last-Modified` from the GET response.
- API base: `https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/`.
- **User-Agent:** Akamai returns 403 for browser-like, empty and arbitrary custom User-Agents. Keep the HTTP library's default User-Agent (`python-requests/x`). Never spoof a browser.
- CSV header (15 columns, exact): `Date received,Product,Sub-product,Issue,Sub-issue,Company public response,Company,State,ZIP code,Tags,Submitted via,Date sent to company,Company response to consumer,Timely response?,Complaint ID`. Dates `YYYY-MM-DD`, missing = empty string, rows unsorted, RFC 4180 quoting, LF line endings. **No field contains a line break** (0 of 19,514,116 rows, counted with a CSV parser), so Spark can read the extracted CSV splittably without `multiLine`. No row has a field count other than 15. Earliest `Date received` in the whole archive: 2011-12-01.
- API `_source` keys: `complaint_id` (string), `date_received`, `date_sent_to_company` (ISO UTC timestamps `2026-10-08T09:17:11.000Z`), `product`, `sub_product`, `issue`, `sub_issue`, `company`, `company_public_response`, `company_response`, `state`, `zip_code`, `tags`, `submitted_via`, `timely`. Missing = JSON `null`. The CSV date equals the first 10 characters (UTC date) of the API timestamp (60/60 records cross-checked).
- No narratives, no "consumer disputed", no "consent" fields exist any more (releases 22 and 24, 2026).
- API parameters: `product` (exact, case-sensitive, repeat the parameter for OR), `date_received_min` / `date_received_max` (`YYYY-MM-DD`, **both inclusive**, UTC days), `sort=created_date_asc` (sort key `[epoch_ms, "<id>"]`), `size` (max 10000), `no_aggs=true`, `search_after=<sort[0]>_<sort[1]>` from the last hit. **`frm` is ignored by the live API; only `search_after` paginates.** Stop when a page has fewer than `size` hits. `hits.total.value` is exact. `_meta` has `last_updated`, `last_indexed`, `total_record_count`, `is_data_stale`, `has_data_issue`, `license` ("CC0").
- There is **no updated-since filter**. Records change after publication ("In progress" becomes a closed status; a public response may be added later).
- Throttling: HTTP 429 with `Retry-After`; about 60 requests/minute. HTTP 424 for malformed `search_after` or `size>10000`. Unknown parameters are silently ignored; a wrong product label returns 200 with zero hits.
- Scope (exact label match, never a date split): `Product IN ('Checking or savings account', 'Bank account or service')`. Live count on 2026-11-28: 417,030 + 86,198 = 503,228, received 2012-03-01 to 2026-11-27.

## 2. Repository layout

Top-level directories required by the brief: `ingestion/`, `processing/`, `database/`, `analytics/`, `dashboard/`, `tests/`, `config/`, `docs/`; `README.md` and `docker-compose.yml` at the root. Also allowed: `docker/`, `scripts/`, `.github/`, `data/` (git-ignored except `data/sample/`).
All eight directories that hold Python are importable packages (`__init__.py`); code is run as modules from the repo root (`python -m ingestion.historical_load`). Python 3.12 in containers. No other top-level code package.

| Path | Owner module | Contents |
|---|---|---|
| `config/` | foundation | `settings.py` (pydantic-settings, env-driven), `scope.yaml`, `taxonomy_mapping.yaml`, `quality_thresholds.yaml`, `reference/` (state codes, state population), `.env.example` lives at repo root |
| `ingestion/` | acquisition | `storage.py` (S3 client helpers), `historical_load.py`, `api_client.py`, `incremental.py`, `state.py` (high-water mark), `scheduler.py`, `run_log.py` |
| `processing/` | data engineering | `spark_session.py`, `schemas.py`, `reference.py` (rules loaded from `config/`), `transforms.py`, `quality.py` (pure report logic), `quality_metrics.py` (Spark aggregations), `aggregates.py`, `inputs.py` (raw-layer discovery), `lake_store.py` (small-object access, S3 or local directory), `jobs/stage_full_load.py`, `jobs/curate.py` |
| `database/` | database | `client.py`, `lake.py` (pyarrow access to the lake, no Spark), `documents.py` (pure row-to-document and diff rules), `load.py`, `indexes.py`, `run_log.py`, `queries.py`, `benchmark_indexes.py`, `schema.md`, `example_queries.md` (generated) |
| `analytics/` | analytics | `metrics.py`, `analysis.py`, `notebooks/`, `outputs/` |
| `dashboard/` | delivery | `app.py`, `pages/`, `data_access.py`, `components.py` |
| `scripts/` | foundation | `pipeline.py` (orchestrator), `make_sample.py` (sample + archive profile), `fetch_state_population.py`, `fetch_api_fixtures.py`, `tasks.ps1` (a `Makefile` at the root has the same targets) |
| `tests/` | all | `unit/`, `integration/`, `e2e/`, `fixtures/` |

## 3. Runtime topology (Docker Compose, project name `cfpb`)

| Service | Image | Purpose | Ports |
|---|---|---|---|
| `minio` | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | Raw/curated object storage (upstream `minio/minio` was removed from Docker Hub; this is the maintained community build) | 9000, 9001 |
| `minio-init` | `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` | Creates the bucket | – |
| `mongo` | `mongo:8.0.38` | Serving layer | 27017 |
| `app` (profile `jobs`) | local `cfpb-platform-spark:1.0.0` (Python 3.12 + JRE 17 + `pyspark==4.0.5` + `hadoop-aws-3.4.1.jar` + AWS SDK `bundle-2.24.6.jar`) | One-off jobs: `docker compose run --rm app python -m ...` | – |
| `scheduler` (profile `scheduler`) | same Spark image | APScheduler: runs the incremental pipeline every `COLLECT_EVERY_HOURS` (default 12). Start with `docker compose --profile scheduler up -d scheduler` | – |
| `tests` (profile `jobs`) | same Spark image | `docker compose run --rm tests`: pytest with `CFPB_ENV=test`, `LAKE_BUCKET=cfpb-lake-test`, `MONGO_DB=cfpb_test` forced | – |
| `dashboard` (profile `dashboard`) | local `cfpb-platform-base:1.0.0` (Python 3.12, no JVM) | Streamlit. Start with `docker compose --profile dashboard up -d dashboard` | 8501 |

Named volumes only for data (`minio-data`, `mongo-data`, `spark-tmp`); source code is bind-mounted read-only at `/app`. Spark runs `local[*]` inside the container with a 4 GB driver; Docker has 8 GB in total. One multi-stage `docker/Dockerfile` with targets `base` and `spark`; containers run as the non-root user `app` (uid 1000). Plain `docker compose up -d` starts only MinIO, the bucket init (creates `${LAKE_BUCKET}` and `cfpb-lake-test`) and MongoDB. Published ports are bound to `127.0.0.1`. In the `app` service only `analytics/outputs` and `docs/evidence` are writable; `/tmp/spark` is the `spark-tmp` volume.

Environment variables (all in `.env.example`, read through `config.settings.get_settings()`): `CFPB_ENV` (`dev`|`test`), `MINIO_ENDPOINT` (`http://minio:9000`), `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `LAKE_BUCKET` (`cfpb-lake`), `MONGO_URI` (`mongodb://mongo:27017`), `MONGO_DB` (`cfpb`), `OPTION_NUMBER` (`2`), `CFPB_API_BASE`, `CFPB_ZIP_URL`, `API_PAGE_SIZE` (`1000`), `API_MIN_INTERVAL_SECONDS` (`1.5`), `API_MAX_RETRIES` (`5`), `API_TIMEOUT_SECONDS` (`120`), `OVERLAP_DAYS` (`60`), `MAX_WINDOW_DAYS` (`31`), `COLLECT_EVERY_HOURS` (`12`), `SPARK_DRIVER_MEMORY` (`4g`). The `scheduler` service additionally reads `RUN_ON_START` (`false`; `true` runs a first cycle at start-up) straight from the environment.
Tests and experiments must use `LAKE_BUCKET=cfpb-lake-test` and `MONGO_DB=cfpb_test` so they never touch real data. `Settings` enforces this: with `CFPB_ENV=test` it refuses a bucket not ending in `-test` or a database not ending in `_test`, and `tests/conftest.py` forces the three variables. `Settings` reads environment variables only (no `.env` parsing in Python; Compose injects them). Outside `CFPB_ENV=test`, `API_MIN_INTERVAL_SECONDS` below 1.5 is rejected. Object keys are built only through `get_settings().lake` (`config.settings.LakeLayout`).

## 4. Object layout in the lake bucket

```
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip          original archive, never overwritten
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/extracted/complaints.csv    extracted copy
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/manifest.json
raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<run_id>/response_00001.json   verbatim API response body per page
raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<run_id>/run_manifest.json
state/cfpb_api/high_water_mark.json
staging/full_load_scoped/option=2/ingest_date=YYYY-MM-DD/              Parquet: in-scope rows of one archive, source columns only
staging/full_load_scoped/option=2/ingest_date=YYYY-MM-DD/_stage_manifest.json
curated/complaints/option=2/year=YYYY/month=MM/                       Parquet, curated schema
curated/complaints/option=2/_CURRENT.json                             pointer: marks the published dataset as complete
curated/aggregates/option=2/<aggregate_name>/                         Parquet
quality/run_id=<run_id>/quality_report.json
quality/run_id=<run_id>/rejected/                                     Parquet of quarantined records with reasons
```

- Staging Parquet: the 15 source columns as strings with **unmodified values**, renamed to the API key names (`date_received`, `product`, `sub_product`, `issue`, `sub_issue`, `company_public_response`, `company`, `state`, `zip_code`, `tags`, `submitted_via`, `date_sent_to_company`, `company_response`, `timely`, `complaint_id`). `_stage_manifest.json`: `stage_run_id`, `staged_at`, `source_manifest`, `source_object`, `archive_sha256`, `ingest_date`, `ingest_run_id`, `rows_read_total`, `rows_expected_from_manifest`, `rows_in_scope`, `rows_out_of_scope`, `rows_malformed`, `rows_per_product`, `rows_in_scope_per_product`, `staged_rows`, `csv_reader` (`multi_line` and how it was verified), timings. An archive is staged once (same `archive_sha256` and manifest key: skipped unless `--force`).
- Curated Parquet: partition directories are `year=YYYY/month=MM` (month zero-padded); `year` and `month` are read back as integers by partition inference; one file per month, sorted by `complaint_id`.
- `_CURRENT.json` (written last by `curate`, removed first by the next publication): `curation_run_id`, `curated_at`, `published_at`, `as_of_date`, `quality_status`, `quality_report` (key), `mapping_version`, `input_fingerprint`, `inputs`, `counts` {`curated_rows`, `partitions`, `aggregates` {name: rows}}, `latest_date_received`, `latest_ingested_at`, `curated_prefix`, `aggregates_prefix`, `partition_columns`, `columns`. **Readers of the curated layer must read this pointer first**: if it is missing, a publication is in progress or has never happened.
- `rejected/` Parquet: raw identifier and dates (`complaint_id_raw`, `date_received_raw`, `date_sent_to_company_raw`), the other source fields, `reject_reasons` (array of codes: `missing_complaint_id`, `non_numeric_complaint_id`, `missing_date_received`, `unparseable_date_received`, `date_received_in_future`, `date_received_before_cfpb_opened`), lineage, `record_hash`, `curation_run_id`.

- If a second archive is downloaded on the same day with a different ETag, it goes to `ingest_date=YYYY-MM-DD/run_id=<run_id>/...`; nothing is ever overwritten. The same archive (same ETag or same SHA-256) on the same day is not stored again: the run reports `already_ingested`. The check is per ingest day. `ingestion.historical_load.latest_full_load_manifest()` returns the newest manifest (by `ingest_started_at`) whatever its prefix.
- `run_id` format: `YYYYMMDDTHHMMSSZ-<8 hex>` (UTC).
- `manifest.json` (full load): `source_url`, `ingest_started_at`, `ingest_finished_at`, `run_id`, `http_status`, `etag`, `last_modified`, `archive_object`, `archive_size_bytes`, `archive_sha256`, `extracted_object`, `extracted_size_bytes`, `extracted_sha256`, `csv_header`, `record_count` (data rows, counted with a CSV parser while streaming), `tool_version`. Additional lineage fields: `acquisition_mode` (`download` | `local_cache` | `sample`), `bucket`, `ingest_date`, `member_name`, `member_modified` (build time of the CSV recorded in the ZIP), `in_scope_products`, `in_scope_record_count`, `malformed_row_count` (rows whose field count is not 15), `source_probe`, `duration_seconds`. With `local_cache` the archive is read from disk and `http_status`/`etag`/`last_modified` come from a header-only streaming GET of the source (`source_probe`); they are filled only when the published `Content-Length` equals the local file size, otherwise they are null. With `sample` they are null and `source_url` is `repo://data/sample/complaints_sample.csv.zip`.
- `run_manifest.json` (API run): `run_id`, `started_at`, `finished_at`, `status` (`success`|`success_empty`|`failed`), `endpoint`, `params` (non-secret), `windows` [{`date_received_min`, `date_received_max`, `pages`, `records`, `expected_total`}], `pagination` (last `search_after`), `http_statuses`, `retry_count`, `raw_objects` [{`key`, `sha256`, `records`}], `record_count`, `unique_complaint_ids`, `api_meta` (`last_updated`, `last_indexed`, `total_record_count`, `is_data_stale`, `has_data_issue`), `high_water_mark_before`, `high_water_mark_after`, `error`. `http_statuses` maps each status code (or exception class for a request without a response) to its count; `pagination` is `{last_search_after, pages}`; each `windows` entry also has `unique_complaint_ids`; `raw_objects[].records` is null for a body that could not be parsed; `high_water_mark_before` is the stored mark, or the computed initial one (`updated_by_run` starts with `initial:`); `high_water_mark_after` is the mark stored when the run ended (null if none). Additional fields: `warnings`, `request_count`, `replay`, `ingest_date`, `tool_version`.

## 5. Incremental logic

- Date field: `date_received` (the only one the API can filter and sort deterministically).
- High-water mark (HWM): `{"date_received": "YYYY-MM-DD", "complaint_id": <int>, "updated_by_run": <run_id>, "updated_at": ...}` = the latest record successfully collected. Initialised from the full-load archive's `Last-Modified` date minus one day if absent (when the manifest has no `Last-Modified`, from `member_modified`; with no full load at all, from the current UTC date). The initial value is computed, not stored; the object is first written by a run that collected at least one record. Ordering key: (`date_received`, `complaint_id`).
- Window for a run: `[HWM.date_received - OVERLAP_DAYS, today (UTC)]`, split into consecutive, non-overlapping sub-windows of at most `MAX_WINDOW_DAYS` (inclusive bounds, so the next sub-window starts the day after). A manual run may pass `--from` / `--to` for a bounded replay; a replay does not move the HWM backwards.
- Every page is written to raw storage **before** it is parsed. A page whose `hits.total.value` is 0 is a *successful empty response* (`success_empty`), stored and logged; a request that still fails after `API_MAX_RETRIES` marks the run `failed`, keeps the raw pages already stored, and leaves the HWM unchanged.
- Retries: bounded exponential backoff with jitter for 429/424/5xx/timeouts; honour `Retry-After`; at least `API_MIN_INTERVAL_SECONDS` between requests.
- Run validation: unique complaint IDs collected for a sub-window must equal that sub-window's `hits.total.value` from its first page (tolerate growth: `>=`), and `_meta.has_data_issue` / `is_data_stale` true produces a warning recorded in the manifest.
- The HWM advances only after the run reaches `success` or `success_empty`, to the greatest (`date_received`, `complaint_id`) collected, and only if that is later than the stored mark. A `--dry-run` requests and writes nothing (status `dry_run`, no manifest). Any unexpected error during collection also ends as `failed` with a manifest.
- Why 60 days of overlap: publication lag makes the latest days thin, and status fields change for weeks. Revisions older than the overlap are reconciled by re-running the full historical load (ETag-gated), which is the documented reconciliation path.

## 6. Curated schema (Parquet and MongoDB `complaints`)

| Field | Type | Rule |
|---|---|---|
| `complaint_id` | long (Mongo: `_id` and `complaint_id`, int64) | required, unique |
| `date_received` | date (Mongo: BSON Date at 00:00:00 UTC) | required; from CSV date or first 10 chars of API timestamp |
| `date_sent_to_company` | date, nullable | same parsing |
| `year`, `month` | int | from `date_received` |
| `year_month` | string `YYYY-MM` | |
| `product_src`, `sub_product_src`, `issue_src`, `sub_issue_src` | string, nullable | verbatim source labels (trimmed, empty/`None`/`N/A` to null) |
| `product_std` | string | always `Checking or savings account` |
| `sub_product_std` | string | per `config/taxonomy_mapping.yaml`; null maps to `Unknown` |
| `issue_group_std` | string | six harmonised groups per mapping (team's analytical judgement, not a CFPB crosswalk); a combination absent from the mapping gets `Unmapped` and is counted by the `unmapped_labels` check (in the 2026-11-28 archive: 5 current-product rows with an empty issue) |
| `taxonomy_era` | string | `legacy_pre_2017-04` (product `Bank account or service`) or `current` |
| `taxonomy_anomaly` | boolean | current-product rows carrying credit-reporting issues or sub-product `Credit reporting` |
| `ambiguous_legacy` | boolean | legacy sub-product `Cashing a check without an account` |
| `company` | string | trimmed; source casing preserved |
| `company_public_response` | string, nullable | |
| `company_response_src` | string, nullable | verbatim |
| `company_response_std` | string | `Closed with explanation`, `Closed with monetary relief`, `Closed with non-monetary relief`, `Closed (legacy, relief)`, `Closed (legacy, no relief)`, `Closed (legacy, unspecified)`, `In progress`, `Untimely response`, `Unknown` |
| `timely_response` | boolean, nullable | `Yes` true, `No` false (case-insensitive after trim); anything else null and counted as invalid |
| `timely_src` | string, nullable | verbatim |
| `state` | string, nullable | upper-case 2-letter code present in `config/reference/state_codes.csv`, else null |
| `state_src` | string, nullable | verbatim |
| `state_category` | string | `state`, `dc`, `territory` (PR, VI, GU, MP, AS), `military` (AE, AP, AA), `other` (freely associated states FM, MH, PW), `missing`, `invalid` (anything not in `state_codes.csv`, including the literal `UNITED STATES MINOR OUTLYING ISLANDS`) |
| `zip_code` | string, nullable | verbatim; `zip_quality`: `full`, `masked3`, `masked_all`, `missing`, `invalid`; `zip3` string nullable |
| `tags_src` | string, nullable; `tag_older_american`, `tag_servicemember` booleans | |
| `submitted_via` | string | null maps to `Unknown` |
| `days_to_referral` | int, nullable | `date_sent_to_company - date_received` in days; this is CFPB receipt-to-referral, **not** company resolution time |
| `referral_interval_flag` | string | `ok`, `negative`, `missing_date` |
| `source_system` | string | `full_csv` or `api` |
| `source_object` | string | lake key the retained version came from |
| `ingest_run_id`, `ingested_at` | string, timestamp | run that brought the retained version |
| `record_hash` | string | SHA-256 of the 15 normalised source fields |
| `curation_run_id`, `curated_at` | string, timestamp | |

Rejection (quarantine, not curated): missing or non-numeric `complaint_id`; unparseable or missing `date_received`; `date_received` in the future or before 2011-07-21 (CFPB opened). Suspicious but kept (flagged and counted): negative interval, unparseable `date_sent_to_company`, invalid state, invalid timely value, taxonomy anomaly, product/sub-product pair absent from the mapping.

Deduplication rule: one row per `complaint_id`; keep the version with the latest `ingested_at`; on a tie prefer `api` over `full_csv`; on a further tie the greatest `record_hash` (deterministic). The report counts exact duplicates and conflicting duplicates separately: a removed version is *exact* when its `record_hash` equals that of the kept version and *conflicting* otherwise (the report also says which fields differ). Rejected rows never take part in deduplication. `ingested_at` is the start of the run that fetched the version: `ingest_started_at` of the full-load manifest, `started_at` of the API run manifest.

Field conventions: the label columns (`product_src`, `sub_product_src`, `issue_src`, `sub_issue_src`), `company`, `company_public_response`, `zip_code`, `tags_src` and `submitted_via` hold the normalised source text (trimmed; empty, `None` and `N/A` are null). `state_src`, `timely_src` and `company_response_src` hold the untouched source text (null when blank). `record_hash` = SHA-256 (hex) of the 15 normalised source fields in CSV column order, joined with U+001F, null written as U+0000; an API timestamp is first reduced to its first 10 characters, so a CSV row and an API hit of the same unchanged record have the same hash (verified on real data: 392 of 392 API hits of 2026-11-20..28 were exact duplicates of their archive rows).

Curation is a **pure function of the raw layer**: `stage_full_load` converts the newest archive's in-scope rows to Parquet once per archive (skipped when already staged); `curate` unions that staging set with every stored API response, applies the rules, and fully rewrites the curated dataset and aggregates. Re-running with the same raw inputs gives identical output, so replays cannot inflate counts. Only API runs whose manifest status is `success` or `success_empty` are read; `failed` runs and run folders without a manifest are skipped and listed in the report. A CSV header or an API `_source` key set that differs from the expected 15 names stops the job (`SchemaDriftError`). Publication: the curated dataset and the aggregates are written and verified on local scratch space first; then `_CURRENT.json` is deleted, the published prefixes are emptied, the new files are uploaded and `_CURRENT.json` is written last, so no partition of an earlier run survives and a failed run leaves the previous publication untouched. `python -m processing.jobs.curate` exits 0 when published, 2 when a `fail` check blocked publication, 1 on error; `processing.jobs.stage_full_load.run()` and `processing.jobs.curate.run()` are the functions the orchestrator calls.

Quality report (`quality_report.json`): `run_id`, `generated_at`, `mapping_version`, `thresholds_version`, `inputs` (objects, counts, `fingerprint`), `reconciliation` {`raw_full_rows_total`, `raw_full_rows_in_scope`, `raw_api_rows`, `raw_api_rows_in_scope`, `in_scope_inputs`, `out_of_scope`, `rejected`, `exact_duplicates_removed`, `conflicting_duplicates_removed`, `duplicates_removed`, `curated_rows`, `difference`, `balanced` (bool: in_scope_inputs - rejected - duplicates_removed == curated_rows)}, `distribution` (rows by source system, taxonomy era and issue group), `uniqueness`, `completeness` (per field: null count, pct, and `not_applicable` count where a field does not apply, e.g. sub-issue for legacy rows and issues with no sub-issue by design), `validity` (counts plus up to 5 examples per rule), `consistency` (unmapped label pairs, anomalies by issue), `freshness` (latest `date_received`, latest ingestion, age in days), `checks` [{`name`, `dimension`, `severity` (`fail`|`warn`), `threshold`, `observed`, `status` (`pass`|`warn`|`fail`)}], `status` (`pass`|`warn`|`fail`). A `fail` check makes the job exit non-zero **before** the curated dataset is published and before MongoDB is loaded. Thresholds are in `config/quality_thresholds.yaml`, fixed before results were inspected. Fail: duplicate curated IDs > 0, null `complaint_id` or `date_received` in curated > 0, reconciliation not balanced, rejected share > 0.5 %, curated rows = 0. Warn: missing state > 5 %, missing ZIP > 10 %, invalid timely > 0.1 %, negative intervals > 0.1 %, unmapped labels > 0, freshness > 7 days, taxonomy anomalies > 1 %.

## 7. MongoDB serving layer (database `cfpb`)

- `complaints`: one document per curated row, `_id` = `complaint_id` (int64) and a `complaint_id` field with a unique index. Native BSON dates. Loaded with unordered bulk upserts keyed on `_id`; a document is rewritten only when `record_hash` or the mapping version changed; documents whose ID is absent from the curated set are removed in the same load (count reported). Every document also carries `mapping_version` (from the `_CURRENT.json` pointer of the curation run). The load reads only a *published* dataset: it refuses to run when `curated/complaints/option=N/_CURRENT.json` is missing, when the pointer's row count differs from the Parquet files, or when the dataset is empty.
- `agg_monthly_cube`: grain `year_month` × `sub_product_std` × `state` × `submitted_via` × `issue_group_std` × `company_response_std`; measures `complaints`, `timely_yes`, `timely_no`, `timely_invalid`, `interval_n`, `interval_sum_days`, `interval_negative`, `interval_missing`, `tag_older_american`, `tag_servicemember`. Powers every dashboard view that does not need company or sub-issue.
- `agg_issue_monthly`: `year_month` × `taxonomy_era` × `sub_product_std` × `issue_src` × `sub_issue_src` (null kept) with `complaints`.
- `agg_company_monthly`: `year_month` × `company` × `sub_product_std` with `complaints`, `timely_yes`, `timely_no`, `timely_invalid` and one count per response category: `response_closed_with_explanation`, `response_closed_with_monetary_relief`, `response_closed_with_non_monetary_relief`, `response_closed_legacy_relief`, `response_closed_legacy_no_relief`, `response_closed_legacy_unspecified`, `response_in_progress`, `response_untimely_response`, `response_unknown`.
- `agg_state_summary`: per `state` × `year`: `complaints`, `population`, `population_year`, `complaints_per_100k`. `population_year` is the year of the estimate used (the complaint year, or the nearest available year: 2026 uses 2025). `population` and the rate are null where the Census file has no figure (territories other than PR, military codes) and for the row with a null `state` (missing or invalid source state), which is kept so that the aggregate sums to the curated row count.
- Every aggregate keeps all curated rows (null keys form their own group), so `sum(complaints)` equals the curated row count in each of the four. In the cube, `interval_n` and `interval_sum_days` cover rows with `referral_interval_flag = ok`; `interval_n + interval_negative + interval_missing = complaints`.
- `pipeline_runs`: the run log, one document per run with the envelope `{_id: run_id, run_id, run_type, status, started_at, finished_at, duration_seconds, manifest_object, summary, error}`. `run_type` is `ingestion_historical`, `ingestion_incremental` (written by the ingestion jobs), `serving_load` (the MongoDB load: counts read/inserted/updated/unchanged/deleted, rows per aggregate, reconciliation, timings per phase) or `pipeline_<command>` (an orchestrator command with its timed steps; the curation summary is the `curate` step of that document). The load and the orchestrator store their run with `status: "running"` (no `finished_at`) when it starts and replace it with `success` or `failed` when it ends, so a killed process leaves a visible `running` record. `quality_reports`: one document per curation run that was loaded (`_id` = curation run id, the report as written to the lake plus `loaded_at`); the latest is the one with the greatest `generated_at`. `platform_meta`: single document `_id: "freshness"` with `latest_date_received`, `latest_ingestion_at`, `latest_curation_at`, `latest_serving_refresh_at`, `curated_rows`, `curation_run_id`, `load_run_id`, `mapping_version`, `quality_status`, `source_meta` (`full_load`: etag, last_modified, sha256, record_count of the newest archive; `api`: the newest run's `api_meta`).
- Aggregate collections are rebuilt atomically on every load (write to `<name>__tmp`, then `renameCollection` with `dropTarget`). The staged cube must sum to the curated row count before anything served is changed.
- Load reconciliation (non-zero exit otherwise): curated Parquet rows == `complaints` documents == sum of `agg_monthly_cube.complaints`.
- Indexes exist only for real dashboard filters; `database/benchmark_indexes.py` records `explain("executionStats")` before and after on identical queries.

## 8. Orchestration

`python -m scripts.pipeline <command>`:
- `historical [--cache-file PATH] [--sample]` : download (or reuse a local cached archive whose size matches) to raw, manifest, `stage_full_load`, `curate`, `load`.
- `incremental [--from D --to D]` : collector, `curate`, `load`. This is exactly what the scheduler calls.
- `curate`, `load [--full-refresh]`, `status [--pretty]`.
Each command except `status` writes a `pipeline_runs` document (`run_type` `pipeline_<command>`, every step timed) and prints a one-line JSON summary. Exit code: 0 success, 1 failure, 2 when the quality gate refused to publish (the published dataset and MongoDB are then untouched). `status` is read-only and records nothing: it prints the freshness document, the high-water mark and the row counts of every layer (raw manifest, staging, curated Parquet, MongoDB) with the two equalities that must hold (`raw_in_scope_equals_staged`, `curated_equals_serving`). `scripts.pipeline.run_post_ingestion(collection)` (curate, load) is what the scheduler calls after each collection.
The ingestion modules can also be run on their own (`python -m ingestion.historical_load [--cache-file PATH | --sample] [--source-url URL] [--no-probe]`, `python -m ingestion.incremental [--from D --to D] [--dry-run]`); each writes its own `pipeline_runs` document `{_id: run_id, run_id, run_type: "ingestion_historical" | "ingestion_incremental", status, started_at, finished_at, duration_seconds, manifest_object, summary}` (best effort: the lake manifest is the source of truth). The scheduler calls `ingestion.incremental.run()` and then, when the collection did not fail, `scripts.pipeline.run_post_ingestion(result)` with the `IncrementalResult` (a function without parameters is also accepted; a missing function is logged and skipped).

## 9. Contextual source

US Census Bureau state population (public domain, US Government work): one row per state/DC/PR per year 2012-2025 (columns `state`, `state_name`, `state_fips`, `year`, `population`, `reference_date`, `vintage`; 1 July estimates, Vintage 2020 for 2012-2019 and Vintage 2025 for 2020-2025; no 2026 value exists yet, so 2026 rates reuse 2025 and say so), stored at `config/reference/state_population.csv` with a `SOURCE.md` (URL, vintage, retrieval date, licence, join key = 2-letter state code, quality checks). Used only for complaints per 100,000 residents. This is a population denominator, not a bank-customer denominator.

## 10. Engineering rules

- Type hints, docstrings on public functions, `ruff` clean, structured JSON logging (`run_id` on every line).
- No secrets in the repo; `.env` is git-ignored; `.env.example` has placeholders.
- Tests: `pytest` with markers `unit` (no services), `integration` (needs MinIO/Mongo), `e2e`. HTTP is mocked in unit tests; nothing in the test suite calls the real CFPB API unless `-m live`.
- The dashboard reads **only** MongoDB, shows aggregates only (never individual complaints), and never ranks companies by raw counts as "quality".
- Do not commit the full dataset. `data/sample/complaints_sample.csv` (a few thousand real rows, stratified, plus a separate `tests/fixtures/` set of deliberately bad records) is committed.
