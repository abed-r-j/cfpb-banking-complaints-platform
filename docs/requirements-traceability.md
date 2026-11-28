# Requirements traceability

Every requirement and every rubric line of the project brief (*Public Banking Complaints Data Platform*,
020IABDM2, version 2) mapped to where it is satisfied: the file, the command that shows it, and the saved
evidence. Section numbers are those of the brief.

State of this page: 2026-11-28. Status values: **done** (in the repository and verified by a run or a
test), **in progress** (owned and being built; the row names where it will be), **deferred** (waiting
for something outside the team), **gap** (not done; the row says why).

Commands are given in their raw form; `.\scripts\tasks.ps1 <task>` and `make <task>` wrap the common ones.
`app` means `docker compose run --rm app`.

## Open items at a glance

| Item | Status | Note |
|---|---|---|
| Technical report (4,000-5,000 words) | deferred | Waiting for the lecturer's template. The material it needs is in `docs/` (architecture, data dictionary, mapping, quality, testing, defects) |
| Analysis: five questions, script, saved outputs | delivered on 2026-11-28, under review | `docs/analysis/questions.md`, `analytics/analysis.py`, `analytics/outputs/` (analytics lead). This page records that the files exist and that their 56 tests pass; it does not re-verify the findings |
| Streamlit dashboard, four views, filters, freshness, limitations | in progress | `dashboard/` (visualisation and delivery lead) |
| Dashboard tests and automated end-to-end test | in progress | `tests/unit/dashboard/`, `tests/e2e/` |
| Root `README.md`, operating guide, demonstration runbook | in progress | written after the dashboard exists |
| Contribution log and reflection per student | to be written by each member | templates in `docs/team/`; nobody writes these on behalf of someone else |
| First CI run | pending | `.github/workflows/ci.yml` has not run yet; it runs on the first push to GitHub |
| Real download of the archive over HTTP by the collector | gap | The full archive was loaded from a local copy of the official file (same size and ETag as published, verified by a header probe). The download path is tested with mocked HTTP only |
| Scheduled cycle observed end to end in the scheduler container | gap | The scheduler started and stopped cleanly and its cycle function is unit-tested; a real 12-hour cycle has not been observed yet. Planned for the demonstration period |

## Section 3: data source and permitted scope

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Use the CFPB Consumer Complaint Database | `config/settings.py` (`CFPB_ZIP_URL`, `CFPB_API_BASE`), `.env.example` | `docs/evidence/full_load_manifest.json` (`source_url`) | done |
| Initial load from the official full CSV ZIP | `ingestion/historical_load.py` | `app python -m scripts.pipeline historical` | done |
| Scheduled updates from the official API | `ingestion/incremental.py`, `ingestion/scheduler.py` | `app python -m scripts.pipeline incremental` | done |
| Both paths feed the same curated schema | `processing/schemas.py` (`COMMON_SOURCE_SCHEMA`, `CURATED_SCHEMA`), `processing/transforms.py` | `docs/evidence/quality_report.json` (`distribution.rows_by_source_system`) | done |
| Use the listed fields as intended | [data-dictionary.md](data-dictionary.md) | - | done |
| Structured fields only; no streaming, prediction or NLP | whole repository | - | done |
| One public contextual source with purpose, terms, join key, quality checks | `config/reference/state_population.csv`, `config/reference/SOURCE.md`, `scripts/fetch_state_population.py` | `config/reference/state_population_provenance.json` | done |
| Do not present population rates as per-customer rates | `agg_state_summary` documentation; data dictionary section 5 | - | done (dashboard wording: in progress) |

## Section 4: option

| Requirement | Where satisfied | Evidence | Status |
|---|---|---|---|
| One distinct option: 2, checking and savings accounts | `config/scope.yaml` (`Product IN ('Checking or savings account', 'Bank account or service')`) | `docs/evidence/full_archive_profile.json`: 417,030 + 86,198 = 503,228 rows | done |
| Clearly defined filters | `config/scope.yaml`, [taxonomy-mapping.md](taxonomy-mapping.md) section 1 | - | done |

## Section 5: required architecture

| Layer | Required function and minimum evidence | Where satisfied | Evidence | Status |
|---|---|---|---|---|
| Collection | Download the archive, collect increments on a schedule; collector, request parameters, run logs, error handling | `ingestion/` | `docs/evidence/full_load_manifest.json`, `incremental_run_manifest.json`; MongoDB `pipeline_runs` | done |
| Raw storage | Preserve originals by ingestion date and run; raw objects, dated paths, manifests, counts or checksums | MinIO bucket `cfpb-lake`, layout in the contract section 4 | manifests with SHA-256 and record counts | done |
| Processing and curation | Validate, clean, standardise, filter, deduplicate, aggregate; repeatable job, curated records, quality report | `processing/` | `docs/evidence/quality_report.json`, `curated_pointer.json`, `stage_manifest.json` | done |
| Serving storage | Curated records and aggregates; collections, repeatable loading, indexes, example queries | `database/` | `database/schema.md`, `database/example_queries.md`, `docs/evidence/index_benchmark.md` | done |
| Analysis | Reproducible findings; notebook or script, saved outputs, metric definitions | `analytics/analysis.py` (script, `python -m analytics.analysis`), `analytics/metrics.py` (metric definitions), `docs/analysis/questions.md` | `analytics/outputs/analysis_report.md`, `summary.json`, `tables/`, `figures/` | delivered, under review |
| Visualisation | Streamlit dashboard connected to the serving layer | `dashboard/` | - | in progress |
| Operations | Start, run, test, recover; setup instructions, configuration example, tests, operating guide | `docker-compose.yml`, `docker/Dockerfile`, `.env.example`, `scripts/tasks.ps1`, `Makefile`, `tests/` | [testing.md](testing.md) | done except the README and operating guide (in progress) |
| Historical CSV and API responses enter raw separately | `raw/cfpb/full_load/` and `raw/cfpb/api/` | [architecture.md](architecture.md) section 2 | done |
| Small development sample before the full scope | `data/sample/` (4,430 real rows), `scripts/make_sample.py` | `app python -m scripts.pipeline historical --sample` | done |
| Technology substitution needs approval | No substitution of a required tool. The MinIO server image is the community build `pgsty/minio` because `minio/minio` is no longer on Docker Hub; the function (MinIO, S3 API) is unchanged | [architecture.md](architecture.md) section 5 | done; to be mentioned to the lecturer |

## Section 6.1: historical ingestion and raw storage

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Download the full CSV ZIP with a reproducible script | `ingestion/historical_load.py` (`python -m ingestion.historical_load`, or `scripts.pipeline historical`) | `tests/unit/ingestion/test_historical_load.py::test_download_is_stored_with_its_http_lineage_and_gated_by_etag` | done; real HTTP download not exercised (see open items) |
| Store the original archive and an extracted copy in a dated raw location | `raw/cfpb/full_load/ingest_date=2026-11-28/complaints.csv.zip` and `extracted/complaints.csv` | `docs/evidence/full_load_manifest.json` | done |
| Preserve each download without overwriting | `ingestion/storage.py` refuses an existing key; a different archive on the same day goes to `run_id=<run_id>/` | `test_historical_load.py::test_different_archive_on_the_same_day_goes_to_a_run_sub_prefix`, `test_ingestion_minio.py::test_small_objects_round_trip_and_are_never_overwritten` | done |
| Manifest with source URL, ingestion timestamp, file size, checksum, record count | `manifest.json` next to the archive | `docs/evidence/full_load_manifest.json`: 373,082,280 bytes, SHA-256 `3198e6ae...`, 19,514,116 rows | done |
| Another team member can reproduce the load from an empty environment | `docker compose up -d`, then `scripts.pipeline historical` (or `--sample` without any download) | Sample run on the test environment: 4,430 raw, 3,926 staged, curated and loaded, exit 0 in 172 s | done on the sample; a second member repeating it on another machine is planned before the demonstration |
| Keep the raw archive separate from the analysis scope | The raw layer holds all 19,514,116 rows; the scope filter is applied in `processing/jobs/stage_full_load.py` | `docs/evidence/stage_manifest.json` (`rows_read_total`, `rows_in_scope`, `rows_out_of_scope`) | done |
| Storage paths as in the brief's table | Contract section 4; `config/settings.py` (`LakeLayout`) | `docs/evidence/pipeline_status.json` | done |

## Section 6.2: scheduled incremental ingestion

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Run on an agreed schedule (12 or 24 hours); manual trigger runs the same collector | `ingestion/scheduler.py` (`COLLECT_EVERY_HOURS=12`); `scripts.pipeline incremental` calls the same functions | `docker compose --profile scheduler up -d scheduler`; `test_scheduler_and_run_log.py` | done; a real scheduled cycle not yet observed (see open items) |
| Bounded request windows | `ingestion/incremental.py` (`split_windows`, at most `MAX_WINDOW_DAYS=31`, inclusive bounds) | `test_windows_and_state.py` | done |
| Pagination | `ingestion/api_client.py` (`search_after`) | `docs/evidence/incremental_live_pagination_check.json` (4 pages, 392 unique IDs) | done |
| Timeouts, temporary failures, maximum retries | `ingestion/api_client.py` (backoff with jitter, `Retry-After`, `API_MAX_RETRIES=5`, `API_TIMEOUT_SECONDS=120`) | `test_api_client.py` (timeout, 429, 424, 500 to exhaustion) | done (mocked; no retry was needed live) |
| Store each raw response before processing | `iter_pages(..., before_parse=)` writes `response_NNNNN.json` first | `test_incremental.py::test_unparseable_page_is_stored_before_the_run_fails` | done |
| Distinguish a successful empty response from a failed request | statuses `success_empty` and `failed` | `test_incremental.py::test_empty_response_is_a_stored_successful_run`; fixture `tests/fixtures/api_empty_response.json` (real response) | done |
| Log run ID, times, endpoint, parameters, window, pagination state, status, retry count, raw object paths, record counts | `run_manifest.json` and MongoDB `pipeline_runs`; JSON logs with `run_id` on every line (`config/logging.py`) | `docs/evidence/incremental_run_manifest.json` | done |
| High-water mark, advanced only after success | `ingestion/state.py`, `state/cfpb_api/high_water_mark.json` | `docs/evidence/pipeline_status.json` (`high_water_mark`); `test_incremental.py::test_http_500_until_exhaustion_fails_the_run_and_keeps_raw_pages_and_mark` | done |
| Documented overlap | `OVERLAP_DAYS=60`; contract section 5; [architecture.md](architecture.md) section 3 | `test_incremental.py::test_scheduled_run_starts_overlap_days_before_the_mark` | done |
| Deduplicate or upsert by complaint ID; explain which version is retained | `processing/transforms.py` (`deduplicate`); [data-dictionary.md](data-dictionary.md) section 2 | `test_dedup_and_aggregates.py` | done |
| Replay the same window: curated count and dashboard measures not inflated | Curation is a pure function of raw; one row per complaint ID | Real data: 392 API records replayed against the archive, 392 exact duplicates removed, curated rows unchanged at 503,228 (`docs/evidence/quality_report.json`); tests `test_a_second_run_gives_identical_rows_and_hashes`, `test_second_load_changes_nothing` | done; the dashboard part of the demonstration is in progress |
| Document the date field and how older records are reconciled | `date_received`; reconciliation by re-running the ETag-gated historical load | [architecture.md](architecture.md) section 3; contract section 5 | done |

## Section 6.3: Spark processing and data quality

| # | Requirement | Where satisfied | Evidence | Status |
|---|---|---|---|---|
| 1 | Explicit schema or validated inferred schema | `processing/schemas.py` (`CSV_READ_SCHEMA`, `API_RESPONSE_SCHEMA`, `validate_csv_header`, `validate_api_source_keys`) | `test_schemas.py` | done |
| 2 | Standardise column names, trim, normalise missing and categorical values | `transforms.csv_to_source_fields`, `normalise_source_fields`, `with_state`, `with_timely_response`, `with_company_response`, `with_submitted_via` | `test_transforms_fields.py` | done |
| 3 | Parse dates and detect invalid values | `transforms.with_parsed_dates`, `with_rejection_reasons` | fixture cases BR-03, BR-04, BR-07, BR-14 | done |
| 4 | Apply the option's filters; preserve source labels next to analytical categories | `transforms.with_scope_flag`, `with_taxonomy` (`*_src` and `*_std` columns) | [taxonomy-mapping.md](taxonomy-mapping.md) | done |
| 5 | Deduplicate by complaint ID with a documented conflict rule | `transforms.deduplicate` | [data-dictionary.md](data-dictionary.md) section 2 | done |
| 6 | Derive year, month, year-month | `transforms.with_time_parts` | curated fields `year`, `month`, `year_month` | done |
| 7 | Receipt-to-referral interval; flag negative, handle missing | `transforms.with_referral_interval` (`days_to_referral`, `referral_interval_flag`) | 400 negative intervals flagged on real data | done |
| 8 | Quarantine or report rejected and suspicious records with reasons | `quality/run_id=<id>/rejected/` with `reject_reasons`; `validity` section of the report | [data-quality.md](data-quality.md) | done |
| 9 | Curated records, dashboard-ready aggregates, quality report | `processing/jobs/curate.py`, `processing/aggregates.py`, `processing/quality.py` | `docs/evidence/curated_pointer.json`, `quality_report.json` | done |
| - | Six quality dimensions with evidence | `processing/quality.py`, `processing/quality_metrics.py` | [data-quality.md](data-quality.md) sections 1 and 4 | done |
| - | Thresholds defined before interpreting results | `config/quality_thresholds.yaml` (version 1.0.0) | [data-quality.md](data-quality.md) section 2 | done |
| - | Which failures stop a run and which warn | `fail` and `warn` lists; exit code 2 | [data-quality.md](data-quality.md) section 3 | done |
| - | Duplicate IDs fail; missing ZIP codes warn | `duplicate_curated_ids` (fail), `missing_zip_share` (warn) | same | done |

## Section 6.4: MongoDB serving layer

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| One curated complaint collection and at least one aggregate collection | `complaints`; `agg_monthly_cube`, `agg_issue_monthly`, `agg_company_monthly`, `agg_state_summary` | `database/schema.md` (sizes from `collStats`) | done |
| Complaint ID as stable identifier, uniqueness enforced | `_id` = complaint ID and unique index `uq_complaint_id` | `test_load.py::test_unique_index_rejects_a_second_document_with_the_same_complaint_id` | done |
| Document schema and data types, including the date type | `database/schema.md` (BSON dates at 00:00 UTC, int64 identifiers, reasons) | - | done |
| Bulk loading or upserts, safe to repeat; refresh aggregates when records change | `database/load.py` (unordered bulk upserts on `_id`, diff by `record_hash`, atomic aggregate rebuild on every load) | `app python -m scripts.pipeline load`; repeat load: 0 written, 503,228 unchanged | done |
| Indexes for the dashboard's actual filters | `database/indexes.py` (14 indexes, each with its rationale) | `app python -m database.indexes --markdown` | done; to be re-checked against the final dashboard filters |
| At least five meaningful aggregation queries | `database/queries.py` (10 named pipelines) | `database/example_queries.md` (real output); `app python -m database.queries --list` | done |
| Compare execution before and after indexing on the same data and queries; explain | `database/benchmark_indexes.py` | `docs/evidence/index_benchmark.md`, `index_benchmark.json`, `index_benchmark_history.jsonl` (includes an index that does not help) | done |

## Section 6.5: reproducibility and configuration

| Requirement | Where satisfied | Status |
|---|---|---|
| Docker Compose for the agreed services | `docker-compose.yml` (MinIO, MongoDB, jobs, tests, scheduler, dashboard) | done |
| Document how to start, stop, reset, run and test | `scripts/tasks.ps1`, `Makefile` (same targets); [testing.md](testing.md); root `README.md` | tasks done; README in progress |
| Secrets outside the repository; example configuration with placeholders | `.env` is git-ignored; `.env.example`; `SECURITY.md` | done |
| Pin important dependency versions | `requirements/*.txt` (exact pins), image tags, `docker/Dockerfile` (jar versions checked against Maven Central SHA-1) | done |
| Small development sample or sampling script | `data/sample/` and `scripts/make_sample.py` | done |
| Do not commit the full dataset | `.gitignore` (`data/*` except `data/sample/`) | done |

## Section 7: analysis

| Requirement | Where satisfied | Status |
|---|---|---|
| Descriptive and diagnostic; five analytical questions; two pre-declared for the demonstration | `docs/analysis/questions.md` (five questions written before any result; Q1 and Q2 pre-declared), `analytics/analysis.py`, `analytics/outputs/analysis_report.md` | delivered, under review |
| Total complaints: distinct curated complaint IDs | `complaints` (unique ID); `agg_monthly_cube.complaints` sums to it | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Trends monthly and yearly; partial periods labelled | named queries in `database/queries.py` (monthly trend with year over year) | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Issue and sub-issue breakdown | `agg_issue_monthly` (source labels, eras kept apart) | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Geography and channel, accounting for missing values | cube dimensions `state` (null kept), `submitted_via` (`Unknown`); `agg_state_summary` | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Company response distribution | cube dimension `company_response_std`; `response_*` measures | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Timely percentage: valid Yes over valid Yes plus No, invalid reported separately | measures `timely_yes`, `timely_no`, `timely_invalid`; `test_timely_rate_is_yes_over_yes_plus_no` | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Receipt-to-referral interval; missing or invalid reported | measures `interval_n`, `interval_sum_days`, `interval_negative`, `interval_missing` | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Completeness and freshness | `quality_reports`, `platform_meta` | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Option-specific comparison | legacy and current eras, sub-products, issue groups ([taxonomy-mapping.md](taxonomy-mapping.md)) | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Raw counts and percentages within each group | every generated table in `docs/` shows both; queries return counts and shares | data done; analysis outputs in `analytics/outputs/`; dashboard in progress |
| Limitations next to results; no causal claims; no company quality ranking | wording rules in the contract section 10 and in [data-dictionary.md](data-dictionary.md); `test_top_companies_are_volume_shares_with_the_caveat` | rules done and restated in `docs/analysis/questions.md`; dashboard wording in progress |

## Section 8: dashboard

| Requirement | Where | Status |
|---|---|---|
| Four views: overview and trends, issue or product composition, geographic or company comparison, company responses | `dashboard/` | in progress |
| Date filter and at least three categorical filters | `dashboard/`; the cube carries sub-product, state, channel, issue group, response category | in progress (data ready) |
| Titles, units, accessible colours, freshness or quality indicator, limitations note | `dashboard/`; `platform_meta`, `quality_reports` | in progress (data ready) |
| Handle empty selections, missing values, database unavailable | `dashboard/` | in progress |
| Aggregates, not individual complaints | the dashboard reads the `agg_*` collections only (contract section 10) | in progress |

## Section 9: team roles and individual accountability

| Requirement | Where satisfied | Status |
|---|---|---|
| One primary role per member | [team/roles.md](team/roles.md) | done |
| Individual evidence per role | [team/roles.md](team/roles.md), column "Individual evidence" | done for acquisition, engineering and database; in progress for analytics and delivery |
| Contribution log per student | [team/contribution-log-template.md](team/contribution-log-template.md) | to be filled in by each member |
| Individual reflection, 500-750 words | [team/individual-reflection-template.md](team/individual-reflection-template.md) | to be written by each member |
| Version-control history | Git history; `.github/CODEOWNERS`; pull request template | ongoing |

## Section 10: testing

| Test area | Where satisfied | Status |
|---|---|---|
| Collector | [testing.md](testing.md) section 4, "Collector" | done |
| Spark transformation | same, "Spark transformation" | done |
| Data quality | same, "Data quality" | done |
| MongoDB | same, "MongoDB" | done |
| Dashboard | `tests/unit/dashboard/` | in progress |
| End to end | `tests/e2e/`; run by hand through the orchestrator on the sample | automated test in progress |
| At least one known bad record detected | `tests/fixtures/bad_records.csv` (15 cases); [data-quality.md](data-quality.md) section 5 | done |
| Passing tests | last full run of the core: 604 passed | done for the core |
| Brief account of defects found and corrected | [defects-log.md](defects-log.md) | done |

## Section 11: deliverables and demonstration

| Deliverable | Where | Status |
|---|---|---|
| 1. Source repository | this repository; public at `https://github.com/abed-r-j/cfpb-banking-complaints-platform` | core and analysis done; dashboard in progress |
| 2. README and operating guide | root `README.md` | in progress |
| 3. Technical report | - | deferred until the lecturer provides the template |
| 4. Data artefacts: schema | `processing/schemas.py`, `database/schema.md` | done |
| 4. Data dictionary | [data-dictionary.md](data-dictionary.md) | done |
| 4. Filter and category mappings | `config/scope.yaml`, `config/taxonomy_mapping.yaml`, [taxonomy-mapping.md](taxonomy-mapping.md) | done |
| 4. Manifests | `docs/evidence/full_load_manifest.json`, `incremental_run_manifest.json`, `stage_manifest.json`, `curated_pointer.json` | done |
| 4. Quality reports | `docs/evidence/quality_report.json`, [data-quality.md](data-quality.md) | done |
| 4. Sample curated output | example documents in `database/schema.md`; aggregate tables in `analytics/outputs/tables/` | example documents and aggregate tables done; a committed file of sample curated rows (for example the curation of `data/sample/`) is a gap |
| 4. Query examples | `database/example_queries.md` | done |
| 5. Working dashboard with at least four views | `dashboard/` | in progress |
| 6. Live demonstration, 15 + 5 minutes | demonstration runbook | in progress |
| 7. Individual evidence | `docs/team/` templates | to be filled in by each member |

Minimum demonstration sequence:

| Step | What will be shown | Ready |
|---|---|---|
| 1. Architecture and scope | [architecture.md](architecture.md), `config/scope.yaml` | yes |
| 2. Historical ingestion and raw manifest | `docs/evidence/full_load_manifest.json`; MinIO console on `127.0.0.1:9001` | yes |
| 3. Bounded incremental run with raw output and run metadata | `app python -m scripts.pipeline incremental --from D --to D`; `run_manifest.json`; `pipeline_runs` | yes |
| 4. Spark transformations, quality checks, reconciliation | `quality_report.json`; `app python -m scripts.pipeline status --pretty` | yes |
| 5. Replay without inflation | run step 3 again; curated count unchanged in `status` and on the dashboard | pipeline yes; dashboard in progress |
| 6. Collections, indexes, one aggregation query | `app python -m database.queries timely_response_rate`; `database/schema.md` | yes |
| 7. Two pre-declared questions on the dashboard | `dashboard/`, `docs/analysis/` | in progress |
| 8. Two limitations and one improvement | [architecture.md](architecture.md) sections 4 and 8; [defects-log.md](defects-log.md) | yes |

## Section 12: assessment rubric

| Criterion | Weight | Evidence of strong performance asked for | Where it is shown | Honest gaps |
|---|---:|---|---|---|
| Architecture and justification | 10 % | Clear component boundaries, a readable diagram, decisions tied to the project needs | [architecture.md](architecture.md): boundaries table, four Mermaid diagrams, 24 decisions each with the rejected alternative, scaling notes; `docs/assets/architecture.svg` | Mermaid diagrams render on GitHub only |
| Data acquisition and raw storage | 15 % | Reproducible historical load, bounded API collection, provenance, scheduling, failure handling | `ingestion/`; manifests in `docs/evidence/`; 134 collector tests | Real HTTP download and live retries not exercised; a real scheduled cycle not yet observed |
| Spark processing and data quality | 20 % | Validated schema, clear filters, safe deduplication, reconciliation, documented handling of rejected records | `processing/`; [data-quality.md](data-quality.md); [taxonomy-mapping.md](taxonomy-mapping.md); reconciliation balanced on 503,228 rows; 254 processing tests | No conflicting duplicate and no rejected row has occurred in the real data, so those paths are proven on fixtures and the sample only |
| MongoDB design and querying | 10 % | Purposeful collections, suitable indexes, safe loading, representative query evidence | `database/schema.md`, `example_queries.md`, `docs/evidence/index_benchmark.md`; 153 tests | Timings from one shared laptop; indexes to be re-checked against the final dashboard |
| Analysis and interpretation | 15 % | Clear questions, correct measures, reproducible results, defensible conclusions | `docs/analysis/questions.md`, `analytics/metrics.py`, `analytics/analysis.py`, `analytics/outputs/` (report, 23 tables, figures, `summary.json` with the data vintage); 56 tests; the script fails when a table covering every complaint does not sum to the curated row count | Findings still to be reviewed by the whole team; no notebook (the report is generated by the script) |
| Dashboard and communication | 10 % | Useful filters and charts, clear definitions, data freshness, visible limitations | `dashboard/`; freshness and quality data ready in `platform_meta` and `quality_reports` | In progress |
| Testing, deployment and documentation | 15 % | Meaningful tests, reproducible setup, recovery instructions, a clear README | [testing.md](testing.md), [defects-log.md](defects-log.md), Compose stack, task runners, CI workflow | README and recovery guide in progress; CI not yet executed; dashboard and end-to-end tests in progress |
| Teamwork and individual mastery | 5 % | Balanced ownership, credible contribution evidence, ability to explain the complete system | [team/roles.md](team/roles.md), `.github/CODEOWNERS`, templates in `docs/team/` | Contribution logs and reflections must be written by each member; every member must be able to walk through [architecture.md](architecture.md) |

## Section 13: report and repository organisation

| Requirement | Where satisfied | Status |
|---|---|---|
| Top-level directories `ingestion/`, `processing/`, `database/`, `analytics/`, `dashboard/`, `tests/`, `config/`, `docs/` | repository root (also `docker/`, `scripts/`, `data/sample/`, `.github/`, `requirements/`) | done |
| `README.md` and `docker-compose.yml` at the root | `docker-compose.yml` present; `README.md` | compose done; README in progress |
| Report structure (eight parts) | - | deferred with the report |
| "Another person can start the platform, trace a figure back to the source, rerun ingestion without duplicates and understand what the findings support" | start: Compose and task runners; trace: [architecture.md](architecture.md) section 2, "Lineage of one number"; rerun: sections 3 and 4; findings: analysis | first three done; fourth in progress |
