# Testing

How the platform is tested, how to run the tests, and which test covers each expectation of the brief
(section 10). Defects found while building are in [defects-log.md](defects-log.md).

State of this page: 2026-11-28. Counts are from `pytest --collect-only` in the `tests` container on that
date. The dashboard and the end-to-end test are being built after this page was written; their rows say
so and must be completed by the delivery lead when those tests are merged. Re-run the collection and
update section 3 whenever tests are added.

## 1. Strategy

| Level | Marker | Needs | What it proves | Where |
|---|---|---|---|---|
| Unit | `unit` | nothing (no service, no network) | Each rule on its own: request parameters, retries, window arithmetic, every transform, deduplication, quality arithmetic, document building, query pipelines. Spark tests use a 2-core local session with no object store; whole jobs run against a local directory through `LocalLakeStore`. HTTP is mocked with `responses` | `tests/unit/` |
| Integration | `integration` | MinIO and MongoDB (`docker compose up -d`) | The real services behave as the code assumes: multipart uploads, S3A Parquet round trip, the jobs through MinIO, bulk upserts, unique index, atomic aggregate swap, index use (`explain`) | `tests/integration/` |
| End to end | `e2e` | the full stack | The committed sample goes from raw storage through Spark and MongoDB to the dashboard data access, with counts reconciled at each stage | `tests/e2e/` (to be added with the dashboard) |
| Live | `live` | the real CFPB API | Nothing in the default suite: deselected unless `-m live` is given | none committed |

Principles:

- **Tests can never touch real data.** `tests/conftest.py` forces `CFPB_ENV=test`,
  `LAKE_BUCKET=cfpb-lake-test` and `MONGO_DB=cfpb_test` at import time, and `Settings` refuses, in the test
  environment, a bucket that does not end in `-test` or a database that does not end in `_test`. The
  database integration tests use one scratch database per test (`cfpb_<hex>_test`, dropped afterwards);
  the processing integration test uses its own bucket (`cfpb-lake-it-<hex>-test`, deleted afterwards).
- **No test calls the CFPB API.** Collector tests replay two real response bodies stored verbatim in
  `tests/fixtures/` (their requests are recorded in `api_fixtures_manifest.json`) and synthetic pages.
- **Real data shapes.** `data/sample/complaints_sample.csv` is a stratified sample of 4,430 real rows
  (3,926 in scope) that covers all 229 real label combinations and the real edge cases (masked ZIP codes,
  territories, negative intervals, anomalous issues). `tests/fixtures/bad_records.csv` holds 17 synthetic
  rows, one deliberate defect per case.
- **Known bad records are asserted one by one**, with the expected outcome written down before the code
  ([data-quality.md](data-quality.md), section 5).
- **Service tests skip, not fail, when the stack is down**: tests marked `integration` or `e2e` are skipped
  with a message when MinIO or MongoDB cannot be reached.
- **Documentation is tested too**: `tests/unit/database/test_docs_in_sync.py` and
  `tests/unit/test_docs_generated.py` fail when the schema page, the example queries, the data dictionary,
  the taxonomy page or the quality page no longer match the code.

## 2. How to run

Tests run inside the `tests` container (Python 3.12, JRE 17, PySpark, the pinned requirements).

```powershell
# Windows (PowerShell)
.\scripts\tasks.ps1 up                              # MinIO + MongoDB
.\scripts\tasks.ps1 test                            # whole suite
.\scripts\tasks.ps1 test -m unit                    # unit tests only
.\scripts\tasks.ps1 test tests/unit/ingestion -q    # one directory
.\scripts\tasks.ps1 lint                            # ruff check
```

```sh
# Linux, macOS
make up
make test
make test ARGS="-m unit"
make lint
```

Equivalent raw commands:

```sh
docker compose run --rm tests                                         # whole suite
docker compose run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache -m integration
docker compose run --rm --no-deps app ruff check .
docker compose run --rm --no-deps app ruff format --check .
docker compose run --rm --no-deps app python -m scripts.build_docs --check
```

Coverage (pytest-cov is in the image):

```sh
docker compose run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache -m unit \
  --cov=config --cov=ingestion --cov=processing --cov=database --cov=scripts --cov-report=term-missing:skip-covered
```

Operating rule on the development laptop (8 GB for Docker): do not run the suite while a Spark job or
another test run is in progress. Two Spark containers at once crash ([defects-log.md](defects-log.md),
D-04).

## 3. Size of the suite

Collected on 2026-11-28 with
`docker compose run --rm --no-deps tests python -m pytest --collect-only -q`: **674 tests** (616 unit,
58 integration).

| Area | Unit | Integration | Files |
|---|---:|---:|---|
| Configuration, sample, fixtures | 60 | 3 | `tests/unit/test_config_settings.py` (27), `test_config_runtime.py` (13), `test_sample_and_fixtures.py` (20); `tests/integration/test_stack_smoke.py` (3) |
| Collector (`ingestion/`) | 126 | 8 | `test_api_client.py` (30), `test_historical_load.py` (23), `test_incremental.py` (21), `test_scheduler_and_run_log.py` (28), `test_windows_and_state.py` (24); `test_ingestion_minio.py` (8) |
| Spark processing and quality (`processing/`) | 249 | 5 | `test_transforms_fields.py` (115), `test_quality.py` (40), `test_transforms_taxonomy.py` (31), `test_jobs_local.py` (24), `test_dedup_and_aggregates.py` (18), `test_schemas.py` (12), `test_lake_store_and_inputs.py` (9); `test_curate_on_minio.py` (5) |
| MongoDB and orchestrator (`database/`, `scripts/pipeline.py`) | 114 | 39 | `test_queries_and_indexes.py` (51), `test_pipeline.py` (22), `test_documents.py` (21), `test_lake_and_fixture.py` (9), `test_benchmark.py` (8), `test_docs_in_sync.py` (3); `test_load.py` (16), `test_queries_and_benchmark.py` (21), `test_pipeline_status.py` (2) |
| Analysis (`analytics/`) | 53 | 3 | `tests/unit/analytics/test_metrics.py` (34), `test_analysis.py` (19); `tests/integration/analytics/test_analysis_on_mongo.py` (3) |
| Generated documentation | 14 | 0 | `tests/unit/test_docs_generated.py` (14) |
| Dashboard | to be added | - | `tests/unit/dashboard/` |
| End to end | - | to be added | `tests/e2e/` |

Runs recorded on 2026-11-28 (the whole suite was deliberately not run in one go while other work used
the machine; the pieces below add up to 666 of the 674 tests):

| Run | Result |
|---|---|
| Last full run of the core modules (`docker compose run --rm tests`, 604 tests at that time) | 604 passed in 464 s |
| Unit tests that need no JVM (`tests/unit` without `tests/unit/processing`), in the `cfpb-platform-base` image, MinIO and MongoDB made unreachable on purpose | 353 passed, 1 skipped (the documentation test, which needs PySpark) in 30 to 35 s |
| Processing unit tests and the documentation test, in the `cfpb-platform-spark` image, services unreachable | 263 passed in 210 s |
| Integration tests that need no Spark (`tests/integration` without `processing` and `test_stack_smoke.py`), in the `cfpb-platform-base` image: the same selection as the CI integration job | 50 passed, 0 skipped in 87 s |
| The 8 integration tests that need Spark and S3A | not re-run for this page; they passed in the last full run of the core |

The second and third rows together are the CI unit job (616 tests) and show that no unit test reaches a
service.

## 4. Brief expectations mapped to tests

### Collector

| Expectation | Test |
|---|---|
| Known date window | `test_api_client.py::test_known_window_sends_exact_parameters`; `test_windows_and_state.py` (window splitter: inclusive bounds, at most 31 days, consecutive, no overlap) |
| Pagination | `test_api_client.py::test_three_pages_are_chained_with_search_after`, `::test_full_last_page_is_followed_by_one_empty_page`, `::test_parse_page_builds_the_cursor_from_the_last_hit`; `test_incremental.py::test_long_window_is_read_as_consecutive_sub_windows` |
| Timeout or HTTP failure | `test_api_client.py::test_timeout_then_success`, `::test_connection_error_then_success`, `::test_http_500_until_retries_are_exhausted`, `::test_http_429_honours_retry_after`, `::test_http_424_is_retried`, `::test_client_errors_are_fatal_without_retry`; `test_incremental.py::test_http_500_until_exhaustion_fails_the_run_and_keeps_raw_pages_and_mark` |
| Empty response distinguished from failure | `test_incremental.py::test_empty_response_is_a_stored_successful_run`, `::test_failed_first_request_still_writes_a_manifest_and_no_mark` |
| Repeated request (replay) | `test_incremental.py::test_replaying_a_window_repeats_the_counts_and_leaves_the_mark`, `::test_replay_of_an_older_window_does_not_move_the_mark_backwards` |
| Raw response stored before processing | `test_api_client.py::test_raw_body_is_returned_verbatim_and_handed_over_before_parsing`; `test_incremental.py::test_unparseable_page_is_stored_before_the_run_fails` |
| High-water mark advanced only after success | `test_incremental.py::test_successful_run_stores_every_page_verbatim_and_advances_the_mark`; `test_windows_and_state.py` (mark never moves backwards) |
| Overlap window | `test_incremental.py::test_scheduled_run_starts_overlap_days_before_the_mark`, `::test_first_scheduled_run_starts_from_the_full_load_manifest` |
| Run log contents | `test_incremental.py::test_run_manifest_has_the_contract_schema`, `::test_run_is_recorded_in_the_run_log` |
| Historical archive preserved, never overwritten, manifest | `test_historical_load.py::test_sample_load_stores_archive_extract_and_manifest`, `::test_second_run_of_the_same_archive_is_already_ingested`, `::test_different_archive_on_the_same_day_goes_to_a_run_sub_prefix`; integration `test_ingestion_minio.py::test_historical_load_of_the_sample_archive`, `::test_small_objects_round_trip_and_are_never_overwritten` |
| Schedule | `test_scheduler_and_run_log.py` (interval, single instance, post-ingestion hook) |

### Spark transformation

| Expectation | Test |
|---|---|
| Invalid dates | `test_transforms_fields.py` (strict date parsing, future date, date before 2011-07-21); `test_jobs_local.py::test_each_bad_record_is_rejected_for_the_documented_reason` |
| Missing values | `test_transforms_fields.py` (null tokens, missing state, ZIP code, timely value, sub-product); `test_quality.py::test_completeness_excludes_not_applicable_rows_from_the_denominator` |
| Domain filters | `test_transforms_fields.py` (scope flag: exact, case-sensitive, no date logic); `test_jobs_local.py::test_stage_counts_every_row_and_keeps_only_the_scope` |
| Historical label handling | `test_transforms_taxonomy.py` (legacy mapping, both labels on the cut-over days, all 229 real combinations mapped except the empty issue, anomalies, ambiguous legacy sub-product) |
| Duplicate complaint IDs | `test_dedup_and_aggregates.py::test_exactly_one_version_is_kept_per_complaint`, `::test_latest_ingestion_wins_whatever_the_source`, `::test_api_wins_over_csv_on_the_same_ingestion_time`, `::test_conflict_with_full_tie_is_broken_by_the_greatest_hash`, `::test_deduplication_is_deterministic_under_reordering`; `test_jobs_local.py::test_duplicates_are_reported_and_resolved` |
| Explicit schema, schema drift | `test_schemas.py`; `test_jobs_local.py::test_stage_fails_fast_on_a_changed_header`, `::test_api_schema_drift_stops_the_curation` |
| Referral interval, negative and missing | `test_transforms_fields.py`; `test_jobs_local.py::test_kept_bad_records_carry_the_documented_flags` |
| Replay does not inflate counts | `test_jobs_local.py::test_a_second_run_gives_identical_rows_and_hashes`, `::test_api_runs_are_unioned_and_unsuccessful_runs_are_skipped`; integration `test_curate_on_minio.py::test_second_run_on_the_same_raw_layer_is_identical` |
| No stale partition after republication | `test_jobs_local.py::test_republication_leaves_no_stale_partition` |

### Data quality

| Expectation | Test |
|---|---|
| Required fields | `test_quality.py::test_fail_checks_on_the_curated_rows` |
| Valid categories | `test_transforms_fields.py` (state categories, ZIP quality, timely, response categories); `test_dedup_and_aggregates.py::test_validity_flags_come_with_examples` |
| Uniqueness | `test_quality.py::test_fail_checks_on_the_curated_rows`; `test_dedup_and_aggregates.py::test_duplicate_metrics_count_exact_and_conflicting_separately` |
| Count reconciliation | `test_quality.py::test_reconciliation_accounts_for_every_input_row`, `::test_unbalanced_reconciliation_fails`; `test_jobs_local.py::test_bad_records_reconcile_exactly`, `::test_sample_reconciles_with_its_manifest` |
| Freshness | `test_quality.py::test_freshness_is_the_age_of_the_latest_date_received`, `::test_unmapped_labels_and_stale_data_warn_without_failing` |
| Thresholds: fail versus warn | `test_quality.py::test_rejected_share_fails_above_half_a_percent`, `::test_warn_checks_use_the_configured_thresholds`, `::test_overall_status_is_the_worst_check` |
| The gate blocks publication | `test_jobs_local.py::test_quality_gate_blocks_publication_and_keeps_the_previous_dataset`; `tests/unit/database/test_pipeline.py::test_quality_gate_failure_has_its_own_exit_code_and_skips_the_load` |
| Known bad record detected | `test_jobs_local.py` on `tests/fixtures/bad_records.csv` (17 rows: 6 rejected, 1 exact and 1 conflicting duplicate, 8 curated) |

### MongoDB

| Expectation | Test (`tests/integration/database/`) |
|---|---|
| Safe upserts | `test_load.py::test_second_load_changes_nothing`, `::test_changed_record_hash_updates_exactly_one_document`, `::test_row_removed_from_the_curated_set_is_deleted`, `::test_small_batches_give_the_same_result`, `::test_new_mapping_version_rewrites_every_document` |
| Unique index behaviour | `test_load.py::test_unique_index_rejects_a_second_document_with_the_same_complaint_id` |
| Correct aggregates | `test_load.py::test_aggregates_equal_a_recomputation_from_the_complaints`, `::test_inconsistent_aggregates_fail_before_the_serving_layer_changes`, `::test_load_leaves_no_temporary_collection_and_indexes_every_aggregate` |
| Representative query execution | `test_load.py::test_representative_queries_use_an_index_scan_after_the_load`; `test_queries_and_benchmark.py::test_benchmark_compares_both_phases_and_restores_the_indexes`, `::test_every_named_query_runs_on_the_server` |
| Date type and identifier type | `test_load.py::test_documents_store_native_dates_at_utc_midnight_and_int64_ids` |
| Unpublished or truncated dataset refused | `test_load.py::test_unpublished_empty_or_truncated_dataset_never_changes_the_serving_layer` |
| Measures defined correctly | `test_queries_and_benchmark.py::test_timely_rate_is_yes_over_yes_plus_no`, `::test_issue_mix_shares_sum_to_one_per_sub_product`, `::test_sub_issue_breakdown_never_mixes_eras`, `::test_state_rates_use_the_population_and_keep_states_without_one`, `::test_top_companies_are_volume_shares_with_the_caveat` |
| Layers reconcile | `test_pipeline_status.py::test_status_after_a_load_reconciles_curated_and_serving` |

### Dashboard

| Expectation | Test |
|---|---|
| Empty selections | to be added with the dashboard (`tests/unit/dashboard/`) |
| Invalid date range | to be added |
| Missing category | to be added |
| Database unavailable | to be added |
| Basic layout check | to be added |

### End to end

| Expectation | Test |
|---|---|
| A small sample moves from raw storage through Spark and MongoDB into Streamlit, with counts reconciled at each stage | Automated test to be added under `tests/e2e/`. Already run by hand on 2026-11-28 through the orchestrator in the test environment (`cfpb-lake-test`, `cfpb_test`): `python -m scripts.pipeline historical --sample` exited 0 in 172 s with 4,430 raw rows, 3,926 staged, 3,926 curated and 3,926 loaded, reconciliation balanced. The stages below the dashboard are also covered separately by `test_curate_on_minio.py` (raw to curated through MinIO) and `test_load.py::test_load_reads_parquet_from_the_object_store` (curated to MongoDB) |

## 5. Coverage notes

Statement coverage measured on 2026-11-28 with pytest-cov, from the runs listed in section 3. The first
four packages were measured with their unit tests plus the integration tests that need no Spark; the
processing package with its unit tests only.

| Package | Statements | Missed | Coverage | Lowest files |
|---|---:|---:|---:|---|
| `config/` | 227 | 3 | 98.7 % | `run_ids.py` 96 % |
| `ingestion/` | 990 | 46 | 95.4 % | `scheduler.py` 80 %, `storage.py` 94 % |
| `processing/` (unit tests only) | 1,037 | 64 | 93.8 % | `lake_store.py` 76 % (its S3 implementation needs MinIO and is used by the Spark integration tests, which were not measured), `jobs/stage_full_load.py` 86 %, `jobs/curate.py` 92 % |
| `database/` | 954 | 89 | 90.7 % | `indexes.py` 81 %, `queries.py` 81 %, `load.py` 90 % |
| `analytics/` | 1,110 | 21 | 98.1 % | `analysis.py` 96 % |
| `scripts/pipeline.py` | 247 | 31 | 87 % | - |
| `scripts/build_docs.py` | 339 | 19 | 94 % | - |

Not measured as code under test: `scripts/fetch_api_fixtures.py` and `scripts/fetch_state_population.py`
(0 %: network tools run by hand, their outputs are committed and tested) and `scripts/make_sample.py`
(48 %: the sampling functions are tested, the archive pass is not). The CI unit job measures every package
on each push and writes the table to the job summary. With unit tests alone, the files that talk to a
service are much lower (`database/load.py` 31 %, `ingestion/storage.py` 46 %,
`analytics/data_access.py` 45 %); the integration tests are what covers them.

- Not covered by automated tests, and why:
  - The real download of the 373 MB archive (mocked HTTP only; the real path was exercised once by hand
    from a local cache with a header probe of the source).
  - Retries against the live API (429, 5xx, timeouts never occurred live; mocked only).
  - A full scheduled cycle in the scheduler container (the cycle function is unit-tested; the container
    was started and stopped by hand).
  - Row-level identity of two curations of the full data (verified on the sample and the fixture; on the
    full data only counts, fingerprint and reconciliation were compared).
  - Conflicting duplicates on real data (none has occurred: 0 of 392).
  - `make` targets on Linux and macOS (dry-run only).

## 6. Continuous integration

`.github/workflows/ci.yml` runs on every push and pull request:

| Job | What it runs | Services |
|---|---|---|
| `lint` | `ruff check .`, `ruff format --check .` with the ruff version pinned in `requirements/dev.txt` | none |
| `unit` | `pytest -m unit` (616 tests) with coverage on Python 3.12 and Temurin 17, pinned requirements with a pip cache, then `python -m scripts.build_docs --check` | none (the local Spark session of the unit tests has no object-store configuration, so the S3A jars are not needed) |
| `integration` | `docker compose up` for MinIO and MongoDB with `.env.example`, then `pytest -m integration tests/integration` without the two Spark paths (50 tests) on the runner, with only `requirements/base.txt`, `dev.txt` and `analytics.txt` installed; fails if any test was skipped | MinIO, MongoDB |

Not run in CI: the 8 integration tests that need Spark with the S3A jars
(`tests/integration/processing`, `tests/integration/test_stack_smoke.py`). They need the 3.3 GB Spark
image, whose build downloads a 434 MB PySpark source distribution; they are run locally with
`docker compose run --rm tests`.

**The workflow has not been executed yet.** GitHub Actions cannot be run locally; the workflow will run
for the first time on the first push. What was checked locally instead: the YAML parses; every path,
requirement file, marker and Compose service it names exists; the test selection of the integration job
passes in an image without PySpark (50 passed, 0 skipped); and the unit selection passes with MinIO and
MongoDB unreachable. Not checkable locally: the action versions, the PySpark installation on the runner
(source distribution, built once and then cached) and the total duration (target: under 15 minutes).
Update this section with the result of the first run.
