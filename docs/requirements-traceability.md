# Requirements traceability

Every requirement and every rubric line of the project brief (*Public Banking Complaints Data Platform*,
020IABDM2, version 2) mapped to where it is satisfied: the file, the command that shows it, and the saved
evidence. Section numbers are those of the brief.

State of this page: 2026-11-29, after the review of that day. Status values:

- **done**: in the repository and verified by a run or a test; the row names the evidence.
- **not yet demonstrated**: implemented and covered by tests, but not yet shown by a real run with saved
  evidence. The row says what is missing.
- **deferred**: waiting for something outside the team.
- **by each member**: a document that each student writes personally; nobody writes it for someone else.

Commands are given in their raw form; `.\scripts\tasks.ps1 <task>` and `make <task>` wrap the common ones.
`app` means `docker compose run --rm app`. Test names are given without their directory when the file
name is unique; [testing.md](testing.md) section 3 lists every test file.

## Open items at a glance

| Item | Status | Note |
|---|---|---|
| Technical report (4,000-5,000 words) | done, one entry per member to complete | `report/CFPB_Complaints_Platform_Group11_Report.docx` and `.pdf`, written in the lecturer's template on 2026-12-01 (about 4,950 words from the executive summary to section 8). The student IDs are not stored in this public repository: they are added from a local file when the submission copy is built (`report/README.md`). Still to be written before submission, in that copy: each member's own "Completed work" entry in Appendix C |
| Contribution log and reflection per student | by each member | Templates in `docs/team/`. No filled log or reflection is in the repository |
| First CI run on GitHub | done | `.github/workflows/ci.yml` ran on the first push (2026-11-29): lint, unit and integration jobs green. Durations in [testing.md](testing.md) section 6 |
| Git tag `v1.0.0` | done | Created on 2026-11-29 after the first green CI run; `CHANGELOG.md` and `CITATION.cff` name the version |
| Real download of the archive over HTTP by the collector | not yet demonstrated | The full archive was loaded from a local copy of the official file (`acquisition_mode: local_cache`; same size as published, verified by a header probe; the published ETag is recorded in the manifest). The download path is tested with mocked HTTP only ([defects-log.md](defects-log.md), known limitations) |
| A scheduler cycle after a real 12-hour wait | not yet demonstrated | One cycle was observed in the scheduler container on 2026-11-29 with `RUN_ON_START=true` (section 6.2, `docs/evidence/scheduler_cycle.log`); it scheduled the next run 12 hours later and the scheduler was then stopped, so no cycle started by the interval itself has been observed |
| A second member repeating the load on another machine | not yet demonstrated | The sample pipeline was run from an empty test environment on the development laptop only |
| Rejected rows and conflicting duplicates on real data | none has occurred | The real data produced 0 rejected rows and 0 conflicting duplicates, so those paths are shown on the fixture (`bad-records` task) and the sample |

## Section 3: data source and permitted scope

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Use the CFPB Consumer Complaint Database | `config/settings.py` (`CFPB_ZIP_URL`, `CFPB_API_BASE`), `.env.example` | `docs/evidence/full_load_manifest.json` (`source_url`) | done |
| Initial load from the official full CSV ZIP | `ingestion/historical_load.py` | `app python -m scripts.pipeline historical`; `docs/evidence/full_load_manifest.json` | done (from a local copy of the official file; see open items) |
| Scheduled updates from the official API | `ingestion/incremental.py`, `ingestion/scheduler.py` | `app python -m scripts.pipeline incremental`; `docs/evidence/incremental_run_manifest.json` (one manual bounded run); `scheduler_cycle.log` (one scheduled cycle) | done; one scheduled cycle observed, see section 6.2 |
| Both paths feed the same curated schema | `processing/schemas.py` (`COMMON_SOURCE_SCHEMA`, `CURATED_SCHEMA`), `processing/transforms.py` | `docs/evidence/quality_report.json` (`distribution.rows_by_source_system`) | done |
| Use the listed fields as intended | [data-dictionary.md](data-dictionary.md) | - | done |
| Structured fields only; no streaming, prediction or NLP | whole repository | - | done |
| One public contextual source with purpose, terms, join key, quality checks | `config/reference/state_population.csv`, `config/reference/SOURCE.md`, `scripts/fetch_state_population.py` | `config/reference/state_population_provenance.json` | done |
| Do not present population rates as per-customer rates | `agg_state_summary` documentation; data dictionary section 5; dashboard page Geography ("per 100,000 residents") and page About and limitations | `tests/unit/dashboard/test_components.py::test_limitations_cover_the_lecturers_constraints` | done |

## Section 4: option

| Requirement | Where satisfied | Evidence | Status |
|---|---|---|---|
| One distinct option: 2, checking and savings accounts | `config/scope.yaml` (`Product IN ('Checking or savings account', 'Bank account or service')`) | `docs/evidence/full_archive_profile.json`: 417,030 + 86,198 = 503,228 rows | done |
| Clearly defined filters | `config/scope.yaml`, [taxonomy-mapping.md](taxonomy-mapping.md) section 1 | - | done |

## Section 5: required architecture

| Layer | Required function and minimum evidence | Where satisfied | Evidence | Status |
|---|---|---|---|---|
| Collection | Download the archive, collect increments on a schedule; collector, request parameters, run logs, error handling | `ingestion/` | `docs/evidence/full_load_manifest.json`, `incremental_run_manifest.json`, `scheduler_cycle.log`; MongoDB `pipeline_runs` | done, except two items that are not yet demonstrated: the HTTP download (section 6.1) and a scheduled cycle after a real 12-hour wait (section 6.2) |
| Raw storage | Preserve originals by ingestion date and run; raw objects, dated paths, manifests, counts or checksums | MinIO bucket `cfpb-lake`, layout in the contract section 4 | manifests with SHA-256 and record counts | done |
| Processing and curation | Validate, clean, standardise, filter, deduplicate, aggregate; repeatable job, curated records, quality report | `processing/` | `docs/evidence/quality_report.json`, `curated_pointer.json`, `stage_manifest.json` | done |
| Serving storage | Curated records and aggregates; collections, repeatable loading, indexes, example queries | `database/` | `database/schema.md`, `database/example_queries.md`, `docs/evidence/index_benchmark.md` | done |
| Analysis | Reproducible findings; notebook or script, saved outputs, metric definitions | `analytics/analysis.py` (script, `python -m analytics.analysis`), `analytics/metrics.py` (metric definitions), `docs/analysis/questions.md` | `analytics/outputs/analysis_report.md`, `summary.json`, `tables/`, `figures/` | done |
| Visualisation | Streamlit dashboard connected to the serving layer | `dashboard/app.py`, `dashboard/views/*.py`, `dashboard/data_access.py` | `docs/assets/screenshots/*.png`; `tests/integration/dashboard/test_pages.py`; `tests/e2e/test_pipeline_e2e.py` | done |
| Operations | Start, run, test, recover; setup instructions, configuration example, tests, operating guide | `docker-compose.yml`, `docker/Dockerfile`, `.env.example`, `scripts/tasks.ps1`, `Makefile`, `tests/` | root `README.md`, [operating-guide.md](operating-guide.md), [testing.md](testing.md) | done |
| Historical CSV and API responses enter raw separately | `raw/cfpb/full_load/` and `raw/cfpb/api/` | [architecture.md](architecture.md) section 2 | done |
| Small development sample before the full scope | `data/sample/` (4,430 real rows), `scripts/make_sample.py` | `app python -m scripts.pipeline historical --sample` (empty stack only: refused when the raw layer holds a real archive) | done |
| Technology substitution needs approval | No substitution of a required tool. The MinIO server image is the community build `pgsty/minio` because `minio/minio` is no longer on Docker Hub; the function (MinIO, S3 API) is unchanged | [architecture.md](architecture.md) section 5 | done; to be mentioned to the lecturer |

## Section 6.1: historical ingestion and raw storage

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Download the full CSV ZIP with a reproducible script | `ingestion/historical_load.py` (`python -m ingestion.historical_load`, or `scripts.pipeline historical`) | `test_historical_load.py::test_download_is_stored_with_its_http_lineage_and_gated_by_etag` (mocked HTTP) | script done; the real HTTP download is not yet demonstrated (see open items) |
| Store the original archive and an extracted copy in a dated raw location | `raw/cfpb/full_load/ingest_date=2026-11-28/complaints.csv.zip` and `extracted/complaints.csv` | `docs/evidence/full_load_manifest.json` | done |
| Preserve each download without overwriting | `ingestion/storage.py` refuses an existing key; a different archive on the same day goes to `run_id=<run_id>/`; an archive that is already the newest one is not stored again on any day | `test_historical_load.py::test_different_archive_on_the_same_day_goes_to_a_run_sub_prefix`, `::test_same_archive_on_a_later_day_is_already_ingested`; `test_ingestion_minio.py::test_small_objects_round_trip_and_are_never_overwritten` | done |
| Manifest with source URL, ingestion timestamp, file size, checksum, record count | `manifest.json` next to the archive | `docs/evidence/full_load_manifest.json`: 373,082,280 bytes, SHA-256 `3198e6ae...`, 19,514,116 rows | done |
| Another team member can reproduce the load from an empty environment | `docker compose up -d`, then `scripts.pipeline historical` (or `--sample` without any download) | Sample run on the test environment: 4,430 raw, 3,926 staged, curated and loaded, exit 0 in 172 s; automated since as `tests/e2e/test_pipeline_e2e.py` | done on the sample, on one machine; a second member on another machine: not yet demonstrated |
| Keep the raw archive separate from the analysis scope | The raw layer holds all 19,514,116 rows; the scope filter is applied in `processing/jobs/stage_full_load.py` | `docs/evidence/stage_manifest.json` (`rows_read_total`, `rows_in_scope`, `rows_out_of_scope`) | done |
| The sample can never replace the full dataset by accident | `historical --sample` is refused when the raw layer holds a real archive (`--replace-full-dataset` to override) | `test_historical_load.py` (refusal, flag, samples-only lake); `tests/unit/database/test_pipeline.py::test_refused_sample_fails_the_command_before_staging_curation_or_load` | done |
| Storage paths as in the brief's table | Contract section 4; `config/settings.py` (`LakeLayout`) | `docs/evidence/pipeline_status.json` | done |

## Section 6.2: scheduled incremental ingestion

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| Run on an agreed schedule (12 or 24 hours); manual trigger runs the same collector | `ingestion/scheduler.py` (`COLLECT_EVERY_HOURS=12`); `scripts.pipeline incremental` calls the same functions | `docker compose --profile scheduler up -d scheduler`; `test_scheduler_and_run_log.py` (interval, single instance, missed runs folded into one, a crash does not stop the schedule) | done; a real scheduled cycle: next row |
| One scheduler cycle observed in the scheduler container (`RUN_ON_START=true`) | same | `docs/evidence/scheduler_cycle.log` (2026-11-29, 00:10:49 to 00:14:59 UTC, status success): collection run `20261129T001049Z-51f8ceb7` over the 60-day overlap window 2026-09-28 to 2026-11-29 in 3 sub-windows, 18 pages, 15,088 records (9,038 + 6,050 + 0), no retry; pipeline run `20261129T001120Z-84a52ba8`, curation run `20261129T001120Z-3e1fc78a`, load `20261129T001406Z-41f1f405`: 0 inserted, 0 updated, 503,228 unchanged; high-water mark unchanged at 2026-11-27 / 34000109; next run scheduled 12 hours later | done for one cycle. A cycle after a real 12-hour wait has not been observed |
| Bounded request windows | `ingestion/incremental.py` (`split_windows`, at most `MAX_WINDOW_DAYS=31`, inclusive bounds); a scheduled window above `MAX_SCHEDULED_WINDOW_DAYS=180` is refused before any request | `test_windows_and_state.py`; `test_incremental.py` | done |
| Pagination | `ingestion/api_client.py` (`search_after`) | `docs/evidence/incremental_live_pagination_check.json` (4 pages, 392 unique IDs) | done |
| Timeouts, temporary failures, maximum retries | `ingestion/api_client.py` (backoff with jitter, `Retry-After` honoured up to 120 s, `API_MAX_RETRIES=5`, connect timeout 10 s, read timeout `API_TIMEOUT_SECONDS=120`) | `test_api_client.py` (timeout, 429, 424, 500 to exhaustion) | done with mocked HTTP; no retry was needed live |
| Store each raw response before processing | `iter_pages(..., before_parse=)` writes `response_NNNNN.json` first | `test_incremental.py::test_unparseable_page_is_stored_before_the_run_fails` | done |
| Distinguish a successful empty response from a failed request | statuses `success_empty` and `failed` | `test_incremental.py::test_empty_response_is_a_stored_successful_run`; fixture `tests/fixtures/api_empty_response.json` (real response) | done |
| Log run ID, times, endpoint, parameters, window, pagination state, status, retry count, raw object paths, record counts | `run_manifest.json` and MongoDB `pipeline_runs`; JSON logs with `run_id` on every line (`config/logging.py`) | `docs/evidence/incremental_run_manifest.json` | done |
| High-water mark, advanced only after success | `ingestion/state.py`, `state/cfpb_api/high_water_mark.json`; written after the run manifest; a replay older than the mark in force never sets it | `docs/evidence/pipeline_status.json` (`high_water_mark`); `test_incremental.py::test_http_500_until_exhaustion_fails_the_run_and_keeps_raw_pages_and_mark`, `::test_mark_is_not_advanced_when_the_run_manifest_cannot_be_written` | done |
| Documented overlap | `OVERLAP_DAYS=60`; contract section 5; [architecture.md](architecture.md) section 3 | `test_incremental.py::test_scheduled_run_starts_overlap_days_before_the_mark` | done |
| Deduplicate or upsert by complaint ID; explain which version is retained | `processing/transforms.py` (`deduplicate`); [data-dictionary.md](data-dictionary.md) section 2 | `test_dedup_and_aggregates.py` | done |
| Replay: curated count and dashboard measures not inflated | Curation is a pure function of raw; one row per complaint ID; the load writes only documents whose hash changed | Real data, three API runs over the archive (392, 392 and 15,088 records): 15,872 exact duplicates removed, 0 conflicting, curated rows unchanged at 503,228 (`docs/evidence/quality_report.json`). Tests: `test_jobs_local.py::test_a_second_run_gives_identical_rows_and_hashes`, `test_load.py::test_second_load_changes_nothing`, `test_pages.py::test_overview_kpis_equal_the_analysis_measures` | done; the same window collected twice on real data: next row |
| The same window collected twice on the real stack through `scripts.pipeline incremental --from 2026-11-20 --to 2026-11-28` | `scripts/pipeline.py` (`collect`, `curate`, `load`) | `docs/evidence/incremental_replay_manifest.json` (run `20261129T000642Z-e0ab110a`, 187 s): 392 records collected again, 0 inserted, 0 updated, 503,228 unchanged; every layer count and the high-water mark identical before and after | done |
| Document the date field and how older records are reconciled | `date_received`; reconciliation by re-running the ETag-gated historical load | [architecture.md](architecture.md) section 3; contract section 5 | done |
| One pipeline flow at a time | lock document in MongoDB `pipeline_locks`; `--break-lock` | `tests/integration/database/test_pipeline_status.py` (lock exclusive, expiry, second command refused) | done for orchestrator commands and scheduler cycles; test runs and job modules started directly remain an operator rule (D-18) |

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
| 8 | Quarantine or report rejected and suspicious records with reasons | `quality/run_id=<id>/rejected/` with `reject_reasons`; `validity` section of the report | [data-quality.md](data-quality.md); `app python -m scripts.pipeline demo-bad-records` prints the rejected fixture rows with their reasons | done on the fixture and the sample; 0 rejected rows on the real data |
| 9 | Curated records, dashboard-ready aggregates, quality report | `processing/jobs/curate.py`, `processing/aggregates.py`, `processing/quality.py` | `docs/evidence/curated_pointer.json`, `quality_report.json`; `data/sample/curated_sample.csv` | done |
| - | Six quality dimensions with evidence | `processing/quality.py`, `processing/quality_metrics.py` | [data-quality.md](data-quality.md) sections 1 and 4 | done |
| - | Thresholds defined before interpreting results | `config/quality_thresholds.yaml` (version 1.0.0) | [data-quality.md](data-quality.md) section 2 | done |
| - | Which failures stop a run and which warn | `fail` and `warn` lists; exit code 2 | [data-quality.md](data-quality.md) section 3; dashboard page Data quality and lineage names the reason of a warning | done |
| - | Duplicate IDs fail; missing ZIP codes warn | `duplicate_curated_ids` (fail), `missing_zip_share` (warn) | same | done |

## Section 6.4: MongoDB serving layer

| Requirement | Where satisfied | Evidence or command | Status |
|---|---|---|---|
| One curated complaint collection and at least one aggregate collection | `complaints`; `agg_monthly_cube`, `agg_issue_monthly`, `agg_company_monthly`, `agg_state_summary` | `database/schema.md` (sizes from `collStats`) | done |
| Complaint ID as stable identifier, uniqueness enforced | `_id` = complaint ID and unique index `uq_complaint_id` | `test_load.py::test_unique_index_rejects_a_second_document_with_the_same_complaint_id` | done |
| Document schema and data types, including the date type | `database/schema.md` (BSON dates at 00:00 UTC, int64 identifiers, reasons) | - | done |
| Bulk loading or upserts, safe to repeat; refresh aggregates when records change | `database/load.py` (unordered bulk upserts on `_id`, diff by `record_hash`, atomic aggregate rebuild on every load) | `app python -m scripts.pipeline load`; repeat load: 0 written, 503,228 unchanged | done |
| Indexes for the dashboard's actual filters | `database/indexes.py` (14 indexes, each with its rationale and whether a dashboard page uses it) | `app python -m database.indexes --markdown`; `tests/unit/dashboard/test_data_access.py::test_every_index_a_dashboard_pipeline_relies_on_is_defined`; `test_pages.py::test_filtered_queries_use_the_indexes` | done |
| At least five meaningful aggregation queries | `database/queries.py` (10 named pipelines, plus the 5 pipelines the dashboard sends) | `database/example_queries.md` (real output); `app python -m database.queries --list` | done |
| Compare execution before and after indexing on the same data and queries; explain | `database/benchmark_indexes.py` | `docs/evidence/index_benchmark.md`, `index_benchmark.json`, `index_benchmark_history.jsonl` (includes an index that does not help) | done: 12 queries, five of them the dashboard's own pipelines, measured on 2026-11-29 on the data being served (curation run `20261129T001120Z-3e1fc78a`) |

## Section 6.5: reproducibility and configuration

| Requirement | Where satisfied | Status |
|---|---|---|
| Docker Compose for the agreed services | `docker-compose.yml` (MinIO, MongoDB, jobs, tests, scheduler, dashboard) | done |
| Document how to start, stop, reset, run and test | root `README.md`; [operating-guide.md](operating-guide.md); `scripts/tasks.ps1`, `Makefile` (same targets); [testing.md](testing.md) | done |
| Secrets outside the repository; example configuration with placeholders | `.env` is git-ignored; `.env.example`; `SECURITY.md` | done |
| Pin important dependency versions | `requirements/*.txt` (exact pins), image tags, `docker/Dockerfile` (jar versions checked against Maven Central SHA-1) | done |
| Small development sample or sampling script | `data/sample/` and `scripts/make_sample.py` | done |
| Do not commit the full dataset | `.gitignore` (`data/*` except `data/sample/`) | done |

## Section 7: analysis

"Dashboard" names the page that shows the measure; the page files are in `dashboard/views/`.

| Requirement | Where satisfied | Status |
|---|---|---|
| Descriptive and diagnostic; five analytical questions; two pre-declared for the demonstration | `docs/analysis/questions.md` (five questions written before any result; Q1 and Q2 pre-declared), `analytics/analysis.py`, `analytics/outputs/analysis_report.md` | done |
| Total complaints: distinct curated complaint IDs | `complaints` (unique ID); `agg_monthly_cube.complaints` sums to it. Dashboard: Overview and trends (tiles). `test_pages.py::test_data_access_totals_equal_the_curated_row_count` | done |
| Trends monthly and yearly; partial periods labelled | `analytics/outputs/tables/q1_*.csv`. Dashboard: Overview and trends (monthly line without the partial month; incomplete years starred). `test_pages.py::test_short_periods_still_show_a_trend_or_say_why_not`, `::test_incomplete_years_are_starred_on_the_issue_and_response_charts` | done |
| Issue and sub-issue breakdown | `agg_issue_monthly` (source labels, eras kept apart). Dashboard: Issue composition. `test_pages.py::test_issue_page_splits_the_eras_exactly` | done |
| Geography and channel, accounting for missing values | cube dimensions `state` (null kept), `submitted_via` (`Unknown`); `agg_state_summary`. Dashboard: Geography (missing states and territories listed separately) and Overview and trends (submission-channel distribution). `test_pages.py::test_geography_tiles_equal_the_rows`, `::test_overview_shows_the_submission_channel_distribution` | done |
| Company response distribution | cube dimension `company_response_std`; `response_*` measures. Dashboard: Companies and responses | done |
| Timely percentage: valid Yes over valid Yes plus No, invalid reported separately | measures `timely_yes`, `timely_no`, `timely_invalid`; `test_queries_and_benchmark.py::test_timely_rate_is_yes_over_yes_plus_no`. Dashboard: Companies and responses | done |
| Receipt-to-referral interval; missing or invalid reported | measures `interval_n`, `interval_sum_days`, `interval_negative`, `interval_missing`. Dashboard: Companies and responses. `test_pages.py::test_responses_report_invalid_and_missing_referral_dates` | done |
| Completeness and freshness | `quality_reports`, `platform_meta`. Dashboard: sidebar badge on every page; Data quality and lineage (field coverage). `test_pages.py::test_quality_page_explains_the_warning_and_shows_field_coverage`, `::test_stale_dataset_shows_a_warning_badge_and_the_vintage` | done |
| Option-specific comparison | legacy and current eras, sub-products, issue groups ([taxonomy-mapping.md](taxonomy-mapping.md)). Dashboard: Issue composition (legacy and current side by side) | done |
| Raw counts and percentages within each group | every generated table shows both; queries return counts and shares; dashboard tiles and tables show counts with shares | done |
| Limitations next to results; no causal claims; no company quality ranking | wording rules in the contract section 10 and in [data-dictionary.md](data-dictionary.md); "What this does not show" after each answer of the report; dashboard page About and limitations. `test_queries_and_benchmark.py::test_top_companies_are_volume_shares_with_the_caveat`, `test_pages.py::test_company_section_reports_volume_shares_and_never_a_quality_ranking` | done |

## Section 8: dashboard

Tests are in `tests/integration/dashboard/test_pages.py` unless another file is named. Screenshots are in
`docs/assets/screenshots/`.

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Four views: overview and trends, issue or product composition, geographic or company comparison, company responses | `dashboard/views/overview.py`, `issues.py`, `geography.py`, `responses.py`; also `quality.py` and `about.py` | `test_page_renders_on_a_seeded_database` (every page); `overview.png`, `issues.png`, `geography.png`, `companies-responses.png`, `data-quality.png`, `about.png` | done |
| Date filter and at least three categorical filters | `dashboard/components.py` (sidebar: from month, to month, sub-product, state, submission channel, issue group) | `test_overview_kpis_follow_the_filters`, `test_filters_follow_the_user_across_pages_and_reset`, `test_reversed_months_are_read_as_a_period`; `tests/unit/dashboard/test_data_access.py::test_cube_match_pushes_all_five_filters_down` | done |
| Titles, units, accessible colours, freshness or quality indicator, limitations note | `dashboard/components.py` (chart theme, freshness badge), `dashboard/views/about.py` | `test_stale_dataset_shows_a_warning_badge_and_the_vintage`; `tests/unit/dashboard/test_components.py::test_styled_chart_states_the_measure_and_labels_both_axes`, `::test_limitations_cover_the_lecturers_constraints` | done |
| Handle empty selections, missing values, database unavailable | `dashboard/components.py`, `dashboard/app.py` | `test_empty_selection_gives_a_message_and_no_chart`, `test_database_without_a_published_dataset_shows_the_load_command`; `tests/unit/dashboard/test_app_without_database.py::test_page_shows_the_start_command_when_mongodb_is_down`; `tests/unit/dashboard/test_components.py::test_undefined_values_are_never_shown_as_zero` | done |
| Aggregates, not individual complaints | The dashboard shows aggregated results only. It reads the `agg_*` collections, plus one server-side `$group` on `complaints` for the month(s) that hold both taxonomies (`dashboard/data_access.py`, `mixed_month_pipeline`) | `tests/unit/dashboard/test_data_access.py::test_no_pipeline_returns_individual_complaints`, `::test_only_one_function_reads_the_complaints_collection` | done |

## Section 9: team roles and individual accountability

| Requirement | Where satisfied | Status |
|---|---|---|
| One primary role per member | [team/roles.md](team/roles.md) | done |
| Individual evidence per role | The artefacts the brief asks for exist for every role (table in [team/roles.md](team/roles.md), section 2). Who did which part is stated by each member in their own contribution log, not by this page | artefacts done; individual evidence by each member |
| Contribution log per student | [team/contribution-log-template.md](team/contribution-log-template.md) | by each member (template only in the repository) |
| Individual reflection, 500-750 words | [team/individual-reflection-template.md](team/individual-reflection-template.md) | by each member (template only in the repository) |
| Version-control history | Git history; `.github/CODEOWNERS`; pull request template | The history exists, but its commits were made through one account (the repository owner's), so it does not show who did what ([team/roles.md](team/roles.md), section 4). It supports the contribution logs; it does not replace them |

## Section 10: testing

| Test area | Where satisfied | Status |
|---|---|---|
| Collector | [testing.md](testing.md) section 4, "Collector" | done |
| Spark transformation | same, "Spark transformation" | done |
| Data quality | same, "Data quality" | done |
| MongoDB | same, "MongoDB" | done |
| Dashboard | same, "Dashboard": `tests/unit/dashboard/` (`test_components.py`, `test_data_access.py`, `test_app_without_database.py`), `tests/integration/dashboard/test_pages.py` | done |
| End to end | `tests/e2e/test_pipeline_e2e.py`: the committed sample from the raw layer through Spark and MongoDB to the dashboard pages, counts reconciled | done |
| At least one known bad record detected | `tests/fixtures/bad_records.csv` (17 rows, one defect per case); `test_jobs_local.py`; `tests/unit/processing/test_local_demos.py`; [data-quality.md](data-quality.md) section 5; shown live by `.\scripts\tasks.ps1 bad-records` | done |
| Passing tests | Whole suite on 2026-11-29, after the review fixes of that day: 821 passed in 9 min 42 s (765 passed before the fixes); see [testing.md](testing.md) section 3 | done |
| Brief account of defects found and corrected | [defects-log.md](defects-log.md) (D-01 to D-26) | done |

## Section 11: deliverables and demonstration

| Deliverable | Where | Status |
|---|---|---|
| 1. Source repository | this repository; published at `https://github.com/abed-r-j/cfpb-banking-complaints-platform` with the first push of 2026-11-29 | done; contribution history: see section 9 |
| 2. README and operating guide | root `README.md`; [operating-guide.md](operating-guide.md) | done |
| 3. Technical report | `report/CFPB_Complaints_Platform_Group11_Report.docx` and `.pdf`; built by `report/build/build_report.js` from the lecturer's template | done; see "Open items at a glance" for the entries the members complete |
| 4. Data artefacts: schema | `processing/schemas.py`, `database/schema.md` | done |
| 4. Data dictionary | [data-dictionary.md](data-dictionary.md) | done |
| 4. Filter and category mappings | `config/scope.yaml`, `config/taxonomy_mapping.yaml`, [taxonomy-mapping.md](taxonomy-mapping.md) | done |
| 4. Manifests | `docs/evidence/full_load_manifest.json`, `incremental_run_manifest.json`, `stage_manifest.json`, `curated_pointer.json` | done |
| 4. Quality reports | `docs/evidence/quality_report.json`, [data-quality.md](data-quality.md) | done |
| 4. Sample curated output | `data/sample/curated_sample.csv` (200 curated rows, all 41 columns, produced from `data/sample/complaints_sample.csv` by `python -m scripts.make_curated_sample`; `tests/unit/processing/test_local_demos.py` checks the file against a fresh run); example documents in `database/schema.md`; aggregate tables in `analytics/outputs/tables/` | done |
| 4. Query examples | `database/example_queries.md` | done |
| 5. Working dashboard with at least four views | `dashboard/` (six pages); section 8 above | done |
| 6. Live demonstration | [demo-runbook.md](demo-runbook.md); slides in `presentation/`. The team was told to plan 10 minutes of presentation followed by 5 minutes of questions, which replaces the 15 + 5 minutes printed in the brief | prepared; takes place on 2026-12-04 |
| 7. Individual evidence | `docs/team/` templates | by each member |

Minimum demonstration sequence:

| Step | What will be shown | Ready |
|---|---|---|
| 1. Architecture and scope | [architecture.md](architecture.md), `config/scope.yaml` | yes |
| 2. Historical ingestion and raw manifest | `docs/evidence/full_load_manifest.json`; MinIO console on `127.0.0.1:9001` | yes (saved manifest; `acquisition_mode: local_cache`) |
| 3. Bounded incremental run with raw output and run metadata | `app python -m scripts.pipeline incremental --from D --to D`; `run_manifest.json`; `pipeline_runs` | yes (run on the real stack on 2026-11-29: `docs/evidence/incremental_replay_manifest.json`) |
| 4. Spark transformations, quality checks, reconciliation | dashboard page Data quality and lineage; `quality_report.json`; `.\scripts\tasks.ps1 bad-records` for the known bad records | yes |
| 5. Replay without inflation | run step 3 again; curated count unchanged in `status` and on the dashboard | yes (same evidence: 0 inserted, 0 updated, 503,228 unchanged) |
| 6. Collections, indexes, one aggregation query | `app python -m database.queries timely_response_rate`; `database/schema.md` | yes |
| 7. Two pre-declared questions on the dashboard | pages Overview and trends (Q1) and Issue composition (Q2); `test_pages.py::test_overview_and_issues_label_the_pre_declared_questions` | yes |
| 8. Two limitations and one improvement | [architecture.md](architecture.md) sections 4 and 8; [defects-log.md](defects-log.md) | yes |

## Section 12: assessment rubric

Test counts per area are in [testing.md](testing.md) section 3 and are not repeated here.

| Criterion | Weight | Evidence of strong performance asked for | Where it is shown | Honest gaps |
|---|---:|---|---|---|
| Architecture and justification | 10 % | Clear component boundaries, a readable diagram, decisions tied to the project needs | [architecture.md](architecture.md): boundaries table, four Mermaid diagrams, 24 decisions each with the rejected alternative, scaling notes; `docs/assets/architecture.svg` | Mermaid diagrams render on GitHub only |
| Data acquisition and raw storage | 15 % | Reproducible historical load, bounded API collection, provenance, scheduling, failure handling | `ingestion/`; manifests in `docs/evidence/`; collector tests | Real HTTP download and live retries not exercised; one scheduled cycle observed, none after a real 12-hour wait |
| Spark processing and data quality | 20 % | Validated schema, clear filters, safe deduplication, reconciliation, documented handling of rejected records | `processing/`; [data-quality.md](data-quality.md); [taxonomy-mapping.md](taxonomy-mapping.md); reconciliation balanced on 503,228 rows; processing tests; `bad-records` task | No conflicting duplicate and no rejected row has occurred in the real data, so those paths are proven on the fixture and the sample only |
| MongoDB design and querying | 10 % | Purposeful collections, suitable indexes, safe loading, representative query evidence | `database/schema.md`, `example_queries.md`, `docs/evidence/index_benchmark.md`; database tests | Timings from one shared laptop; two indexes (`ix_channel_date`, `ix_year_state`) are not measured by the benchmark |
| Analysis and interpretation | 15 % | Clear questions, correct measures, reproducible results, defensible conclusions | `docs/analysis/questions.md`, `analytics/metrics.py`, `analytics/analysis.py`, `analytics/outputs/` (report, tables, figures, `summary.json` with the data vintage); the script fails when a table covering every complaint does not sum to the curated row count | No notebook (the report is generated by the script); the dataset has no measure of institution size, so concentration is volume only |
| Dashboard and communication | 10 % | Useful filters and charts, clear definitions, data freshness, visible limitations | `dashboard/` (six pages, a period filter and four categorical filters, freshness and quality badge, About and limitations page); screenshots; `tests/integration/dashboard/test_pages.py` | A period that ends at the latest month follows a new load even when the user chose that month on purpose (the sidebar says so) |
| Testing, deployment and documentation | 15 % | Meaningful tests, reproducible setup, recovery instructions, a clear README | [testing.md](testing.md), [defects-log.md](defects-log.md), Compose stack, task runners, CI workflow, `README.md`, [operating-guide.md](operating-guide.md) | Backup and restore commands not part of a recorded run; Linux path checked with dry runs only |
| Teamwork and individual mastery | 5 % | Balanced ownership, credible contribution evidence, ability to explain the complete system | [team/roles.md](team/roles.md), `.github/CODEOWNERS`, templates in `docs/team/` | Commits were made through one account, so the Git history does not attribute work to members; contribution logs and reflections must be written by each member; every member must be able to walk through [architecture.md](architecture.md) |

## Section 13: report and repository organisation

| Requirement | Where satisfied | Status |
|---|---|---|
| Top-level directories `ingestion/`, `processing/`, `database/`, `analytics/`, `dashboard/`, `tests/`, `config/`, `docs/` | repository root (also `docker/`, `scripts/`, `data/sample/`, `.github/`, `requirements/`, `presentation/`) | done |
| `README.md` and `docker-compose.yml` at the root | both present | done |
| Report structure (eight parts) | The report follows the lecturer's template, which arranges the same material in eight numbered sections, references and three appendices: executive summary; 1 problem and scope; 2 data source and limitations; 3 and 4 architecture and implementation; 5 and 6 findings and dashboard; 7 testing; 8 reflection and next steps | done |
| Top-level directories (addition) | `report/` holds the report and its build script | done |
| "Another person can start the platform, trace a figure back to the source, rerun ingestion without duplicates and understand what the findings support" | start: `README.md` quick start and [operating-guide.md](operating-guide.md); trace: [architecture.md](architecture.md) section 2, "Lineage of one number"; rerun: sections 6.1 and 6.2 above; findings: `analytics/outputs/analysis_report.md` and the dashboard page About and limitations | done on the development laptop; not yet repeated by a second person on another machine |
