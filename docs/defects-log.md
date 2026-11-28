# Defects and incidents log

The defects and incidents met while building the platform, with what was observed, why it happened, what
was changed and which test or evidence now covers it. Only things that actually happened are listed.
Entries come from the build notes of each module; measurements are from the same day unless stated.

Status values: **fixed** (the cause is removed and a test covers it), **mitigated** (the effect is
contained; the cause is outside the project or accepted), **open** (documented, not fixed).

## Summary

| ID | Date | Area | Title | Status |
|---|---|---|---|---|
| D-01 | 2026-11-28 | Collector | The live API ignores the `frm` pagination parameter | fixed |
| D-02 | 2026-11-28 | Collector | HTTP 403 for browser-like User-Agents and for `HEAD` on the archive | fixed |
| D-03 | 2026-11-28 | Deployment | The `minio/minio` image is no longer on Docker Hub | fixed |
| D-04 | 2026-11-28 | Operations | Two Spark containers at the same time crash jobs and the Docker engine | mitigated |
| D-05 | 2026-11-28 | Spark | Partitioned Parquet writes through S3A were slow | fixed |
| D-06 | 2026-11-28 | Orchestrator | A killed pipeline run left no trace in the run log | fixed |
| D-07 | 2026-11-28 | Taxonomy | Five real rows have an empty issue and cannot be mapped | mitigated |
| D-08 | 2026-11-28 | MongoDB | Index benchmark timings without indexes were unstable | mitigated |
| D-09 | 2026-11-28 | Deduplication | `ingested_at` of a cached archive is later than its data vintage | open |
| D-10 | 2026-11-28 | MongoDB | A repeat load with nothing changed still built every document | fixed |
| D-11 | 2026-11-28 | Tests | Tests sharing one bucket and database read each other's objects | fixed |
| D-12 | 2026-11-28 | Contextual source | The Census API no longer answers without a key | fixed |
| D-13 | 2026-11-28 | Deployment | The first image build took 39 minutes | mitigated |

## Entries

### D-01 The live API ignores the `frm` pagination parameter

- **Symptom.** Requests with an increasing `frm` offset returned the same first page again, so an
  offset-based collector would have stored duplicates of page 1 and never reached later records.
- **Root cause.** The API accepts unknown or unsupported parameters silently; `frm` has no effect on the
  live service. Only `search_after`, built from the sort key of the last hit
  (`<epoch_ms>_<complaint_id>` with `sort=created_date_asc`), moves to the next page.
- **Fix.** The collector paginates only with `search_after` and stops when a page has fewer hits than the
  page size. Every sub-window is validated: the unique complaint IDs collected must be at least
  `hits.total.value` of its first page, so a pagination that silently repeats a page fails the run.
- **Covered by.** `tests/unit/ingestion/test_api_client.py::test_three_pages_are_chained_with_search_after`,
  `::test_parse_page_builds_the_cursor_from_the_last_hit`;
  `tests/unit/ingestion/test_incremental.py::test_fewer_unique_ids_than_announced_fails_validation`. Live
  evidence: `docs/evidence/incremental_live_pagination_check.json` (the window 2026-11-20..28 read with a
  page size of 100: 4 pages of 100, 100, 100 and 92 records, 392 unique IDs, the same final cursor as the
  single-page run).
- **Status.** Fixed.

### D-02 HTTP 403 for browser-like User-Agents and for `HEAD` on the archive

- **Symptom.** Requests to the CFPB endpoints with a browser-like, empty or custom User-Agent were answered
  with HTTP 403. A `HEAD` request for the bulk archive was also answered with 403.
- **Root cause.** The content delivery network in front of the CFPB (Akamai) filters clients by
  User-Agent, and the file host does not allow `HEAD`.
- **Fix.** The HTTP client keeps the library's default User-Agent (`python-requests/x`) and never spoofs a
  browser. Archive metadata (`ETag`, `Last-Modified`, `Content-Length`) is read from the headers of a
  streaming `GET` that is closed before the body is read.
- **Covered by.** `tests/unit/ingestion/test_api_client.py::test_default_user_agent_of_requests_is_kept`,
  `::test_client_errors_are_fatal_without_retry` (a 403 is not retried);
  `tests/unit/ingestion/test_historical_load.py::test_download_refused_by_the_source_is_an_error_without_retry`,
  `::test_probe_headers_are_attributed_when_the_cache_is_the_published_archive`.
- **Status.** Fixed.

### D-03 The `minio/minio` image is no longer on Docker Hub

- **Symptom.** The Compose stack could not pull the MinIO server image named in most tutorials.
- **Root cause.** The upstream project stopped publishing `minio/minio` on Docker Hub.
- **Fix.** The stack uses `pgsty/minio`, the maintained community build of the same server, and
  `pgsty/mc` for the bucket initialisation, both pinned to release tags. The image contains `curl`, which
  the health check uses.
- **Covered by.** `tests/integration/test_stack_smoke.py` (Spark writes and reads partitioned Parquet
  through S3A on this server); `tests/integration/ingestion/test_ingestion_minio.py` (multipart uploads).
- **Status.** Fixed. The substitution keeps the function the brief asks for (MinIO, S3 API) and is stated
  in [architecture.md](architecture.md).

### D-04 Two Spark containers at the same time crash jobs and the Docker engine

- **Symptom.** Three real curation runs died while another pipeline run was using the machine, each in a
  different way: `UnknownHostException: minio` during the aggregate writes; the Docker engine returned
  HTTP 500 and the container was killed; `CANNOT_OPEN_SOCKET` in a collect. A MongoDB full refresh that ran
  next to a Spark job took 295.8 s in its write phase instead of about 100 s.
- **Root cause.** Docker has 8 GB on the development laptop and each Spark container may use 5 GB. Two of
  them, next to MongoDB (2 GB) and MinIO (1 GB), exhaust the memory of the Docker virtual machine.
- **Fix.** Task retries (`local[*,3]`) and S3A retries were added so that a short network or DNS failure
  does not abort a job. The cause itself is a limit of the machine: the operating rule is one Spark job at
  a time, and the scheduler runs a single instance with missed runs coalesced.
- **Covered by.** No test can reproduce memory exhaustion. What is tested is that a failure cannot corrupt
  published data: every observed failure happened before the pointer swap and the published dataset
  stayed intact (`tests/unit/processing/test_jobs_local.py::test_quality_gate_blocks_publication_and_keeps_the_previous_dataset`,
  `::test_republication_leaves_no_stale_partition`;
  `tests/unit/ingestion/test_scheduler_and_run_log.py::test_job_cannot_overlap_and_coalesces_missed_runs`).
- **Status.** Mitigated. There is still no lock: two curations or two loads started by hand at the same
  time would race.

### D-05 Partitioned Parquet writes through S3A were slow

- **Symptom.** Writing the curated dataset (177 year/month partitions) directly to the bucket made a
  curation of the sample take about 60 s.
- **Root cause.** The S3A connector emulates directory renames with copy and delete per file, and creates
  and deletes directory marker objects around every file of a partitioned write.
- **Fix.** The job writes and verifies the curated dataset and the aggregates on local scratch space
  (`/tmp/spark`, a named volume), then uploads the finished files and writes the `_CURRENT.json` pointer
  last. The same curation of the sample then took about 25 s. As a side effect the output is verified
  before the published copy is touched.
- **Covered by.** `tests/integration/processing/test_curate_on_minio.py::test_published_layout_pointer_and_aggregates`,
  `::test_second_run_on_the_same_raw_layer_is_identical`;
  `tests/unit/processing/test_jobs_local.py::test_publication_writes_partitions_aggregates_and_the_pointer`.
- **Status.** Fixed. This is a deviation from "write to a temporary prefix in the lake" and is recorded in
  the platform contract.

### D-06 A killed pipeline run left no trace in the run log

- **Symptom.** An incremental run in the test environment was killed in the middle of curation during a
  Docker Desktop stall. Afterwards `pipeline_runs` had no document for it: the run log was written only
  when a run ended.
- **Root cause.** The run document was inserted once, at the end of the run.
- **Fix.** The MongoDB load and the orchestrator store the run with `status: "running"` and no
  `finished_at` when they start, and replace it with `success` or `failed` when they end.
- **Covered by.** `tests/unit/database/test_pipeline.py::test_successful_command_is_recorded_with_its_steps`,
  `::test_failed_command_is_recorded_then_raised` (both assert the `running` document first);
  `tests/unit/database/test_queries_and_indexes.py::test_running_run_document_has_no_end_and_a_finished_one_needs_it`.
- **Status.** Fixed. Remaining limit: a hard-killed run stays `running` for ever; nothing marks it stale.

### D-07 Five real rows have an empty issue and cannot be mapped

- **Symptom.** When the mapping was checked against all 229 label combinations of the real archive, one
  combination had no issue group: 5 rows of `Checking or savings account` with an empty issue and an empty
  sub-issue.
- **Root cause.** The source data. There is no label to map.
- **Fix.** `issue_group_std` takes the explicit value `Unmapped` for a combination absent from the mapping
  (instead of a null or a guessed group), and the `unmapped_labels` quality check counts distinct unmapped
  combinations with severity warn and threshold 0. The warning therefore fires on every real run, by
  design, and would also report any label the CFPB adds in future.
- **Covered by.** `tests/unit/processing/test_transforms_taxonomy.py::test_every_real_combination_but_the_empty_issue_is_mapped`;
  `tests/unit/processing/test_quality.py::test_unmapped_labels_and_stale_data_warn_without_failing`;
  `docs/evidence/quality_report.json` (`unmapped_labels` observed 1, status warn).
- **Status.** Mitigated. The rows are kept, visible and counted.

### D-08 Index benchmark timings without indexes were unstable

- **Symptom.** The "no index" medians of the index benchmark varied between runs. For the query on the
  dominant response category the measured gain of `ix_response_date` was 1.16x to 1.24x in three recorded
  runs, but 2.4x in one earlier run.
- **Root cause.** The benchmarked collections occupy about 70 % of the 1 GB WiredTiger cache that MongoDB
  has in this stack. A collection scan that has to read evicted pages from disk is much slower than one
  that finds them in the cache, so a cold scan inflates the apparent gain of an index.
- **Fix.** Each phase runs one warm-up and reports the median of 9 timed runs with the minimum and maximum;
  `explain("executionStats")` counters (documents and keys examined), which do not depend on the cache, are
  reported next to the timings; every run is appended to `docs/evidence/index_benchmark_history.jsonl`; and
  the generated report states the caveat. The index that barely helps is reported as "no meaningful gain"
  instead of being removed from the results.
- **Covered by.** `tests/unit/database/test_benchmark.py`;
  `tests/integration/database/test_queries_and_benchmark.py::test_benchmark_compares_both_phases_and_restores_the_indexes`.
- **Status.** Mitigated. Timings remain those of one shared laptop. The earlier run that showed 2.4x was
  overwritten before the history file existed; it is mentioned in `database/schema.md` but is not in the
  history.

### D-09 `ingested_at` of a cached archive is later than its data vintage

- **Symptom.** None observed. Found by review of the deduplication order.
- **Root cause.** The deduplication rule keeps the version with the latest `ingested_at`, the start of the
  run that fetched it. The archive of 2026-11-28 was built by the CFPB at 10:17 UTC but loaded from a local
  cache at 17:55 UTC, so its `ingested_at` is 17:55. An API run made between 10:17 and 17:55 would hold
  newer data than the archive and still lose to it, until the next API run.
- **Fix.** None. The case did not occur (the only API run started at 18:02, after the archive load).
  Using the archive's `Last-Modified` as its version time would fix it but would change the meaning of
  `ingested_at`.
- **Covered by.** The rule as implemented is tested
  (`tests/unit/processing/test_dedup_and_aggregates.py::test_latest_ingestion_wins_whatever_the_source`).
  The caveat itself is not.
- **Status.** Open. Operating rule until it is changed: after loading an archive from a local cache, run
  an incremental collection before relying on the latest days.

### D-10 A repeat load with nothing changed still built every document

- **Symptom.** A repeat MongoDB load of 503,228 unchanged complaints spent 50.4 s in its write phase.
- **Root cause.** The load converted every curated row to a Python document before comparing its hash with
  the stored one.
- **Fix.** The comparison reads only two Parquet columns (`complaint_id`, `record_hash`) per batch and
  fetches the stored `(record_hash, mapping_version)` by `_id`; only new and changed rows are converted
  and written. The same repeat load then took 7.3 to 20.4 s in the write phase.
- **Covered by.** `tests/integration/database/test_load.py::test_second_load_changes_nothing`,
  `::test_changed_record_hash_updates_exactly_one_document`,
  `::test_full_refresh_reports_identical_documents_as_unchanged`.
- **Status.** Fixed.

### D-11 Tests sharing one bucket and database read each other's objects

- **Symptom.** While several test runs and verification runs used `cfpb-lake-test` and `cfpb_test` during
  parallel development, the curation integration test would have picked up raw objects left there by
  other runs, because curation reads every stored API run.
- **Root cause.** Shared mutable test resources.
- **Fix.** The processing integration test creates and deletes its own bucket
  (`cfpb-lake-it-<hex>-test`); each database integration test uses its own scratch database
  (`cfpb_<hex>_test`, dropped afterwards). Both names still satisfy the guard that keeps tests away from
  real data.
- **Covered by.** The fixtures in `tests/integration/processing/test_curate_on_minio.py` and
  `tests/integration/database/conftest.py`; `tests/unit/test_config_settings.py` (the guard).
- **Status.** Fixed. `cfpb-lake-test` and `cfpb_test` still hold leftovers of manual verification runs;
  they are disposable.

### D-12 The Census API no longer answers without a key

- **Symptom.** A keyless request to `api.census.gov` for state population returned a "Missing Key" page
  instead of data.
- **Root cause.** The Census Bureau API now requires a registered key.
- **Fix.** `scripts/fetch_state_population.py` reads the Population Estimates Program flat files on
  `www2.census.gov` instead (no key, no secret in the repository). It refuses to write the reference file
  unless the 1 April 2020 estimates base, summed over the 50 states and DC, equals 331,449,281.
- **Covered by.** `tests/unit/processing/test_transforms_taxonomy.py::test_population_reference_is_one_row_per_state_and_year`;
  `config/reference/state_population_provenance.json`.
- **Status.** Fixed.

### D-13 The first image build took 39 minutes

- **Symptom.** `docker compose build` took 2,367 s; about 1,500 s of it was one step.
- **Root cause.** PySpark is published as a 434 MB source distribution; the download ran at about
  475 kB/s.
- **Fix.** None needed for local use: the layer is cached and rebuilds are fast as long as
  `requirements/spark.txt` does not change. It shaped the CI design: the CI unit job installs PySpark with
  a pip cache instead of building the image, and the integration job does not use the Spark image.
- **Covered by.** Not applicable.
- **Status.** Mitigated.

## Known limitations that are not defects

These were not observed as failures; they are consequences of design decisions and are listed so that they
are not mistaken for surprises.

- No lock around curation or the MongoDB load; concurrent runs would race (D-04).
- During the lake publication (about 11 s) the curated prefix has no pointer; readers must check the
  pointer first, and the load does.
- Between the complaint upserts and the aggregate swap, `complaints` is a few seconds ahead of the
  aggregates.
- A crash between the upload of the archive and the writing of its manifest leaves an archive without a
  manifest; the next run that day goes to a `run_id=` sub-prefix and the orphan is ignored.
- Loading the same cached archive on a later day stores it again under the new date, because the
  duplicate check is per ingest day.
- Unchanged MongoDB documents keep the `curation_run_id` of the run that last changed them; the run being
  served is in `platform_meta`.
- `quality_reports.generated_at` is an ISO-8601 string (the report is stored verbatim), not a BSON date.
- `submitted_via` completeness is measured after a source null has become `Unknown`.
- Pre-2020 population figures are Vintage 2020 postcensal estimates, not revised intercensal totals, so
  the rate series has a small break between 2019 and 2020.
