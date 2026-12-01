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
| D-14 | 2026-11-29 | Orchestrator | `historical --sample` could replace the full dataset in every layer | fixed |
| D-15 | 2026-11-29 | Ingestion | The archive duplicate check looked at one ingest day only | fixed |
| D-16 | 2026-11-29 | Collector | An old replay could become the high-water mark; the scheduled window had no limit | fixed |
| D-17 | 2026-11-29 | Collector | The high-water mark was written before the run manifest | fixed |
| D-18 | 2026-11-29 | Orchestrator | No lock between the scheduler and manual runs; a killed run stayed `running` | mitigated |
| D-19 | 2026-11-29 | Quality report | A conflicting duplicate could show no differing field | fixed |
| D-20 | 2026-11-29 | MongoDB | The index benchmark did not measure the dashboard's own queries | fixed |
| D-21 | 2026-11-29 | Collector | A silent network or a long `Retry-After` could block a run for many minutes | mitigated |
| D-22 | 2026-11-29 | Dashboard | An open session did not show a load that added a month | fixed |
| D-23 | 2026-11-29 | Analysis, dashboard | 12-month windows and complete years counted rows, not calendar months | fixed |
| D-24 | 2026-11-29 | Dashboard | The state map needed the Plotly CDN in the presenter's browser | fixed |
| D-25 | 2026-11-29 | Dashboard | Cut labels, unflagged incomplete years, measures and the warning not on screen | fixed |
| D-26 | 2026-11-29 | Analysis report | A change against an incomplete year, populations in scientific notation, an uncomputed opening sentence | fixed |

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
- **Status.** Mitigated. Since D-18 the orchestrator and the scheduler exclude each other with a lock; a
  test run next to a job, or job modules started directly, are still excluded by the operating rule only.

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
- **Status.** Fixed. A hard-killed run stays `running` until the next orchestrator command, which sets it
  to `abandoned` (D-18).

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
  dominant response category the measured gain of `ix_response_date` was 1.16x to 1.38x in the four
  recorded runs, but 2.4x in one earlier run.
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
- **Status.** Open, with a smaller exposure since D-15: the archive that is already the newest one can no
  longer be ingested again on a later day, so a days-old cache cannot be given a fresh `ingested_at`
  and override the API versions collected in between. What remains is the case described above (an API
  run made between the build of the archive and its first load) and a deliberate re-ingest of an older
  archive after a different one. Operating rule: after loading an archive from a local cache, run an
  incremental collection before relying on the latest days. Changing `ingested_at` of an archive to its
  content time was considered again on 2026-11-29 and not done before the demonstration: it changes the
  stored `ingested_at` of 502,836 rows in Parquet while MongoDB would keep the old value until a
  `--full-refresh` load.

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

### D-14 `historical --sample` could replace the full dataset in every layer

- **Symptom.** None observed. Found by review on 2026-11-29. `historical --sample` was the first example
  in the task runner's help. On a stack that holds the full archive it would have made the sample the
  newest archive, and staging, curation and the load would have published 3,926 rows in place of
  503,228 with exit code 0, deleting about 499,000 MongoDB documents.
- **Root cause.** Staging and curation read the newest archive of the raw layer whatever its kind, and
  nothing compared the sample with what was already loaded.
- **Fix.** The historical load refuses the sample (`SampleOverFullLoadError`, nothing written, exit code
  1 from the orchestrator, the later steps skipped) when the raw layer holds the manifest of a real
  archive. `--replace-full-dataset` overrides it on purpose. An empty lake, or one that holds only
  samples, behaves as before, so the quick start and the end-to-end test are unchanged. The check is in
  `ingestion.historical_load.run`, so it also covers `python -m ingestion.historical_load --sample`.
  Recovery after a forced replacement works: only the newest archive counts for `already_ingested`
  (D-15), so `historical` stores the full archive again in front of the sample.
- **Covered by.** `tests/unit/ingestion/test_historical_load.py::test_sample_is_refused_when_the_raw_layer_holds_a_full_archive`,
  `::test_sample_replaces_a_full_archive_only_with_the_explicit_flag`,
  `::test_a_full_archive_can_be_put_back_in_front_of_a_forced_sample`,
  `::test_sample_runs_on_a_lake_that_only_holds_samples`;
  `tests/unit/database/test_pipeline.py::test_refused_sample_fails_the_command_before_staging_curation_or_load`.
- **Status.** Fixed. Not done: the staging prefix is still keyed by ingest date only, so a second archive
  ingested on the same day restages over the first one's staged Parquet (the stage manifest names the
  archive, so curation never reads the wrong one; the cost is a restage). There is no separate check of
  a drop in curated volume between two publications.

### D-15 The archive duplicate check looked at one ingest day only

- **Symptom.** None observed. Found by review. Running `historical` on a later day with the same cached
  archive would have uploaded the ZIP and the 5.9 GB CSV again (335 s on 2026-11-28) and staged it again
  (about 28 minutes), instead of reporting `already_ingested`.
- **Root cause.** Only the manifests under today's `ingest_date=` prefix were compared with the archive.
- **Fix.** The archive is compared with the newest manifest of the raw layer, whatever its date: same
  SHA-256, or for a download the same ETag before the body is read. A file on disk is identified by its
  SHA-256 only. Only the newest archive is compared, because that is the one staging reads.
- **Covered by.** `tests/unit/ingestion/test_historical_load.py::test_same_archive_on_a_later_day_is_already_ingested`,
  `::test_cached_file_is_identified_by_its_content_not_by_the_published_etag`,
  `::test_an_older_copy_does_not_hide_a_newer_different_archive`;
  `tests/integration/ingestion/test_ingestion_minio.py::test_historical_load_of_the_sample_archive`.
- **Status.** Fixed.

### D-16 An old replay could become the high-water mark; the scheduled window had no limit

- **Symptom.** None observed on the loaded stack, where a mark is stored. Found by review. On a lake with
  an archive but no stored mark (after `reset`, or on another machine), a first run such as
  `incremental --from 2025-01-01 --to 2025-01-07` would have stored a mark dated 2025-01-07, and the next
  scheduled run would have requested 2024-11-08 to today: more than two years.
- **Root cause.** A candidate mark was compared with the stored mark only; with nothing stored any
  candidate was written. The scheduled window had no upper bound.
- **Fix.** The candidate is compared with the mark in force, which is the stored mark or, when none is
  stored, the computed initial mark. A scheduled window longer than `MAX_SCHEDULED_WINDOW_DAYS` (180 by
  default) is refused before any request with a message that says how to catch up.
- **Covered by.** `tests/unit/ingestion/test_incremental.py::test_replay_older_than_the_initial_mark_stores_no_mark`,
  `::test_recent_replay_without_a_stored_mark_still_advances_it`,
  `::test_scheduled_window_longer_than_the_limit_is_refused_before_any_request`;
  `tests/unit/ingestion/test_windows_and_state.py::test_scheduled_window_is_bounded`,
  `::test_candidate_not_later_than_the_floor_is_not_stored_on_an_empty_lake`.
- **Status.** Fixed. A refused scheduled run writes no run manifest, because nothing was collected.

### D-17 The high-water mark was written before the run manifest

- **Symptom.** None observed. Found by review. A failure between the two writes would have left a mark
  that had advanced past pages that curation ignores (a run without a manifest is skipped).
- **Root cause.** Order of the last two writes of a collection run.
- **Fix.** The manifest is written first and the mark last.
- **Covered by.** `tests/unit/ingestion/test_incremental.py::test_mark_is_not_advanced_when_the_run_manifest_cannot_be_written`.
- **Status.** Fixed.

### D-18 No lock between the scheduler and manual runs; a killed run stayed `running`

- **Symptom.** None observed with the scheduler; D-04 is what two Spark containers do to this machine.
  Found by review: a scheduler cycle and a manual command could curate and load at the same time, and a
  killed command stayed `running` in `pipeline_runs` for ever (D-06).
- **Root cause.** No mutual exclusion and no reconciliation of the run log.
- **Fix.** An orchestrator command takes a lock document in MongoDB (`pipeline_locks`, one atomic
  `findOneAndUpdate`) before its first step and releases it at the end. A second command, or the
  post-collection step of a scheduler cycle, stops with "another pipeline run is in progress" before
  Spark starts. The lock expires after two hours; `--break-lock` takes it over. The command that holds
  the lock sets older `running` documents of the orchestrator and the load to `abandoned`. The scheduler
  no longer drops a cycle that was due while the host slept (`misfire_grace_time=None`).
- **Covered by.** `tests/integration/database/test_pipeline_status.py::test_pipeline_lock_is_exclusive_expires_and_can_be_broken`,
  `::test_runs_left_running_by_a_killed_process_are_marked_abandoned`,
  `::test_second_command_is_refused_while_the_first_holds_the_lock`;
  `tests/unit/database/test_pipeline.py::test_command_takes_the_lock_first_and_releases_it_even_when_a_step_fails`,
  `::test_command_stops_before_its_first_step_when_another_run_holds_the_lock`,
  `::test_a_mongodb_outage_does_not_block_a_command`.
- **Status.** Mitigated. The lock stops the second run; it does not stop a second container from
  starting. It does not cover test runs or job modules started directly. After a crash the lock stays for
  up to two hours and the next command needs `--break-lock`. A scheduler cycle that meets the lock has
  already collected from the API; its pages are curated by the next command or cycle. If MongoDB is
  down, commands run without the lock.

### D-19 A conflicting duplicate could show no differing field

- **Symptom.** None on real data (0 conflicting duplicates). Found by review. Two versions of a complaint
  that differ only in a field the rules overwrite (`ca` against `CA`, a missing channel against the
  literal `Unknown`, an unparseable against a missing `date_sent_to_company`) were counted as a
  conflicting duplicate while the list of differing fields was empty.
- **Root cause.** `record_hash` is computed on the normalised text, but the fields were compared after
  validation and typing.
- **Fix.** The hashed text of the four fields that are later retyped or overwritten is kept in helper
  columns of the scratch dataset and used for the comparison. The curated and quarantine schemas are
  unchanged.
- **Covered by.** `tests/unit/processing/test_dedup_and_aggregates.py::test_conflict_in_a_field_the_rules_overwrite_is_reported_under_that_field`.
- **Status.** Fixed. Not done: the report still gives counts and field names for removed conflicting
  versions, not their complaint IDs or values; every version stays in the raw layer.

### D-20 The index benchmark did not measure the dashboard's own queries

- **Symptom.** Found by review. Six of the seven benchmarked pipelines were complaint-level queries that
  no dashboard page sends, four of the five aggregate indexes had no measurement, and the module text
  said the indexes followed one rule that the aggregate indexes do not follow.
- **Root cause.** The benchmark was written before the dashboard.
- **Fix.** `database/queries.py` now holds the five pipelines the dashboard pages send
  (`DASHBOARD_QUERIES`, multi-select filters as `$in`); a unit test compares each with what
  `dashboard/data_access.py` builds. The benchmark measures them first, then the earlier queries, now
  labelled as drill-down. The rationale of every index says whether a dashboard page or only ad hoc
  drill-down uses it. The benchmark restores the indexes also after Ctrl+C and `docker stop`.
- **Covered by.** `tests/unit/dashboard/test_data_access.py::test_benchmarked_dashboard_queries_are_the_pipelines_the_pages_send`;
  `tests/unit/database/test_benchmark.py::test_benchmark_measures_the_dashboard_pipelines_on_every_aggregate_it_filters`,
  `::test_indexes_are_restored_when_the_benchmark_is_interrupted`;
  `tests/integration/database/test_queries_and_benchmark.py::test_benchmark_compares_both_phases_and_restores_the_indexes`.
- **Status.** Fixed. Until the benchmark was run again, the committed `docs/evidence/index_benchmark.*`
  were those of 2026-11-28: seven queries, none of them a `dashboard_*` one, on curation run
  `20261128T183018Z-ddfb9a49`. The run of 2026-11-29 (00:17 UTC) on the loaded stack replaced them: 12
  queries, five of them `dashboard_*`, on the data being served (curation run
  `20261129T001120Z-3e1fc78a`, the run of the committed quality report). Two of the five dashboard
  pipelines show no meaningful gain on their small aggregates (`dashboard_issue_labels` 1.37x,
  `dashboard_company_volumes` 1.31x) and are reported as such. `ix_channel_date` and `ix_year_state` are
  still not measured.

### D-21 A silent network or a long `Retry-After` could block a run for many minutes

- **Symptom.** None observed. Found by review. With one 120 s timeout for connecting and reading and six
  attempts, a silently dropped connection blocked a run for about 13 minutes; a `Retry-After` of 600 s was
  honoured up to five times.
- **Root cause.** One timeout value for two different waits, and a generous cap.
- **Fix.** The connection must open within 10 s (`API_TIMEOUT_SECONDS` still bounds the response), and
  `Retry-After` is honoured up to 120 s.
- **Covered by.** `tests/unit/ingestion/test_api_client.py` (retry and `Retry-After` cases use the cap).
- **Status.** Mitigated. There is no total time budget per run: an unreachable host now fails in about
  two minutes, a host that accepts connections and never answers still takes six read timeouts. For a
  live demonstration set `API_TIMEOUT_SECONDS=30` and `API_MAX_RETRIES=2` in `.env`.

### D-22 An open session did not show a load that added a month

- **Symptom.** Found by review. With the browser left open on the default period, a load that brought
  complaints of a new month raised the total in the sidebar while every page still filtered up to the old
  last month, until someone pressed Reset filters.
- **Root cause.** The "To month" kept in session state was only replaced when the dataset no longer
  offered it; after a load the old last month is still offered, and it had become a hard upper bound.
- **Fix.** The sidebar remembers the first and last month the dataset offered on the previous run
  (`dashboard.components.follow_dataset_edge`). A bound that sat on that edge follows it and a one-line
  note says so once; a month the user chose anywhere else is never moved.
- **Covered by.** `tests/unit/dashboard/test_components.py::test_a_bound_on_the_edge_of_the_dataset_follows_a_new_load`;
  `tests/integration/dashboard/test_pages.py::test_an_open_session_follows_a_load_that_adds_a_month`
  (two sessions, one following and one with a chosen end month, across a load on the scratch database).
- **Status.** Fixed. A user who chose the last month on purpose cannot be told apart from one who left the
  default, so that choice also follows the new month; the note in the sidebar makes it visible.

### D-23 12-month windows and complete years counted rows, not calendar months

- **Symptom.** Found by review. Under a narrow selection (one small state, the Email channel) the tile
  "Latest 12 complete months" summed the last twelve months that had a complaint, the trailing mean
  skipped empty months, and complete years were starred as incomplete.
- **Root cause.** `analyse_q1` used `rolling(12)` and `tail(12)` on a series in which a month without a
  complaint has no row, and the dashboard derived the periods from the months present in the filtered
  result. The full dataset has no empty month, so the report was not affected.
- **Fix.** `analyse_q1` lays the series on every calendar month from the first to the last month of the
  period (zero where no row exists); the overview derives the periods from the months of the selected
  period.
- **Covered by.** `tests/unit/analytics/test_analysis.py::test_q1_windows_are_calendar_months_when_the_selection_has_empty_months`;
  `tests/integration/dashboard/test_pages.py::test_a_thin_selection_uses_calendar_months`.
- **Status.** Fixed. No number of the analysis report changed.

### D-24 The state map needed the Plotly CDN in the presenter's browser

- **Symptom.** None observed. Found by review. The choropleth asks the browser to download the state
  outlines from `cdn.plot.ly`; without internet the main chart of the Geography page is an empty frame.
- **Root cause.** Neither Plotly for Python nor the image holds the outline file.
- **Fix.** The default map is a tile grid drawn by the page itself (one square per state and DC, a
  heatmap), which needs no outside resource. The geographic outline remains as a second choice of the
  "Map" switch, labelled "needs internet".
- **Covered by.** `tests/unit/dashboard/test_components.py::test_tile_grid_has_one_tile_for_each_state_and_dc`;
  `tests/integration/dashboard/test_pages.py::test_the_default_map_is_drawn_without_any_outside_resource`.
- **Status.** Fixed. The interactive HTML figures of the analysis still load Plotly from its CDN.

### D-25 Cut labels, unflagged incomplete years, measures and the warning not on screen

- **Symptom.** Found by review of the screenshots and pages: tile labels and chart titles cut by an
  ellipsis; the status column of the reconciliation table hidden; 2012 and 2026 drawn like full years on
  the Issues and Responses charts; an empty axis for a one-month selection and "n/a on the same month a
  year earlier"; no channel distribution, no count of invalid or missing referral dates and no field
  coverage on any page; "quality: warn" on every page without the reason; the About page failing when
  the freshness document has no latest date.
- **Root cause.** Five tiles per row with long labels; year labels built without the periods; a line
  trace with one point; measures present in the cube and in the quality report but not rendered.
- **Fix.** Short labels with the detail on the secondary line; `*` on incomplete years everywhere and a
  hollow point outside the trend line on the timely chart; markers on short series and a sentence when
  the selection holds no complete month; a submission-channel chart on the overview; the yearly table
  with valid, negative and missing referral dates in the open; a field-coverage table and the reason of
  each warning, with the offending source labels, on the quality page; a guarded date on the About page.
- **Covered by.** `tests/integration/dashboard/test_pages.py`:
  `::test_overview_kpis_equal_the_analysis_measures` (labels), `::test_short_periods_still_show_a_trend_or_say_why_not`,
  `::test_incomplete_years_are_starred_on_the_issue_and_response_charts`,
  `::test_overview_shows_the_submission_channel_distribution`,
  `::test_responses_report_invalid_and_missing_referral_dates`,
  `::test_quality_page_explains_the_warning_and_shows_field_coverage`,
  `::test_about_page_renders_when_the_latest_date_is_unknown`.
- **Status.** Fixed. The six screenshots in `docs/assets/screenshots/` were taken again.

### D-26 A change against an incomplete year, populations in scientific notation, an uncomputed opening sentence

- **Symptom.** Found by review of `analytics/outputs`. The yearly table gave 2013 a change of +9.6 %
  against the ten months of 2012 and 2026 a change of -1.3 %; the saved state tables wrote a population as
  `1.13027e+07`; the answer to Q5 opened with "concentrated in a few large institutions", a sentence that
  no number produced and that speaks of size, which the dataset does not hold.
- **Root cause.** No check of the partial flag on the previous row; one float format for every column;
  a fixed sentence.
- **Fix.** No change is computed for an incomplete year or for the year after one; populations and
  resident-years are saved as integers; the Q5 answer opens with the computed "6 of the 1,224 company
  labels ... account for half of all complaints".
- **Covered by.** `tests/unit/analytics/test_analysis.py::test_q1_computes_no_yearly_change_against_or_from_an_incomplete_year`,
  `::test_q3_pooled_rate_is_complaints_over_resident_years`, `::test_run_writes_small_reproducible_outputs`,
  `::test_report_states_the_generated_numbers_and_the_limitations`.
- **Status.** Fixed; `analytics/outputs` regenerated on the loaded data. Two published values changed
  (the 2013 and 2026 changes, now n/a); no other number moved.
## Known limitations that are not defects

These were not observed as failures; they are consequences of design decisions and are listed so that they
are not mistaken for surprises.

- The pipeline lock covers orchestrator commands and scheduler cycles only, and needs `--break-lock`
  after a crash (D-18).
- During the lake publication (about 11 s) the curated prefix has no pointer; readers must check the
  pointer first, and the load does. A run killed inside that window leaves the lake without a published
  dataset until `curate` is run again; MongoDB and the dashboard keep serving the previous load. The
  previous files are deleted before the new ones are uploaded; publishing to a versioned prefix and
  switching the pointer last would remove the window but changes the object layout, and was left as the
  next improvement.
- Between the complaint upserts and the aggregate swap, `complaints` is a few seconds ahead of the
  aggregates.
- A crash between the upload of the archive and the writing of its manifest leaves an archive without a
  manifest; the next run that day goes to a `run_id=` sub-prefix and the orphan is ignored.
- The collector's HTTP download of the 373 MB archive has run against mocked HTTP only. The loaded
  archive came from a local copy (`acquisition_mode: local_cache` in
  `docs/evidence/full_load_manifest.json`), verified against the published one by a header request (HTTP
  200, same size, ETag recorded in `source_probe`). The task runners pass the cached file whenever
  `data/cache/complaints.csv.zip` exists and now say so. To exercise the download once, run
  `docker compose run --rm app python -m scripts.pipeline historical` with no other job running: it
  stores the archive published that day (a new 5.9 GB copy), stages, curates and loads it.
- Unchanged MongoDB documents keep the `curation_run_id` of the run that last changed them; the run being
  served is in `platform_meta`.
- The same change detection (`record_hash`, `mapping_version`) also leaves `source_system`,
  `source_object`, `ingest_run_id` and `ingested_at` of a MongoDB document as they were when the
  retained version moves to a newer run with identical content, which every incremental run does for
  the complaints of its 60-day overlap. The Parquet rows carry the current lineage; the MongoDB copy of
  those four fields can lag until a `load --full-refresh`. The dashboard does not read them, the stale
  `source_object` still names an immutable raw object with the same content, and the freshness figures
  come from Parquet. Widening the comparison was not done before the demonstration because it changes
  what every incremental load rewrites.
- The scheduler keeps its schedule in memory: the interval restarts with the container, and only
  `RUN_ON_START=true` gives a cycle right after a restart. One cycle started that way was
  observed on 2026-11-29 (`docs/evidence/scheduler_cycle.log`); no scheduled cycle has been observed over
  a real 12-hour interval yet.
- The orchestrator command `incremental --from D --to D` (collect, curate, load) had run only in tests
  when the review of 2026-11-29 took place: the run log of the real stack held one direct collection
  (`ingestion_incremental`) and no `pipeline_incremental` document, and the 392 duplicates removed on the
  real data came from the overlap of that collection with the archive, not from one window collected
  twice. Both were then run on the real stack on 2026-11-29 and their evidence is kept in
  `docs/evidence/incremental_replay_manifest.json` and `docs/evidence/scheduler_cycle.log`
  (`docs/requirements-traceability.md`, section 6.2). With those two runs the latest quality report
  counts 15,872 exact duplicates removed (three API runs) and still 0 conflicting.
- On Linux the containers run as uid 1000 (`docker/Dockerfile`). A host user with another uid cannot
  write to the bind-mounted `analytics/outputs`, `docs/evidence` and `data/sample` until those
  directories are made accessible (`chmod -R a+rwX ...`). A `user:` override in Compose was not added
  before the demonstration because it was never tried on Linux; `make` was checked with dry runs only.
- The CI workflow could not be run before the repository was pushed. Its first run is the first push;
  the result is recorded in `docs/testing.md`, section 6.
- The commits of the repository were made through one account (the repository owner's), so the Git
  history does not show who did what. Rewriting authorship was ruled out. Individual contributions are
  stated by each member in a personal contribution log (`docs/team/roles.md`, sections 4 and 6).
- The technical report (`report/`) was written on 2026-12-01, after the lecturer distributed the
  template. Its Appendix C states what each member led and is accountable for, as agreed by the
  group; for the reason given in the previous point it does not state who wrote which file.
- `quality_reports.generated_at` is an ISO-8601 string (the report is stored verbatim), not a BSON date.
- `submitted_via` completeness is measured after a source null has become `Unknown`.
- Pre-2020 population figures are Vintage 2020 postcensal estimates, not revised intercensal totals, so
  the rate series has a small break between 2019 and 2020.
