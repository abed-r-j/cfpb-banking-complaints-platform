# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). The version is the one in `pyproject.toml` and
the tag of the two Docker images (`cfpb-platform-spark`, `cfpb-platform-base`).

## [Unreleased]

### Added

- Technical report in the lecturer's template: `report/CFPB_Complaints_Platform_Group11_Report.docx`
  and `.pdf`, with the script that builds it (`report/build/`). Its cover page carries the student IDs
  and its Appendix C states what each member led and is accountable for. No code of the platform changed.

### Changed

- Roles of the data acquisition lead and the analytics lead exchanged (`docs/team/roles.md`,
  `.github/CODEOWNERS`); speaker names removed from the slide corners of the deck.

Not in version 1.0.0:

- Contribution log and reflection of each member. They are written by each member personally from the
  templates in `docs/team/`.

## [1.0.0] - 2026-11-29

First complete version, from the collector to the dashboard, run on the full real data: 19,514,116
archive rows, 503,228 curated complaints in scope (received 2012-03-01 to 2026-11-27), reconciled across
the raw, staging, curated and serving layers. The version number is the one in `pyproject.toml`. The Git
tag `v1.0.0` was created after the first green CI run on GitHub.

### Changed after the review of 2026-11-29

- `historical --sample` is refused when the raw layer holds a real archive (`--replace-full-dataset` to
  override); an archive that is already the newest one is never stored again, whatever the day.
- Incremental collection: a replay older than the initial mark no longer sets the high-water mark, the
  mark is written after the run manifest, and a scheduled window above `MAX_SCHEDULED_WINDOW_DAYS` (180)
  is refused. Shorter connect timeout and `Retry-After` cap.
- Orchestrator: a lock in MongoDB (`pipeline_locks`, `--break-lock`) keeps two commands or a scheduler
  cycle from running together; runs left `running` by a killed process are marked `abandoned`.
- New commands: `demo-bad-records` (task `bad-records`) curates the known bad records locally and prints
  the rejects; `scripts.make_curated_sample` (task `curated-sample`) writes
  `data/sample/curated_sample.csv`.
- Index benchmark: measures the dashboard's own pipelines (`database.queries.DASHBOARD_QUERIES`) and
  restores the indexes when interrupted. Conflicting duplicates are compared on the hashed values.
- Dashboard: a period that ends at the latest month follows a new load in an open session; 12-month
  windows and complete years are calendar-based under any filter; the state map is a tile grid that needs
  no internet (the geographic outline is optional); incomplete years are starred on every year axis;
  shorter tile labels and chart titles; new on screen: submission-channel distribution, negative and
  missing referral dates, field coverage, and the reason of a quality warning.
- Analysis: no yearly change is computed for an incomplete year or the year after one (the 2013 and 2026
  changes are now n/a); populations are saved as integers; the Q5 answer opens with computed numbers.
- Repository: the `lint` task also runs `ruff format --check .`, as CI does; `CODEOWNERS` lists general
  rules before specific ones and covers the shared paths; Dependabot ignores PySpark and major versions
  of pandas and numpy; more text file types are kept with LF line endings.
- Evidence recorded on the real stack on 2026-11-29: the window 2026-11-20 to 2026-11-28 collected a
  second time (`docs/evidence/incremental_replay_manifest.json`: 0 inserted, 0 updated, 503,228
  unchanged), one scheduler cycle (`docs/evidence/scheduler_cycle.log`) and a new run of the index
  benchmark with the dashboard pipelines (`docs/evidence/index_benchmark.md`, 12 queries). A scheduler
  cycle after a real 12-hour wait has not been observed.
- Details per item: `docs/defects-log.md`, D-14 to D-26.

### Added

- **Foundation.** Docker Compose stack (MinIO, bucket initialisation, MongoDB; profiles for jobs, tests,
  scheduler and dashboard), one multi-stage Dockerfile with a `base` and a `spark` target, pinned
  requirements, environment-driven settings with a guard that keeps tests away from real data, structured
  JSON logging, task runners for PowerShell and Make.
- **Configuration.** Scope definition, legacy-to-current taxonomy mapping (version 1.0.0), quality
  thresholds (version 1.0.0), state code reference and US Census state population 2012-2025 with its
  provenance.
- **Sample and fixtures.** A stratified sample of 4,430 real rows covering all 229 in-scope label
  combinations, a profile of the full archive, 17 deliberately defective records with their expected
  outcome, and two real API responses stored verbatim.
- **Ingestion.** Historical load that streams the archive into the raw layer with a manifest (size,
  SHA-256, record count counted with a CSV parser) and never overwrites; incremental API collector with
  bounded windows, `search_after` pagination, bounded retries with backoff, raw pages stored before
  parsing, a high-water mark advanced only after success, a 60-day overlap and bounded replays; a
  12-hourly scheduler; a run log.
- **Processing.** Spark staging of the in-scope rows of an archive; curation as a pure function of the raw
  layer (explicit schemas with a drift check, normalisation, strict typing, rejection with reasons,
  taxonomy harmonisation, deterministic deduplication by complaint ID, `record_hash`); a quality report
  over six dimensions with a gate that blocks publication; four aggregates; publication protected by a
  pointer written last.
- **Serving layer.** MongoDB document model, an idempotent load that writes only new and changed documents
  and rebuilds the aggregates atomically, 14 indexes with a recorded before-and-after benchmark, 10 named
  aggregation queries with real output, a run log and a freshness document.
- **Orchestration.** `python -m scripts.pipeline` with `historical`, `incremental`, `curate`, `load` and
  `status`; exit code 2 when the quality gate refuses to publish; layer-by-layer reconciliation in
  `status`.
- **Analysis.** `python -m analytics.analysis` answers five analytical questions, declared before any
  result was produced, from the serving layer and writes tables, figures, a report and a summary with the
  data vintage; measures are defined once in `analytics/metrics.py`.
- **Dashboard.** Streamlit dashboard with six pages (overview and trends, issue composition, geography,
  companies and responses, data quality and lineage, about and limitations), a period filter and four
  categorical filters, a freshness and quality badge, and full-page messages when MongoDB is down or
  nothing is loaded. It reads aggregated results only.
- **Tests.** Unit, integration and end-to-end tests, including the dashboard pages run through
  Streamlit's `AppTest` and an end-to-end test that takes the committed sample from the raw layer to the
  dashboard pages. Counts and results are in `docs/testing.md`.
- **Operation.** Root `README.md`, operating guide (`docs/operating-guide.md`) and demonstration runbook
  (`docs/demo-runbook.md`).
- **Documentation.** Architecture with diagrams and the reasons for each decision, data dictionary,
  taxonomy mapping with real row counts, data quality page with real results, testing strategy and
  requirement mapping, defects log, requirements traceability, team roles and templates. Tables that
  restate code, configuration or evidence are generated by `python -m scripts.build_docs` and checked by a
  unit test.
- **Repository hygiene and CI.** Contribution guide, code of conduct, security policy, citation metadata,
  code owners, pull request and issue templates, Dependabot configuration, pre-commit configuration, and a
  GitHub Actions workflow with lint, unit and integration jobs.

### Known limitations

Recorded in `docs/defects-log.md` (open and mitigated entries) and
`docs/requirements-traceability.md` ("Open items at a glance").

The two links below point to the tag `v1.0.0`.

[Unreleased]: https://github.com/abed-r-j/cfpb-banking-complaints-platform/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/abed-r-j/cfpb-banking-complaints-platform/releases/tag/v1.0.0
