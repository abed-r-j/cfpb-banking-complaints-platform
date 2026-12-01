# CFPB Banking Complaints Data Platform

[![CI](https://github.com/abed-r-j/cfpb-banking-complaints-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/abed-r-j/cfpb-banking-complaints-platform/actions/workflows/ci.yml)

A small, reproducible data platform that turns the public CFPB Consumer Complaint Database into evidence
about checking and savings account complaints. It loads the official historical archive, collects updates
from the CFPB API on a schedule, keeps every source byte in MinIO, validates and curates the records with
Apache Spark behind a quality gate, serves them through MongoDB and presents them in a Streamlit dashboard
that states what the data can and cannot say. Everything runs with Docker Compose on one laptop.

Course 020IABDM2 Big Data Frameworks (Dr. Yehia Taher), USJ Saint Joseph University of Beirut, Group 11,
project option 2 "Checking and savings accounts".

## Headline facts

All data figures are from the runs of 2026-11-28 and 2026-11-29 on the real data; the file that holds each
one is named.

| Fact | Value | Evidence |
|---|---|---|
| Rows in the CFPB archive (all products), kept in the raw layer | 19,514,116 | [`docs/evidence/full_load_manifest.json`](docs/evidence/full_load_manifest.json) |
| Rows in scope (`Checking or savings account` 417,030 + `Bank account or service` 86,198) | 503,228 | [`docs/evidence/stage_manifest.json`](docs/evidence/stage_manifest.json) |
| Period covered (`date_received`) | 2012-03-01 to 2026-11-27 | [`analytics/outputs/analysis_report.md`](analytics/outputs/analysis_report.md) |
| Layers reconcile: raw in scope = staging = curated = MongoDB `complaints` = sum of the cube | 503,228 in each | [`docs/evidence/pipeline_status.json`](docs/evidence/pipeline_status.json) |
| Reconciliation of the latest curation (2026-11-29, archive plus three API runs): 519,100 in-scope inputs, 0 rejected, 15,872 exact duplicates removed | balanced, difference 0 | [`docs/evidence/quality_report.json`](docs/evidence/quality_report.json) |
| Quality status | `warn` (13 checks: 12 pass, 1 warning for 5 rows with an empty issue) | [`docs/data-quality.md`](docs/data-quality.md) |
| Automated tests collected on 2026-11-29 | 821 (721 unit, 97 integration, 3 end to end); the results of the full runs are in the linked page | [`docs/testing.md`](docs/testing.md), section 3 |
| Archive into the raw layer (373 MB ZIP, 5.9 GB CSV, hashed and counted while streaming) | 335.8 s | `full_load_manifest.json` |
| Spark staging (19,514,116 rows read, 503,228 kept) | 138.9 s | `stage_manifest.json` |
| Spark curation with quality gate and four aggregates | 141.8 s | [`docs/architecture.md`](docs/architecture.md), section 7 |
| MongoDB load: first load, then repeat load with nothing changed | 142 to 198 s, then 20 to 51 s (0 writes) | [`database/schema.md`](database/schema.md) |
| Indexed KPI query against a collection scan (same data, same query) | 8.07 ms against 409.2 ms | [`docs/evidence/index_benchmark.md`](docs/evidence/index_benchmark.md) |

Timings come from one shared laptop and should be read as orders of magnitude.

## Architecture

![Architecture overview](docs/assets/architecture.svg)

```mermaid
flowchart LR
    zip["CFPB bulk archive<br/>complaints.csv.zip"] --> ingest
    api["CFPB complaint API"] --> ingest
    ingest["ingestion<br/>Python collector, scheduler"] -->|"original bytes + manifests"| lake[("MinIO<br/>raw, staging, curated, quality")]
    lake --> spark["processing<br/>PySpark: scope, validate,<br/>deduplicate, quality gate"]
    spark -->|"Parquet, published only<br/>when the gate passes"| lake
    lake --> load["database.load<br/>idempotent upserts"]
    load --> mongo[("MongoDB<br/>complaints + 4 aggregates")]
    mongo --> analytics["analytics<br/>five questions"]
    mongo -->|"aggregates only"| dash["Streamlit dashboard"]
```

| Layer | What it holds | Rule |
|---|---|---|
| Raw (MinIO) | The archive as downloaded, its extracted CSV, every API response, one manifest per run | Never modified, never overwritten |
| Staging (MinIO) | The in-scope rows of one archive as Parquet, values untouched | A cache, rebuilt from raw |
| Curated (MinIO) | One validated, harmonised row per complaint and four aggregates | Fully rewritten by each curation; valid only when the pointer `_CURRENT.json` exists |
| Serving (MongoDB) | `complaints`, `agg_monthly_cube`, `agg_issue_monthly`, `agg_company_monthly`, `agg_state_summary`, run log, freshness | Disposable: rebuilt from the lake by one command |

The reasons for each technology choice, the rejected alternatives and the scaling notes are in
[`docs/architecture.md`](docs/architecture.md). The binding rules shared by all modules (paths, schemas,
exit codes) are in [`docs/design/platform-contract.md`](docs/design/platform-contract.md).

## Dashboard

Six pages on <http://localhost:8501>. The dashboard reads MongoDB only and shows aggregates only.

| | |
|---|---|
| ![Overview and trends](docs/assets/screenshots/overview.png) Overview and trends (question Q1) | ![Issue composition](docs/assets/screenshots/issues.png) Issue composition (question Q2) |
| ![Geography](docs/assets/screenshots/geography.png) Geography: complaints per 100,000 residents | ![Companies and responses](docs/assets/screenshots/companies-responses.png) Companies and responses |
| ![Data quality and lineage](docs/assets/screenshots/data-quality.png) Data quality and lineage | ![About and limitations](docs/assets/screenshots/about.png) About and limitations |

Global filters: from month, to month, sub-product, state, submission channel, issue group. The dashboard
needs no internet connection (the state map is a tile grid drawn by the page). Details are in
[`dashboard/README.md`](dashboard/README.md).

## Prerequisites

- Docker Desktop (or Docker Engine with Compose v2) with **8 GB of memory** given to Docker.
- About **25 GB of free disk** for the full load (two images of 1.04 GB and 3.31 GB, the 373 MB archive,
  its 5.9 GB extracted copy in the raw layer, Parquet, MongoDB and Spark scratch space).
- Windows 11 with PowerShell, or Linux or macOS with `make`. No local Python is needed.
- Internet access for the image build, for the full archive and for the incremental collection. The
  sample pipeline needs none once the images are built.
- On Linux the containers run as uid 1000. If your user has another uid, make the writable directories
  accessible first: `chmod -R a+rwX analytics/outputs docs/evidence data/sample`. The Linux and macOS
  path (`make`) was checked with dry runs only; the platform was built and run on Windows 11 with Docker
  Desktop.

Run **one pipeline job or test run at a time**. Two Spark containers do not fit in 8 GB and crash each
other ([`docs/defects-log.md`](docs/defects-log.md), D-04).

## Quick start

### A. Sample data (about five minutes once the images are built)

The repository ships a stratified sample of 4,430 real rows (3,926 in scope). The same pipeline runs on
it without any download.

Windows: if PowerShell refuses to run `tasks.ps1` ("running scripts is disabled on this system"), allow
scripts for the current window only with `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass`,
or call each task as `powershell -ExecutionPolicy Bypass -File .\scripts\tasks.ps1 <task>`. If the
repository was downloaded as a ZIP file, also run `Unblock-File .\scripts\tasks.ps1` once. Neither
changes the policy of the machine.

```powershell
Copy-Item .env.example .env             # then replace the two placeholder MinIO credentials
.\scripts\tasks.ps1 build               # two images; the first build downloads PySpark (434 MB)
.\scripts\tasks.ps1 up                  # MinIO, bucket creation, MongoDB (waits until healthy)
.\scripts\tasks.ps1 historical --sample # raw, staging, curation, MongoDB
.\scripts\tasks.ps1 dashboard           # http://localhost:8501
.\scripts\tasks.ps1 status --pretty     # row counts of every layer side by side
```

```sh
cp .env.example .env
make build
make up
make historical ARGS="--sample"
make dashboard
make status ARGS="--pretty"
```

Expected: `historical --sample` ends with a one-line JSON summary with `"status": "success"`, 4,430 raw
records, 3,926 staged, 3,926 curated and 3,926 loaded. The same run took 172 s in the test environment
([`docs/testing.md`](docs/testing.md)). The first image build is the slow part: it took 39 minutes on the
development laptop on a slow connection and is cached afterwards.

### B. Full historical load (about 13 minutes from a local copy of the archive)

```powershell
.\scripts\tasks.ps1 up
.\scripts\tasks.ps1 historical          # archive to raw, stage, curate, load
.\scripts\tasks.ps1 incremental         # collect the recent window from the API, curate, load
.\scripts\tasks.ps1 analysis            # five questions into analytics/outputs
.\scripts\tasks.ps1 dashboard
```

```sh
make up
make historical
make incremental
make analysis
make dashboard
```

`historical` downloads the official archive, or reuses `data/cache/complaints.csv.zip` when that file is
present; an archive that is already the newest one in the raw layer is not stored again. Use a fresh
environment for one variant or the other: the newest archive in the raw layer defines the curated
dataset, so loading the sample after a full load would replace the full dataset in the serving layer.
`historical --sample` therefore refuses to run on a stack that holds a real archive, unless
`--replace-full-dataset` is added. The step-by-step procedure, expected durations and recovery are in
the [operating guide](docs/operating-guide.md).

What a curated row looks like, without starting anything:
[`data/sample/curated_sample.csv`](data/sample/curated_sample.csv) holds 200 curated rows (all 41 columns)
produced from the committed raw sample by the curation rules (`python -m scripts.make_curated_sample`).

## Commands

`.\scripts\tasks.ps1 <task>` on Windows and `make <task>` elsewhere have the same tasks.

| Task | What it does |
|---|---|
| `up`, `down` | Start MinIO and MongoDB; stop every container (data is kept) |
| `build` | Build the two images |
| `status` | Container status and the pipeline status summary (add `--pretty`) |
| `logs` | Follow the logs (optionally one service) |
| `reset` | Stop everything and delete the data volumes (asks for confirmation) |
| `historical` | Full historical load; `--sample` for the committed sample (refused when the stack holds a real archive) |
| `incremental` | API collection, curation, MongoDB; optional `--from D --to D` for a bounded replay |
| `curate`, `load` | Rebuild the curated dataset from raw; load it into MongoDB |
| `bad-records` | Curate the 17 known bad records locally and print the rejected rows with their reasons (no lake, no MongoDB) |
| `scheduler` | Start the 12-hourly incremental scheduler in the background |
| `dashboard` | Start the Streamlit dashboard |
| `analysis` | Answer the five analytical questions into `analytics/outputs` |
| `test`, `lint` | Run the test suite against the test bucket and database; `ruff check` and `ruff format --check`, as in CI |
| `sample` | Rebuild `data/sample` from the cached archive |
| `curated-sample` | Rebuild `data/sample/curated_sample.csv` from the committed raw sample |

With `make`, extra arguments go in `ARGS`, for example `make test ARGS="-m unit"`.

## Repository layout

| Path | Contents |
|---|---|
| [`ingestion/`](ingestion) | Historical load, API client, incremental collector, high-water mark, scheduler, run log |
| [`processing/`](processing) | Spark session, schemas, transforms, quality checks, aggregates, jobs `stage_full_load` and `curate` |
| [`database/`](database) | MongoDB document model, idempotent load, indexes, named queries, index benchmark, [`schema.md`](database/schema.md), [`example_queries.md`](database/example_queries.md) |
| [`analytics/`](analytics) | Measures, the analysis script, charts, the generated report and tables in `outputs/` |
| [`dashboard/`](dashboard) | Streamlit entry point, one script per page in `views/`, data access, components |
| [`tests/`](tests) | `unit/`, `integration/`, `e2e/`, `fixtures/` (including 17 deliberately bad records) |
| [`config/`](config) | Settings, `scope.yaml`, `taxonomy_mapping.yaml`, `quality_thresholds.yaml`, reference data |
| [`docs/`](docs) | Architecture, operating guide, data dictionary, quality, testing, evidence of real runs |
| [`scripts/`](scripts) | Pipeline orchestrator, task runner, sample builder, documentation generator |
| [`docker/`](docker), [`docker-compose.yml`](docker-compose.yml), [`requirements/`](requirements) | One multi-stage Dockerfile, the Compose stack, pinned dependencies |
| [`data/sample/`](data/sample) | The committed sample; the rest of `data/` is git-ignored |
| [`report/`](report), [`presentation/`](presentation) | The technical report (Word and PDF) and the slide deck, each with the script that builds it |

## How the brief is met

Every requirement of the brief is mapped to a file, a command and saved evidence in
[`docs/requirements-traceability.md`](docs/requirements-traceability.md). In short:

| Brief | How it is met | Read more |
|---|---|---|
| 6.1 Historical ingestion and raw storage | Archive and extracted copy stored under a dated prefix, never overwritten; manifest with source URL, size, SHA-256 and record count | [`full_load_manifest.json`](docs/evidence/full_load_manifest.json) |
| 6.2 Scheduled incremental ingestion | Bounded windows, `search_after` pagination, bounded retries, raw pages stored before parsing, high-water mark advanced only after success, 60-day overlap, replay without inflation | [`architecture.md`](docs/architecture.md), section 3 |
| 6.3 Spark processing and data quality | Explicit schemas with a drift check, rejection with reasons, deterministic deduplication, six quality dimensions, a gate that blocks publication | [`data-quality.md`](docs/data-quality.md) |
| 6.4 MongoDB serving layer | One complaint collection keyed on the complaint ID, four aggregates, 14 indexes, 10 named queries, a before-and-after index benchmark | [`database/schema.md`](database/schema.md) |
| 6.5 Reproducibility | Docker Compose, pinned versions, `.env.example`, committed sample, task runners | [`operating-guide.md`](docs/operating-guide.md) |
| 7 Analysis | Five questions declared before any result, one script, saved outputs that must sum to the curated row count | [`analysis_report.md`](analytics/outputs/analysis_report.md) |
| 8 Dashboard | Four analytical views plus quality and limitations pages, a period filter and four categorical filters, freshness badge | [`dashboard/README.md`](dashboard/README.md) |
| 10 Testing | Unit, integration and end-to-end tests; known bad records asserted one by one; defects log | [`testing.md`](docs/testing.md), [`defects-log.md`](docs/defects-log.md) |
| 11 Demonstration | Minute-by-minute runbook with fallbacks | [`demo-runbook.md`](docs/demo-runbook.md) |

The technical report is in [`report/`](report) as a Word document and a PDF, written in the lecturer's
report template. What is done and what is not yet demonstrated is listed under "Open items at a glance"
in the traceability page.

## Data source, licence and limitations

- **Source.** US Consumer Financial Protection Bureau, Consumer Complaint Database: the full CSV archive
  for the historical load and the official API for updates. The data is in the public domain (CC0).
- **Scope.** `Product` equal to `Checking or savings account` or `Bank account or service` (the label
  used before April 2017). The filter is an exact label match, never a date split.
- **Contextual source.** US Census Bureau state population estimates 2012 to 2025, used only for
  complaints per 100,000 residents ([`config/reference/SOURCE.md`](config/reference/SOURCE.md)).

What the data cannot say:

- Complaints are **not a statistical sample** of customers. Volumes reflect awareness of the CFPB, ease
  of filing and company size as well as experience.
- Counts are **not rankings of company quality**. A company with more customers receives more
  complaints, and the CFPB publishes no customer-count denominator. The dashboard never ranks companies.
- **No causal claims.** The analysis describes what was filed, not why.
- The CFPB changed its taxonomy in April 2017. The six harmonised issue groups are this team's
  analytical judgement ([`docs/taxonomy-mapping.md`](docs/taxonomy-mapping.md)), not a CFPB crosswalk.
- `days_to_referral` is the CFPB's receipt-to-referral interval, not a company's resolution time. The
  timely flag does not measure satisfaction. Rates per 100,000 use residents, not bank customers.

## The five analytical questions

Declared in [`docs/analysis/questions.md`](docs/analysis/questions.md) before any result was produced;
answered by `analytics/analysis.py` in
[`analytics/outputs/analysis_report.md`](analytics/outputs/analysis_report.md). Q1 and Q2 are answered
live on the dashboard.

| | Question | Answer in one line (data through 2026-11-27) |
|---|---|---|
| Q1 | How has monthly volume changed, and how is it split by sub-product? | Yearly volume rose from 13,388 in 2013 to 84,195 in 2025; checking accounts hold 79.1 % of all complaints |
| Q2 | Which issue groups dominate, and how did the mix change across April 2017? | "Account opening, closing, or management" is 41.9 %; from the legacy to the current taxonomy, payments rose by 6.3 points and low funds or overdraft fell by 6.2 points |
| Q3 | How do states compare per 100,000 residents? | In 2025 DC has the highest rate (64.6) although it is 33rd by count; only 5 of the 10 states with the most complaints are also in the 10 highest rates |
| Q4 | How are company responses distributed, and how many are timely? | 76.7 % closed with explanation, 15.8 % with monetary relief; 98.78 % of complaints with a valid flag received a timely response |
| Q5 | How concentrated is complaint volume, and does the issue mix differ by channel and tag? | The five largest company labels hold 46.8 % of the volume (not a quality ranking); the issue mix of the five main channels is 0.03 to 0.12 away from the overall mix on a 0 to 1 dissimilarity scale |

Each answer in the report is followed by a "What this does not show" paragraph.

## Testing and CI

```powershell
.\scripts\tasks.ps1 up
.\scripts\tasks.ps1 test            # whole suite, in the tests container
.\scripts\tasks.ps1 test -m unit    # unit tests only (no service needed)
.\scripts\tasks.ps1 lint
```

```sh
make up
make test
make test ARGS="-m unit"
make lint
```

Tests can never touch real data: the test container forces the bucket `cfpb-lake-test` and the database
`cfpb_test`, and the settings refuse anything else in the test environment. No test calls the CFPB API.
The strategy, the mapping of each expectation of the brief to a test and the coverage are in
[`docs/testing.md`](docs/testing.md).

The GitHub Actions workflow [`.github/workflows/ci.yml`](.github/workflows/ci.yml) has three jobs: `lint`
(ruff), `unit` (pytest with coverage and a check that generated documentation is current) and
`integration` (MinIO and MongoDB on the runner). The integration tests that need the Spark image are run
locally, and so is the end-to-end test. The workflow runs for the first time on the first push to GitHub;
the badge at the top shows its current state and [`docs/testing.md`](docs/testing.md), section 6, records
the first run.

## Documentation

| Document | Content |
|---|---|
| [`docs/operating-guide.md`](docs/operating-guide.md) | Setup, schedule, commands, monitoring, recovery, troubleshooting |
| [`docs/demo-runbook.md`](docs/demo-runbook.md) | The live demonstration, step by step, with fallbacks |
| [`docs/architecture.md`](docs/architecture.md) | Components, data flow, decisions and rejected alternatives, scaling |
| [`docs/data-dictionary.md`](docs/data-dictionary.md), [`docs/taxonomy-mapping.md`](docs/taxonomy-mapping.md) | Every field and measure; the legacy-to-current mapping |
| [`docs/data-quality.md`](docs/data-quality.md) | Checks, thresholds, results, the quality gate |
| [`docs/testing.md`](docs/testing.md), [`docs/defects-log.md`](docs/defects-log.md) | Tests and the defects found |
| [`docs/requirements-traceability.md`](docs/requirements-traceability.md) | The brief mapped to the repository, with open items |
| [`report/CFPB_Complaints_Platform_Group11_Report.pdf`](report/CFPB_Complaints_Platform_Group11_Report.pdf) | The technical report: problem, data, architecture, processing, findings, dashboard, testing, conclusion |
| [`CONTRIBUTING.md`](CONTRIBUTING.md), [`SECURITY.md`](SECURITY.md), [`CHANGELOG.md`](CHANGELOG.md) | Working procedure, security scope, history |

## Team

| Role | Member | Primary responsibility |
|---|---|---|
| Data acquisition lead | Noura Chamas | Historical download, API collector, scheduling, run metadata, failure handling |
| Data engineering lead | Ghadi El Basha | Raw and curated layers, Spark transformations, schema, deduplication, data quality |
| Database lead | Wassim Youssef | MongoDB document model, loading, indexes, queries |
| Analytics lead | Ghandi Mahmoud | Question design, metric definitions, analysis, interpretation |
| Visualisation and delivery lead | Abed El Rahmane Jaafir | Dashboard, service integration, documentation, demonstration coordination |

A role means being accountable for a part of the platform: deciding, reviewing and being able to explain
it. Ownership per directory and the working agreement are in [`docs/team/roles.md`](docs/team/roles.md).
The commits of this repository were made through one account (the repository owner's), so the Git history
does not show who did what; each member states their own part in a personal contribution log and
reflection, which are not part of this repository's documentation.

Course 020IABDM2 Big Data Frameworks, Dr. Yehia Taher, USJ Saint Joseph University of Beirut, 2026.

## Licence

Code: MIT, see [`LICENSE`](LICENSE). Data: the CFPB Consumer Complaint Database is CC0; US Census Bureau
population estimates are in the public domain. To cite the project, see [`CITATION.cff`](CITATION.cff).
