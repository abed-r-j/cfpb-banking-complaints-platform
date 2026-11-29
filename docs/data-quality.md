# Data quality

What is checked on every curation run, what stops a run, what only warns, and what the checks found on the
real data. Thresholds are in [`config/quality_thresholds.yaml`](../config/quality_thresholds.yaml) and were
fixed before any result was inspected. The logic is in `processing/quality.py` (pure Python: reconciliation,
check evaluation, report assembly) and `processing/quality_metrics.py` (the Spark aggregations).

The tables between `BEGIN GENERATED` and `END GENERATED` markers are rendered by
`python -m scripts.build_docs` from the thresholds file and from
[`docs/evidence/quality_report.json`](evidence/quality_report.json), the report of the latest curation of
the real data, copied verbatim from `quality/run_id=<run_id>/quality_report.json` in the lake.

<!-- BEGIN GENERATED: quality-run (python -m scripts.build_docs) -->
| Item | Value |
|:--|:--|
| Curation run | `20261129T001120Z-3e1fc78a` |
| Generated at | 2026-11-29T00:11:20.916577+00:00 |
| Overall status | `warn` |
| Thresholds version / mapping version | `1.0.0` / `1.0.0` |
| Archive | `raw/cfpb/full_load/ingest_date=2026-11-28/manifest.json` (19,514,116 rows, SHA-256 `3198e6ae7591fdd6006938491f88a87c8c01a5efde9846d7b23b6f9746561cbe`) |
| API runs included / skipped | 3 / 0 |
| Input fingerprint | `814ac4cbe4b5c0f725c33ce1c840e2a0210af0cbc85d8bb8cc090c4dfed4f1ff` |
<!-- END GENERATED: quality-run -->

## 1. The six dimensions

| Dimension | What the report holds | Report section |
|---|---|---|
| Uniqueness | distinct complaint IDs against curated rows; exact and conflicting duplicates removed; which fields differed in conflicting versions | `uniqueness` |
| Completeness | per field: null count and share, and `not_applicable` where a field does not apply (sub-issue on legacy rows and on issues that have none by design) | `completeness` |
| Validity | per rule: count, share and up to 5 examples (dates, complaint ID, state code, ZIP code, yes/no value, referral interval) | `validity` |
| Consistency | label combinations absent from the mapping, taxonomy anomalies by issue, ambiguous legacy rows | `consistency` |
| Freshness | latest `date_received`, latest ingestion, age in days | `freshness` (the serving-layer refresh time is in MongoDB `platform_meta`) |
| Reconciliation | every row accounted for: filtered out, rejected, deduplicated, retained | `reconciliation` (the loaded count is checked by `database.load`) |

## 2. Checks, thresholds and results

A check is violated when `observed <operator> threshold` is true. A violated **fail** check gives the run
the status `fail`; a violated **warn** check gives `warn`; otherwise `pass`.

<!-- BEGIN GENERATED: quality-checks (python -m scripts.build_docs) -->
| Check | Dimension | Severity | Violated when | Observed | Status |
|:--|:--|:--|:--|--:|:--|
| `duplicate_curated_ids` | uniqueness | **fail** | curated rows minus distinct complaint_id `>` 0 rows | 0 rows | `pass` |
| `null_complaint_id` | completeness | **fail** | count of curated rows where complaint_id is null `>` 0 rows | 0 rows | `pass` |
| `null_date_received` | completeness | **fail** | count of curated rows where date_received is null `>` 0 rows | 0 rows | `pass` |
| `reconciliation_not_balanced` | consistency | **fail** | absolute difference between the two sides of the reconciliation `>` 0 rows | 0 rows | `pass` |
| `rejected_share` | validity | **fail** | rejected / in_scope_inputs `>` 0.5 % | 0.0000 % | `pass` |
| `curated_rows_zero` | completeness | **fail** | curated_rows `==` 0 rows | 503,228 rows | `pass` |
| `missing_state_share` | completeness | **warn** | rows with state_category 'missing' / curated_rows `>` 5.0 % | 2.0883 % | `pass` |
| `missing_zip_share` | completeness | **warn** | rows with zip_quality 'missing' / curated_rows `>` 10.0 % | 0.1389 % | `pass` |
| `invalid_timely_share` | validity | **warn** | rows with timely_response null / curated_rows `>` 0.1 % | 0.0000 % | `pass` |
| `negative_interval_share` | validity | **warn** | rows with referral_interval_flag 'negative' / curated_rows `>` 0.1 % | 0.0795 % | `pass` |
| `unmapped_labels` | consistency | **warn** | count of distinct unmapped (product, sub-product) pairs and (product, issue, sub-issue) triples `>` 0 label combinations | 1 label combinations | `warn` |
| `freshness_days` | freshness | **warn** | run date (UTC) minus max(date_received) `>` 7 days | 2 days | `pass` |
| `taxonomy_anomaly_share` | consistency | **warn** | rows with taxonomy_anomaly true / curated_rows `>` 1.0 % | 0.5578 % | `pass` |
<!-- END GENERATED: quality-checks -->

Why these severities:

- **Fail** is reserved for defects that make every downstream number wrong or untraceable: a duplicate or
  null key, an unbalanced reconciliation, an empty dataset, or so many rejected rows (more than 0.5 % of the
  in-scope inputs) that the source or the parser must have changed.
- **Warn** is for properties of the published data that the analysis must state but cannot fix: missing
  optional fields (state, ZIP code), a few implausible values, labels the mapping does not know, stale
  data. A warning never hides rows; the affected rows are kept, flagged and counted.

The only warning on the real data is `unmapped_labels`: one combination (5 current-product rows with an
empty issue) has no label to map ([taxonomy-mapping.md](taxonomy-mapping.md), section 5).

## 3. What happens when the gate fails

The quality gate sits between measurement and publication (`processing/jobs/curate.py`):

1. The rules are applied and the result is written to local scratch space.
2. The quality report and the rejected rows are written to `quality/run_id=<run_id>/` in the lake. This
   happens for every run, failed or not, so the evidence of a failure is kept.
3. If any **fail** check is violated, the job stops here: nothing is published, the previous
   `curated/complaints/option=2/` dataset, its aggregates and its `_CURRENT.json` pointer are untouched,
   and `python -m processing.jobs.curate` exits with code 2 (1 is an error, 0 is published).
4. The orchestrator (`python -m scripts.pipeline`) turns that into a `QualityGateError`, records the run
   as `failed` in `pipeline_runs` with the failed checks, exits with code 2 and does **not** run the
   MongoDB load. The dashboard keeps serving the last published dataset, and its freshness indicator
   shows that the latest refresh is older.
5. To recover: read `failed_checks` in the run summary and the report under `quality/run_id=<run_id>/`,
   inspect `rejected/` (each row carries its `reject_reasons`), fix the cause (a mapping rule, a parsing rule
   or, after a source change, the expected schema), and re-run `python -m scripts.pipeline curate`.
   Curation is a pure function of the raw layer, so the re-run is safe.

A warning does not stop anything: the dataset is published with `quality_status: "warn"`, which is copied
to the pointer, to `platform_meta` and to the dashboard.

Independent of the report, two further gates protect the serving layer (`database/load.py`): the load
refuses a dataset without a pointer, an empty one, or one whose Parquet row count differs from the pointer;
and after loading it requires curated Parquet rows = `complaints` documents = sum of
`agg_monthly_cube.complaints`, exiting non-zero otherwise.

## 4. Results on the real data

### Reconciliation

<!-- BEGIN GENERATED: quality-reconciliation (python -m scripts.build_docs) -->
| Step | Report key | Rows |
|:--|:--|--:|
| Rows in the archive | `raw_full_rows_total` | 19,514,116 |
| Out of scope (other products), filtered out | `out_of_scope` | 19,010,888 |
| Archive rows in scope | `raw_full_rows_in_scope` | 503,228 |
| Rows in the stored API responses | `raw_api_rows` | 15,872 |
| API rows in scope | `raw_api_rows_in_scope` | 15,872 |
| In-scope inputs (archive + API) | `in_scope_inputs` | 519,100 |
| Rejected (quarantined) | `rejected` | 0 |
| Exact duplicates removed | `exact_duplicates_removed` | 15,872 |
| Conflicting duplicates removed | `conflicting_duplicates_removed` | 0 |
| Duplicates removed (total) | `duplicates_removed` | 15,872 |
| Curated rows | `curated_rows` | 503,228 |
| in_scope_inputs - rejected - duplicates_removed - curated_rows | `difference` | 0 |
| Balanced | `balanced` | true |
<!-- END GENERATED: quality-reconciliation -->

The API rows come from three runs: the first bounded collection of 2026-11-28 (392 records), its replay
of 2026-11-29 (the same 392) and one scheduler cycle over the 60-day overlap (15,088 records). All are
duplicates of archive rows because the archive already contained those complaints; every one hashed
identically to its archive row, which also confirms on real data that a CSV row and an API hit of an
unchanged complaint produce the same `record_hash`. The first curation of 2026-11-28, with one API run,
balanced the same way: 503,620 in-scope inputs, 392 exact duplicates removed, 503,228 curated rows.

The same counts across the layers, from `python -m scripts.pipeline status`
([`docs/evidence/pipeline_status.json`](evidence/pipeline_status.json), 2026-11-29): raw archive
19,514,116; raw in scope 503,228; staging 503,228; curated 503,228; MongoDB `complaints` 503,228; sum of
`agg_monthly_cube.complaints` 503,228; `raw_in_scope_equals_staged` and `curated_equals_serving` both true.

<!-- BEGIN GENERATED: quality-distribution (python -m scripts.build_docs) -->
| Dimension | Value | Curated rows | Share |
|:--|:--|--:|--:|
| `source_system` | `api` | 15,088 | 2.9982 % |
| `source_system` | `full_csv` | 488,140 | 97.0018 % |
| `taxonomy_era` | `current` | 417,030 | 82.8710 % |
| `taxonomy_era` | `legacy_pre_2017-04` | 86,198 | 17.1290 % |
<!-- END GENERATED: quality-distribution -->

### Completeness

<!-- BEGIN GENERATED: quality-completeness (python -m scripts.build_docs) -->
| Field | Applicable rows | Not applicable | Null | Null share of applicable | Note |
|:--|--:|--:|--:|--:|:--|
| `company` | 503,228 | 0 | 0 | 0.0000 % |  |
| `company_public_response` | 503,228 | 0 | 271,531 | 53.9578 % | optional by design: a company may choose not to publish a response |
| `company_response_src` | 503,228 | 0 | 0 | 0.0000 % |  |
| `complaint_id` | 503,228 | 0 | 0 | 0.0000 % |  |
| `date_received` | 503,228 | 0 | 0 | 0.0000 % |  |
| `date_sent_to_company` | 503,228 | 0 | 0 | 0.0000 % |  |
| `issue_src` | 503,228 | 0 | 5 | 0.0010 % |  |
| `product_src` | 503,228 | 0 | 0 | 0.0000 % |  |
| `state_src` | 503,228 | 0 | 10,509 | 2.0883 % |  |
| `sub_issue_src` | 416,774 | 86,454 | 10 | 0.0024 % | not_applicable = null sub-issue on a legacy complaint or on a current issue that has no sub-issue by design |
| `sub_product_src` | 503,228 | 0 | 99 | 0.0197 % |  |
| `submitted_via` | 503,228 | 0 | 0 | 0.0000 % | counted on the curated value: null in the source is stored as the unknown label |
| `tags_src` | 503,228 | 0 | 424,388 | 84.3331 % | optional by design: null means that no tag applies |
| `timely_src` | 503,228 | 0 | 0 | 0.0000 % |  |
| `zip_code` | 503,228 | 0 | 699 | 0.1389 % |  |
<!-- END GENERATED: quality-completeness -->

`company_public_response` and `tags_src` are optional by design, so their null share is a description of
the data, not a defect. `submitted_via` is counted on the curated value, where a source null has already
become `Unknown`; the source null count is therefore not visible in this table (known gap).

### Validity

<!-- BEGIN GENERATED: quality-validity (python -m scripts.build_docs) -->
| Rule | Outcome | Rows | Share | First example in the report |
|:--|:--|--:|--:|:--|
| `date_received_before_cfpb_opened` | rejected | 0 | 0.0000 % | - |
| `date_received_in_future` | rejected | 0 | 0.0000 % | - |
| `invalid_state` | kept and flagged | 43 | 0.0085 % | `complaint_id=3032511, state_src=UNITED STATES MINOR OUTLYING ISLANDS` |
| `invalid_timely_response` | kept and flagged | 0 | 0.0000 % | - |
| `invalid_zip_code` | kept and flagged | 7 | 0.0014 % | `complaint_id=278667, zip_code=202-0` |
| `missing_complaint_id` | rejected | 0 | 0.0000 % | - |
| `missing_date_received` | rejected | 0 | 0.0000 % | - |
| `missing_date_sent_to_company` | kept and flagged | 0 | 0.0000 % | - |
| `negative_referral_interval` | kept and flagged | 400 | 0.0795 % | `complaint_id=363807, date_received=2013-03-23, date_sent_to_company=2013-03-22, days_to_referral=-1` |
| `non_numeric_complaint_id` | rejected | 0 | 0.0000 % | - |
| `unparseable_date_received` | rejected | 0 | 0.0000 % | - |
| `unparseable_date_sent_to_company` | kept and flagged | 0 | 0.0000 % | - |
<!-- END GENERATED: quality-validity -->

The report keeps up to five examples per rule; the complaint IDs shown are public CFPB identifiers.

### Uniqueness, consistency and freshness

- Uniqueness: 503,228 curated rows, 503,228 distinct complaint IDs, 0 duplicate curated IDs. 15,088
  complaint IDs arrived in more than one version; all 15,872 removed versions were exact duplicates, 0
  conflicting.
  The conflicting-duplicate rule has therefore been exercised on fixtures and on the sample only.
- Consistency: 2,807 taxonomy-anomaly rows (0.5578 %), 625 ambiguous legacy rows, 1 unmapped combination
  (5 rows), 0 unmapped sub-product pairs.
- Freshness: latest `date_received` 2026-11-27, latest ingestion 2026-11-29T00:10:49Z, age 2 days on the
  run date 2026-11-29. Publication lag at the source makes the most recent days thin, so the last days of
  any trend are labelled as partial.

## 5. Known bad records: the fixture walk-through

`tests/fixtures/bad_records.csv` holds 17 synthetic rows in the exact source format, one defect per case
(company `EXAMPLE BANK, N.A.`, complaint IDs from 9000000001, so they can never collide with real data).
`tests/fixtures/bad_records_expected.json` states the expected outcome, and
`tests/unit/processing/test_jobs_local.py` runs the real curation job on the file and asserts it record by
record.

The same run can be watched outside the test suite: `.\scripts\tasks.ps1 bad-records` (`make bad-records`,
or `python -m scripts.pipeline demo-bad-records`) stages and curates the file with the real jobs, rules
and thresholds in a temporary local directory, in about one minute, and prints the count reconciliation,
each rejected row with its reason, the duplicate counts and the verdict of the gate. It opens neither the
lake nor MongoDB, so it is safe next to the published dataset; it exits 1 if the outcome differs from
`bad_records_expected.json`.

| Case | Defect introduced | Check that detects it | Outcome |
|---|---|---|---|
| BR-01 | duplicate complaint ID, identical values | deduplication | 1 row kept, 1 exact duplicate removed |
| BR-02 | duplicate complaint ID, conflicting values | deduplication rule (latest `ingested_at`, `api` over `full_csv`, greatest `record_hash`) | 1 row kept, 1 conflicting duplicate removed, differing fields reported |
| BR-03 | `Date received` = `2026-13-45` | strict date parsing | rejected: `unparseable_date_received` |
| BR-04 | `Date received` empty | required field | rejected: `missing_date_received` |
| BR-05 | `Complaint ID` = `ABC123` | identifier parsing | rejected: `non_numeric_complaint_id` |
| BR-06 | `Complaint ID` empty | required field | rejected: `missing_complaint_id` |
| BR-07 | `Date received` = `2099-01-01` | date range | rejected: `date_received_in_future` |
| BR-08 | sent to the company 9 days before it was received | referral interval | kept; `days_to_referral` = -9, flag `negative` |
| BR-09 | `Timely response?` = `Maybe` | yes/no validation | kept; `timely_response` null, counted as invalid |
| BR-10 | `State` = `ZZ`, ZIP `XXXXX` | state reference list, ZIP pattern | kept; `state` null, `state_category` = `invalid`, `zip_quality` = `masked_all` |
| BR-11 | `State` = `" ca "` | normalisation | kept; `state` = `CA`, `state_src` keeps the source text |
| BR-12 | `Product` = `Mortgage` | scope filter | out of scope: counted as `out_of_scope`, not as rejected |
| BR-13 | sub-product `Money market account` | mapping lookup | kept; `sub_product_std` = `Unknown`, counted by `unmapped_labels` |
| BR-14 | `Date received` = `2011-07-20` | date range (CFPB opened 2011-07-21) | rejected: `date_received_before_cfpb_opened` |
| BR-15 | unparseable `Date sent to company`, `yes` in lower case, legacy check-cashing sub-product, both tags, `PR` | several rules at once | kept; referral flag `missing_date`, `timely_response` true, `ambiguous_legacy` true, both tag flags true, `state_category` = `territory`, `Closed (legacy, relief)` |

Reconciliation of the file on its own: 17 rows, 1 out of scope, 16 in scope, 6 rejected, 2 duplicates
removed (1 exact, 1 conflicting), 8 curated (16 - 6 - 2 = 8).

With the production thresholds the gate **blocks** this file: 6 rejected of 16 in-scope rows is 37.5 %,
far above the 0.5 % limit of `rejected_share`. The test asserts exactly that: the job reports
`published = false`, the failed check is `rejected_share`, and a dataset published earlier is still
intact afterwards. To inspect the curated outcome of the eight good rows the tests run the same file with
a relaxed threshold.

## 6. Where each requirement of the brief is covered

| Brief (section 6.3) | Implementation | Evidence |
|---|---|---|
| Curated IDs present and unique; duplicate counts before and after | checks `duplicate_curated_ids`, `null_complaint_id`; `uniqueness` section | section 4 above |
| Missingness, and missing versus not applicable | `completeness` with `not_applicable` | completeness table above |
| Dates, state codes, yes/no values, intervals; counts and examples | `validity` | validity table above |
| Product, issue, sub-issue combinations across source versions | `consistency`; documented mapping | [taxonomy-mapping.md](taxonomy-mapping.md) |
| Latest record date, latest ingestion, serving refresh | `freshness`; `platform_meta`; `pipeline_runs` | `docs/evidence/pipeline_status.json` |
| Filtered out, rejected, deduplicated, retained, loaded | `reconciliation`; load reconciliation | reconciliation table above |
| Thresholds defined before interpreting results; fail versus warn | `config/quality_thresholds.yaml` | checks table above |
| Duplicate IDs fail; missing ZIP codes warn | `duplicate_curated_ids` (fail), `missing_zip_share` (warn) | checks table above |
