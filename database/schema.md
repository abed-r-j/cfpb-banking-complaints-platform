# MongoDB serving layer: document model

Database `cfpb` (`MONGO_DB`). MongoDB serves the dashboard and nothing else: the lake keeps the raw and
curated history, MongoDB holds the current curated state plus pre-computed aggregates. Everything here is
rebuilt from the lake by `python -m database.load`, so the database can be dropped and reloaded at any time.

| Collection | Grain | Written by | Read by |
|---|---|---|---|
| `complaints` | one document per curated complaint | `database.load` (bulk upserts, deletes) | drill-down queries, benchmark, reconciliation |
| `agg_monthly_cube` | `year_month` x `sub_product_std` x `state` x `submitted_via` x `issue_group_std` x `company_response_std` | `database.load` (atomic rebuild) | every dashboard view without company or sub-issue |
| `agg_issue_monthly` | `year_month` x `taxonomy_era` x `sub_product_std` x `issue_src` x `sub_issue_src` | `database.load` (atomic rebuild) | issue and sub-issue views |
| `agg_company_monthly` | `year_month` x `company` x `sub_product_std` | `database.load` (atomic rebuild) | company views |
| `agg_state_summary` | `state` x `year` | `database.load` (atomic rebuild) | state map (complaints per 100,000 residents) |
| `pipeline_runs` | one document per run | ingestion jobs, `database.load`, `scripts.pipeline` | status view, dashboard |
| `quality_reports` | one document per curation run that was loaded | `database.load` | dashboard quality page |
| `platform_meta` | single document `_id: "freshness"` | `database.load` | dashboard freshness banner, status view |

## `complaints`

One document per row of the curated dataset (platform contract, section 6). All fields are always present;
a missing value is an explicit `null`, so a filter such as `{state: null}` means the same thing for every
document.

| Field | BSON type | Notes |
|---|---|---|
| `_id` | int64 | the CFPB complaint identifier |
| `complaint_id` | int64 | same value as `_id`, unique index |
| `date_received`, `date_sent_to_company` | date | calendar day stored at 00:00:00.000 UTC; `date_sent_to_company` nullable |
| `year`, `month` | int32 | from `date_received` |
| `year_month` | string | `YYYY-MM`, the join key to the aggregate collections |
| `product_src`, `sub_product_src`, `issue_src`, `sub_issue_src` | string or null | source labels, verbatim |
| `product_std`, `sub_product_std`, `issue_group_std`, `taxonomy_era` | string | harmonised labels (`config/taxonomy_mapping.yaml`) |
| `taxonomy_anomaly`, `ambiguous_legacy` | bool | flags of the harmonisation |
| `company` | string | source casing preserved |
| `company_public_response`, `company_response_src` | string or null | verbatim |
| `company_response_std` | string | nine categories, `Unknown` when absent |
| `timely_response` | bool or null | null = missing or invalid source value (`timely_src` keeps it) |
| `state` | string or null | validated two-letter code; `state_src` verbatim; `state_category` always set |
| `zip_code`, `zip3` | string or null | `zip_quality` always set |
| `tags_src` | string or null | `tag_older_american`, `tag_servicemember` booleans |
| `submitted_via` | string | `Unknown` when absent |
| `days_to_referral` | int32 or null | CFPB receipt to referral, not company resolution time; `referral_interval_flag` always set |
| `source_system`, `source_object`, `ingest_run_id` | string | lineage of the retained version |
| `ingested_at`, `curated_at` | date | UTC timestamps, millisecond precision |
| `record_hash` | string | SHA-256 of the 15 normalised source fields |
| `curation_run_id` | string | curation run that produced the stored version (see "Change detection") |
| `mapping_version` | string | version of the taxonomy mapping the stored version was curated with |

### `_id` is the complaint identifier

The source already has a stable, unique, numeric key. Using it as `_id`:

- makes every write an idempotent upsert on the primary key: loading the same curated dataset twice cannot
  create a second document, with or without the unique index;
- makes the per-batch lookup of stored versions (`_id: {$in: [...]}`) a primary-key lookup;
- avoids a 12-byte ObjectId per document and a second mandatory index lookup.

`complaint_id` repeats the value under the business name used everywhere else (lake, API, dashboard) and
carries the unique index the contract asks for. Both are written as BSON int64 (`bson.Int64`), not int32,
so the type does not change when identifiers pass 2,147,483,647.

### Dates are native BSON dates at midnight UTC

The source publishes calendar days (`YYYY-MM-DD`); the API timestamp's first ten characters are the same UTC
day. A day is stored as a BSON date at `00:00:00.000Z` of that day because:

- range filters and sorts use the index directly (`{date_received: {$gte: ISODate("2026-01-01"), $lt:
  ISODate("2027-01-01")}}`) and compare 8-byte integers, not strings;
- the date operators work without conversion (`$dateTrunc`, `$dateToString`, `$year`, `$dateDiff`);
- one fixed convention (UTC midnight) means a day never shifts with the time zone of a client: readers must
  format in UTC, and `database.client.create_client` returns timezone-aware UTC datetimes for that reason;
- BSON has no date-only type, and an ISO string would give up the date operators and typed validation.

`year_month` is kept as a string next to the date on purpose: it is the grain of the aggregates and an
equality or range on a short string is the cheapest possible period filter there.

### Change detection

A document is written only when it is new or when its `(record_hash, mapping_version)` pair differs from
the stored one. `record_hash` covers the 15 source fields, `mapping_version` covers the derivation rules,
so together they cover every curated value of a document. Curation metadata and lineage are deliberately
outside the comparison: re-running curation on unchanged raw data produces a new `curation_run_id` and
`curated_at`, and rewriting half a million identical documents for that would be pure cost. The consequence:
`curation_run_id` and `curated_at` on a document name the curation run that last *changed* it; the run
currently served is in `platform_meta` (`curation_run_id`). For the same reason `source_system`,
`source_object`, `ingest_run_id` and `ingested_at` in MongoDB describe the version that was last written:
when a later run brings an identical version of a complaint (every incremental run does, for its 60-day
overlap), the Parquet row names the newer run and the MongoDB document keeps the older, equally valid
one until a `load --full-refresh` (`docs/defects-log.md`, known limitations).

Documents whose `_id` is no longer in the curated set (a complaint withdrawn at the source, or a scope
change) are deleted in the same load, and the count is reported.

## Aggregates are separate collections, not embedded

The dashboard shows aggregates only. Three designs were considered:

1. *Aggregate `complaints` at query time.* Every chart would scan or index-scan up to the whole collection
   on each interaction; `docs/evidence/index_benchmark.md` shows what that costs even with indexes.
2. *Embed complaints in parent documents (per company or per month).* The parents would be unbounded
   arrays that already exceed the 16 MB document limit: the largest company has 63,921 complaints and the
   largest month (2025-01) 18,367, at an average of 1,359 bytes per complaint document (about 87 MB and
   25 MB). Every incremental update would rewrite a large parent, and a complaint belongs to several
   hierarchies at once (month, state, company, issue), so embedding would pick one and duplicate the rest.
3. *Separate pre-computed collections at fixed grains* (chosen). The Spark curation job already computes
   them from the same rows it publishes, so they are consistent with `complaints` by construction; each one
   is small, has one obvious index, and is replaced atomically.

Each aggregate keeps all curated rows (null dimension values are kept as their own group), so the
`complaints` measure of every aggregate sums to the number of curated rows. The load checks this for
`agg_monthly_cube` before and after publication and fails otherwise.

Measures are additive counts and sums only (`timely_yes`, `timely_no`, `interval_sum_days`, ...). Rates are
computed at read time from the summed parts (`timely_yes / (timely_yes + timely_no)`), never stored,
because an average of pre-computed rates over a filtered subset would be wrong.

### Atomic rebuild

For each aggregate the load writes `<name>__tmp`, creates its indexes there, and then renames it over the
live collection (`renameCollection` with `dropTarget: true`). A reader sees either the previous version or
the new one, complete and indexed, never a half-written collection. All four are staged and verified
before the first one is swapped, and any leftover `__tmp` collection is dropped at the end of every run,
including failed ones.

## Load procedure and safety

`python -m database.load` (or `python -m scripts.pipeline load`):

1. Resolve the published dataset from `curated/complaints/option=2/_CURRENT.json`. No pointer, an empty
   dataset, or a row count that differs from the pointer stops the load before anything is changed.
2. Stage the four aggregates in `__tmp` collections; the staged cube must sum to the curated row count.
3. Stream the curated Parquet in record batches (pyarrow, no Spark). Per batch: fetch the stored
   `(record_hash, mapping_version)` by `_id`, then one unordered `bulk_write` of `ReplaceOne(..., upsert=True)`
   for the new and changed documents only.
4. Delete documents whose `_id` is absent from the curated set.
5. Swap the aggregates in.
6. Reconcile: curated Parquet rows == `complaints.countDocuments({})` == `sum(agg_monthly_cube.complaints)`.
   A mismatch raises and the process exits non-zero.
7. Write `platform_meta` and copy the quality report.

The run is stored in `pipeline_runs` as `running` when it starts and replaced by `success` or `failed`
(with counts, timings and the error) when it ends, so even a killed process leaves a record.

Unordered bulk writes let the server continue past an individual failure instead of stopping at the first
error; because every operation is an upsert on `_id`, re-running an interrupted load converges to the same
state.

## Indexes

Defined in `database/indexes.py` (the table below is `python -m database.indexes --markdown`). Two key
orders are used. On `complaints` the compound indexes follow the ESR rule: the filtered field first, the
`date_received` range last. On the aggregate collections, which every dashboard page reads, the period
(`year_month` or `year`) leads instead: every view bounds the period, while the categorical filters are
optional multi-selects sent as `$in`, not single equalities (`ix_company_month`, for the profile of one
company, is the exception).

Which query uses which index: the dashboard reads the aggregates through `ix_month_state`,
`ix_month_subproduct`, `ix_month_company` and `ix_company_month`, and reads `complaints` in one place only
(era by issue group in a month where both taxonomies occur), through `ix_date_received` or, under a
sidebar filter, `ix_state_date`, `ix_subproduct_issue_date` or `ix_channel_date`. `ix_company_date` and
`ix_response_date` serve no dashboard page: they are for ad hoc drill-down in `mongosh`, and the second is
kept as a measured counter-example. The dashboard's own pipelines are written down in
`database/queries.py` (`DASHBOARD_QUERIES`) and measured by the index benchmark next to the drill-down
queries.

| Collection | Index | Keys | Unique | Rationale |
|---|---|---|---|---|
| `complaints` | `uq_complaint_id` | `{"complaint_id": 1}` | yes | One document per complaint: rejects a second document with the same identifier. |
| `complaints` | `ix_date_received` | `{"date_received": 1}` | no | Whole months of date_received: the dashboard's one complaint-level read (era by issue group in a mixed-taxonomy month) and period drill-down. |
| `complaints` | `ix_state_date` | `{"state": 1, "date_received": 1}` | no | State filter plus period (range): the dashboard's mixed-month read under a state filter, and the geographic drill-down. |
| `complaints` | `ix_subproduct_issue_date` | `{"sub_product_std": 1, "issue_group_std": 1, "date_received": 1}` | no | Sub-product and issue-group filters plus period (range): the dashboard's mixed-month read under those filters, and issue drill-down. |
| `complaints` | `ix_company_date` | `{"company": 1, "date_received": 1}` | no | Company (equality, very selective) plus period (range): ad hoc drill-down into one company's complaints; no dashboard page reads it (the company pages use agg_company_monthly). |
| `complaints` | `ix_channel_date` | `{"submitted_via": 1, "date_received": 1}` | no | Submission-channel filter plus period (range): the dashboard's mixed-month read under a channel filter, and channel drill-down. |
| `complaints` | `ix_response_date` | `{"company_response_std": 1, "date_received": 1}` | no | Response category plus period (range): ad hoc drill-down only, kept as the measured counter-example (it pays off for the rare categories, not for the dominant one). |
| `agg_monthly_cube` | `ix_month_state` | `{"year_month": 1, "state": 1}` | no | Every dashboard page bounds the period first; the state follows for the map and the state filter (a multi-select, sent as $in). |
| `agg_issue_monthly` | `ix_month_subproduct` | `{"year_month": 1, "sub_product_std": 1}` | no | Issues page: issue and sub-issue labels for a period, optionally for selected sub-products. |
| `agg_company_monthly` | `ix_month_company` | `{"year_month": 1, "company": 1}` | no | Companies page: volume of every company for a period (no company chosen, so the period leads). |
| `agg_company_monthly` | `ix_company_month` | `{"company": 1, "year_month": 1}` | no | Companies page: monthly series of one company (equality on company, then the period range). |
| `agg_state_summary` | `ix_year_state` | `{"year": 1, "state": 1}` | no | One year of the state summary (named query state_complaints_per_100k); the dashboard reads this small collection whole. |
| `pipeline_runs` | `ix_run_type_started` | `{"run_type": 1, "started_at": -1}` | no | Latest run of each type (ingestion, serving load, pipeline command) for the status view. |
| `quality_reports` | `ix_generated_at` | `{"generated_at": -1}` | no | Latest quality report first. |

What each index costs and buys on the real dataset is measured, not assumed:
`docs/evidence/index_benchmark.md` (latest run) and `docs/evidence/index_benchmark_history.jsonl` (medians
of every run). The committed run was made on 2026-11-29 on the data being served (curation run
`20261129T001120Z-3e1fc78a`, the one in `docs/evidence/quality_report.json` and `curated_pointer.json`).
It measures 12 queries: the five pipelines the dashboard sends (`dashboard_*`) and seven drill-down
queries. On `complaints` the selective indexes cut the documents examined from 503,228 to between 0
(covered) and 90,753. `ix_response_date` is the counter-example kept on purpose: for the dominant category
("Closed with explanation", last 60 months) it still examines 246,826 documents (49% of the collection) and
the gain was 1.16x to 1.38x in the four recorded runs (one earlier run, whose collection scans were slowed
by cache eviction, showed 2.4x). On the small aggregates two dashboard pipelines gain little as well
(`dashboard_issue_labels` 1.37x, `dashboard_company_volumes` 1.31x). It pays off for the rare categories only: the same query for "In progress" examines
4,813 documents and took a median of 13 ms through the index against 404 ms with a forced collection scan
(`hint: {$natural: 1}`, 9 runs in `mongosh`, 2026-11-28).

## Measured on the real dataset (2026-11-28)

Curation run `20261128T183018Z-ddfb9a49`: 503,228 curated complaints, received 2012-03-01 to 2026-11-27
(502,836 retained from the bulk archive, 392 from the API run of the same day). All figures below were
produced by the commands named; nothing is estimated. The dataset was curated again on 2026-11-29 with
three API runs (run `20261129T001120Z-3e1fc78a`, the one being served): the same 503,228 complaints with
the same hashes, so the loads that followed wrote 0 documents and the stored documents are the ones
measured here.

### Sizes (`collStats`)

| Collection | Documents | Data (BSON) | Avg document | On disk (compressed) | Indexes |
|---|---:|---:|---:|---:|---:|
| `complaints` | 503,228 | 652.6 MB | 1,359 B | 114.5 MB | 47.7 MB |
| `agg_monthly_cube` | 167,403 | 68.3 MB | 427 B | 9.6 MB | 3.5 MB |
| `agg_issue_monthly` | 11,776 | 2.5 MB | 226 B | 0.5 MB | 0.2 MB |
| `agg_company_monthly` | 42,629 | 20.9 MB | 513 B | 3.0 MB | 1.8 MB |
| `agg_state_summary` | 880 | 0.1 MB | 126 B | 0.05 MB | 0.05 MB |

The cube has a third of the documents of `complaints` and a tenth of the bytes; the per-index sizes and
build times are in `docs/evidence/index_benchmark.md`.

### Load time and the change-detection decision

`python -m database.load`, batch size 5,000, MongoDB limited to 2 GB (1 GB WiredTiger cache), on a laptop
shared with other containers, so run-to-run variation is real and every measurement of each case is shown.
"Write phase" is the `upsert_complaints` timing stored in `pipeline_runs`.

| Case | Documents written | Write phase | Whole load |
|---|---:|---:|---:|
| First load into an empty database | 503,228 inserted | 125.8 s, 179.1 s | 142.3 s, 198.1 s |
| Repeat load, nothing changed (change detection) | 0 | 7.3 s, 15.3 s, 15.7 s, 20.4 s | 20.5 s, 28.9 s, 34.0 s, 35.2 s |
| Repeat load with `--full-refresh` (replace every document blindly) | 503,228 sent, 0 modified | 88.6 s, 115.0 s | 100.7 s, 130.7 s |

Two ways to rewrite only what changed were considered: fetch the stored `(record_hash, mapping_version)`
per batch and write the difference, or send every document in a pipeline update that compares the hash on
the server. The second still serialises and ships all 652.6 MB on every run; the blind-replace row above
shows what sending and matching every document costs even when MongoDB ends up modifying none of them.
Fetching the hashes moves about 100 bytes per complaint instead: its write phase was between 4.3 times
(88.6 s against 20.4 s) and 15.8 times (115.0 s against 7.3 s) faster, so that is what the load does. The
comparison uses two Parquet columns, so unchanged rows are never converted to Python documents; before
that refinement the same repeat load spent 50.4 s in the write phase.

A third `--full-refresh` run took 295.8 s in the write phase while a Spark job was using the machine; it
is reported here as evidence of the contention, not as a typical value.

The same evening the dataset was curated again from unchanged raw inputs (curation run
`20261128T195616Z-b1749446`, new `curation_run_id` and `curated_at` on every row). The load that followed
(`serving_load` run `20261128T201100Z-5970d81c`) compared the hashes, wrote 0 documents, reported 503,228
unchanged and finished in 25.3 s: the case the change detection is designed for. The two loads of
2026-11-29, after the replay of a window and after a scheduler cycle (`serving_load` runs
`20261129T000906Z-c42f63f0` and `20261129T001406Z-41f1f405`), also wrote 0 documents and reported
503,228 unchanged; they took 40.2 s and 51.0 s (write phase 20.5 s and 29.7 s).

The rest of a load does not depend on how much changed: outside the contended runs, staging the four
aggregates (222,688 documents) took 7 to 13 s, reading the stored identifiers for the deletion check 2 to
4 s, and the reconciliation under 2 s.

### Reconciliation (`python -m scripts.pipeline status`, saved in `docs/evidence/pipeline_status.json`)

| Layer | Rows |
|---|---:|
| Raw archive (`manifest.json` `record_count`) | 19,514,116 |
| Raw archive, in scope (counted while streaming) | 503,228 |
| Staging Parquet | 503,228 |
| Curated Parquet | 503,228 |
| MongoDB `complaints` | 503,228 |
| Sum of `agg_monthly_cube.complaints` | 503,228 |

The API records collected so far (three runs, 15,872 rows for 15,088 distinct complaints) are all
complaints that the archive of 2026-11-28 already contains (15,872 exact duplicates removed, 0 rejected,
per the quality report), which is why the curated count equals the staged count on this date.

## Example documents

Real documents from database `cfpb` (public CFPB data).

`complaints` (the document as stored on 2026-11-29: an unchanged document keeps the `curation_run_id` and
the lineage fields of the run that last wrote it, here the first curation):

```json
{
  "_id": 33994216,
  "complaint_id": 33994216,
  "date_received": {"$date": "2026-11-27T00:00:00Z"},
  "date_sent_to_company": {"$date": "2026-11-27T00:00:00Z"},
  "year_month": "2026-11",
  "product_src": "Checking or savings account",
  "sub_product_src": "Checking account",
  "issue_src": "Problem with a lender or other company charging your account",
  "sub_issue_src": "Money was taken from your account on the wrong day or for the wrong amount",
  "product_std": "Checking or savings account",
  "sub_product_std": "Checking account",
  "issue_group_std": "Payments and third-party charges",
  "taxonomy_era": "current",
  "taxonomy_anomaly": false,
  "ambiguous_legacy": false,
  "company": "BANK OF AMERICA, NATIONAL ASSOCIATION",
  "company_public_response": null,
  "company_response_src": "In progress",
  "company_response_std": "In progress",
  "timely_response": true,
  "timely_src": "Yes",
  "state": "CA",
  "state_src": "CA",
  "state_category": "state",
  "zip_code": "92301",
  "zip_quality": "full",
  "zip3": "923",
  "tags_src": "Servicemember",
  "tag_older_american": false,
  "tag_servicemember": true,
  "submitted_via": "Web",
  "days_to_referral": 0,
  "referral_interval_flag": "ok",
  "source_system": "api",
  "source_object": "raw/cfpb/api/ingest_date=2026-11-28/run_id=20261128T180202Z-869caacb/response_00001.json",
  "ingest_run_id": "20261128T180202Z-869caacb",
  "ingested_at": {"$date": "2026-11-28T18:02:02Z"},
  "record_hash": "754bd431755029aebe7a826b1041ddd918cf2f3b581d5f884372fb6cebad748a",
  "curation_run_id": "20261128T183018Z-ddfb9a49",
  "curated_at": {"$date": "2026-11-28T18:30:18.601Z"},
  "year": 2026,
  "month": 11,
  "mapping_version": "1.0.0"
}
```

`agg_monthly_cube`, `agg_issue_monthly`, `agg_company_monthly`, `agg_state_summary` (the server-generated
`_id` is omitted):

```json
{"year_month": "2025-01", "sub_product_std": "Checking account", "state": "GA", "submitted_via": "Web", "issue_group_std": "Low funds / overdraft", "company_response_std": "Closed with explanation", "complaints": 1012, "timely_yes": 1012, "timely_no": 0, "timely_invalid": 0, "interval_n": 1012, "interval_sum_days": 70, "interval_negative": 0, "interval_missing": 0, "tag_older_american": 3, "tag_servicemember": 238}
{"year_month": "2025-01", "taxonomy_era": "current", "sub_product_std": "Checking account", "issue_src": "Problem caused by your funds being low", "sub_issue_src": "Overdrafts and overdraft fees", "complaints": 6983}
{"year_month": "2025-01", "company": "NAVY FEDERAL CREDIT UNION", "sub_product_std": "Checking account", "complaints": 7307, "timely_yes": 7307, "timely_no": 0, "timely_invalid": 0, "response_closed_with_explanation": 7158, "response_closed_with_monetary_relief": 123, "response_closed_with_non_monetary_relief": 26, "response_closed_legacy_relief": 0, "response_closed_legacy_no_relief": 0, "response_closed_legacy_unspecified": 0, "response_in_progress": 0, "response_untimely_response": 0, "response_unknown": 0}
{"state": "CA", "year": 2026, "complaints": 11537, "population": 39355309, "population_year": 2025, "complaints_per_100k": 29.315}
```

In `agg_state_summary`, `population_year` is the year of the Census estimate used: 2026 complaints are
divided by the 2025 population because no 2026 estimate exists yet.

`platform_meta` (the single freshness document):

```json
{
  "_id": "freshness",
  "latest_date_received": {"$date": "2026-11-27T00:00:00Z"},
  "latest_ingestion_at": {"$date": "2026-11-29T00:10:49Z"},
  "latest_curation_at": {"$date": "2026-11-29T00:11:20.916Z"},
  "latest_serving_refresh_at": {"$date": "2026-11-29T00:14:57.923Z"},
  "curated_rows": 503228,
  "curation_run_id": "20261129T001120Z-3e1fc78a",
  "load_run_id": "20261129T001406Z-41f1f405",
  "mapping_version": "1.0.0",
  "quality_status": "warn",
  "source_meta": {
    "full_load": {
      "run_id": "20261128T175505Z-570f4238",
      "source_url": "https://files.consumerfinance.gov/ccdb/complaints.csv.zip",
      "etag": "\"89804b719a698da22a74411b54ca22c5-45\"",
      "last_modified": "Sat, 28 Nov 2026 10:17:55 GMT",
      "ingest_finished_at": "2026-11-28T18:00:41+00:00",
      "archive_sha256": "3198e6ae7591fdd6006938491f88a87c8c01a5efde9846d7b23b6f9746561cbe",
      "record_count": 19514116
    },
    "api": {
      "run_id": "20261129T001049Z-51f8ceb7",
      "finished_at": "2026-11-29T00:11:18+00:00",
      "status": "success",
      "record_count": 15088,
      "api_meta": {
        "last_updated": "2026-11-28T12:00:00-05:00",
        "last_indexed": "2026-11-28T12:00:00-05:00",
        "total_record_count": 19514116,
        "is_data_stale": false,
        "has_data_issue": false
      }
    }
  }
}
```

`pipeline_runs`, a `serving_load` run (an example from 2026-11-28: the repeat load of 18:56 UTC, on the
first curation run):

```json
{
  "_id": "20261128T185656Z-e00b87cb",
  "run_id": "20261128T185656Z-e00b87cb",
  "run_type": "serving_load",
  "status": "success",
  "duration_seconds": 20.504,
  "manifest_object": null,
  "summary": {
    "curation_run_id": "20261128T183018Z-ddfb9a49",
    "mapping_version": "1.0.0",
    "full_refresh": false,
    "batch_size": 5000,
    "curated_rows": 503228,
    "complaints": {"read": 503228, "inserted": 0, "updated": 0, "unchanged": 503228, "deleted": 0},
    "aggregates": {"agg_monthly_cube": 167403, "agg_issue_monthly": 11776, "agg_company_monthly": 42629, "agg_state_summary": 880},
    "aggregate_complaint_sums": {"agg_monthly_cube": 503228, "agg_issue_monthly": 503228, "agg_company_monthly": 503228, "agg_state_summary": 503228},
    "reconciliation": {"curated_rows": 503228, "complaints_documents": 503228, "agg_monthly_cube_complaints": 503228, "balanced": true},
    "quality_status": "warn",
    "timings_seconds": {"stage_aggregates": 8.139, "ensure_indexes": 0.01, "upsert_complaints": 7.326, "delete_absent": 3.072, "publish_aggregates": 0.02, "reconcile": 0.525, "metadata": 0.072, "total": 20.503}
  },
  "error": null
}
```

(`started_at` and `finished_at`, both BSON dates, are omitted above.) `quality_reports` holds the quality
report of each loaded curation run exactly as written to the lake (`_id` = curation run id) plus
`loaded_at`; its `generated_at` is therefore an ISO-8601 string, not a BSON date.
