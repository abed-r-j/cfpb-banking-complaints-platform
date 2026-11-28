# Data dictionary

Every field the platform reads, derives, stores and serves: the 15 source fields, the curated schema, the
quarantine dataset, the four aggregates and the operational collections.

The tables between `BEGIN GENERATED` and `END GENERATED` markers are rendered by
`python -m scripts.build_docs` from `processing/schemas.py`, `processing/aggregates.py`,
`processing/transforms.py` and `config/`. Do not edit them by hand: the unit test
`tests/unit/test_docs_generated.py` fails when they differ from the code. The MongoDB document model
(BSON type choices, indexes, example documents) is in [`database/schema.md`](../database/schema.md); the
binding rules are in [`docs/design/platform-contract.md`](design/platform-contract.md), section 6.

## 1. Source fields

Source: US Consumer Financial Protection Bureau, Consumer Complaint Database (public domain, the API
reports licence `CC0`). The bulk CSV and the API publish the same 15 fields under different names; no
other field exists any more (complaint narratives, "consumer disputed" and "consent" were removed from the
public data before this project started).

| Property | Bulk CSV (`complaints.csv.zip`) | API (`.../search/api/v1/`) |
|---|---|---|
| Field names | header row, exact order below | keys of each hit's `_source` |
| Dates | `YYYY-MM-DD` | ISO timestamp, e.g. `2026-10-08T09:17:11.000Z`; the first 10 characters are the CSV date |
| Missing value | empty string | JSON `null` |
| Identifier | string of digits | string of digits |
| Read with | `CSV_READ_SCHEMA` (15 strings + a corrupt-record column) | `API_RESPONSE_SCHEMA` (`_source` as a string map) |

Both are read with explicit schemas. Before any row is processed the CSV header must equal the 15 names
in order (`validate_csv_header`) and every API record must have exactly the 15 keys
(`validate_api_source_keys`); otherwise the job stops with `SchemaDriftError`.

<!-- BEGIN GENERATED: source-fields (python -m scripts.build_docs) -->
| # | CSV column | API `_source` key and staging column | Meaning | Example |
|:--|:--|:--|:--|:--|
| 1 | `Date received` | `date_received` | Day the CFPB received the complaint (UTC day). | `2026-11-27` |
| 2 | `Product` | `product` | Product chosen by the consumer; the scope filter is on this label. | `Checking or savings account` |
| 3 | `Sub-product` | `sub_product` | Sub-product chosen by the consumer; may be empty. | `Checking account` |
| 4 | `Issue` | `issue` | Issue chosen by the consumer. | `Managing an account` |
| 5 | `Sub-issue` | `sub_issue` | Sub-issue; empty for legacy complaints and for issues without one. | `Deposits and withdrawals` |
| 6 | `Company public response` | `company_public_response` | Optional public statement chosen by the company. | `Company has responded to the consumer and the CFPB and chooses not to provide a public response` |
| 7 | `Company` | `company` | Company the complaint was sent to, as published. | `BANK OF AMERICA, NATIONAL ASSOCIATION` |
| 8 | `State` | `state` | Two-letter code of the consumer's mailing address; may be empty. | `CA` |
| 9 | `ZIP code` | `zip_code` | ZIP code; masked by the CFPB for small areas, may be empty. | `92301`, `923XX`, `XXXXX` |
| 10 | `Tags` | `tags` | `Older American`, `Servicemember`, both joined with `, `, or empty. | `Servicemember` |
| 11 | `Submitted via` | `submitted_via` | Channel through which the CFPB received the complaint. | `Web` |
| 12 | `Date sent to company` | `date_sent_to_company` | Day the CFPB referred the complaint to the company. | `2026-11-27` |
| 13 | `Company response to consumer` | `company_response` | Response category reported by the company. | `Closed with explanation` |
| 14 | `Timely response?` | `timely` | Whether the company responded in time, `Yes` or `No`. | `Yes` |
| 15 | `Complaint ID` | `complaint_id` | Stable numeric identifier of the complaint. | `33994216` |
<!-- END GENERATED: source-fields -->

The staging dataset (`staging/full_load_scoped/option=2/ingest_date=YYYY-MM-DD/`) holds these 15 columns
as strings with unmodified values under the API key names, for the in-scope rows of one archive.

### Normalisation applied to source text

- Every source field is trimmed. The tokens `""`, `None` and `N/A` (list `null_tokens` in
  `config/taxonomy_mapping.yaml`) are read as null.
- `state_src`, `timely_src` and `company_response_src` keep the untouched source text (null when blank), so
  an invalid value can always be inspected.
- No value is ever relabelled in place: a harmonised value is a new `*_std` column next to the `*_src` one.

## 2. Curated complaint record

One row per complaint in scope. Lake: `curated/complaints/option=2/year=YYYY/month=MM/` (Parquet, one file
per month, sorted by `complaint_id`). MongoDB: collection `complaints`, `_id` = `complaint_id`, plus the
field `mapping_version` taken from the publication pointer. Types come from
`processing.schemas.CURATED_SCHEMA`; examples are the values of complaint 33994216 as served.

<!-- BEGIN GENERATED: curated-fields (python -m scripts.build_docs) -->
| # | Field | Spark type | BSON type | Nullable | Rule | Example |
|:--|:--|:--|:--|:--|:--|:--|
| 1 | `complaint_id` | bigint | int64 | no | Source identifier parsed as an integer. Missing or non-numeric: the row is rejected. Unique after deduplication. | `33994216` |
| 2 | `date_received` | date | date (00:00:00 UTC) | no | Strict `YYYY-MM-DD` parse of the CSV date or of the first 10 characters of the API timestamp. Missing, unparseable, in the future or before 2011-07-21: rejected. | `2026-11-27` |
| 3 | `date_sent_to_company` | date | date (00:00:00 UTC) | yes | Same parsing. An unparseable or missing value becomes null and is counted; the row is kept. | `2026-11-27` |
| 4 | `year` (partition) | int | int32 | no | Year of `date_received`; partition column. | `2026` |
| 5 | `month` (partition) | int | int32 | no | Month of `date_received` (1-12); partition column, directory `month=MM`. | `11` |
| 6 | `year_month` | string | string | no | `YYYY-MM` of `date_received`; grain of the monthly aggregates. | `2026-11` |
| 7 | `product_src` | string | string | yes | Source `Product`, trimmed. Always one of the two labels in scope. | `Checking or savings account` |
| 8 | `sub_product_src` | string | string | yes | Source `Sub-product`, trimmed; empty, `None` and `N/A` become null. | `Checking account` |
| 9 | `issue_src` | string | string | yes | Source `Issue`, trimmed; null tokens become null. | `Problem with a lender or other company charging your account` |
| 10 | `sub_issue_src` | string | string | yes | Source `Sub-issue`, trimmed; null is *not applicable* for legacy rows and for issues without a sub-issue by design. | `Money was taken from your account on the wrong day or for the wrong amount` |
| 11 | `product_std` | string | string | no | Constant: both source products are presented as one product. | `Checking or savings account` |
| 12 | `sub_product_std` | string | string | no | Harmonised sub-product from the (product, sub-product) pair in `config/taxonomy_mapping.yaml`; null or unlisted pair gives `Unknown`. | `Checking account` |
| 13 | `issue_group_std` | string | string | no | One of six harmonised issue groups (team's analytical judgement); a combination absent from the mapping gives `Unmapped`. | `Payments and third-party charges` |
| 14 | `taxonomy_era` | string | string | no | `legacy_pre_2017-04` for product `Bank account or service`, `current` for `Checking or savings account`. | `current` |
| 15 | `taxonomy_anomaly` | boolean | bool | no | True for a current-product row carrying a credit-reporting issue or the sub-product `Credit reporting`. | `false` |
| 16 | `ambiguous_legacy` | boolean | bool | no | True for the legacy sub-product `Cashing a check without an account` (no deposit account behind it). | `false` |
| 17 | `company` | string | string | yes | Source `Company`, trimmed, source casing preserved. | `BANK OF AMERICA, NATIONAL ASSOCIATION` |
| 18 | `company_public_response` | string | string | yes | Source text, trimmed; null when the company published none (optional by design). | *(null)* |
| 19 | `company_response_src` | string | string | yes | Untouched source `Company response to consumer` (null when blank). | `In progress` |
| 20 | `company_response_std` | string | string | no | One of nine fixed categories; the three legacy values are mapped to `Closed (legacy, ...)`, null or unlisted gives `Unknown`. | `In progress` |
| 21 | `timely_response` | boolean | bool | yes | `Yes` true, `No` false, case-insensitive after trimming; anything else null and counted as invalid. | `true` |
| 22 | `timely_src` | string | string | yes | Untouched source `Timely response?` (null when blank). | `Yes` |
| 23 | `state` | string | string | yes | Upper-cased, trimmed source code when it is in `config/reference/state_codes.csv`; otherwise null. | `CA` |
| 24 | `state_src` | string | string | yes | Untouched source `State` (null when blank). | `CA` |
| 25 | `state_category` | string | string | no | `state`, `dc`, `territory` (PR, VI, GU, MP, AS), `military` (AE, AP, AA), `other` (FM, MH, PW), `missing`, `invalid`. | `state` |
| 26 | `zip_code` | string | string | yes | Source `ZIP code`, trimmed, never altered. | `92301` |
| 27 | `zip_quality` | string | string | no | `full` (5 digits), `masked3` (3 digits + `XX`), `masked_all` (`XXXXX`), `missing` (null), `invalid` (anything else). | `full` |
| 28 | `zip3` | string | string | yes | First three characters of a `full` or `masked3` ZIP code; null otherwise. | `923` |
| 29 | `tags_src` | string | string | yes | Source `Tags`, trimmed; null means that no tag applies. | `Servicemember` |
| 30 | `tag_older_american` | boolean | bool | no | True when the tag list contains `Older American`. | `false` |
| 31 | `tag_servicemember` | boolean | bool | no | True when the tag list contains `Servicemember`. | `true` |
| 32 | `submitted_via` | string | string | no | Source `Submitted via`, trimmed; null becomes `Unknown`. | `Web` |
| 33 | `days_to_referral` | int | int32 | yes | `date_sent_to_company - date_received` in days; null when a date is missing. CFPB receipt-to-referral time, not company resolution time. | `0` |
| 34 | `referral_interval_flag` | string | string | no | `ok` (interval of 0 days or more), `negative` (sent before received; kept and counted), `missing_date`. | `ok` |
| 35 | `source_system` | string | string | no | `full_csv` or `api`: where the retained version came from. | `api` |
| 36 | `source_object` | string | string | yes | Lake key of the object the retained version was read from. | `raw/cfpb/api/ingest_date=2026-11-28/run_id=20261128T180202Z-869caacb/response_00001.json` |
| 37 | `ingest_run_id` | string | string | yes | Run that brought the retained version into the raw layer. | `20261128T180202Z-869caacb` |
| 38 | `ingested_at` | timestamp | date | yes | Start of that run (`ingest_started_at` of the full-load manifest, `started_at` of the API run manifest); first key of the deduplication order. | `2026-11-28T18:02:02Z` |
| 39 | `record_hash` | string | string | no | SHA-256 (hex) of the 15 normalised source fields in CSV order, joined with U+001F, null written as U+0000. | `754bd431755029ae...` |
| 40 | `curation_run_id` | string | string | no | Curation run that wrote the row. | `20261128T183018Z-ddfb9a49` |
| 41 | `curated_at` | timestamp | date | no | Start time of that curation run (UTC). | `2026-11-28T18:30:18.601Z` |
<!-- END GENERATED: curated-fields -->

Notes on interpretation:

- `days_to_referral` measures how long the CFPB took to refer the complaint to the company. It says
  nothing about how long the company took to resolve it.
- `timely_response` is the company's timeliness flag as published. It does not measure consumer
  satisfaction. The timely percentage is `timely_yes / (timely_yes + timely_no)`; null values are reported
  separately and never enter the denominator.
- `issue_group_std` and `sub_product_std` are the team's analytical judgement, not a CFPB crosswalk
  ([taxonomy-mapping.md](taxonomy-mapping.md)).
- `state` is the consumer's mailing address as published, not the location of the company or branch.
- `company` is the published name. Complaint counts per company reflect the size and product mix of the
  company as well as anything else, so they are never presented as a measure of service quality.

### Deduplication (one row per `complaint_id`)

The archive and the API responses overlap by design (60-day overlap window, replays). For each
`complaint_id` the kept version is the one with the latest `ingested_at`; on a tie `api` wins over
`full_csv`; on a further tie the greatest `record_hash`. A removed version is counted as an *exact*
duplicate when its `record_hash` equals the kept one and as a *conflicting* duplicate otherwise; the
quality report lists which source fields differed. Rejected rows never take part.

## 3. Quarantine dataset (rejected rows)

Lake: `quality/run_id=<run_id>/rejected/` (Parquet). A row is rejected when it cannot be identified or
dated; it keeps its raw identifier and dates (`complaint_id_raw`, `date_received_raw`,
`date_sent_to_company_raw`), the other source fields, the lineage columns, `record_hash`,
`curation_run_id` and `reject_reasons`, an array of the codes below.

<!-- BEGIN GENERATED: reject-reasons (python -m scripts.build_docs) -->
| Reason code | Meaning |
|:--|:--|
| `missing_complaint_id` | missing complaint_id |
| `non_numeric_complaint_id` | non-numeric complaint_id |
| `missing_date_received` | missing date_received |
| `unparseable_date_received` | unparseable date_received |
| `date_received_in_future` | date_received in the future |
| `date_received_before_cfpb_opened` | date_received before 2011-07-21 |
<!-- END GENERATED: reject-reasons -->

Suspicious rows that are kept, flagged and counted instead of rejected: a negative referral interval, an
unparseable `date_sent_to_company`, an invalid state, an invalid timely value, an invalid ZIP code, a
taxonomy anomaly and a label combination absent from the mapping.

## 4. Aggregates

Written by Spark next to the curated dataset (`curated/aggregates/option=2/<name>/`) and loaded into
MongoDB collections of the same name. Every aggregate keeps all curated rows, so `sum(complaints)` equals
the curated row count in each of the four (503,228 on 2026-11-28). Measures are additive counts and sums
only; rates and means are computed at read time from the summed parts, because an average of stored rates
over a filtered subset would be wrong.

<!-- BEGIN GENERATED: aggregates (python -m scripts.build_docs) -->
### `agg_monthly_cube`

- Grain: `year_month` x `sub_product_std` x `state` x `submitted_via` x `issue_group_std` x `company_response_std` (null keys form their own group).
- Built by `processing.aggregates.build_monthly_cube`; used for every dashboard view that needs neither company nor sub-issue.

| Measure | Definition |
|:--|:--|
| `complaints` | number of curated rows in the group |
| `timely_yes` | rows with `timely_response` true |
| `timely_no` | rows with `timely_response` false |
| `timely_invalid` | rows with `timely_response` null (missing or invalid source value) |
| `interval_n` | rows with `referral_interval_flag` = `ok` |
| `interval_sum_days` | sum of `days_to_referral` over those rows (mean = sum / n at read time) |
| `interval_negative` | rows with `referral_interval_flag` = `negative` |
| `interval_missing` | rows with `referral_interval_flag` = `missing_date` |
| `tag_older_american` | rows with `tag_older_american` true |
| `tag_servicemember` | rows with `tag_servicemember` true |

### `agg_issue_monthly`

- Grain: `year_month` x `taxonomy_era` x `sub_product_std` x `issue_src` x `sub_issue_src` (null keys form their own group).
- Built by `processing.aggregates.build_issue_monthly`; used for issue and sub-issue composition with the source labels.

| Measure | Definition |
|:--|:--|
| `complaints` | number of curated rows in the group |

### `agg_company_monthly`

- Grain: `year_month` x `company` x `sub_product_std` (null keys form their own group).
- Built by `processing.aggregates.build_company_monthly`; used for company views (counts and shares, never a quality ranking).

| Measure | Definition |
|:--|:--|
| `complaints` | number of curated rows in the group |
| `timely_yes` | rows with `timely_response` true |
| `timely_no` | rows with `timely_response` false |
| `timely_invalid` | rows with `timely_response` null (missing or invalid source value) |
| `response_closed_with_explanation` | rows with `company_response_std` = `Closed with explanation` |
| `response_closed_with_monetary_relief` | rows with `company_response_std` = `Closed with monetary relief` |
| `response_closed_with_non_monetary_relief` | rows with `company_response_std` = `Closed with non-monetary relief` |
| `response_closed_legacy_relief` | rows with `company_response_std` = `Closed (legacy, relief)` |
| `response_closed_legacy_no_relief` | rows with `company_response_std` = `Closed (legacy, no relief)` |
| `response_closed_legacy_unspecified` | rows with `company_response_std` = `Closed (legacy, unspecified)` |
| `response_in_progress` | rows with `company_response_std` = `In progress` |
| `response_untimely_response` | rows with `company_response_std` = `Untimely response` |
| `response_unknown` | rows with `company_response_std` = `Unknown` |

### `agg_state_summary`

- Grain: `state` x `year` (null keys form their own group).
- Built by `processing.aggregates.build_state_summary`; used for state comparison per 100,000 residents (residents, not bank customers).

| Measure | Definition |
|:--|:--|
| `complaints` | number of curated rows in the group |
| `population` | resident population of the state in `population_year` (US Census Bureau); null where no figure exists |
| `population_year` | year of the estimate used: the complaint year, or the nearest available year |
| `complaints_per_100k` | `complaints * 100000 / population`, rounded to 4 decimals; null without a population |
<!-- END GENERATED: aggregates -->

Identities that hold in every group of `agg_monthly_cube`:
`timely_yes + timely_no + timely_invalid = complaints` and
`interval_n + interval_negative + interval_missing = complaints`. In `agg_company_monthly` the nine
`response_*` measures sum to `complaints`.

## 5. Contextual source: state population

`config/reference/state_population.csv`, US Census Bureau Population Estimates Program (public domain),
documented in [`config/reference/SOURCE.md`](../config/reference/SOURCE.md).

| Column | Type | Meaning |
|---|---|---|
| `state` | string | two-letter code; the join key to the curated `state` |
| `state_name` | string | name as published by the Census Bureau |
| `state_fips` | string | two-digit FIPS code |
| `year` | int | 2012 to 2025 |
| `population` | int | resident population estimate on 1 July of `year` |
| `reference_date` | date | the 1 July the estimate refers to |
| `vintage` | string | Vintage 2020 for 2012-2019, Vintage 2025 for 2020-2025 |

52 areas (50 states, DC, PR) x 14 years = 728 rows. There is no 2026 estimate yet, so 2026 complaints are
divided by the 2025 population and `population_year` says so. No figure exists for VI, GU, MP, AS, FM, MH,
PW or the military codes: their rate is null. The denominator is residents, not bank customers, so
`complaints_per_100k` compares states by population only.

`config/reference/state_codes.csv` (columns `code`, `category`, plus a name) lists the 62 codes accepted
as a valid `state` and the `state_category` of each.

## 6. Operational collections and objects

| Object | Where | Fields |
|---|---|---|
| Full-load manifest | `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/manifest.json` | `source_url`, `ingest_started_at`, `ingest_finished_at`, `run_id`, `http_status`, `etag`, `last_modified`, `archive_object`, `archive_size_bytes`, `archive_sha256`, `extracted_object`, `extracted_size_bytes`, `extracted_sha256`, `csv_header`, `record_count`, `tool_version`, `acquisition_mode`, `bucket`, `ingest_date`, `member_name`, `member_modified`, `in_scope_products`, `in_scope_record_count`, `malformed_row_count`, `source_probe`, `duration_seconds` |
| API run manifest | `raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<run_id>/run_manifest.json` | `run_id`, `started_at`, `finished_at`, `status`, `endpoint`, `params`, `windows[]`, `pagination`, `http_statuses`, `retry_count`, `raw_objects[]`, `record_count`, `unique_complaint_ids`, `api_meta`, `high_water_mark_before`, `high_water_mark_after`, `error`, `warnings`, `request_count`, `replay`, `ingest_date`, `tool_version` |
| High-water mark | `state/cfpb_api/high_water_mark.json` | `date_received`, `complaint_id`, `updated_by_run`, `updated_at` |
| Stage manifest | `staging/full_load_scoped/option=2/ingest_date=YYYY-MM-DD/_stage_manifest.json` | `stage_run_id`, `staged_at`, `source_manifest`, `source_object`, `archive_sha256`, `ingest_date`, `ingest_run_id`, `rows_read_total`, `rows_expected_from_manifest`, `rows_in_scope`, `rows_out_of_scope`, `rows_malformed`, `rows_per_product`, `rows_in_scope_per_product`, `staged_rows`, `csv_reader`, timings |
| Publication pointer | `curated/complaints/option=2/_CURRENT.json` | `curation_run_id`, `curated_at`, `published_at`, `as_of_date`, `quality_status`, `quality_report`, `mapping_version`, `input_fingerprint`, `inputs`, `counts`, `latest_date_received`, `latest_ingested_at`, `curated_prefix`, `aggregates_prefix`, `partition_columns`, `columns` |
| Quality report | `quality/run_id=<run_id>/quality_report.json` and MongoDB `quality_reports` | see [data-quality.md](data-quality.md) |
| Run log | MongoDB `pipeline_runs` | `_id` = `run_id`, `run_type` (`ingestion_historical`, `ingestion_incremental`, `serving_load`, `pipeline_<command>`), `status` (`running` while in progress), `started_at`, `finished_at`, `duration_seconds`, `manifest_object`, `summary`, `error` |
| Freshness | MongoDB `platform_meta`, `_id: "freshness"` | `latest_date_received`, `latest_ingestion_at`, `latest_curation_at`, `latest_serving_refresh_at`, `curated_rows`, `curation_run_id`, `load_run_id`, `mapping_version`, `quality_status`, `source_meta` |

Saved real instances of each are in `docs/evidence/`: `full_load_manifest.json`,
`incremental_run_manifest.json`, `stage_manifest.json`, `curated_pointer.json`, `quality_report.json` and
`pipeline_status.json`.
