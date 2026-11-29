# Index benchmark

Generated 2026-11-29T00:17:22.516000+00:00 by `python -m database.benchmark_indexes` on database `cfpb` (MongoDB 8.0.38): 503,228 complaints, latest `date_received` 2026-11-27, curation run `20261129T001120Z-3e1fc78a`. Do not edit by hand.

Method: Same data and same pipelines in both phases. Phase 1: query-only indexes dropped. Phase 2: indexes of database/indexes.py created. Each phase: one warm-up run, the median client-side wall time of the timed runs, then explain('executionStats') once. Timed runs per query and phase: 9.

## Results

| Query | Phase | Winning plan (access) | Index | Docs examined | Keys examined | executionTimeMillis | Median wall ms (min-max) |
|---|---|---|---|---:|---:|---:|---:|
| `dashboard_month_by_state` | no index | COLLSCAN | - | 167,403 | 0 | 113 | 104.52 (103.25-115.4) |
| `dashboard_month_by_state` | indexed | IXSCAN | `ix_month_state` | 3,354 | 3,425 | 18 | 14.06 (11.69-16.38) |
| `dashboard_issue_labels` | no index | COLLSCAN | - | 11,776 | 0 | 10 | 9.05 (8.48-10.54) |
| `dashboard_issue_labels` | indexed | IXSCAN | `ix_month_subproduct` | 865 | 912 | 8 | 6.61 (6.4-9.28) |
| `dashboard_company_volumes` | no index | COLLSCAN | - | 42,629 | 0 | 61 | 32.11 (30.1-54.11) |
| `dashboard_company_volumes` | indexed | IXSCAN | `ix_month_company` | 4,632 | 4,632 | 19 | 24.43 (20.02-32.11) |
| `dashboard_company_profile` | no index | COLLSCAN | - | 42,629 | 0 | 29 | 33.3 (25.25-38.35) |
| `dashboard_company_profile` | indexed | IXSCAN | `ix_company_month` | 96 | 96 | 4 | 3.09 (2.22-6.05) |
| `dashboard_mixed_month_eras` | no index | COLLSCAN | - | 503,228 | 0 | 425 | 470.5 (407.99-841.69) |
| `dashboard_mixed_month_eras` | indexed | IXSCAN | `ix_state_date` | 417 | 417 | 4 | 3.47 (2.95-5.7) |
| `state_monthly_trend` | no index | COLLSCAN | - | 503,228 | 0 | 562 | 425.85 (409.81-443.42) |
| `state_monthly_trend` | indexed | IXSCAN | `ix_state_date` | 0 | 22,990 | 28 | 33.05 (27.72-41.6) |
| `sub_product_issue_responses` | no index | COLLSCAN | - | 503,228 | 0 | 445 | 428.13 (418.47-448.72) |
| `sub_product_issue_responses` | indexed | IXSCAN | `ix_subproduct_issue_date` | 26,268 | 26,268 | 76 | 73.01 (69.6-84.31) |
| `company_profile` | no index | COLLSCAN | - | 503,228 | 0 | 582 | 402.38 (388.41-504.36) |
| `company_profile` | indexed | IXSCAN | `ix_company_date` | 0 | 63,921 | 59 | 65.68 (59.63-75.61) |
| `recent_period_by_channel` | no index | COLLSCAN | - | 503,228 | 0 | 958 | 514.49 (494.49-524.51) |
| `recent_period_by_channel` | indexed | IXSCAN | `ix_date_received` | 90,753 | 90,753 | 171 | 174.98 (164.89-241.66) |
| `dominant_response_sub_products` | no index | COLLSCAN | - | 503,228 | 0 | 470 | 574.03 (480.86-600.61) |
| `dominant_response_sub_products` | indexed | IXSCAN | `ix_response_date` | 246,826 | 246,826 | 422 | 415.06 (395.99-429.82) |
| `state_period_count` | no index | COLLSCAN | - | 503,228 | 0 | 426 | 409.2 (398.46-508.59) |
| `state_period_count` | indexed | COUNT_SCAN | `ix_state_date` | 0 | 22,990 | 10 | 8.07 (7.09-14.27) |
| `cube_state_period` | no index | COLLSCAN | - | 167,403 | 0 | 99 | 93.03 (89.51-110.04) |
| `cube_state_period` | indexed | IXSCAN | `ix_month_state` | 1,753 | 1,800 | 18 | 7.89 (6.51-10.05) |

## Reading the results

### `dashboard_month_by_state` on `agg_monthly_cube`

Dashboard, Geography page: complaints per month and state, last 24 months, states CA and FL selected in the sidebar (agg_monthly_cube).

- Expectation before measuring: Period range then state $in: both are keys of ix_month_state, so only the cube documents of those months and states are read.
- Measured: Helps: ix_month_state (IXSCAN), documents examined 167,403 -> 3,354 (2.0% of the collection), keys examined 3,425; median 104.52 -> 14.06 ms (7.4x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_monthly_cube.aggregate([
  {"$match": {"year_month": {"$gte": "2024-12", "$lte": "2026-11"}, "state": {"$in": ["CA", "FL"]}}},
  {"$group": {"_id": {"year_month": "$year_month", "state": "$state"}, "complaints": {"$sum": "$complaints"}}}
])
```

### `dashboard_issue_labels` on `agg_issue_monthly`

Dashboard, Issues page: CFPB issue and sub-issue labels per era, last 24 months, sub-product 'Checking account' selected (agg_issue_monthly).

- Expectation before measuring: Period range then sub-product $in: the keys of ix_month_subproduct.
- Measured: No meaningful gain: ix_month_subproduct is used, documents examined 11,776 -> 865 (7.3% of the collection), keys examined 912; median 9.05 -> 6.61 ms (1.37x), within noise of the collection scan.
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_issue_monthly.aggregate([
  {"$match": {"year_month": {"$gte": "2024-12", "$lte": "2026-11"}, "sub_product_std": {"$in": ["Checking account"]}}},
  {"$group": {"_id": {"taxonomy_era": "$taxonomy_era", "issue_src": "$issue_src", "sub_issue_src": "$sub_issue_src"}, "complaints": {"$sum": "$complaints"}}}
])
```

### `dashboard_company_volumes` on `agg_company_monthly`

Dashboard, Companies page: complaint volume of every company, last 12 months (agg_company_monthly).

- Expectation before measuring: A period range and no company: ix_month_company bounds the scan to those months.
- Measured: No meaningful gain: ix_month_company is used, documents examined 42,629 -> 4,632 (10.9% of the collection), keys examined 4,632; median 32.11 -> 24.43 ms (1.31x), within noise of the collection scan.
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_company_monthly.aggregate([
  {"$match": {"year_month": {"$gte": "2025-12", "$lte": "2026-11"}}},
  {"$group": {"_id": {"company": "$company"}, "complaints": {"$sum": "$complaints"}}}
])
```

### `dashboard_company_profile` on `agg_company_monthly`

Dashboard, Companies page: monthly volume and timely counts of the company with the most complaints, last 24 months (agg_company_monthly).

- Expectation before measuring: Equality on company then the period range: the key order of ix_company_month.
- Measured: Helps: ix_company_month (IXSCAN), documents examined 42,629 -> 96 (0.2% of the collection), keys examined 96; median 33.3 -> 3.09 ms (10.8x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_company_monthly.aggregate([
  {"$match": {"company": "WELLS FARGO & COMPANY", "year_month": {"$gte": "2024-12", "$lte": "2026-11"}}},
  {"$group": {"_id": {"year_month": "$year_month"}, "complaints": {"$sum": "$complaints"}, "timely_yes": {"$sum": "$timely_yes"}, "timely_no": {"$sum": "$timely_no"}, "timely_invalid": {"$sum": "$timely_invalid"}}}
])
```

### `dashboard_mixed_month_eras` on `complaints`

Dashboard, Issues page: complaints per taxonomy era and issue group in 2017-04 (both taxonomies in use), states CA and FL selected. The dashboard's only read of complaints.

- Expectation before measuring: One month of date_received plus state $in: ix_date_received or ix_state_date bounds the scan to that month instead of the whole collection.
- Measured: Helps: ix_state_date (IXSCAN), documents examined 503,228 -> 417 (0.1% of the collection), keys examined 417; median 470.5 -> 3.47 ms (135.6x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"date_received": {"$gte": ISODate('2017-04-01T00:00:00Z'), "$lt": ISODate('2017-05-01T00:00:00Z')}, "state": {"$in": ["CA", "FL"]}}},
  {"$group": {"_id": {"taxonomy_era": "$taxonomy_era", "issue_group_std": "$issue_group_std"}, "complaints": {"$sum": 1}}}
])
```

### `state_monthly_trend` on `complaints`

Drill-down, not a dashboard view: monthly complaints of the largest state (CA) over the last 24 months.

- Expectation before measuring: Equality on state then a date range: ix_state_date bounds the scan to the matching documents.
- Measured: Helps: ix_state_date (IXSCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 22,990; median 425.85 -> 33.05 ms (12.9x faster).
- Full plan stages with indexes: GROUP > PROJECTION_COVERED > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"state": "CA", "date_received": {"$gte": ISODate('2024-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": {"$dateToString": {"date": "$date_received", "format": "%Y-%m"}}, "complaints": {"$sum": 1}}}
])
```

### `sub_product_issue_responses` on `complaints`

Drill-down, not a dashboard view: response mix for 'Checking account' and 'Account opening, closing, or management' over the last 12 months.

- Expectation before measuring: Two equalities then a date range: ix_subproduct_issue_date serves all three predicates.
- Measured: Helps: ix_subproduct_issue_date (IXSCAN), documents examined 503,228 -> 26,268 (5.2% of the collection), keys examined 26,268; median 428.13 -> 73.01 ms (5.9x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"sub_product_std": "Checking account", "issue_group_std": "Account opening, closing, or management", "date_received": {"$gte": ISODate('2025-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$company_response_std", "complaints": {"$sum": 1}}}
])
```

### `company_profile` on `complaints`

Drill-down, not a dashboard view: monthly complaints of the company with the most complaints, whole history.

- Expectation before measuring: Equality on a high-cardinality field: ix_company_date reads only that company's documents.
- Measured: Helps: ix_company_date (IXSCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 63,921; median 402.38 -> 65.68 ms (6.1x faster).
- Full plan stages with indexes: GROUP > PROJECTION_COVERED > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"company": "WELLS FARGO & COMPANY"}},
  {"$group": {"_id": {"$dateToString": {"date": "$date_received", "format": "%Y-%m"}}, "complaints": {"$sum": 1}}}
])
```

### `recent_period_by_channel` on `complaints`

Drill-down, not a dashboard view: complaints per submission channel over the last 12 months (no other filter).

- Expectation before measuring: A range only: ix_date_received bounds the scan, but every matching document is still fetched.
- Measured: Helps: ix_date_received (IXSCAN), documents examined 503,228 -> 90,753 (18.0% of the collection), keys examined 90,753; median 514.49 -> 174.98 ms (2.9x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"date_received": {"$gte": ISODate('2025-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$submitted_via", "complaints": {"$sum": 1}}}
])
```

### `dominant_response_sub_products` on `complaints`

Drill-down, not a dashboard view: sub-product mix of the most common response ('Closed with explanation') over the last 60 months.

- Expectation before measuring: Low selectivity: the equality keeps most documents and the grouping field is not in the index, so an index scan plus a fetch per document may cost more than one collection scan.
- Measured: No meaningful gain: ix_response_date is used, documents examined 503,228 -> 246,826 (49.0% of the collection), keys examined 246,826; median 574.03 -> 415.06 ms (1.38x), within noise of the collection scan.
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"company_response_std": "Closed with explanation", "date_received": {"$gte": ISODate('2021-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$sub_product_std", "complaints": {"$sum": 1}}}
])
```

### `state_period_count` on `complaints`

Drill-down, not a dashboard view: number of complaints of CA over the last 24 months.

- Expectation before measuring: Both predicates are in ix_state_date and no other field is needed: the count can be answered from the index alone.
- Measured: Helps: ix_state_date (COUNT_SCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 22,990; median 409.2 -> 8.07 ms (50.7x faster).
- Full plan stages with indexes: GROUP > COUNT_SCAN

```javascript
db.complaints.aggregate([
  {"$match": {"state": "CA", "date_received": {"$gte": ISODate('2024-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$count": "complaints"}
])
```

### `cube_state_period` on `agg_monthly_cube`

The same count read from agg_monthly_cube (CA, last 24 months, one state as an equality): the collection the dashboard reads instead of complaints.

- Expectation before measuring: The cube is small; ix_month_state narrows it further to the months and the state.
- Measured: Helps: ix_month_state (IXSCAN), documents examined 167,403 -> 1,753 (1.0% of the collection), keys examined 1,800; median 93.03 -> 7.89 ms (11.8x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_monthly_cube.aggregate([
  {"$match": {"year_month": {"$gte": "2024-12", "$lte": "2026-11"}, "state": "CA"}},
  {"$group": {"_id": null, "complaints": {"$sum": "$complaints"}}}
])
```

## Cache and run-to-run variation

WiredTiger cache: 1024.0 MB configured, 809.6 MB in use after the run. The benchmarked collections hold 744.2 MB of uncompressed documents (73% of the cache).

A collection scan has to pass every one of those documents through the cache, which starts evicting pages at 80% full, so scans compete with everything else MongoDB holds in memory: their timings (see the min-max column) change from run to run, and a speed-up computed against them changes with it. The index plans read a small part of the data and depend far less on the cache. Read the medians as orders of magnitude and the documents examined as exact; `index_benchmark_history.jsonl` keeps the medians of every run.

## Cost of the indexes

| Collection | Documents | Data size | All indexes | Build time of the query indexes |
|---|---:|---:|---:|---:|
| `agg_monthly_cube` | 167,403 | 68.3 MB | 3.6 MB | 0.8 s |
| `agg_issue_monthly` | 11,776 | 2.5 MB | 0.2 MB | 0.07 s |
| `agg_company_monthly` | 42,629 | 20.9 MB | 1.8 MB | 0.51 s |
| `complaints` | 503,228 | 652.6 MB | 47.7 MB | 15.05 s |

Size per index:

- `agg_monthly_cube`: `_id_` 1.7 MB, `ix_month_state` 1.9 MB
- `agg_issue_monthly`: `_id_` 0.1 MB, `ix_month_subproduct` 0.1 MB
- `agg_company_monthly`: `_id_` 0.4 MB, `ix_company_month` 0.6 MB, `ix_month_company` 0.8 MB
- `complaints`: `_id_` 6.6 MB, `ix_channel_date` 5.6 MB, `ix_company_date` 6.1 MB, `ix_date_received` 5.5 MB, `ix_response_date` 5.6 MB, `ix_state_date` 6.1 MB, `ix_subproduct_issue_date` 6.0 MB, `uq_complaint_id` 6.2 MB
