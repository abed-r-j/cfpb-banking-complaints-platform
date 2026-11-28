# Index benchmark

Generated 2026-11-28T20:08:32.208000+00:00 by `python -m database.benchmark_indexes` on database `cfpb` (MongoDB 8.0.38): 503,228 complaints, latest `date_received` 2026-11-27, curation run `20261128T183018Z-ddfb9a49`. Do not edit by hand.

Method: Same data and same pipelines in both phases. Phase 1: query-only indexes dropped. Phase 2: indexes of database/indexes.py created. Each phase: one warm-up run, the median client-side wall time of the timed runs, then explain('executionStats') once. Timed runs per query and phase: 9.

## Results

| Query | Phase | Winning plan (access) | Index | Docs examined | Keys examined | executionTimeMillis | Median wall ms (min-max) |
|---|---|---|---|---:|---:|---:|---:|
| `state_monthly_trend` | no index | COLLSCAN | - | 503,228 | 0 | 684 | 526.93 (474.0-831.01) |
| `state_monthly_trend` | indexed | IXSCAN | `ix_state_date` | 0 | 22,990 | 29 | 21.92 (19.75-24.86) |
| `sub_product_issue_responses` | no index | COLLSCAN | - | 503,228 | 0 | 460 | 426.97 (415.76-511.12) |
| `sub_product_issue_responses` | indexed | IXSCAN | `ix_subproduct_issue_date` | 26,268 | 26,268 | 70 | 62.83 (61.6-71.0) |
| `company_profile` | no index | COLLSCAN | - | 503,228 | 0 | 479 | 404.51 (390.68-517.9) |
| `company_profile` | indexed | IXSCAN | `ix_company_date` | 0 | 63,921 | 56 | 58.42 (54.63-78.87) |
| `recent_period_by_channel` | no index | COLLSCAN | - | 503,228 | 0 | 480 | 504.09 (472.51-555.2) |
| `recent_period_by_channel` | indexed | IXSCAN | `ix_date_received` | 90,753 | 90,753 | 207 | 170.09 (160.92-207.96) |
| `dominant_response_sub_products` | no index | COLLSCAN | - | 503,228 | 0 | 490 | 471.15 (449.67-512.64) |
| `dominant_response_sub_products` | indexed | IXSCAN | `ix_response_date` | 246,826 | 246,826 | 498 | 406.91 (388.69-441.48) |
| `state_period_count` | no index | COLLSCAN | - | 503,228 | 0 | 404 | 408.55 (393.95-708.44) |
| `state_period_count` | indexed | COUNT_SCAN | `ix_state_date` | 0 | 22,990 | 7 | 9.94 (7.44-11.02) |
| `cube_state_period` | no index | COLLSCAN | - | 167,403 | 0 | 101 | 88.98 (87.66-99.79) |
| `cube_state_period` | indexed | IXSCAN | `ix_month_state` | 1,753 | 1,800 | 7 | 7.41 (6.83-7.69) |

## Reading the results

### `state_monthly_trend` on `complaints`

Monthly complaints of the largest state (CA) over the last 24 months.

- Expectation before measuring: Equality on state then a date range: ix_state_date bounds the scan to the matching documents.
- Measured: Helps: ix_state_date (IXSCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 22,990; median 526.93 -> 21.92 ms (24.0x faster).
- Full plan stages with indexes: GROUP > PROJECTION_COVERED > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"state": "CA", "date_received": {"$gte": ISODate('2024-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": {"$dateToString": {"date": "$date_received", "format": "%Y-%m"}}, "complaints": {"$sum": 1}}}
])
```

### `sub_product_issue_responses` on `complaints`

Response mix for 'Checking account' and 'Account opening, closing, or management' over the last 12 months.

- Expectation before measuring: Two equalities then a date range: ix_subproduct_issue_date serves all three predicates.
- Measured: Helps: ix_subproduct_issue_date (IXSCAN), documents examined 503,228 -> 26,268 (5.2% of the collection), keys examined 26,268; median 426.97 -> 62.83 ms (6.8x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"sub_product_std": "Checking account", "issue_group_std": "Account opening, closing, or management", "date_received": {"$gte": ISODate('2025-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$company_response_std", "complaints": {"$sum": 1}}}
])
```

### `company_profile` on `complaints`

Monthly complaints of the company with the most complaints, whole history.

- Expectation before measuring: Equality on a high-cardinality field: ix_company_date reads only that company's documents.
- Measured: Helps: ix_company_date (IXSCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 63,921; median 404.51 -> 58.42 ms (6.9x faster).
- Full plan stages with indexes: GROUP > PROJECTION_COVERED > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"company": "WELLS FARGO & COMPANY"}},
  {"$group": {"_id": {"$dateToString": {"date": "$date_received", "format": "%Y-%m"}}, "complaints": {"$sum": 1}}}
])
```

### `recent_period_by_channel` on `complaints`

Complaints per submission channel over the last 12 months (no other filter).

- Expectation before measuring: A range only: ix_date_received bounds the scan, but every matching document is still fetched.
- Measured: Helps: ix_date_received (IXSCAN), documents examined 503,228 -> 90,753 (18.0% of the collection), keys examined 90,753; median 504.09 -> 170.09 ms (3.0x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"date_received": {"$gte": ISODate('2025-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$submitted_via", "complaints": {"$sum": 1}}}
])
```

### `dominant_response_sub_products` on `complaints`

Sub-product mix of the most common response ('Closed with explanation') over the last 60 months.

- Expectation before measuring: Low selectivity: the equality keeps most documents and the grouping field is not in the index, so an index scan plus a fetch per document may cost more than one collection scan.
- Measured: No meaningful gain: ix_response_date is used, documents examined 503,228 -> 246,826 (49.0% of the collection), keys examined 246,826; median 471.15 -> 406.91 ms (1.16x), within noise of the collection scan.
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.complaints.aggregate([
  {"$match": {"company_response_std": "Closed with explanation", "date_received": {"$gte": ISODate('2021-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$group": {"_id": "$sub_product_std", "complaints": {"$sum": 1}}}
])
```

### `state_period_count` on `complaints`

Number of complaints of CA over the last 24 months (a KPI tile).

- Expectation before measuring: Both predicates are in ix_state_date and no other field is needed: the count can be answered from the index alone.
- Measured: Helps: ix_state_date (COUNT_SCAN), documents examined 503,228 -> 0 (answered from the index alone), keys examined 22,990; median 408.55 -> 9.94 ms (41.1x faster).
- Full plan stages with indexes: GROUP > COUNT_SCAN

```javascript
db.complaints.aggregate([
  {"$match": {"state": "CA", "date_received": {"$gte": ISODate('2024-12-01T00:00:00Z'), "$lt": ISODate('2026-12-01T00:00:00Z')}}},
  {"$count": "complaints"}
])
```

### `cube_state_period` on `agg_monthly_cube`

The same KPI read from agg_monthly_cube (CA, last 24 months): the dashboard's path.

- Expectation before measuring: The cube is small; ix_month_state narrows it further to the months and the state.
- Measured: Helps: ix_month_state (IXSCAN), documents examined 167,403 -> 1,753 (1.0% of the collection), keys examined 1,800; median 88.98 -> 7.41 ms (12.0x faster).
- Full plan stages with indexes: GROUP > FETCH > IXSCAN

```javascript
db.agg_monthly_cube.aggregate([
  {"$match": {"year_month": {"$gte": "2024-12", "$lte": "2026-11"}, "state": "CA"}},
  {"$group": {"_id": null, "complaints": {"$sum": "$complaints"}}}
])
```

## Cache and run-to-run variation

WiredTiger cache: 1024.0 MB configured, 795.3 MB in use after the run. The benchmarked collections hold 720.8 MB of uncompressed documents (70% of the cache).

A collection scan has to pass every one of those documents through the cache, which starts evicting pages at 80% full, so scans compete with everything else MongoDB holds in memory: their timings (see the min-max column) change from run to run, and a speed-up computed against them changes with it. The index plans read a small part of the data and depend far less on the cache. Read the medians as orders of magnitude and the documents examined as exact; `index_benchmark_history.jsonl` keeps the medians of every run.

## Cost of the indexes

| Collection | Documents | Data size | All indexes | Build time of the query indexes |
|---|---:|---:|---:|---:|
| `complaints` | 503,228 | 652.6 MB | 47.7 MB | 9.95 s |
| `agg_monthly_cube` | 167,403 | 68.3 MB | 3.5 MB | 0.43 s |

Size per index:

- `complaints`: `_id_` 6.6 MB, `ix_channel_date` 5.6 MB, `ix_company_date` 6.1 MB, `ix_date_received` 5.5 MB, `ix_response_date` 5.6 MB, `ix_state_date` 6.1 MB, `ix_subproduct_issue_date` 6.0 MB, `uq_complaint_id` 6.2 MB
- `agg_monthly_cube`: `_id_` 1.6 MB, `ix_month_state` 1.9 MB
