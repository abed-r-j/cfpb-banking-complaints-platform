# Test fixtures

| File | Origin | Purpose |
|---|---|---|
| `bad_records.csv` | Hand-written, synthetic | Deliberately defective records in the exact source CSV format, one defect per record |
| `bad_records_expected.json` | Hand-written | The expected outcome of curating `bad_records.csv`, for assertions |
| `api_page_sample.json` | Real CFPB API response, stored verbatim | A small page (`size=5`) for parser and collector tests |
| `api_empty_response.json` | Real CFPB API response, stored verbatim | A successful response with zero hits (`success_empty` path) |
| `api_fixtures_manifest.json` | Written when the two responses were fetched | Request URL, parameters, HTTP status, retrieval time and SHA-256 of each stored response |

Real complaint rows for larger tests are in `data/sample/` (see its README).

## `bad_records.csv`

Synthetic data: the company `EXAMPLE BANK, N.A.` does not exist and every complaint ID is in the
`9000000001`+ range, far above any real CFPB ID, so a fixture row can never collide with real data.
The file has the 15-column source header and 17 data rows. Expected outcomes follow section 6 of
`docs/design/platform-contract.md`.

| Case | Complaint ID | Defect | Expected outcome |
|---|---|---|---|
| BR-01 | `9000000001` (two rows) | Duplicate ID, all 15 values identical | One row curated; counted as 1 exact duplicate removed |
| BR-02 | `9000000002` (two rows) | Duplicate ID, conflicting values (`In progress` without public response vs `Closed with explanation` with one) | One row curated, chosen by the deduplication rule (latest `ingested_at`, then `api` over `full_csv`, then greatest `record_hash`); counted as 1 conflicting duplicate removed |
| BR-03 | `9000000003` | `Date received` = `2026-13-45` (not a calendar date) | Rejected: unparseable `date_received` |
| BR-04 | `9000000004` | `Date received` empty | Rejected: missing `date_received` |
| BR-05 | `ABC123` | Non-numeric `Complaint ID` | Rejected: non-numeric `complaint_id` |
| BR-06 | (empty) | `Complaint ID` empty | Rejected: missing `complaint_id` |
| BR-07 | `9000000007` | `Date received` = `2099-01-01` (future) | Rejected: `date_received` in the future |
| BR-08 | `9000000008` | Sent to company 9 days before it was received | Curated; `days_to_referral` = -9, `referral_interval_flag` = `negative` |
| BR-09 | `9000000009` | `Timely response?` = `Maybe` | Curated; `timely_response` null, `timely_src` = `Maybe`, counted as invalid timely |
| BR-10 | `9000000010` | `State` = `ZZ` (not a known code); ZIP `XXXXX` | Curated; `state` null, `state_src` = `ZZ`, `state_category` = `invalid`; `zip_quality` = `masked_all` |
| BR-11 | `9000000011` | `State` = `" ca "` (lower case, padded) | Curated; `state` = `CA`, `state_src` keeps the source text, `state_category` = `state` |
| BR-12 | `9000000012` | `Product` = `Mortgage` | Out of scope: excluded and counted as `out_of_scope`, not as rejected |
| BR-13 | `9000000013` | Sub-product `Money market account` is not in the mapping | Curated; `sub_product_std` = `Unknown`; counted as an unmapped label pair (warning) |
| BR-14 | `9000000014` | `Date received` = `2011-07-20`, one day before the CFPB opened | Rejected: `date_received` before 2011-07-21 |
| BR-15 | `9000000015` | `Date sent to company` = `not-a-date`; timely `yes` in lower case; legacy sub-product `Cashing a check without an account`; combined tags; territory `PR` | Curated; `date_sent_to_company` null, `referral_interval_flag` = `missing_date`; `timely_response` true; `ambiguous_legacy` true; both tag flags true; `state_category` = `territory`; `company_response_std` = `Closed (legacy, relief)` |

Reconciliation of the file on its own: 17 data rows, 1 out of scope, 16 in scope, 6 rejected,
2 duplicates removed (1 exact, 1 conflicting), 8 curated rows (16 - 6 - 2 = 8).

## API responses

Both JSON files are the unmodified response bodies returned by the live API; the exact requests
are recorded in `api_fixtures_manifest.json`. They are refreshed with
`python -m scripts.fetch_api_fixtures` (two requests, default `python-requests` User-Agent,
1.5 s apart). Tests must load these files instead of calling the API.
