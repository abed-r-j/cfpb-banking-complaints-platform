# Taxonomy mapping: legacy to current

How complaints filed under the legacy product `Bank account or service` (March 2012 to April 2017) and
under the current product `Checking or savings account` (April 2017 onwards) are made comparable.

**This harmonisation is the team's analytical judgement.** The CFPB publishes no legacy-to-current
crosswalk. Every harmonised value (`sub_product_std`, `issue_group_std`) is our reading of the labels,
documented below so that a reader can disagree with a specific line. The source labels are always kept
verbatim next to it (`product_src`, `sub_product_src`, `issue_src`, `sub_issue_src`), and the dashboard
states which of the two it is showing.

The rules live in one file, [`config/taxonomy_mapping.yaml`](../config/taxonomy_mapping.yaml), applied by
`processing.transforms.with_taxonomy`. The tables between `BEGIN GENERATED` and `END GENERATED` markers
are rendered from that file by `python -m scripts.build_docs`; the row counts come from the profile of
the full archive ([`docs/evidence/full_archive_profile.json`](evidence/full_archive_profile.json)), which
lists every distinct (product, sub-product, issue, sub-issue) combination in scope with its number of rows.
Shares are always within one taxonomy era, because the two eras cover different periods and volumes.

## 1. Scope and the April 2017 change

<!-- BEGIN GENERATED: taxonomy-summary (python -m scripts.build_docs) -->
Mapping version `1.0.0`; archive SHA-256 `3198e6ae7591fdd6006938491f88a87c8c01a5efde9846d7b23b6f9746561cbe`; profile generated 2026-11-28T17:24:22+00:00 by `python -m scripts.make_sample`.

| Set | Rows | Note |
|:--|--:|:--|
| All rows of the archive | 19,514,116 |  |
| `Checking or savings account` (current) | 417,030 | 82.87 % of scope; received 2017-04-21 to 2026-11-27 |
| `Bank account or service` (legacy_pre_2017-04) | 86,198 | 17.13 % of scope; received 2012-03-01 to 2017-04-22 |
| In scope (both labels) | 503,228 | 2.58 % of the archive |
| Distinct (product, sub-product, issue, sub-issue) combinations in scope | 229 |  |
<!-- END GENERATED: taxonomy-summary -->

- The scope rule is an exact, case-sensitive match on the source `Product` label
  ([`config/scope.yaml`](../config/scope.yaml)). It is never a date split: both labels occur on 2017-04-21
  and 2017-04-22, so a cut-off date would misfile complaints.
- The CFPB keeps the consumer's original selection, so legacy complaints were never relabelled at the
  source. `taxonomy_era` (`legacy_pre_2017-04` or `current`) is derived from the product label alone.
- Adjacent products are deliberately out of scope because they are separate products in the source
  taxonomy and not deposit accounts: `Prepaid card`, `Credit card or prepaid card`,
  `Money transfer, virtual currency, or money service`, `Money transfers`, `Virtual currency` and
  `Other financial service`. The reasons are recorded per label in `config/scope.yaml`.

What the change means for analysis:

- The legacy product had five issues and **no sub-issues**. The current product has a different issue
  list with sub-issues. A series by source issue therefore breaks in April 2017; a series by
  `issue_group_std` does not, at the price of our judgement.
- A null sub-issue on a legacy row is *not applicable*, not missing. The completeness report counts it
  that way ([data-quality.md](data-quality.md)).
- Any trend that crosses April 2017 is shown with the era marked, and the limitation is placed next to the
  result.

## 2. Sub-products

Keyed on the (product, sub-product) pair, because labels such as `Credit reporting` recur under other
products.

<!-- BEGIN GENERATED: sub-product-mapping (python -m scripts.build_docs) -->
| Source product | Source sub-product | `sub_product_std` | Confidence | Flags | Rows | Share of its era |
|:--|:--|:--|:--|:--|--:|--:|
| `Bank account or service` | `Checking account` | `Checking account` | exact | - | 59,041 | 68.49 % |
| `Bank account or service` | `Savings account` | `Savings account` | exact | - | 5,294 | 6.14 % |
| `Bank account or service` | `(CD) Certificate of deposit` | `CD (Certificate of Deposit)` | exact (label reworded) | - | 3,416 | 3.96 % |
| `Bank account or service` | `Other bank product/service` | `Other banking product or service` | near-exact (label reworded; catch-all content) | - | 17,822 | 20.68 % |
| `Bank account or service` | `Cashing a check without an account` | `Check cashing without an account (legacy)` | no current equivalent | `ambiguous_legacy` | 625 | 0.73 % |
| `Checking or savings account` | `Checking account` | `Checking account` | identity | - | 338,821 | 81.25 % |
| `Checking or savings account` | `Savings account` | `Savings account` | identity | - | 31,164 | 7.47 % |
| `Checking or savings account` | `CD (Certificate of Deposit)` | `CD (Certificate of Deposit)` | identity | - | 8,236 | 1.97 % |
| `Checking or savings account` | `Other banking product or service` | `Other banking product or service` | identity | - | 38,709 | 9.28 % |
| `Checking or savings account` | `Credit reporting` | `Unknown` | source anomaly (credit-reporting sub-product filed under a bank product) | `taxonomy_anomaly` | 1 | 0.00 % |
| `Bank account or service` | *(null)* | `Unknown` | no source value | - | 0 | 0.00 % |
| `Checking or savings account` | *(null)* | `Unknown` | no source value | - | 99 | 0.02 % |

Rows whose non-null (product, sub-product) pair is not listed above: 0.
<!-- END GENERATED: sub-product-mapping -->

Result per harmonised sub-product:

<!-- BEGIN GENERATED: sub-product-totals (python -m scripts.build_docs) -->
| `sub_product_std` | legacy_pre_2017-04: rows | share | current: rows | share | All: rows | share |
|:--|--:|--:|--:|--:|--:|--:|
| `Checking account` | 59,041 | 68.49 % | 338,821 | 81.25 % | 397,862 | 79.06 % |
| `Other banking product or service` | 17,822 | 20.68 % | 38,709 | 9.28 % | 56,531 | 11.23 % |
| `Savings account` | 5,294 | 6.14 % | 31,164 | 7.47 % | 36,458 | 7.24 % |
| `CD (Certificate of Deposit)` | 3,416 | 3.96 % | 8,236 | 1.97 % | 11,652 | 2.32 % |
| `Check cashing without an account (legacy)` | 625 | 0.73 % | 0 | 0.00 % | 625 | 0.12 % |
| `Unknown` | 0 | 0.00 % | 100 | 0.02 % | 100 | 0.02 % |
<!-- END GENERATED: sub-product-totals -->

Confidence levels used in the mapping: *identity* (same label in the current taxonomy), *exact* or
*near-exact* (the label was reworded in 2017, same content), *no current equivalent*, and *source
anomaly*.

### The ambiguous legacy sub-product

`Cashing a check without an account` was a sub-product of the legacy bank-account product, but by
definition there is no deposit account behind it. In the current taxonomy the comparable service
(`Check cashing service`) sits under `Money transfer, virtual currency, or money service`, which is out of
scope. We keep these legacy rows in scope because the consumer filed them under the bank-account product
and the scope rule is the product label; we map them to their own value,
`Check cashing without an account (legacy)`, instead of folding them into an account type; and we set
`ambiguous_legacy = true` so that an analysis can exclude them with one filter. The consequence is
stated wherever a legacy/current comparison of sub-products is shown: the legacy era contains a small
group that has no counterpart in the current era.

## 3. Issue groups

Six groups plus two technical values:

| `issue_group_std` | Content |
|---|---|
| `Account opening, closing, or management` | opening, closing, debanking, fees, access to the account, banking errors |
| `Deposits and withdrawals` | deposits, withdrawals, cashing a check |
| `Low funds / overdraft` | problems caused by low funds, overdraft and its fees |
| `Payments and third-party charges` | making or receiving payments, a lender or other company charging the account |
| `Debit or ATM card` | using a debit or ATM card |
| `Credit reporting / other (anomaly)` | current-product rows that carry an issue of the credit-reporting taxonomy (section 4) |
| `Unmapped` | not a group: the value given to a combination absent from the mapping (section 5) |

Legacy issues map one to one. Current issues map at issue level, except `Managing an account`, which is
the catch-all of the current taxonomy and is split by sub-issue: its sub-issues about deposits, payments
and cards go to the groups that the legacy taxonomy had as separate issues.

<!-- BEGIN GENERATED: issue-mapping (python -m scripts.build_docs) -->
| Era | Source issue | Source sub-issue | `issue_group_std` | Rows | Share of its era |
|:--|:--|:--|:--|--:|--:|
| legacy_pre_2017-04 | `Account opening, closing, or management` | *(any)* | `Account opening, closing, or management` | 37,959 | 44.04 % |
| legacy_pre_2017-04 | `Deposits and withdrawals` | *(any)* | `Deposits and withdrawals` | 22,850 | 26.51 % |
| legacy_pre_2017-04 | `Problems caused by my funds being low` | *(any)* | `Low funds / overdraft` | 11,844 | 13.74 % |
| legacy_pre_2017-04 | `Making/receiving payments, sending money` | *(any)* | `Payments and third-party charges` | 7,401 | 8.59 % |
| legacy_pre_2017-04 | `Using a debit or ATM card` | *(any)* | `Debit or ATM card` | 6,144 | 7.13 % |
| current | `Opening an account` | *(any)* | `Account opening, closing, or management` | 37,902 | 9.09 % |
| current | `Closing an account` | *(any)* | `Account opening, closing, or management` | 53,795 | 12.90 % |
| current | `Debanking` | *(any)* | `Account opening, closing, or management` | 24 | 0.01 % |
| current | `Problem caused by your funds being low` | *(any)* | `Low funds / overdraft` | 31,446 | 7.54 % |
| current | `Problem with a lender or other company charging your account` | *(any)* | `Payments and third-party charges` | 47,125 | 11.30 % |
| current | `Incorrect information on your report` | *(any)* | `Credit reporting / other (anomaly)` | 1,336 | 0.32 % |
| current | `Problem with a company's investigation into an existing problem` | *(any)* | `Credit reporting / other (anomaly)` | 554 | 0.13 % |
| current | `Improper use of your report` | *(any)* | `Credit reporting / other (anomaly)` | 361 | 0.09 % |
| current | `Problem with fraud alerts or security freezes` | *(any)* | `Credit reporting / other (anomaly)` | 230 | 0.06 % |
| current | `Credit monitoring or identity theft protection services` | *(any)* | `Credit reporting / other (anomaly)` | 159 | 0.04 % |
| current | `Problem with a credit reporting company's investigation into an existing problem` | *(any)* | `Credit reporting / other (anomaly)` | 109 | 0.03 % |
| current | `Unable to get your credit report or credit score` | *(any)* | `Credit reporting / other (anomaly)` | 54 | 0.01 % |
| current | `Getting a line of credit` | *(any)* | `Credit reporting / other (anomaly)` | 2 | 0.00 % |
| current | `Problem with credit report or credit score` | *(any)* | `Credit reporting / other (anomaly)` | 2 | 0.00 % |
| current | `Managing an account` | *(null)* | `Account opening, closing, or management` | 5 | 0.00 % |
| current | `Managing an account` | `Banking errors` | `Account opening, closing, or management` | 24,321 | 5.83 % |
| current | `Managing an account` | `Problem accessing account` | `Account opening, closing, or management` | 19,482 | 4.67 % |
| current | `Managing an account` | `Fee problem` | `Account opening, closing, or management` | 9,664 | 2.32 % |
| current | `Managing an account` | `Funds not handled or disbursed as instructed` | `Account opening, closing, or management` | 27,060 | 6.49 % |
| current | `Managing an account` | `Problem with renewal` | `Account opening, closing, or management` | 459 | 0.11 % |
| current | `Managing an account` | `Problem with fees or penalties` | `Account opening, closing, or management` | 394 | 0.09 % |
| current | `Managing an account` | `Deposits and withdrawals` | `Deposits and withdrawals` | 86,981 | 20.86 % |
| current | `Managing an account` | `Deposits or withdrawals` | `Deposits and withdrawals` | 1,619 | 0.39 % |
| current | `Managing an account` | `Cashing a check` | `Deposits and withdrawals` | 6,924 | 1.66 % |
| current | `Managing an account` | `Problem making or receiving payments` | `Payments and third-party charges` | 14,922 | 3.58 % |
| current | `Managing an account` | `Problem using a debit or ATM card` | `Debit or ATM card` | 52,095 | 12.49 % |
| current | *(null)* | *(null)* | `Unmapped` (not in the mapping) | 5 | 0.00 % |
<!-- END GENERATED: issue-mapping -->

Result per group (counts and shares within each era):

<!-- BEGIN GENERATED: issue-group-totals (python -m scripts.build_docs) -->
| `issue_group_std` | legacy_pre_2017-04: rows | share | current: rows | share | All: rows | share | Curated rows (quality report) |
|:--|--:|--:|--:|--:|--:|--:|--:|
| `Account opening, closing, or management` | 37,959 | 44.04 % | 173,106 | 41.51 % | 211,065 | 41.94 % | 211,065 |
| `Deposits and withdrawals` | 22,850 | 26.51 % | 95,524 | 22.91 % | 118,374 | 23.52 % | 118,374 |
| `Low funds / overdraft` | 11,844 | 13.74 % | 31,446 | 7.54 % | 43,290 | 8.60 % | 43,290 |
| `Payments and third-party charges` | 7,401 | 8.59 % | 62,047 | 14.88 % | 69,448 | 13.80 % | 69,448 |
| `Debit or ATM card` | 6,144 | 7.13 % | 52,095 | 12.49 % | 58,239 | 11.57 % | 58,239 |
| `Credit reporting / other (anomaly)` | 0 | 0.00 % | 2,807 | 0.67 % | 2,807 | 0.56 % | 2,807 |
| `Unmapped` | 0 | 0.00 % | 5 | 0.00 % | 5 | 0.00 % | 5 |
| **Total** | 86,198 | 100.00 % | 417,030 | 100.00 % | 503,228 | 100.00 % | 503,228 |

The counts derived here from the archive profile equal the counts Spark wrote to the quality report for every group.
<!-- END GENERATED: issue-group-totals -->

Reading the table: a difference in a group's share between the two eras describes the published
complaints under two different complaint forms. It is not evidence that the underlying problems changed,
and it cannot separate a change in consumer experience from a change in how the form offers the choices.

### Judgement calls a reader may dispute

- `Managing an account` without a sub-issue (5 rows) is assigned to account management, the group its
  issue label names, instead of being left unmapped.
- `Fee problem` and `Problem with fees or penalties` are assigned to account management, not to low
  funds/overdraft, because the label does not say that the fee is an overdraft fee.
- `Debanking` is assigned to account management next to
  `Closing an account`.
- `Problem with a lender or other company charging your account` is grouped with the legacy
  `Making/receiving payments, sending money`; the legacy label is broader.

## 4. Anomalies in the source

Some rows of the current product carry labels from the credit-reporting taxonomy. They are real published
rows, so they are kept, but they are flagged (`taxonomy_anomaly = true`) and grouped separately so that
they cannot distort the account-related groups.

<!-- BEGIN GENERATED: taxonomy-flags (python -m scripts.build_docs) -->
| Flag | Rows (archive profile) | Share of scope | Rows (quality report) |
|:--|--:|--:|--:|
| `taxonomy_anomaly` = true | 2,807 | 0.5578 % | 2,807 |
| `ambiguous_legacy` = true | 625 | 0.1242 % | 625 |
| `issue_group_std` = `Unmapped` | 5 | 0.0010 % | 5 |
| non-null sub-product pair not in the mapping | 0 | 0.0000 % | 0 |

Denominators: 503,228 in-scope rows of the profile; 503,228 curated rows in the quality report.
<!-- END GENERATED: taxonomy-flags -->

<!-- BEGIN GENERATED: anomalous-issues (python -m scripts.build_docs) -->
| Anomalous source issue (current product) | Rows | Share of flagged rows |
|:--|--:|--:|
| `Incorrect information on your report` | 1,336 | 47.60 % |
| `Problem with a company's investigation into an existing problem` | 554 | 19.74 % |
| `Improper use of your report` | 361 | 12.86 % |
| `Problem with fraud alerts or security freezes` | 230 | 8.19 % |
| `Credit monitoring or identity theft protection services` | 159 | 5.66 % |
| `Problem with a credit reporting company's investigation into an existing problem` | 109 | 3.88 % |
| `Unable to get your credit report or credit score` | 54 | 1.92 % |
| `Getting a line of credit` | 2 | 0.07 % |
| `Problem with credit report or credit score` | 2 | 0.07 % |

Rows flagged only because of the sub-product `Credit reporting` (their issue is not in the list): 0. Total flagged: 2,807.
<!-- END GENERATED: anomalous-issues -->

The quality check `taxonomy_anomaly_share` warns when flagged rows exceed 1 % of the curated rows.

## 5. Unmapped combinations

A (product, sub-product) pair or an (issue, sub-issue) combination that is not in the mapping is never
dropped and never guessed: the row is curated with `sub_product_std = Unknown` or
`issue_group_std = Unmapped`, and the `unmapped_labels` quality check (severity warn, threshold 0) counts
the distinct unmapped combinations. On the archive of 2026-11-28 exactly one combination is unmapped: 5
rows of the current product with an empty issue and an empty sub-issue. There is no label to map, so the
warning is expected and stays visible in every quality report until the source changes. When the CFPB adds
a label, the same check reports it on the next run; the fix is one line in the YAML file and a bump of
`mapping_version`, which makes the MongoDB load rewrite the affected documents.

## 6. Company response categories

The legacy data uses three response values that no longer exist. They are kept distinguishable instead
of being merged into the current categories, because `Closed with relief` does not say whether the relief
was monetary.

<!-- BEGIN GENERATED: company-response-mapping (python -m scripts.build_docs) -->
| Source `Company response to consumer` | `company_response_std` |
|:--|:--|
| `Closed with explanation` | `Closed with explanation` |
| `Closed with monetary relief` | `Closed with monetary relief` |
| `Closed with non-monetary relief` | `Closed with non-monetary relief` |
| `Closed with relief` | `Closed (legacy, relief)` |
| `Closed without relief` | `Closed (legacy, no relief)` |
| `Closed` | `Closed (legacy, unspecified)` |
| `In progress` | `In progress` |
| `Untimely response` | `Untimely response` |
| *(null)* or any unlisted value | `Unknown` |
<!-- END GENERATED: company-response-mapping -->

## 7. Sub-issues that do not apply

`issues_without_sub_issue_by_design` in the mapping lists where a null sub-issue is *not applicable*: every
legacy issue, and the current issues `Debanking`, `Problem with fraud alerts or security freezes` and
`Getting a line of credit`. Everywhere else a null sub-issue is counted as missing.

## 8. Changing the mapping

1. Edit `config/taxonomy_mapping.yaml` and bump `mapping_version`.
2. Run `python -m scripts.build_docs` to refresh this page, then the unit tests
   (`tests/unit/processing/test_transforms_taxonomy.py` checks that all real label combinations except the
   empty issue are mapped).
3. Run `python -m scripts.pipeline curate` and `load`: curation is a pure function of the raw layer, so the
   whole history is re-derived, and the load rewrites every document whose mapping version changed.
