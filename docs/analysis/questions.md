# Analytical questions

Course 020IABDM2 Big Data Frameworks (USJ), Group 11, option 2 "Checking and savings accounts".
Owner: Analytics lead. Implemented in `analytics/analysis.py`; measures are defined once in
`analytics/metrics.py`; answers are generated into `analytics/outputs/analysis_report.md`.

**Status of this document.** The five questions, their measures, grains, filters and limitations were
written on 2026-11-28 before `analytics/analysis.py` existed and before any result table was produced.
The only figures known to the author at that point were the reconciliation totals already published in
`database/schema.md` (503,228 curated complaints received 2012-03-01 to 2026-11-27, and the collection
sizes). Nothing below was reworded after seeing an answer. Q1 and Q2 are **pre-declared** as the two
questions the dashboard answers live.

## Rules that apply to every question

- **Counts and shares together.** Every table reports the complaint count and the share it represents,
  with the denominator named in the column (`share_of_month`, `share_of_year`, `share_of_era`, ...).
- **No causal claims.** The analysis describes what was filed; it does not explain why.
- **Complaints are not a sample of customers.** A complaint is a consumer's decision to write to the CFPB.
  Volumes reflect awareness of the CFPB, ease of filing, publicity and company size as well as
  experience. Nothing here estimates how often a problem happens to account holders.
- **No company ranking as quality.** Company figures are shares of complaint *volume*. A larger
  institution has more customers and therefore more complaints; the CFPB publishes no customer-count
  denominator. Companies are never described as better or worse.
- **Taxonomy change of April 2017.** Before it the product was "Bank account or service" (five issues,
  no sub-issue); after it "Checking or savings account" (issues with sub-issues). The six harmonised
  issue groups (`config/taxonomy_mapping.yaml`) are the team's analytical judgement, not a CFPB
  crosswalk. Time series mark April 2017; comparisons across it are comparisons of harmonised groups.
- **Partial periods.** The latest month is partial whenever the latest `date_received` is not the last
  day of its month, and recent weeks are thin because of publication lag. The partial month is kept in
  the tables with a flag and excluded from trend lines and period-over-period changes. 2012 starts in
  March and the latest year is incomplete; annual tables flag both.
- **Data vintage.** Every output carries the curation run id, the latest `date_received` and the curated
  row count read from `platform_meta`. Tables that cover every complaint must sum to that row count;
  the script fails otherwise.
- **Source.** Aggregate collections of the MongoDB serving layer. The complaint-level collection is read
  only where an aggregate lacks a needed dimension (stated per question), always with a server-side
  `$group` that returns a handful of rows.

## Q1 (dashboard, pre-declared): volume over time and its split by sub-product

**Question.** How has the monthly number of checking and savings complaints received by the CFPB changed
from March 2012 to the latest complete month, and how is that volume split across sub-products
(checking account, savings account, certificate of deposit, other)?

**Why it matters.** Volume is the first thing a supervisor, a consumer advocate or a bank's complaints
team asks about: is the inflow growing, and in which kind of account. It also sizes everything else on
the platform.

| Item | Definition |
|---|---|
| Measures | complaint count; month-over-month change (previous calendar month); year-over-year change (same month of the previous year); trailing 12-month mean; share of each sub-product in the month and in the year |
| Grain | `year_month`, and `year_month` x `sub_product_std`; annual roll-up |
| Filters | none (all in-scope complaints); partial latest month flagged and excluded from changes and trend lines |
| Collection | `agg_monthly_cube` |
| Reconciliation | sum of the monthly table = curated row count |

**Limitations.** A count of complaints received, not of problems experienced. Growth can come from more
filing (awareness, online channel, third-party filing services) as much as from more problems.
Sub-product labels were reworded in 2017; the mapping is exact for checking, savings and CD, and the
legacy catch-all "Other bank product/service" is only approximately the current "Other banking product
or service". "Cashing a check without an account" exists only before 2017 and is shown separately.
The most recent months are revised upwards by later publications.

## Q2 (dashboard, pre-declared): issue mix and how it changed

**Question.** Which harmonised issue groups account for the largest share of complaints, and how did
that mix differ between the legacy taxonomy (before April 2017) and the current one, and move year by
year?

**Why it matters.** The mix tells users what people complain about (managing an account, deposits and
withdrawals, overdraft, payments, cards) and whether priorities shifted. It is the question most exposed
to the taxonomy change, so it has to be answered with the harmonisation visible.

| Item | Definition |
|---|---|
| Measures | complaint count and share of total per issue group; share within each taxonomy era; share within each year; change in share (percentage points) between eras; verbatim source issues with the largest counts inside each era |
| Grain | `issue_group_std`; `taxonomy_era` x `issue_group_std`; `year` x `issue_group_std`; `taxonomy_era` x `issue_src` |
| Filters | none; "Unmapped" and "Credit reporting / other (anomaly)" are kept and reported, never dropped |
| Collection | `agg_monthly_cube` (group by year); `agg_issue_monthly` (source issues by era); `complaints` for the one cross-tabulation no aggregate holds (`taxonomy_era` x `issue_group_std`, one `$group`) |
| Reconciliation | each table sums to the curated row count; the era cross-tabulation must equal the cube totals per group |

**Limitations.** The issue groups are the team's judgement. A share that moves in 2017 can be an
artefact of how the CFPB form changed (new issues, mandatory sub-issues, different wording) rather than
a change in what consumers experienced; the report says so wherever an era comparison is made. One
complaint carries one issue chosen by the consumer from a list, so the mix reflects the form's
categories. Shares within a year sum to one, so a group's share can fall while its count rises.

## Q3: states compared per 100,000 residents

**Question.** How do states compare once complaint volume is expressed per 100,000 residents rather
than as a raw count, and how much does the ordering change?

**Why it matters.** Raw counts mostly reproduce population size. A rate lets a user see where filing is
unusually frequent or infrequent relative to the number of residents.

| Item | Definition |
|---|---|
| Measures | complaint count and share of the year's total; complaints per 100,000 residents; position by count and by rate and the difference; national rate (all states with a population figure); Spearman rank correlation between count and rate |
| Grain | `state` x `year`; headline year = latest complete calendar year; a pooled view over the last five complete years to steady small states |
| Filters | rate tables keep the 50 states, DC and PR (the areas with a Census estimate); complaints with a missing or invalid state, military codes and other territories are counted and reported separately, not dropped |
| Collection | `agg_state_summary` (population from the US Census Bureau, `config/reference/state_population.csv`) |
| Reconciliation | sum over all states and years (including the null-state row) = curated row count |

**Limitations.** The denominator is resident population, not the number of bank customers or accounts,
so the rate is not a per-customer complaint rate. The state is the consumer's mailing address as
reported; it is missing for some complaints. Small populations give unstable rates (a few dozen
complaints move the figure). 2026 would reuse the 2025 population and is incomplete, which is why the
headline year is the latest complete one. A higher rate can reflect more awareness of the CFPB.

## Q4: how companies' responses are distributed, and how that moved

**Question.** How are company responses distributed across the response categories, what share of
complaints received a timely response, and how have both distributions moved over time?

**Why it matters.** It describes what happens to a complaint after the CFPB forwards it: explanation,
monetary relief, non-monetary relief, and whether the response met the deadline. This is a distribution
for the whole product, not a comparison of companies.

| Item | Definition |
|---|---|
| Measures | count and share per `company_response_std` (overall, within taxonomy era, within year); timely-response share = `timely_yes / (timely_yes + timely_no)` with the excluded (missing or invalid) count shown; count of untimely responses; for context only, the mean CFPB receipt-to-referral interval in days = `interval_sum_days / interval_n` |
| Grain | `company_response_std`; `year` x `company_response_std`; `taxonomy_era` x `company_response_std`; `year` |
| Filters | none; "In progress" kept as a category (recent complaints are still open) |
| Collection | `agg_monthly_cube`; `complaints` through the existing named query `response_distribution_by_era` |
| Reconciliation | the response table sums to the curated row count; `timely_yes + timely_no + timely_invalid` = complaints |

**Limitations.** The closure categories changed with the taxonomy ("Closed with relief" and "Closed
without relief" exist only in the legacy era), so categories are compared inside an era. "Timely" is the
company's response within the CFPB deadline as recorded by the CFPB; it says nothing about whether the
consumer was satisfied (the "consumer disputed" field no longer exists). Relief categories are reported
by the company. Recent months have more "In progress" simply because they are recent.
`days_to_referral` is the CFPB's own receipt-to-referral time, not the time a company took to resolve a
complaint, and is never presented as such. No company is named in this question.

## Q5: concentration of volume, and issue mix by channel and consumer tag

**Question.** How concentrated is complaint volume among companies, and do the submission channel and
the "Older American" and "Servicemember" tags show a different issue mix from complaints overall?

**Why it matters.** Concentration tells a user how much of the picture a handful of large institutions
account for (and therefore how much any total is driven by them). The channel and tag cuts show whether
particular groups of filers raise different issues, which matters for outreach.

| Item | Definition |
|---|---|
| Measures | number of companies with at least one complaint; share of volume of the 1, 5, 10 and 20 companies with the most complaints; Herfindahl-Hirschman index of complaint volume (sum of squared percentage shares, 0 to 10,000); issue-group share within each submission channel and within each tag, the difference from the overall mix in percentage points, and a dissimilarity index (half the sum of absolute differences) |
| Grain | `company` (whole period and per year); `submitted_via` x `issue_group_std`; tag x `issue_group_std` |
| Filters | none; channels with very few complaints are reported with their count so that shares on small bases can be read with care |
| Collection | `agg_company_monthly` (concentration); `agg_monthly_cube` (channel and tag mixes) |
| Reconciliation | company totals and channel totals each sum to the curated row count |

**Limitations.** Concentration here is concentration of *complaint volume*, not market concentration and
not a measure of company quality: it mostly mirrors the size of the largest retail banks, and the
company name is the label the CFPB recorded (subsidiaries and renamings are separate labels). The HHI
thresholds used in competition policy do not apply. Tags are self-reported on the form and optional; an
untagged complaint is not known to come from a younger or non-military consumer. A complaint can carry
both tags, so the two tagged groups overlap. The channel is how the complaint reached the CFPB; the
channel list and its use changed over the years. Differences in mix are descriptive and may reflect who
uses a channel, not the channel itself.
