# analytics

Answers the five analytical questions of [`docs/analysis/questions.md`](../docs/analysis/questions.md)
from the MongoDB serving layer and saves reproducible outputs.

```powershell
.\scripts\tasks.ps1 analysis                       # or: make analysis
docker compose run --rm app python -m analytics.analysis [--out analytics/outputs] [--no-figures]
```

The command reads the aggregate collections (read-only), checks that every table covering all complaints
sums to `platform_meta.curated_rows` (exit code 1 otherwise) and rewrites `analytics/outputs/`:

| Output | Content |
|---|---|
| `analysis_report.md` | per question: the answer with counts and shares, figures, "what this does not show" |
| `summary.json` | data vintage (curation run id, latest date received, row count), key numbers, reconciliation checks, file list |
| `tables/*.csv` | one tidy table per result (23 files) |
| `figures/*.png` | 11 static figures for slides and the report (matplotlib) |
| `interactive/*.html` | 5 interactive figures (Plotly loaded from its CDN, so the files stay small) |

Nothing in the outputs is typed by hand; rerun the command after every load.

## Modules

| Module | Role |
|---|---|
| `metrics.py` | the measures, defined once as pure functions; shared with the dashboard |
| `data_access.py` | read-only MongoDB reads that return small pandas frames |
| `analysis.py` | `load_inputs`, `analyse_q1` ... `analyse_q5`, `analyse`, `run`, CLI |
| `charts.py` | figure functions (`STATIC_FIGURES`, `INTERACTIVE_FIGURES`) and the shared palette |
| `report.py` | renders the Markdown report from the computed numbers |

## `analytics.metrics` (stable API for the dashboard)

Scalars return `None` when undefined (zero or missing denominator); frame functions return a copy with a
new column and `NaN` where undefined. Shares and changes are fractions (0.25 = 25 %).

| Function | Formula | Denominator |
|---|---|---|
| `complaint_count(frame, column="complaints")` | sum of the count column | none |
| `share_of_total(part, total)` | `part / total` | the total named by the caller |
| `timely_response_share(timely_yes, timely_no)` | `yes / (yes + no)` | complaints with a valid flag |
| `mean_referral_interval(interval_sum_days, interval_n)` | `sum / n` | complaints with a valid CFPB receipt-to-referral interval |
| `complaints_per_100k(complaints, population)` | `complaints * 100,000 / population` | residents (not bank customers) |
| `relative_change(current, previous)` | `(current - previous) / previous` | the earlier period |
| `top_n_share(volumes, n)` | `n` largest volumes / all volumes | all complaints of the units given |
| `hhi(volumes)` | sum of squared percentage shares (0 to 10,000) | all complaints of the units given |
| `concentration_summary(volumes, top=(1, 5, 10, 20))` | units, complaints, top-N shares, HHI | as above |
| `dissimilarity_index(shares_a, shares_b)` | half the sum of absolute share differences | none |
| `safe_ratio(numerator, denominator)` | guarded division used by all of the above | as given |
| `add_share(frame, within=None, value="complaints", name="share")` | share within the `within` groups | group total |
| `add_timely_share(frame)` | row-wise `timely_share` | valid flags |
| `add_mean_referral_interval(frame)` | row-wise `mean_days_to_referral` | valid intervals |
| `add_per_100k(frame)` | row-wise `complaints_per_100k` | `population` column |
| `response_category_shares(frame, within=None)` | count and share per `company_response_std` | group total |
| `add_period_changes(frame, value="complaints", month="year_month")` | `previous_month`, `mom_change`, `previous_year`, `yoy_change` | previous calendar month / same month a year before |
| `concentration_by_group(frame, group, unit="company")` | `concentration_summary` per group | group total |

Caveat texts to show next to a figure: `VOLUME_SHARE_CAVEAT`, `CONCENTRATION_CAVEAT`,
`POPULATION_RATE_CAVEAT`, `REFERRAL_INTERVAL_CAVEAT`, `TIMELY_CAVEAT`, `NOT_A_SAMPLE_CAVEAT`.

## `analytics.data_access`

`load_vintage(db)`, `cube(db, dimensions, measures)` (dimensions of `agg_monthly_cube` plus the derived
`"year"`), `grouped(db, collection, dimensions, measures, match)`, `issue_labels(db, dimensions)`,
`company_volumes(db, by_year=False)`, `state_summary(db)`, `era_cross_tab(db, dimension)` (the only
complaint-level read: one `$group` by `taxonomy_era`), `collection_total(db, name)`,
`collection_totals(db)`. Null dimension values are kept as their own group, so every frame sums to the
collection total.

## Reading rules

Counts are complaints received by the CFPB, not a sample of customers. Company figures are shares of
complaint volume and never a quality ranking. The issue groups harmonise two CFPB taxonomies (changed in
April 2017) by the team's judgement. `days_to_referral` is the CFPB's receipt-to-referral time, not a
company's resolution time. Per-100,000 rates use resident population.
