# Dashboard

Streamlit dashboard of the Public Banking Complaints Data Platform (Group 11, option 2: checking and
savings accounts). It reads MongoDB only, and only aggregates: no individual complaint is ever shown.

## Run

```powershell
docker compose up -d                                  # MinIO and MongoDB
docker compose --profile dashboard up -d dashboard    # http://localhost:8501
```

The source is mounted read-only and the file watcher is off, so restart the service after a code change
(`docker compose --profile dashboard restart dashboard`). A new data load needs no restart: every cached
result is keyed on the serving refresh timestamp.

## Pages

| URL path | Page | What it shows |
|---|---|---|
| `/` | Overview and trends | KPI tiles (counts with shares), monthly series with the April 2017 marker, sub-product split by year, distribution by submission channel. Answers pre-declared question **Q1** live |
| `/issues` | Issue composition | Harmonised issue groups, legacy versus current taxonomy, mix by year, drill-down to the CFPB's own issue and sub-issue labels. Answers **Q2** live |
| `/geography` | Geography | Map by state (tile grid, drawn offline; geographic outline as an option): complaints per 100,000 residents per year or raw count; territories, military addresses and missing states listed separately |
| `/companies-responses` | Companies and responses | Response categories and timely share over time; the receipt-to-referral interval with its negative and missing dates; concentration of complaint volume; one company's own profile (alphabetical or by volume, never a quality ranking) |
| `/data-quality` | Data quality and lineage | Freshness, reconciliation of every layer, quality checks (pass / warn / fail) with the reason of each warning, field coverage, high-water mark, latest runs, query timings |
| `/about` | About and limitations | Scope, sources, CC0 licence, taxonomy judgement, what the data cannot say |

The sidebar holds the global filters (from month, to month, sub-product, state, submission channel, issue
group) and a reset button. The selection is kept in session state and follows the user from page to page.
Every chart and table has a CSV download of the aggregated rows behind it.

Rules that hold on every page:

- **A new load is shown in an open session.** A period that starts at the first month or ends at the last
  month of the dataset follows that edge when a load moves it, and the sidebar says so once. A month
  chosen anywhere else is never moved.
- **Periods are calendar periods.** Under a narrow selection a month without a complaint counts zero: the
  trailing mean and the 12-month windows always span twelve calendar months, and a year is complete when
  its twelve months lie inside the selected period.
- **Incomplete periods are marked.** Incomplete years carry `*` on every year axis and are drawn as hollow
  points outside the timely trend line; the partial latest month is never drawn on the monthly line.
- **No internet is needed.** The default state map is a tile grid (one square per state and DC) built by
  the page. Only the optional "Geographic outline" view downloads the state outlines from the Plotly CDN.

## Modules

| File | Role |
|---|---|
| `app.py` | Entry point: availability check, freshness, sidebar filters, navigation |
| `views/*.py` | One script per page (run by `st.navigation`; the directory is deliberately not called `pages/`) |
| `data_access.py` | The only module that talks to MongoDB: pure `$match` and pipeline builders, cached executors, typed freshness |
| `components.py` | Formatting, freshness status, state rates, chart theme and colours, filters, tiles, empty and error states |
| `benchmark.py` | `python -m dashboard.benchmark`: times the queries of every page, uncached and cached |
| `.streamlit/config.toml` | Theme and server options |

Measures are never redefined here: shares, changes, timely share, rates and concentration come from
`analytics/metrics.py`, and the overview tables from `analytics.analysis.analyse_q1`, so the dashboard and
the analysis report agree to the last digit.

## States

| Situation | What the user sees |
|---|---|
| Selection matches nothing | A message naming the selection and how to widen it; no tile, chart or table |
| MongoDB unreachable | A full page with `docker compose up -d` and a Retry button; no stack trace (timeout `DASHBOARD_MONGO_TIMEOUT_MS`, default 2500 ms) |
| MongoDB reachable, nothing loaded | A full page with the pipeline command |
| Latest complaint older than the `freshness_days` threshold (7 days) | A warning badge in the sidebar and under each page title |

## Tests

```powershell
docker compose run --rm tests python -m pytest tests/unit/dashboard tests/integration/dashboard
docker compose run --rm tests python -m pytest tests/e2e -m e2e      # one Spark job, about 90 s
docker compose run --rm app python -m dashboard.benchmark --out docs/evidence/dashboard_query_timings.json
```

In-process page tests use `streamlit.testing.v1.AppTest`: run the entry script once, then
`at.switch_page("views/<page>.py").run()`.
