# Demonstration runbook

Live demonstration of 2026-12-04. Public Banking Complaints Data Platform, Group 11, option 2 (checking
and savings accounts).

Format: a 10-minute presentation that includes about 4 minutes of live demonstration, followed by 5
minutes of questions. This is the instruction the team received from the lecturer; it replaces the 15
minutes plus 5 printed in the brief (section 11).

Speakers: Ghandi Mahmoud does not present, because of illness. Abed El Rahmane Jaafir presents the
analytics part (the findings slide, and step 7 below) in addition to his own. Noura Chamas presents
data acquisition on its slide and takes the questions on steps 2, 3 and 5. "Presenter" in the timeline
is whoever has the part; one person stays at the keyboard throughout.

Presentation laptop: MSI GP66 (i7-11800H, 16 GB RAM, 8 GB given to Docker). Durations below are those
measured on the development laptop on 2026-11-28 ([architecture.md](architecture.md), section 7, and
[`evidence/`](evidence/)). Rehearse once on the presentation laptop and write the measured times in the
margin.

Three rules for the day:

1. **One heavy container at a time.** Never start a pipeline job while another job or a test run is
   active. Stop the scheduler before the demonstration.
2. **Never run `reset` or the index benchmark on the demonstration stack.** `reset` deletes the data and
   the benchmark drops the indexes while it runs. `historical --sample` is refused on a stack that
   holds the full archive (exit code 1, nothing written); never add `--replace-full-dataset` there.
   If a command answers "another pipeline run is in progress", another job or the scheduler holds the
   lock: wait for it. Use `--break-lock` only when `status` shows no job container.
3. **Say what is live and what is saved evidence.** The brief allows a saved manifest for the full
   historical load and a small repeatable run for the live path.

## Part A. Preparation

### The evening before (about 45 minutes)

| # | Action | Command or place | Expected |
|---|---|---|---|
| 1 | Start Docker Desktop, then the stack | `.\scripts\tasks.ps1 up` | MinIO and MongoDB healthy |
| 2 | Check the state | `.\scripts\tasks.ps1 status --pretty` | `raw_in_scope_equals_staged` and `curated_equals_serving` both `true` |
| 3 | Bring the data up to date | `.\scripts\tasks.ps1 incremental` | `"status": "success"`; collection of the last 60 days plus the new days, then curation (about 142 s) and load |
| 4 | Choose the replay window for the demonstration: two or three days that are at least 90 days old, for example `2026-08-03` to `2026-08-05`, and run it once | `.\scripts\tasks.ps1 incremental --from 2026-08-03 --to 2026-08-05` | `"status": "success"`. This is the first run of the window; the live run will be its replay. Note its duration |
| 5 | Refresh the analysis | `.\scripts\tasks.ps1 analysis` | `analytics/outputs/analysis_report.md` rewritten; reconciliation all `pass` |
| 6 | Record the baseline | `.\scripts\tasks.ps1 status --pretty` | Write down `curated_rows`, `mongo_complaints` and the high-water mark. These are the numbers the replay must not change |
| 7 | Start the dashboard and click through all six pages | `.\scripts\tasks.ps1 dashboard`, <http://localhost:8501> | Every page renders; the sidebar badge shows the refresh time and the row count |
| 8 | Update the figures on the slides if the row count changed | `analysis_report.md` | The slides and the dashboard agree |
| 9 | For the demonstration only, shorten the API waits in `.env`: `API_TIMEOUT_SECONDS=30`, `API_MAX_RETRIES=2` (D-21) | editor | A dead network fails the collection in about a minute instead of many |
| 10 | Rehearse Part B with a stopwatch | | The live path fits in 4 minutes |
| 11 | Stop | `.\scripts\tasks.ps1 down` | Data is kept in the volumes |

Why an old window in step 4: recent days still receive late publications, so a recent window could
legitimately add complaints between the rehearsal and the demonstration. An old window gives an exact
repeat. If the count does change, say so: it rises by exactly the number of new complaint IDs, and a
second replay adds zero.

Do not attempt a new full historical load on the day. If a fresh archive is wanted, load it the evening
before at the latest (about 13 minutes from a local copy, plus the download).

### 30 minutes before

| # | Action | Command or place |
|---|---|---|
| 1 | Laptop on mains power, sleep disabled, notifications off, phone hotspot ready as a second network |  |
| 2 | Start Docker Desktop and wait until it is ready |  |
| 3 | Start the stack and the dashboard | `.\scripts\tasks.ps1 up` then `.\scripts\tasks.ps1 dashboard` |
| 4 | Make sure the scheduler is not running | `docker compose --profile scheduler stop scheduler` |
| 5 | Check the state against the baseline of the evening | `.\scripts\tasks.ps1 status --pretty` (leave the output on screen in terminal tab 1) |
| 6 | Check that the API answers (collection only, a few seconds, harmless) | `docker compose run --rm app python -m ingestion.incremental --from 2026-08-03 --to 2026-08-05` |
| 7 | Open every dashboard page once | Overview, Issue composition, Geography, Companies and responses, Data quality and lineage, About and limitations |
| 8 | Sign in to the MinIO console and browse to `cfpb-lake/raw/cfpb/api/` | <http://localhost:9001> (credentials of `.env`, typed by the presenter) |
| 9 | Run the bad-record demonstration once, after step 6 has finished and before anything else is started (it starts Spark, about one minute), and leave its output in terminal tab 4 | `.\scripts\tasks.ps1 bad-records` |

Do not test the API in a browser: the CDN answers 403 to browser User-Agents even when the collector
works.

Terminal tabs (all in the repository root, font size 16 or more):

| Tab | Purpose | Prepared content |
|---|---|---|
| 1 | Status | Output of `status --pretty` from step 5 |
| 2 | Replay | The command typed but not yet run: `.\scripts\tasks.ps1 incremental --from 2026-08-03 --to 2026-08-05` |
| 3 | MongoDB shell | `docker compose exec mongo mongosh cfpb` already open |
| 4 | Bad records | Output of `.\scripts\tasks.ps1 bad-records` from step 9, scrolled to the table of rejected rows |

Browser tabs: (1) dashboard Overview, (2) dashboard Data quality and lineage, (3) MinIO console,
(4) [`architecture.svg`](assets/architecture.svg).

Editor tabs, as evidence and as fallback: `docs/evidence/full_load_manifest.json`,
`incremental_run_manifest.json`, `quality_report.json`, `pipeline_status.json`, `index_benchmark.md`,
`docs/data-quality.md` (section 5), `tests/fixtures/bad_records_expected.json`,
`database/example_queries.md`, `analytics/outputs/analysis_report.md`.

Dashboard caching: results are cached for 10 minutes and every load invalidates the cache, so the replay
of the demonstration empties it. That is fine: the uncached queries of a page took 13 to 737 ms in
total ([`evidence/dashboard_query_timings.json`](evidence/dashboard_query_timings.json)). Opening the
pages beforehand warms the browser and the container, not the data.

## Part B. The eight steps of the brief

### What is live and what is shown from evidence

| Operation | Duration measured | In the demonstration |
|---|---|---|
| Archive into the raw layer | 335.8 s (about 6 minutes) | Evidence: `full_load_manifest.json` |
| Spark staging of 19,514,116 rows | 138.9 s | Evidence: `stage_manifest.json` |
| Spark curation of the full scope | 141.8 s | Runs live, but in the background of the talk (inside the replay) |
| MongoDB first load | 142 to 198 s | Evidence: `database/schema.md` |
| MongoDB repeat load | 20 to 51 s | Runs live inside the replay |
| Sample pipeline end to end | 172 s in the test environment; the end-to-end test takes about 90 s | Not run: it must not touch the demonstration stack |
| Bounded API collection | 1.8 s for 9 days and 392 records | Live |
| Index benchmark | not timed here; drops the indexes | Evidence: `index_benchmark.md` |
| Known bad records through the curation job (`bad-records` task) | about one minute (it starts Spark) | Run 30 minutes before, output shown from terminal tab 4; run live only if asked during questions and no other job is running |
| `status`, mongosh queries, dashboard pages | seconds or less | Live |

The replay (collection, full curation, load) takes about 3 minutes in total. It is therefore **started
at the first slide** and read when the demonstration begins.

### Timeline

Clock time is counted from the start of the presentation.

| Clock | Brief step | Who does what | Exact command or click | Expected on screen | Time |
|---|---|---|---|---|---|
| 0:00 | 3 (trigger) | Presenter says: "We start a bounded incremental run now. It asks the API for three days, then Spark re-curates all in-scope complaints and MongoDB is reloaded. We come back to it." | Terminal tab 2, press Enter on `.\scripts\tasks.ps1 incremental --from 2026-08-03 --to 2026-08-05` | JSON log lines start scrolling | 15 s |
| 0:15 to 5:45 | 1 | Slides: problem, scope, architecture | Browser tab 4 or the slide with `architecture.svg` | Option 2; scope = `Checking or savings account` plus the legacy label `Bank account or service`; raw, staging, curated, serving | slides |
| 5:45 | 2 | Historical ingestion from the saved manifest | Editor: `docs/evidence/full_load_manifest.json` | `source_url`, `archive_sha256`, `record_count` 19,514,116, `in_scope_record_count` 503,228, `malformed_row_count` 0. Say: the whole archive is kept in raw; the scope is applied later | 30 s |
| 6:15 | 3 (result) | Raw output and run metadata of the run started at 0:00 | Terminal tab 2: the last line. Then browser tab 3: MinIO, newest `ingest_date=.../run_id=.../` folder | Summary with `"status": "success"`, steps `collect`, `curate`, `load` with their seconds, `curated_rows`. In MinIO: `response_00001.json` and `run_manifest.json` | 40 s |
| 6:55 | 4 | Quality checks and reconciliation | Browser tab 2 (Data quality and lineage), reload the page: sections "Reconciliation: do the layers agree?" and "Quality checks of the latest curation run" | Every layer shows the same count; 12 checks pass, `unmapped_labels` warns (5 rows with an empty issue, kept and counted) | 30 s |
| 7:25 | 4 (bad record) | The known bad records. Say: "The real data has no rejected row, so we feed the curation job 17 rows that are wrong on purpose. This output is from the command we ran before the session; it takes a minute because it starts Spark" | Terminal tab 4: output of `.\scripts\tasks.ps1 bad-records` (the real jobs, rules and thresholds on `tests/fixtures/bad_records.csv`, in a temporary directory; it never opens the lake or MongoDB). If tab 4 is lost: editor, `docs/data-quality.md`, section 5. Do not start the command here while the replay of 0:00 is still running | 17 synthetic rows: 1 out of scope, 6 rejected, each with its reason (for example `2026-13-45` as a date: `unparseable date_received`), 2 duplicates removed, 8 curated. With production thresholds the gate refuses to publish the file: 37.5 % rejected against a limit of 0.5 % | 20 s |
| 7:45 | 5 | Replay did not inflate anything | Terminal tab 1: run `.\scripts\tasks.ps1 status --pretty` and compare with the output above it | `curated_rows`, `mongo_complaints` and `mongo_cube_complaints` equal the baseline; both equalities `true`; the high-water mark did not move backwards. Say: the window was already collected yesterday; the replay stored new raw pages, and deduplication by complaint ID kept one version of each | 30 s |
| 8:15 | 6 | Collections, indexes, one aggregation | Terminal tab 3 (mongosh), paste the three statements below. Then editor: `index_benchmark.md`, results table | Nine collections; the index names of `complaints`; the timely rate per year. Benchmark: `state_period_count` 409.2 ms to 8.07 ms, documents examined 503,228 to 0; and one index that does not help (`ix_response_date`, 1.38 times), reported as such | 40 s |
| 8:55 | 7 (Q1) | Question 1 on the dashboard | Browser tab 1, reload. Read the Q1 banner, the tiles and the monthly chart with the April 2017 marker; switch "Sub-product chart shows" from "Share of the year" to "Complaints" | Yearly volume from 13,388 in 2013 to 84,195 in 2025; checking accounts 79.1 % of all complaints; the partial latest month is not drawn | 25 s |
| 9:20 | 7 (Q2) | Question 2 on the dashboard | Sidebar navigation: "Issue composition". Read the Q2 banner and the table "Legacy and current taxonomy side by side: count and share" | "Account opening, closing, or management" 41.9 %; payments +6.3 points and low funds or overdraft -6.2 points between the two taxonomies. Say: the groups are our judgement, and a shift across 2017 can come from the form itself | 20 s |
| 9:40 | 8 | Two limitations, one improvement | Sidebar navigation: "About and limitations", or the last slide | See the text below | 20 s |

This timeline orders the eight steps of the brief. On the day the clock of the speaker notes governs:
the demonstration runs from 5:40 to 9:10, the engineering-quality slide follows, and step 8 is the
closing slide, spoken at 9:35.

The figures quoted for Q1 and Q2 are those of the data through 2026-11-27. After the refresh of the
evening before, read the current values from the regenerated `analysis_report.md`.

If the status command of step 5 is slow to start, skip it and point at the reconciliation section of
the dashboard page already on screen: it shows the same counts.

Statements for step 6 (the aggregation is the named query `timely_response_rate` from
[`database/example_queries.md`](../database/example_queries.md)):

```javascript
show collections
db.complaints.getIndexes().map(i => i.name)
db.agg_monthly_cube.aggregate([
  {"$group": {"_id": {"$toInt": {"$substrBytes": ["$year_month", 0, 4]}}, "complaints": {"$sum": "$complaints"}, "timely_yes": {"$sum": "$timely_yes"}, "timely_no": {"$sum": "$timely_no"}, "timely_invalid": {"$sum": "$timely_invalid"}}},
  {"$project": {"_id": 0, "year": "$_id", "complaints": 1, "timely_yes": 1, "timely_no": 1, "timely_invalid": 1, "timely_rate": {"$cond": [{"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]}, {"$round": [{"$divide": ["$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}]}, 4]}, null]}}},
  {"$sort": {"year": 1}}
])
```

Expected: `complaints`, `agg_monthly_cube`, `agg_issue_monthly`, `agg_company_monthly`,
`agg_state_summary`, `pipeline_runs`, `pipeline_locks` (the lock document; it exists once an orchestrator
command has run with the lock), `quality_reports`, `platform_meta`; index names `_id_`,
`uq_complaint_id`, `ix_date_received`, `ix_state_date`, `ix_subproduct_issue_date`, `ix_company_date`,
`ix_channel_date`, `ix_response_date`; one row per year, for example 2013: 13,305 timely of 13,388,
rate 0.9938.

Optional, if a question asks to see an index at work (rehearse it first):

```javascript
db.complaints.explain("executionStats").count({state: "CA", date_received: {$gte: ISODate("2024-12-01T00:00:00Z"), $lt: ISODate("2026-12-01T00:00:00Z")}})
```

The plan should show `ix_state_date` and zero documents examined, as in the benchmark.

Step 8, to say in these words or close to them:

- **Limitation 1.** Complaints are not a sample of customers and there is no customer denominator. We
  report volumes and shares, never a ranking of companies, and rates per resident, not per account
  holder.
- **Limitation 2.** The API has no "updated since" filter. We re-read 60 days on every run; a change to
  an older record reaches us only with a new historical load.
- **Improvement we would do first.** Publish each curation to its own versioned prefix and switch the
  pointer last. Today the previous files are deleted before the new ones are uploaded, so for about 11
  seconds the lake has no published dataset; MongoDB and the dashboard keep serving the previous load,
  but a run killed in that window needs `curate` to be run again.

## Part C. Fallback plan

Decide quickly and say what you are doing. Every fallback uses files that are already open.

| Failure | Sign | What to do | What to show instead |
|---|---|---|---|
| No internet | The check of "30 minutes before", step 6, fails or hangs | Switch to the phone hotspot and repeat the check. If it still fails, **do not start the replay**: even with the shortened waits of the evening before (30 s, 2 retries) a failing collection holds the terminal for more than a minute, and with the defaults (120 s, 5 retries) for many | Step 3: `docs/evidence/incremental_run_manifest.json` (window, 1 request, 392 records, raw object key, high-water mark before and after), and `docs/evidence/incremental_replay_manifest.json` (the same window collected a second time on 2026-11-29: 392 records, 0 inserted, 0 updated, 503,228 unchanged). The bounded window can still be shown without the network: `docker compose run --rm app python -m ingestion.incremental --from 2026-08-03 --to 2026-08-05 --dry-run` logs the plan and requests nothing. Step 5: `docs/evidence/quality_report.json`, reconciliation: 15,872 exact duplicates removed (three API runs), curated rows 503,228 |
| API answers 403 or 429 | The summary line of the replay has `"status": "failed"` and an error that names the API collection | Do not retry in front of the audience and never change the User-Agent. Say: the run is recorded as failed, the raw pages already stored are kept, the high-water mark did not move, curation ignores failed runs | Same evidence files as above. Then run `status --pretty`: the counts are unchanged, which is the behaviour to demonstrate |
| The replay is not finished at 6:15 | Tab 2 still scrolls | Do steps 2, 4 (bad records), 6 and 7 first; come back to steps 3 and 5 at the end. Do not start `status` in a second container while Spark is still running if the laptop is under pressure: use the dashboard page instead | Yesterday's run of the same window in `pipeline_runs` (dashboard, Data quality and lineage, latest runs) |
| The replay ends with exit code 2 | Summary names a failed quality check | Say it plainly: the gate refused to publish and the serving layer is untouched. Show that the dashboard still serves the previous dataset | `docs/data-quality.md`, section 3 |
| Docker Desktop crashes or stalls | Commands hang, dashboard not reachable | Restart Docker Desktop, then `.\scripts\tasks.ps1 up` and `.\scripts\tasks.ps1 dashboard`. Data is in the volumes. Continue with evidence while it restarts | Screenshots in `docs/assets/screenshots/` (overview, issues, geography, companies-responses, data-quality, about), `analysis_report.md` with the figures in `analytics/outputs/figures/`, `pipeline_status.json`, `index_benchmark.md` |
| Dashboard down, MongoDB up | Browser cannot reach port 8501 | `docker compose --profile dashboard restart dashboard`, wait for it, reload | `overview.png` and `issues.png` for Q1 and Q2; the answers with counts in `analysis_report.md` |
| Dashboard shows "The database is not available" | Full-page message with a Retry button | This is designed behaviour and worth ten seconds: `.\scripts\tasks.ps1 up`, then press Retry | The message itself |
| mongosh tab lost | Shell closed | `docker compose exec mongo mongosh cfpb` | `database/example_queries.md` (statement and real output) |
| A run was killed | A document with `status: "running"` and no end time | Say that this is how a killed run is made visible, then run the command again: every step is idempotent | `defects-log.md`, D-06 |

The interactive figures in `analytics/outputs/interactive/` load Plotly from its CDN and need the
internet; the PNG figures do not. The dashboard needs no internet: the Geography map is a tile grid drawn
by the page. Leave the "Map" switch on "Tile grid (works offline)" unless the network is known to work;
"Geographic outline (needs internet)" shows an empty frame without it.

After a load that adds a month, a dashboard tab left on the default period includes the new month at the
next click or reload, and the sidebar says "New data was loaded: the period now ends in ...". A tab where
an earlier end month was chosen keeps it. The sidebar shows "quality: warn (explained on Data quality)":
the page names the check (`unmapped_labels`) and lists the five rows with an empty issue.

## Part D. Twelve likely questions

**1. Why MinIO, and why not the official image?**
The brief asks for MinIO, and the S3 API gives Spark, boto3 and pyarrow one common interface. The
upstream `minio/minio` image is no longer on Docker Hub, so the stack uses `pgsty/minio`, a maintained
community build of the same server, pinned to a release tag. The function is unchanged.

**2. Why Spark for half a million rows?**
The input is not half a million rows. The raw archive is 19,514,116 rows and 5.9 GB of CSV, and the
scope filter is itself the Spark job: it reads the file in about 90 tasks of 64 MB and keeps 503,228
rows in 138.9 s. pandas cannot stream that in the memory available. After the filter the data is small,
which is why Spark runs in local mode with 8 shuffle partitions instead of a cluster. The transforms are
plain DataFrame functions and would run unchanged on a cluster.

**3. How are duplicates detected, and which version is kept?**
By complaint ID. Every version carries a `record_hash`, the SHA-256 of the 15 normalised source fields.
We keep the version with the latest ingestion time; on a tie the API wins over the CSV; on a further tie
the greatest hash, so the result does not depend on read order. The report counts exact and conflicting
duplicates separately. On the real data all 15,872 removed versions (three API runs against the
archive) were exact duplicates; conflicting duplicates have only occurred in fixtures.

**4. What happens when the same window is collected twice?**
New raw pages and a new manifest are stored; nothing is overwritten. The high-water mark does not move
backwards. Curation is a pure function of the raw layer and keeps one row per complaint ID, and the
MongoDB load upserts on `_id` and writes only documents whose hash changed. On 2026-11-29 the window
2026-11-20 to 2026-11-28 was collected a second time on the real stack: 392 records again, 0 documents
inserted, 0 updated, 503,228 unchanged (`evidence/incremental_replay_manifest.json`).

**5. Why do you not rank companies?**
A company with more customers receives more complaints, and the CFPB publishes no number of customers
or accounts. A count is a volume, not a rate. The five largest labels hold 46.8 % of the volume, which
mostly mirrors their size. We show shares of volume with that caveat and never call a company better or
worse.

**6. How did you measure the gain of the indexes?**
`database/benchmark_indexes.py` runs the same pipelines on the same data twice: with the query indexes
dropped, then with them. Each phase has one warm-up and 9 timed runs; we report the median and
`explain("executionStats")`. Documents examined are exact; timings are from one laptop. One count went
from 503,228 documents examined to 0 and from 409.2 ms to 8.07 ms. One index does not help: for the
dominant response category it still examines 49 % of the collection, 1.38 times faster, within noise.
We kept that result in the report.

**7. What would not scale?**
Three things. The full rewrite of the curated dataset on every cycle is cheap at 503,228 rows and would
not be for the whole archive; a table format with `MERGE` would replace it. Writing through local
scratch space works with one driver only; a cluster would write to a run-specific prefix with an S3A
committer. And the lock is one MongoDB document with an expiry, enough for one machine, not a
coordination service. Collection is bounded
by the API rate limit of about 60 requests per minute, not by compute.

**8. What if the CFPB changes a record that is older than your overlap?**
The collector does not see it. The reconciliation path is a new historical load: the archive is rebuilt
daily at the source, and a new archive becomes the newest version of every record. Sixty days were
chosen because publication lag and status changes happen in the first weeks.

**9. What happens when the quality gate fails?**
The report and the rejected rows are written, then the job stops before publication with exit code 2.
The previous dataset, its pointer and MongoDB are untouched, the load is skipped, and the dashboard
keeps serving the last good data. Fail checks are a duplicate or null key, an unbalanced
reconciliation, an empty dataset, or more than 0.5 % rejected rows. Missing state or ZIP only warns.
Thresholds were fixed in a YAML file before results were inspected.

**10. How can you prove that a number on the dashboard is right?**
`status` prints the row count of every layer: 503,228 in scope in the raw manifest, in staging, in the
curated Parquet, in `complaints` and as the sum of the cube. The quality report balances inputs,
rejected rows, duplicates and curated rows to a difference of 0. Every document carries its source
object, ingestion run and hash, and the manifest next to that object has the URL and the SHA-256. The
analysis script fails if a table does not sum to the curated row count.

**11. How did you handle the taxonomy change of April 2017?**
The scope is an exact match on two product labels, never a date split. Source labels are kept verbatim
next to harmonised ones. The six issue groups are our analytical judgement, versioned in
`config/taxonomy_mapping.yaml`, not a CFPB crosswalk, and the dashboard says so. A combination the
mapping does not know becomes `Unmapped` and raises a warning: 5 real rows with an empty issue.

**12. What is not tested or not yet verified?**
The real HTTP download of the 373 MB archive: it was loaded from a local copy of the official file,
with size and ETag checked against the source. Retries against the live API: no 429 or 5xx occurred,
so they are tested with mocked HTTP. One scheduler cycle was observed in its container on 2026-11-29
(`evidence/scheduler_cycle.log`); a cycle after a real 12-hour wait has not been observed. Conflicting
duplicates and rejected rows have not occurred in real data, which is why they are shown on the fixture.
Timings come from one shared laptop. These gaps are listed in `docs/testing.md` and
`docs/requirements-traceability.md`.
