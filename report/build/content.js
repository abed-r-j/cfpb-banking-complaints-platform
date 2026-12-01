// Content of the technical report. Text only: the layout is in build_report.js.
// Inline markup: **bold** and `code`. Every figure quoted here comes from a
// file of this repository; the source is named next to it in the text.
"use strict";

const p = (text) => ({ t: "p", text });
const label = (name, text) => ({ t: "label", name, text });
const h1 = (text, numbered = true) => ({ t: "h1", text, numbered });
const h2 = (text) => ({ t: "h2", text });
const bul = (text) => ({ t: "bul", text });
const fig = (file, caption, widthIn = 6.5, maxHeightIn = 4.0) => ({ t: "fig", file, caption, widthIn, maxHeightIn });
const table = (caption, widths, head, rows) => ({ t: "table", caption, widths, head, rows });
const pageBreak = () => ({ t: "pb" });

const REPO = "https://github.com/abed-r-j/cfpb-banking-complaints-platform";

const students = [
  ["Ghandi Mahmoud", "Analytics lead"],
  ["Noura Chamas", "Data acquisition lead"],
  ["Ghadi El Basha", "Data engineering lead"],
  ["Wassim Youssef", "Database lead"],
  ["Abed El Rahmane Jaafir", "Visualisation and delivery lead"],
];

// Student IDs, as given by the members for this report.
const studentIds = {
  "Ghandi Mahmoud": "263073",
  "Noura Chamas": "212826",
  "Ghadi El Basha": "256422",
  "Wassim Youssef": "256409",
  "Abed El Rahmane Jaafir": "210950",
};
// "Completed work" of each member in Appendix C.
const contributions = {
  "Ghandi Mahmoud":
    "Led the analysis. Accountable for the five analytical questions and their order of priority, the definition of each measure with its denominator, period and unit, the interpretation of the results and the limitation stated beside each one.",
  "Noura Chamas":
    "Led data acquisition. Accountable for the design and review of the historical load and of the incremental collector: bounded windows, cursor pagination, retries, the 60-day overlap, the high-water mark, the run manifests and the 12-hour schedule. Presents this part on 4 December 2026 and explains the incremental logic.",
  "Ghadi El Basha":
    "Led data engineering. Accountable for the raw, staging and curated layers, the Spark jobs, the explicit schema, the cleaning and rejection rules, the label mapping across April 2017, the deduplication rule, the quality checks and their thresholds. Presents this part on 4 December 2026 and explains the lineage of a record.",
  "Wassim Youssef":
    "Led the database work. Accountable for the MongoDB document model, the idempotent load, the four aggregate collections, the indexes, the named queries and the index measurements. Presents this part on 4 December 2026 and explains the reasons for the schema.",
  "Abed El Rahmane Jaafir":
    "Led visualisation and delivery. Accountable for the dashboard, the Docker Compose stack, the documentation and the operating guide, and the coordination of the demonstration. Owner of the repository and of the shared laptop on which the platform was integrated and run. Presents this part and the analytics part on 4 December 2026.",
};

for (const [name] of students) {
  if (!/^\d{6}$/.test(studentIds[name] || "") || !contributions[name]) {
    throw new Error(`content.js: no student ID or completed work for ${name}`);
  }
}
const idOf = (name) => studentIds[name];
const workOf = (name) => contributions[name];

const cover = {
  university: "Saint Joseph University of Beirut (USJ)",
  department: "Faculty of Engineering (ESIB)",
  title: "Big Data Project Report",
  subtitle1: "Financial Consumer Complaints Analytics Platform",
  subtitle2: "Checking and savings accounts: a reproducible platform for CFPB complaint data",
  fields: [
    ["Course", "020IABDM2 Big Data Frameworks"],
    ["Selected domain", "Option 2, checking and savings accounts"],
    ["Group", "11"],
    ["Lecturer", "Dr. Yehia Taher"],
    ["Submission date", "4 December 2026"],
  ],
  students: students.map(([name]) => [name, idOf(name)]),
};

const summary = [
  p(
    "A public-interest organisation that monitors consumer finance needs to know what people complain about in checking and savings accounts, how that changes over time and how companies respond. It also needs to be able to trace every number it publishes. This report describes the platform that Group 11 built to provide that from the public Consumer Complaint Database of the US Consumer Financial Protection Bureau (CFPB)."
  ),
  p(
    "The platform loads the official archive (19,514,116 complaints across all products on 28 November 2026) and keeps it unchanged in MinIO. It collects updates from the CFPB API every 12 hours, validates and deduplicates the records with Apache Spark behind a quality gate, serves them from MongoDB and presents them in a six-page Streamlit dashboard. Everything runs with Docker Compose on one laptop. The scope is the 503,228 complaints filed under the two deposit-account product labels between 1 March 2012 and 27 November 2026. That count is the same in the raw selection, the staging layer, the curated layer, the database and the dashboard aggregates."
  ),
  p(
    "The analysis answers five questions that were written down before any result existed. Yearly volume rose from 13,388 complaints in 2013 to 84,195 in 2025, and checking accounts hold 79.1% of all complaints. The largest issue group, account opening, closing or management, holds 41.9%. Per 100,000 residents the District of Columbia has the highest rate in 2025 (64.6) although it is 33rd by count. Companies closed 76.7% of complaints with an explanation, and 98.78% of responses were timely. The five largest company labels hold 46.8% of the volume."
  ),
  p(
    "These results describe complaints that were filed, not the experience of all customers. Complaint counts are not a ranking of company quality, the harmonised issue groups are the team's own judgement, and rates use residents, not bank customers. Three operating paths were not demonstrated on the real system: the download of the archive over HTTP, a scheduler cycle after a real 12-hour wait, and a run on a second machine."
  ),
];

const s1 = [
  h1("Introduction and Project Objectives"),
  p(
    "Checking and savings accounts are the financial product that most households use every day. When something goes wrong with one, a consumer in the United States can complain to the CFPB, which forwards the complaint to the company and publishes the record. The published database is large, public and updated daily, but it is not ready for analysis: the full archive is a 5.9 GB CSV file, the product and issue labels changed in April 2017 [5], and records keep changing for weeks after they are published."
  ),
  p(
    "The intended user is a policy analyst or an operations manager of a public-interest organisation. This person does not write code. The platform should let this user see what consumers complain about in deposit accounts, how the pattern changes and how companies respond, and it should say clearly what the records cannot show."
  ),
  label(
    "Project objectives",
    "(1) Load the official historical archive in a reproducible way and keep the source bytes unchanged. (2) Collect updates from the CFPB API on a schedule so that repeated runs never inflate a count. (3) Validate, harmonise and deduplicate the records with Spark, and block publication when a quality rule fails. (4) Serve the curated records and dashboard-ready aggregates from MongoDB with indexes that match the real filters. (5) Answer five analytical questions with measures whose denominators are stated. (6) Present the results in a dashboard that shows data freshness and limitations. (7) Make the whole system testable and reproducible by another person."
  ),
  label(
    "Analytical questions",
    "Q1: how has the monthly number of complaints changed since March 2012, and how is it split by sub-product? Q2: which issue groups hold the largest share, and how did the mix change across the taxonomy change of April 2017? Q3: how do states compare per 100,000 residents instead of by raw count? Q4: how are company responses distributed, and what share is timely? Q5: how concentrated is complaint volume among companies, and does the issue mix differ by submission channel and consumer tag? Q1 and Q2 were declared in advance as the two questions answered live on the dashboard."
  ),
  label(
    "Scope",
    "Included: every complaint whose `Product` label is exactly `Checking or savings account` (417,030 rows) or `Bank account or service`, the label used before April 2017 (86,198 rows). The filter is an exact label match and never a date split, because both labels occur on 21 and 22 April 2017. The reporting period is 1 March 2012 to 27 November 2026. Excluded: adjacent products such as prepaid cards and money transfers, real-time streaming, predictive models and text analysis of complaint narratives, as the brief requires [11]. One contextual source is added: US Census Bureau state population estimates, used only for rates per 100,000 residents."
  ),
];

const s2 = [
  h1("Data Sources and Collection"),
  p(
    "The single source of complaints is the CFPB Consumer Complaint Database [1]. It is in the public domain. Each record is one complaint with 15 published fields [4], the same in the archive and in the API: identifier, two dates, product, sub-product, issue, sub-issue, company, company response, public response, timely flag, state, ZIP code, submission channel and tags. The platform uses all of them. The CFPB no longer publishes complaint narratives."
  ),
  table(
    "Table 1 The extract used in this report",
    [3000, 6792],
    ["Item", "Value and evidence"],
    [
      ["Historical archive", "`complaints.csv.zip` [2], stored on 28 November 2026: 373,082,280 bytes, 5,922,091,985 bytes extracted, 19,514,116 rows, SHA-256 `3198e6ae...561cbe` (`docs/evidence/full_load_manifest.json`)"],
      ["Rows in scope", "503,228 (2.58% of the archive): 417,030 current label, 86,198 legacy label"],
      ["Period", "`date_received` from 2012-03-01 to 2026-11-27"],
      ["API collections", "Three runs of the CFPB search API [3] on 28 and 29 November 2026: 392, 392 and 15,088 records (15,872 rows)"],
      ["Contextual source", "US Census Bureau state population estimates 2012 to 2025 [6], 52 areas by 14 years, joined on the two-letter state code and the year. Public domain. Checked on retrieval: 52 areas for every year, no duplicate key, every value positive, and the 2020 total equal to the published Census count (`config/reference/SOURCE.md`)"],
    ]
  ),
  label(
    "Initial collection",
    "The historical load streams the archive into the raw layer of the MinIO bucket under `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/`, together with its extracted CSV and a manifest that holds the source URL, the ingestion time, the size, the SHA-256 checksum and the record count. The raw layer keeps the whole archive, not only the rows in scope, so the count that Spark reads later can be checked against the manifest. The load took 335.8 seconds."
  ),
  label(
    "Periodic updates",
    "A scheduler container runs the collector every 12 hours; a manual command runs the same code. The API has no filter for records updated since a date, and published records change later (a response that is in progress becomes a closed one). Each run therefore reads again the 60 days before the stored high-water mark, up to the current day. The window is split into sub-windows of at most 31 days, read in pages of 1,000 records with the `search_after` cursor, with at least 1.5 seconds between requests. The date field used is `date_received`, the only field the API can both filter and sort on."
  ),
  label(
    "Duplicate prevention",
    "Duplicates are prevented at four points. An archive that is already the newest one in the raw layer (same SHA-256 checksum) is not stored again: a second run of the same command ended in 8.7 seconds with nothing written. The overlap of the API windows produces repeated records on purpose, and the curation keeps exactly one version per complaint ID: the version ingested last, then the API version over the archive version, then the greatest content hash, so that the result does not depend on the order of reading. The high-water mark moves only forwards and only after a run succeeded completely. Finally, the MongoDB load writes each complaint with its complaint ID as the primary key, so a repeated load updates and never adds."
  ),
  p(
    "This was checked on the real data. The 15,872 rows collected from the API were all exact duplicates of archive rows, and the curated count stayed at 503,228 (Table 4). The same nine-day window was collected twice: 392 records each time, and the second load inserted or updated no document (evidence B4)."
  ),
  label(
    "Collection errors",
    "A timeout, a connection error or a response with status 429, 424 or 5xx is tried again with an increasing delay, at most five times, and a `Retry-After` header is respected up to 120 seconds. Other client errors stop the run at once. A response with zero hits is stored like any other page, and a run that collected no record ends with the status `success_empty`, which is different from `failed`. When a request still fails after the retries, the run is recorded as `failed`, the pages already received are kept, the high-water mark does not move and the curation ignores the run. The body of every page received is written to the raw layer before it is parsed."
  ),
  label(
    "Record of each run",
    "Each run writes a manifest next to its raw pages (evidence B3) with the run ID, start and end times, the endpoint, the request parameters, the date window, the pages read, the status, the number of retries, the paths of the raw objects and the record counts. The run also appears in the `pipeline_runs` collection of MongoDB."
  ),
  label(
    "Limits of the source and responsible use",
    "The database holds published complaints, not all customers or all problems. Publication lag at the source keeps the most recent weeks thin, and they are revised upwards later. A change to a record older than the 60-day overlap is not seen by the collector; the documented way to pick it up is a new historical load, since the archive is rebuilt daily at the source. The platform shows aggregates only and never an individual complaint, and it does not rank companies by quality."
  ),
];

const s3 = [
  h1("System Architecture and Tools"),
  p(
    "Figure 1 shows the route of the data. Two public CFPB endpoints feed a Python collector. The collector writes the original bytes to MinIO. Spark reads the raw layer, applies every business rule and publishes curated Parquet files and four aggregates back to MinIO, but only when the quality gate passes. A loader copies the published dataset into MongoDB. The analysis script and the dashboard read MongoDB only."
  ),
  fig("build/assets/architecture.png", "Figure 1 Architecture of the platform: collection, raw storage, Spark processing, MongoDB serving, analysis and dashboard"),
  p(
    "Each component has one responsibility and a clear limit. The collector fetches and stores bytes and never filters them. The processing module holds all the rules and never talks to MongoDB or to the CFPB. The database module copies what the curation published and applies no rule of its own. The dashboard presents aggregates and never reads the data lake, that is, the layers stored in MinIO. An orchestrator script orders the steps and records each run."
  ),
  table(
    "Table 2 Components, versions and reasons",
    [1850, 2500, 5442],
    ["Function", "Tool and version", "Why it was chosen"],
    [
      ["Collection", "Python 3.12 with requests 2.34.2, tenacity 9.2.1, boto3 1.44.13, APScheduler 3.11.3", "The brief allows Python or Apache NiFi. The cursor chaining, the validation of each window and the forward-only mark are easier to test as code. NiFi would add a second JVM service inside 8 GB of memory"],
      ["Raw, staging and curated storage", "MinIO [9], image `pgsty/minio` release 2026-08-04", "Required by the brief. It gives Spark, boto3 and pyarrow the same S3 interface. The upstream image is no longer on Docker Hub, so the maintained community build is pinned"],
      ["Processing", "Apache Spark [7] (PySpark 4.0.5, Hadoop client 3.4.1, Java 17) in local mode", "Required by the brief. It streams the 5.9 GB CSV in about 90 tasks of 64 MB. A master with workers on one laptop would spend memory on JVM overhead without adding parallelism"],
      ["Serving", "MongoDB [8] 8.0.38 with pymongo 4.20.2 and pyarrow 26.0.1", "Required by the brief. Aggregates built in advance answer a dashboard filter in milliseconds. The loader reads Parquet directly and needs no Spark session"],
      ["Analysis", "pandas 2.3.3, matplotlib 3.11.2, plotly 7.2.0", "One script computes every table and figure from MongoDB and fails if a table does not sum to the curated row count"],
      ["Dashboard", "Streamlit [10] 1.67.0", "Required by the brief. It reads only the serving layer, so it runs in the small image without a JVM"],
      ["Operations", "Docker Compose, GitHub Actions, pytest 9.2.0, ruff 0.17.6", "One command starts the services. Jobs and tests, the scheduler and the dashboard are optional profiles, so memory in use matches what is running"],
    ]
  ),
  label(
    "Hardware and execution environment",
    "The platform was built and run on one laptop: an MSI GP66 with an Intel Core i7-11800H processor and 16 GB of memory, Windows 11 Home and Docker Desktop with 8 GB of memory given to Docker. One consequence is an operating rule: only one Spark job runs at a time, because two Spark containers of 5 GB do not fit in 8 GB. Every Python dependency and image tag is pinned."
  ),
];

const s4 = [
  h1("Data Storage and Processing"),
  p("Table 3 lists the storage layers; the processing steps follow."),
  table(
    "Table 3 Storage layers",
    [1500, 4300, 3992],
    ["Layer", "Content and format", "Rule"],
    [
      ["Raw (MinIO)", "The archive as downloaded, its extracted CSV, every API response as JSON and one JSON manifest per run. 19,514,116 rows", "Never modified and never overwritten"],
      ["Staging (MinIO)", "The 503,228 rows in scope of one archive as Parquet, 15 text columns, values untouched. 8.3 MB", "A cache, rebuilt from raw when the archive changes"],
      ["Curated (MinIO)", "One typed and validated row per complaint, 41 columns, Parquet in 177 partitions by year and month (46.6 MB), and four aggregates", "Rewritten completely by each curation; valid only when the pointer file `_CURRENT.json` exists"],
      ["Quality (MinIO)", "The quality report and the rejected rows of every curation run, including failed runs", "Added per run ID, never replaced"],
      ["Serving (MongoDB)", "`complaints` (503,228 documents), `agg_monthly_cube` (167,403 documents), `agg_issue_monthly`, `agg_company_monthly`, `agg_state_summary`, the run log and the freshness record", "Can be deleted: one command rebuilds it from the lake"],
    ]
  ),
  label(
    "Identifiers",
    "The CFPB complaint ID identifies a record in every layer and is the `_id` of the MongoDB document, stored as a 64-bit integer. Each curated row also carries a `record_hash` computed over the 15 normalised source fields and, as separate lineage columns, the source system (`full_csv` or `api`), the lake key of the object it was read from and the ID of the ingestion run. A timestamp from the API is reduced to its date before hashing, so the archive row and the API record of an unchanged complaint give the same hash; this held for 15,872 of 15,872 API rows."
  ),
  label(
    "Processing steps",
    "The first Spark job reads the CSV with an explicit schema and stops if the header differs from the 15 expected names. It counts every row, compares the count with the manifest and keeps the rows in scope. The second job, the curation, reads the staging data and the API pages of successful runs into one common schema and then applies the rules in a fixed order: trim text and turn empty tokens into nulls; parse dates strictly; reject a row with a missing or non-numeric complaint ID, a missing or unparseable received date, a date in the future or a date before the CFPB opened on 21 July 2011; derive the year, the month and the year-month; compute the days from receipt to referral and flag negative intervals and missing dates; turn the timely flag into a true, false or null value; classify the state and the ZIP code; map the source labels to harmonised sub-products and issue groups while keeping the source labels beside them; deduplicate by complaint ID; and build the four aggregates."
  ),
  label(
    "Harmonisation across April 2017",
    "The legacy product had five issues and no sub-issue; the current product has a different issue list with sub-issues. A configuration file, `config/taxonomy_mapping.yaml`, maps 228 of the 229 real label combinations (evidence B11) to six issue groups and to harmonised sub-products. The remaining combination, five rows with an empty issue, is left unmapped. The CFPB publishes no crosswalk between its two taxonomies, so this mapping is the team's analytical judgement. It is documented line by line in `docs/taxonomy-mapping.md`, and a null sub-issue on a legacy row is counted as not applicable, not as missing."
  ),
  label(
    "Quality gate and publication",
    "Thirteen checks run on every curation, with thresholds kept in one versioned file. Six can stop the run: a duplicate curated ID, a null ID, a null received date, a reconciliation that does not balance, an empty dataset, or more than 0.5% of rows rejected. Seven only warn, for example a missing state or ZIP code. When a stopping check fails, the job writes its report and the rejected rows, exits with code 2 and leaves the previous dataset and its pointer untouched; the orchestrator does not run the MongoDB load. When the gate passes, the job deletes the pointer, replaces the published files and writes the pointer last, so that the presence of the pointer means that the dataset is complete."
  ),
  label(
    "How the tools work together",
    "The loader reads the pointer first and refuses a dataset that is missing, empty or different in row count. It writes the aggregates to temporary collections and renames them in one atomic step each. For complaints it compares the stored hash of each document with the new one and writes only the difference, so a repeated load of 503,228 unchanged rows wrote 0 documents in 20 to 51 seconds, against 142 to 198 seconds for the first load. After loading it requires that the Parquet rows, the `complaints` documents and the sum of the monthly cube are equal. Fourteen indexes are defined, most of them for the real filters of the dashboard, and ten named aggregation queries are documented in `database/example_queries.md`. A full run from the local archive to the dashboard takes about 13 minutes."
  ),
];

const sourceNote = (tables) =>
  `Source: MongoDB serving layer, curation run \`20261129T001120Z-3e1fc78a\`, complaints received 2012-03-01 to 2026-11-27; tables ${tables} in \`analytics/outputs/tables/\`.`;

const s5 = [
  h1("Analysis and Findings"),
  p(
    "The five questions, their measures and their limitations were written before the analysis script existed, as `docs/analysis/questions.md` records. One command, `python -m analytics.analysis`, computes every number below from MongoDB and writes the tables, the figures and a report. It runs 19 reconciliation checks and fails if a table that covers all complaints does not sum to 503,228; all 19 passed. The latest month, November 2026, is incomplete: it stays in the tables with a flag and is left out of trend lines and changes. The complete calendar years are 2013 to 2025."
  ),

  h2("Question 1: volume over time and by sub-product"),
  label("Analytical question", "How has the monthly number of checking and savings complaints changed since March 2012, and how is that volume split across sub-products?"),
  label(
    "Method and measure",
    "Count of curated complaints per month of `date_received` and per harmonised sub-product, from `agg_monthly_cube`. The share of a sub-product is its count divided by all complaints of the same period. The yearly change compares two complete calendar years. Period: March 2012 to October 2026."
  ),
  fig("../analytics/outputs/figures/q1_monthly_volume.png", "Figure 2 Complaints received per month, March 2012 to October 2026, with the trailing 12-month mean. " + sourceNote("q1_*")),
  label(
    "Finding and interpretation",
    "Yearly volume (Figure 2) rose from 13,388 complaints in 2013 to 84,195 in 2025, which is 6.3 times the 2013 level. The growth is not regular: volume fell by 9.7% in 2017 and grew by 59.4% in 2025. Checking accounts hold 397,862 complaints (79.1%), other banking products 56,531 (11.2%), savings accounts 36,458 (7.2%) and certificates of deposit 11,652 (2.3%); the other 725 are legacy check-cashing complaints or have no sub-product. The share of checking accounts rose from 76.5% in 2013 to 83.4% in 2025. It does not show that problems became more frequent, because more people may simply be filing, and no cause is claimed for any rise or fall."
  ),

  h2("Question 2: issue mix across the taxonomy change"),
  label("Analytical question", "Which harmonised issue groups hold the largest share of complaints, and how did the mix differ between the legacy taxonomy (the product label used until April 2017) and the current one?"),
  label(
    "Method and measure",
    "Count and share per harmonised issue group, over the whole period and within each taxonomy era. The change is the share in the current era minus the share in the legacy era, in percentage points. The denominators are the 86,198 legacy complaints and the 417,030 current complaints. The two label sets were aligned with the documented mapping of section 4."
  ),
  fig("../analytics/outputs/figures/q2_issue_mix_by_era.png", "Figure 3 Issue mix under the legacy and the current taxonomy, share of each era. " + sourceNote("q2_*")),
  label(
    "Finding and interpretation",
    "Account opening, closing or management is the largest group (Figure 3) with 211,065 complaints (41.9%), followed by deposits and withdrawals with 118,374 (23.5%), payments and third-party charges with 69,448 (13.8%), debit or ATM card with 58,239 (11.6%) and low funds or overdraft with 43,290 (8.6%). The sixth group, credit-reporting labels filed under a bank product, holds 2,807 (0.6%), and 5 rows are unmapped. Between the two eras the share of payments rose by 6.3 points (8.6% to 14.9%) and the share of card issues by 5.4 points, while low funds or overdraft fell by 6.2 points (13.7% to 7.5%) and deposits and withdrawals by 3.6 points. Sub-issues exist only in the current taxonomy, so they are not compared across eras. Among its 417,030 complaints the most frequent sub-issues are deposits and withdrawals (86,981, 20.9%) and problems using a debit or ATM card (52,095, 12.5%), both under the issue managing an account, and unauthorised transactions charged by another company (38,520, 9.2%). The shift between eras must be read with care: it can come from the form itself, which offered a new list of issues in 2017, and it is not evidence that the experience of consumers changed."
  ),

  h2("Question 3: states per 100,000 residents"),
  label("Analytical question", "How do states compare when complaint volume is expressed per 100,000 residents, and how much does the order change against the raw count?"),
  label(
    "Method and measure",
    "Complaints of calendar year 2025 per state divided by the Census Bureau resident population estimate of 1 July 2025, times 100,000. The 50 states, the District of Columbia and Puerto Rico have an estimate. The unit is complaints per 100,000 residents per year."
  ),
  fig("../analytics/outputs/figures/q3_count_vs_rate.png", "Figure 4 Raw count against rate per 100,000 residents by state, complaints received in calendar year 2025. Source: MongoDB serving layer, curation run 20261129T001120Z-3e1fc78a; tables q3_* in analytics/outputs/tables/."),
  label(
    "Finding and interpretation",
    "By count (Figure 4), California (10,781), Texas (8,465), Florida (8,256), New York (6,347) and Georgia (5,046) lead and together hold 46.2% of the 84,195 complaints of 2025. By rate the order changes: the District of Columbia is first with 64.6 per 100,000 residents although it is 33rd by count, followed by Georgia (44.6), Nevada (37.5), Maryland (35.3) and Florida (35.2). The combined rate of all rated areas is 24.2. Only five of the ten areas with the most complaints are also among the ten highest rates. In 2025, 727 complaints had a missing or invalid state and 104 came from areas without an estimate; they are counted separately and not dropped. The denominator is residents, not account holders, so this is not a rate per customer, and a higher rate may reflect more awareness of the CFPB. Rates of small populations are unstable."
  ),

  h2("Question 4: company responses and timeliness"),
  label("Analytical question", "How are company responses distributed across the response categories, and what share of complaints received a timely response?"),
  label(
    "Method and measure",
    "Share of each response category among all complaints, overall and per year. The timely share is the number of complaints flagged Yes divided by those flagged Yes or No; complaints without a valid flag are excluded from the denominator and counted separately. For context, the mean number of days from receipt by the CFPB to referral to the company is given."
  ),
  fig("../analytics/outputs/figures/q4_responses_by_year.png", "Figure 5 Company response categories by year, share of the complaints of each year (2012 and 2026 are incomplete years). " + sourceNote("q4_*")),
  label(
    "Finding and interpretation",
    "Of all complaints (Figure 5), 385,917 (76.7%) were closed with an explanation, 79,608 (15.8%) with monetary relief and 26,948 (5.4%) with non-monetary relief; 4,813 (1.0%), all received in 2026, are still in progress. The share closed with monetary relief fell from 24.9% in 2013 to 10.6% in 2025 while its count rose from 3,333 to 8,907. A response was timely for 497,103 of 503,228 complaints (98.78%); every complaint has a valid flag. The CFPB referred a complaint to the company after 1.65 days on average (502,828 complaints with a valid interval; 400 negative intervals are excluded and reported, and no referral date is missing). Timely means that the company answered within the CFPB deadline. It says nothing about the satisfaction of the consumer, and the referral interval is the CFPB's own delay, not the time a company took to resolve a complaint."
  ),

  h2("Question 5: concentration, channels and tags"),
  label("Analytical question", "How concentrated is complaint volume among companies, and do the submission channel and the consumer tags show a different issue mix from complaints overall?"),
  label(
    "Method and measure",
    "Share of total complaint volume held by the 1, 5, 10 and 20 company labels with the most complaints, and the Herfindahl-Hirschman index of complaint volume (0 to 10,000). For channels and tags, a dissimilarity index: half the sum of the absolute differences between the issue shares of the group and the overall issue shares (0 means identical, 1 means no overlap)."
  ),
  fig("../analytics/outputs/figures/q5_concentration_by_year.png", "Figure 6 Concentration of complaint volume among company labels by year (2012 and 2026 are incomplete years). " + sourceNote("q5_*")),
  label(
    "Finding and interpretation",
    "The CFPB recorded 1,224 company labels (Figure 6) with at least one complaint; six of them account for half of all complaints. The largest label holds 12.7% of the volume, the five largest 46.8% and the ten largest 64.3%; the index is 598. Complaints arrive mostly through the web (364,190, 72.4%), then by referral (17.1%) and by phone (8.5%). The issue mix of the five main channels is between 0.033 and 0.122 away from the overall mix, so the channels differ only moderately. Complaints tagged Older American mention low funds or overdraft less often (4.9% against 8.6% overall), and those tagged Servicemember more often (11.4%). The concentration is consistent with the size of the largest banks, which the data cannot confirm: the CFPB publishes no number of customers per company, so these shares are not a ranking of quality. The dashboard can list companies by volume but never presents this as a quality ranking."
  ),

  label(
    "Findings and assumptions",
    "The counts, shares and rates above are findings: each one is reproduced by a script and reconciled with the curated row count. Three things are assumptions or judgements and are stated as such: the six issue groups, the use of resident population as a denominator, and the treatment of a company label as one company although subsidiaries and renamed companies appear under separate labels."
  ),
];

const s6 = [
  h1("Dashboard and Visualisation"),
  p(
    "The dashboard is made for the analyst or manager of section 1. It supports three decisions: where to look first, whether a pattern is recent or old, and whether a figure can be trusted today. It has six pages; Figure 7 shows the first one."
  ),
  p(
    "A sidebar holds the filters: first month, last month, sub-product, state, submission channel and issue group. The selection follows the user from page to page. Counts are shown with their share and denominator, and rates with their unit. A badge states the date of the latest complaint and the time of the latest refresh, and it turns into a warning when the latest complaint is older than seven days."
  ),
  fig("build/assets/dashboard_overview.png", "Figure 7 Dashboard overview: headline indicators, monthly trend with the April 2017 marker and the split by sub-product, whole period (captured on 1 December 2026, from a later curation run with the same 503,228 complaints)", 5.4, 6.2),
  label(
    "User journey",
    "An analyst wants to know where complaints about deposit accounts were most frequent in 2025. In the sidebar the analyst sets the first month to January 2025 and the last month to December 2025 and opens the Geography page (Figure 8). The tiles show 84,195 complaints in the selection, 83,275 of them (98.9%) from the 50 states and the District of Columbia, 727 with a missing or invalid state, and a rate of 24.2 complaints per 100,000 residents per year over all areas with a population estimate. The map and the bar chart show the highest rate in the District of Columbia, 64.6, from only 448 complaints. Switching the measure to the raw count puts California first. The analyst concludes that large states lead by count because of their population, and that the District of Columbia, Georgia and Nevada deserve a closer look. The note under the chart reminds the analyst that the denominator is residents, not bank customers. These values equal those of the saved analysis for question 3."
  ),
  fig("build/assets/dashboard_geography_2025.png", "Figure 8 Geography page with the period January to December 2025 selected (captured on 1 December 2026; the stack was then serving a later curation run, with the same 503,228 complaints)", 5.4, 6.2),
  label(
    "Design choices",
    "Trends are lines and compositions are stacked bars by year, because the user compares over time. By default the state map is a grid of equal tiles, one per state, so that small states stay visible and no internet connection is needed. The issue page lists the sub-issues of the current taxonomy. April 2017 is marked on the monthly series and on the issue-mix chart. Incomplete years carry an asterisk, and the incomplete latest month is never drawn on a trend line. Axes and titles state the measure and the unit. An empty selection or an unreachable database gives a clear message. The company section shows shares of volume in alphabetical order or by volume, with the caveat beside it, and never a quality ranking. The measures come from the same module as the analysis, so both agree."
  ),
];

const s7 = [
  h1("Testing and Evaluation"),
  p(
    "The suite holds 821 automated tests: 721 unit tests that need no service, 97 integration tests against real MinIO and MongoDB, and 3 end-to-end tests. The whole suite passed on 29 November 2026 in 9 minutes 42 seconds. Tests cannot touch real data: the test settings force a test bucket and a test database. No test calls the CFPB API. GitHub Actions runs the lint, unit and integration jobs on every push, and the first run was green."
  ),
  table(
    "Table 4 Checks of the complete pipeline and their actual outcomes",
    [2500, 5892, 1400],
    ["What was checked", "Actual outcome", "Evidence (Appendix B)"],
    [
      ["Ingestion is complete", "Rows counted while streaming equal rows read by Spark: 19,514,116", "B1, B2"],
      ["Count reconciliation", "519,100 inputs in scope (503,228 archive and 15,872 API) minus 0 rejected minus 15,872 exact duplicates equals 503,228 curated rows; difference 0 (Table B1)", "B6"],
      ["Layers agree", "Raw in scope, staging, curated, `complaints` and the sum of the monthly cube are all 503,228", "B7"],
      ["Duplicate handling", "0 duplicate curated IDs; the same window collected twice wrote 0 documents the second time", "B4"],
      ["Quality gate", "13 checks: 12 pass, 1 warning (one unmapped label combination, 5 rows); status `warn`", "B6"],
      ["Field coverage and freshness", "State missing for 2.09% of rows and ZIP code for 0.14%; sub-issue not applicable on 86,454 rows; latest complaint 27 November 2026, serving layer refreshed 29 November 2026", "B6, B7"],
      ["Known bad records", "17 synthetic rows: 1 out of scope, 6 rejected with the expected reason, 2 duplicates removed, 8 curated; the gate blocks the file (37.5% rejected)", "B14"],
      ["Calculations", "19 of 19 reconciliation checks of the analysis passed", "B12"],
      ["Dashboard agrees with stored results", "Page tests compare the indicators with the analysis measures and the curated row count; the user journey of section 6 gives the values of question 3", "B13, B17"],
      ["Indexes", "State and period count: 409.2 ms with a collection scan, 8.07 ms with the index (same data, same query; Table B2)", "B9"],
      ["End to end on the sample", "Run by hand on 28 November 2026: 4,430 raw rows, 3,926 staged, 3,926 curated, 3,926 loaded; exit 0 in 172 seconds. Since automated as the end-to-end test", "B13"],
    ]
  ),
  p(
    "The index benchmark runs twelve queries with and without the indexes on the same data and records the plan of each. Nine are clearly faster with an index and three show no meaningful gain: a query on the dominant response category over a recent period still reads 246,826 documents with the index (574 ms without, 415 ms with), and two queries on small aggregates stay within noise (9.05 ms without against 6.61 ms with, and 32.11 ms against 24.43 ms). Statement coverage, measured on 28 November 2026, was between 87% and 98.7% for the packages measured; the dashboard was not yet included."
  ),
  p(
    "Twenty-six defects and incidents were found during the build and are recorded with their cause in `docs/defects-log.md` (evidence B15): 19 are fixed, 6 are mitigated and 1 is open. Examples: the live API ignores the page offset parameter, so pagination had to use the cursor; two Spark containers at the same time crashed the Docker engine; and a replay of an old window could have become the high-water mark."
  ),
  label(
    "What the evaluation does not cover",
    "Four things were not demonstrated, and the repository says so. The archive was loaded from a local copy of the official file (same size as the published one, checked by a header request), so the real download over HTTP was tested with simulated responses only. One scheduler cycle was observed, started at once; none was observed after a real wait of 12 hours. The sample pipeline was run from an empty environment on the development laptop only, not yet by a second person on another machine. The real data produced no rejected row and no conflicting duplicate, so these paths are proved on the test file and on the sample only. Timings come from one shared laptop and are orders of magnitude."
  ),
];

const s8 = [
  h1("Conclusion and Learning Outcomes"),
  p(
    "The seven objectives of section 1 are met within the limits stated in section 7. The source is kept unchanged with its checksum, a replay did not change any count, a quality gate decides what is published, the effect of the indexes was measured, and the dashboard states its scope, its freshness and its limits."
  ),
  p(
    "The analytical answers are these. Complaints about deposit accounts grew more than sixfold between 2013 and 2025, and four out of five concern checking accounts. Managing, opening and closing an account is the main subject in both taxonomy eras, while payments gained share and overdraft lost share. The states with the most complaints are the most populous ones; the rate per resident points to the District of Columbia, Georgia and Nevada. Companies close three complaints out of four with an explanation and almost always answer on time. Six company labels account for half of the volume. Two limitations matter most for the user: complaints are not a sample of customers, and counts cannot rank companies."
  ),
  label(
    "Learning outcomes",
    "The group learned that most of the work of a data platform is at the boundaries between tools. Object storage has no atomic rename of a folder, so a pointer written last was needed to tell a complete dataset from one in progress. Idempotence has to be designed: a stable identifier, a content hash and a deterministic rule for conflicts are what make a replay harmless. The memory limit of 8 GB decided the Spark mode, the number of containers and one operating rule. The group also learned to fix thresholds and questions before looking at results, and to reconcile every table with one known total. On the team process, one written contract between the modules and integration on the sample before the full data made the parts fit; committing through one account, however, hides individual work in the Git history (Appendix C)."
  ),
  label(
    "Future improvements",
    "The first priority is to close the three open demonstrations: a real download of the archive by the collector, a scheduler cycle observed after 12 hours, and a full run by a second member on another machine. The second is a periodic reconciliation job that reloads the daily archive, because the 60-day overlap cannot see a late change to an older record. The third, if the scope grew to all products, is a table format with merge support such as Apache Iceberg, since a full rewrite of 19.5 million rows on every cycle would no longer be cheap."
  ),
];

const references = [
  h1("References", false),
  p("[1] Consumer Financial Protection Bureau. Consumer Complaint Database. https://www.consumerfinance.gov/data-research/consumer-complaints/ (accessed 28 November 2026)."),
  p("[2] Consumer Financial Protection Bureau. Consumer Complaint Database, full CSV archive. https://files.consumerfinance.gov/ccdb/complaints.csv.zip (file retrieved 28 November 2026)."),
  p("[3] Consumer Financial Protection Bureau. Consumer Complaint Database API documentation. https://cfpb.github.io/api/ccdb/ (accessed 1 December 2026)."),
  p("[4] Consumer Financial Protection Bureau. Consumer Complaint Database field reference. https://cfpb.github.io/api/ccdb/fields.html (accessed 1 December 2026)."),
  p("[5] Consumer Financial Protection Bureau. Consumer Complaint Database release notes. https://cfpb.github.io/api/ccdb/release-notes.html (accessed 1 December 2026)."),
  p("[6] US Census Bureau, Population Estimates Program. State population totals, Vintage 2020 (years 2012 to 2019) and Vintage 2025 (years 2020 to 2025). https://www2.census.gov/programs-surveys/popest/datasets/ (files retrieved 28 November 2026)."),
  p("[7] Apache Software Foundation. Apache Spark documentation. https://spark.apache.org/docs/latest/ (accessed 1 December 2026)."),
  p("[8] MongoDB, Inc. MongoDB Manual. https://www.mongodb.com/docs/manual/ (accessed 1 December 2026)."),
  p("[9] MinIO, Inc. MinIO object storage. https://min.io/ (accessed 1 December 2026)."),
  p("[10] Snowflake Inc. Streamlit documentation. https://docs.streamlit.io/ (accessed 1 December 2026)."),
  p("[11] Y. Taher. 020IABDM2 Big Data Frameworks, class project brief: Public Banking Complaints Data Platform, version 2. Saint Joseph University of Beirut, 2026."),
  p(`[12] Group 11. CFPB Banking Complaints Data Platform, source repository. ${REPO} (release v1.0.0, 29 November 2026).`),
];

const appendixA = [
  h1("Appendix A Technical and Reproduction Guide", false),
  label(
    "Repository and submitted version",
    `${REPO} [12]. The platform is release \`v1.0.0\` (commit \`447790f\`, 29 November 2026). Later commits on the branch \`main\` change the documentation, the review-owner file and the presentation, and add this report; no code of the platform changed after the release.`
  ),
  label(
    "Prerequisites",
    "Docker Desktop, or Docker Engine with Compose v2, with 8 GB of memory given to Docker; about 25 GB of free disk for the full load; Windows 11 with PowerShell, or Linux or macOS with `make` (the `make` path was checked with dry runs only). No local Python is needed. Internet access is needed for the image build, the archive and the incremental collection. Versions are pinned in `requirements/`, `docker/Dockerfile` and `docker-compose.yml`; the main ones are in Table 2."
  ),
  label(
    "Data selection",
    "`Product` equal to `Checking or savings account` or `Bank account or service` (`config/scope.yaml`), exact and case-sensitive, with no date filter. The historical label is `Bank account or service`, used until April 2017. Extract: the archive stored on 28 November 2026 (Table 1). Because the archive is rebuilt daily, a later load gives slightly higher counts for recent months."
  ),
  label(
    "Data dictionary",
    "`docs/data-dictionary.md` describes the 41 curated columns and every measure with its type and unit. `database/schema.md` describes the MongoDB documents and the choice of date type (BSON dates at 00:00 UTC). `docs/taxonomy-mapping.md` holds the label mapping. `data/sample/curated_sample.csv` holds 200 curated rows as an example."
  ),
  label(
    "Configuration",
    "Copy `.env.example` to `.env` and replace the two placeholder MinIO credentials. No credential is stored in the repository. The rules are in `config/scope.yaml`, `config/taxonomy_mapping.yaml` and `config/quality_thresholds.yaml`; the schedule is the variable `COLLECT_EVERY_HOURS` (12 by default)."
  ),
  label("Execution steps", "On Windows, from the root of the repository. On Linux or macOS use `make <task>` and pass an option as `ARGS`, for example `make status ARGS=\"--pretty\"`:"),
  { t: "code", lines: [
    "Copy-Item .env.example .env",
    ".\\scripts\\tasks.ps1 build         # two images",
    ".\\scripts\\tasks.ps1 up            # MinIO and MongoDB",
    ".\\scripts\\tasks.ps1 historical    # archive to raw, stage, curate, load",
    ".\\scripts\\tasks.ps1 incremental   # API collection, curate, load",
    ".\\scripts\\tasks.ps1 analysis      # five questions into analytics/outputs",
    ".\\scripts\\tasks.ps1 dashboard     # http://localhost:8501",
    ".\\scripts\\tasks.ps1 status --pretty   # row counts of every layer",
    ".\\scripts\\tasks.ps1 test          # the whole test suite",
  ] },
  p(
    "For a run of a few minutes without any download (172 seconds on the development laptop), use `historical --sample` on an empty stack: it processes the 4,430 real rows of `data/sample/` and must end with 3,926 curated and 3,926 loaded rows. Run only one pipeline job or test run at a time. Recovery and troubleshooting are in `docs/operating-guide.md`."
  ),
  label(
    "Reproducing the results",
    "After the full load, `analysis` writes `analytics/outputs/analysis_report.md`, the tables in `analytics/outputs/tables/` and the figures in `analytics/outputs/figures/`. Figures 2 to 6 of this report are `q1_monthly_volume.png`, `q2_issue_mix_by_era.png`, `q3_count_vs_rate.png`, `q4_responses_by_year.png` and `q5_concentration_by_year.png`. Table 4 is reproduced by `status --pretty`, by the quality report of the curation and by `python -m database.benchmark_indexes`. Figure 8 is the Geography page of the dashboard with the period January to December 2025."
  ),
];

const appendixB = [
  h1("Appendix B Supporting Evidence", false),
  p("All files are in the repository; paths are relative to its root. Table 4 and the text refer to these items by their ID."),
  {
    t: "table",
    caption: null,
    widths: [900, 3900, 4992],
    head: ["ID", "Description", "File or location"],
    rows: [
      ["B1", "Manifest of the historical load: source URL, size, SHA-256, 19,514,116 rows, 335.8 s (sections 2 and 7)", "`docs/evidence/full_load_manifest.json`"],
      ["B2", "Staging manifest: rows read and 503,228 rows kept, 138.9 s (section 4)", "`docs/evidence/stage_manifest.json`"],
      ["B3", "Ingestion log of one bounded API run: window, pages, status, 392 records (section 2)", "`docs/evidence/incremental_run_manifest.json`"],
      ["B4", "Replay of the same window: no document inserted or updated (sections 2 and 7)", "`docs/evidence/incremental_replay_manifest.json`"],
      ["B5", "Log of one scheduler cycle over the 60-day overlap, 15,088 records (section 2)", "`docs/evidence/scheduler_cycle.log`"],
      ["B6", "Quality report of the curation of 29 November 2026: 13 checks, completeness, validity, record reconciliation (sections 4 and 7)", "`docs/evidence/quality_report.json`, `docs/data-quality.md`"],
      ["B7", "Row counts of every layer side by side (section 7)", "`docs/evidence/pipeline_status.json`"],
      ["B8", "Pointer of the published curated dataset (section 4)", "`docs/evidence/curated_pointer.json`"],
      ["B9", "Index benchmark: plans and timings of twelve queries before and after indexing (section 7)", "`docs/evidence/index_benchmark.md`, `index_benchmark.json`"],
      ["B10", "Timings of the dashboard queries, uncached and cached (section 3)", "`docs/evidence/dashboard_query_timings.json`"],
      ["B11", "Profile of the full archive: every label combination in scope with its row count (section 4)", "`docs/evidence/full_archive_profile.json`, `docs/taxonomy-mapping.md`"],
      ["B12", "Analysis outputs: report, 19 reconciliation checks, tables, figures (section 5)", "`analytics/outputs/`"],
      ["B13", "Test strategy, results of the full runs, coverage, first CI run (section 7)", "`docs/testing.md`"],
      ["B14", "Known bad records with the expected outcome of each (section 7)", "`tests/fixtures/bad_records.csv`, `bad_records_expected.json`"],
      ["B15", "The 26 defects and incidents recorded (19 fixed, 6 mitigated, 1 open) and the known limitations (section 7)", "`docs/defects-log.md`"],
      ["B16", "Each requirement of the brief mapped to a file, a command and its evidence (all sections)", "`docs/requirements-traceability.md`"],
      ["B17", "Dashboard screenshots of the six pages (section 6)", "`docs/assets/screenshots/`"],
    ],
  },
  { t: "spacer" },
  {
    t: "table",
    caption: "Table B1 Record reconciliation of curation run 20261129T001120Z-3e1fc78a of 29 November 2026 (evidence B6)",
    widths: [6292, 3500],
    head: ["Step", "Rows"],
    rows: [
      ["Rows in the archive", "19,514,116"],
      ["Out of scope (other products), filtered out", "19,010,888"],
      ["Archive rows in scope", "503,228"],
      ["API rows in scope (three runs)", "15,872"],
      ["Inputs in scope (archive and API)", "519,100"],
      ["Rejected", "0"],
      ["Exact duplicates removed", "15,872"],
      ["Conflicting duplicates removed", "0"],
      ["Curated rows", "503,228"],
      ["Difference", "0"],
    ],
  },
  { t: "spacer" },
  {
    t: "table",
    caption: "Table B2 Selected index measurements, median of nine runs (evidence B9)",
    widths: [3600, 2100, 2100, 1992],
    head: ["Query", "No index", "Indexed", "Documents examined"],
    rows: [
      ["Count for one state and period (`complaints`)", "409.2 ms", "8.07 ms", "503,228 to 0 (index only)"],
      ["Monthly trend of one state (`complaints`)", "425.85 ms", "33.05 ms", "503,228 to 0 (index only)"],
      ["Month by state, two states, 24 months (cube)", "104.52 ms", "14.06 ms", "167,403 to 3,354"],
      ["Profile of one company (`complaints`)", "402.38 ms", "65.68 ms", "503,228 to 0 (index only)"],
      ["Sub-products of the dominant response category", "574.03 ms", "415.06 ms", "503,228 to 246,826"],
    ],
  },
];

const evidenceByRole = {
  "Data acquisition lead": "`ingestion/`, `tests/unit/ingestion/`; evidence B1, B3, B4, B5",
  "Data engineering lead": "`processing/`, `config/taxonomy_mapping.yaml`, `config/quality_thresholds.yaml`; evidence B2, B6, B8, B11",
  "Database lead": "`database/`, `database/schema.md`, `database/example_queries.md`; evidence B9",
  "Analytics lead": "`analytics/`, `docs/analysis/questions.md`; evidence B12",
  "Visualisation and delivery lead": "`dashboard/`, `docker-compose.yml`, `docs/operating-guide.md`; evidence B10, B17",
};

const appendixC = [
  h1("Appendix C Individual Contributions", false),
  p(
    "Each member holds one primary role (`docs/team/roles.md`). The commits of the repository were made through one account, from the shared development laptop on which the platform was integrated and run, so the Git history does not show who did what. The table therefore states what each member led and is accountable for, as agreed by the group; the detail of each member's own work is in the contribution log and the reflection that each member submits."
  ),
  {
    t: "table",
    caption: null,
    widths: [2592, 3744, 3456],
    head: ["Student name and ID", "Completed work", "Supporting evidence"],
    rows: students.map(([name, role]) => [
      `${name}, ${idOf(name)}. ${role}`,
      workOf(name),
      evidenceByRole[role],
    ]),
  },
  { t: "spacer" },
  label(
    "Shared integration and review",
    "The modules were combined through one written contract, `docs/design/platform-contract.md`, which fixes the paths, the schemas and the exit codes that every module shares. Integration was done on the committed sample first, with the end-to-end test, and then on the full data. The work was checked in three ways: the automated suite and the continuous integration jobs on every push; the reconciliation of row counts between all layers after each run; and a review of the whole platform on 29 November 2026, after which the suite grew from 765 to 821 tests. Review requests follow the ownership per directory in `.github/CODEOWNERS`; where a lead has no GitHub handle on record, the repository owner is listed instead. For the presentation of 4 December 2026 the analytics part will be given by Abed El Rahmane Jaafir in addition to his own, because Ghandi Mahmoud cannot attend."
  ),
];

module.exports = {
  cover,
  summary,
  mainBody: [...s1, ...s2, ...s3, ...s4, ...s5, ...s6, ...s7, ...s8],
  back: [pageBreak(), ...references, pageBreak(), ...appendixA, ...appendixB, ...appendixC],
};
