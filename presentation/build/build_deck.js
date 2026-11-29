// Builds presentation/CFPB_Complaints_Platform_Group11.pptx
// Usage: cd presentation/build && npm install && node build_deck.js
// Numbers are read from the repository's evidence files where possible.
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");

const REPO = path.resolve(__dirname, "..", "..");
const OUT = path.resolve(__dirname, "..", "CFPB_Complaints_Platform_Group11.pptx");
const NOTES = require("./notes.js");

// ---------- palette and type ----------
const INK = "0F2A43"; // dominant
const TEAL = "0E7C86";
const AMBER = "E8962E"; // sharp accent
const MIST = "EEF3F6";
const SLATE = "51606E";
const WHITE = "FFFFFF";
const LINE = "D5DEE5";
const HEAD = "Cambria";
const BODY = "Calibri";

// ---------- evidence ----------
function benchmarkRows() {
  const md = fs.readFileSync(path.join(REPO, "docs", "evidence", "index_benchmark.md"), "utf8");
  const rows = {};
  const re = /^\| `([a-z_]+)` \| (no index|indexed) \|.*\| ([\d.]+) \([\d.\-]+\) \|$/gm;
  let m;
  while ((m = re.exec(md))) {
    rows[m[1]] = rows[m[1]] || {};
    rows[m[1]][m[2]] = Number(m[3]);
  }
  return rows;
}
function annualTotals() {
  const csv = fs.readFileSync(path.join(REPO, "analytics", "outputs", "tables", "q1_annual_total.csv"), "utf8");
  return csv.trim().split(/\r?\n/).slice(1).map((l) => l.split(","))
    .filter((c) => c[2] === "False").map((c) => ({ year: c[0], n: Number(c[1]) }));
}
const facts = JSON.parse(fs.readFileSync(path.join(__dirname, "facts.json"), "utf8"));

// ---------- deck ----------
const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13.33 x 7.5 in
pres.theme = { headFontFace: HEAD, bodyFontFace: BODY };
pres.title = "CFPB Banking Complaints Data Platform";
pres.author = "Group 11, 020IABDM2 Big Data Frameworks, USJ";
pres.subject = "Class project presentation";

pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: WHITE },
  objects: [
    { text: { text: "Group 11  |  CFPB Banking Complaints Data Platform  |  020IABDM2 Big Data Frameworks, USJ",
      options: { x: 0.6, y: 7.0, w: 10.5, h: 0.3, fontFace: BODY, fontSize: 10, color: SLATE, margin: 0 } } },
  ],
  slideNumber: { x: 12.2, y: 7.0, w: 0.6, h: 0.3, fontFace: BODY, fontSize: 10, color: SLATE, align: "right" },
});
pres.defineSlideMaster({ title: "DARK", background: { color: INK } });

function title(slide, text, speaker) {
  slide.addText(text, { x: 0.6, y: 0.3, w: 10.3, h: 1.05, fontFace: HEAD, fontSize: 28, bold: true, color: INK,
    margin: 0, valign: "middle", isTextBox: true });
  if (speaker) {
    slide.addShape(pres.ShapeType.roundRect, { x: 11.13, y: 0.6, w: 1.6, h: 0.42, fill: { color: MIST },
      line: { color: MIST }, rectRadius: 0.2 });
    slide.addText(speaker, { x: 11.13, y: 0.6, w: 1.6, h: 0.42, fontFace: BODY, fontSize: 12, bold: true, color: TEAL,
      align: "center", valign: "middle", margin: 0, isTextBox: true });
  }
}
function card(slide, x, y, w, h, fill) {
  slide.addShape(pres.ShapeType.roundRect, { x, y, w, h, fill: { color: fill || MIST }, line: { color: fill || MIST },
    rectRadius: 0.08 });
}
function stat(slide, x, y, w, big, label, color) {
  slide.addText(big, { x, y, w, h: 0.75, fontFace: HEAD, fontSize: 34, bold: true, color: color || TEAL, margin: 0,
    isTextBox: true });
  slide.addText(label, { x, y: y + 0.75, w, h: 0.55, fontFace: BODY, fontSize: 14, color: SLATE, margin: 0,
    valign: "top", isTextBox: true });
}
function bullets(slide, items, x, y, w, h, size) {
  slide.addText(items.map((t, i) => ({ text: t, options: { bullet: true, breakLine: i < items.length - 1 } })),
    { x, y, w, h, fontFace: BODY, fontSize: size || 15, color: INK, paraSpaceAfter: 7, valign: "top", margin: 0,
      isTextBox: true });
}
function heading(slide, text, x, y, w, color) {
  slide.addText(text, { x, y, w, h: 0.4, fontFace: BODY, fontSize: 17, bold: true, color: color || INK, margin: 0,
    isTextBox: true });
}
function badge(slide, n, x, y) {
  slide.addShape(pres.ShapeType.ellipse, { x, y, w: 0.46, h: 0.46, fill: { color: TEAL }, line: { color: TEAL } });
  slide.addText(String(n), { x, y, w: 0.46, h: 0.46, fontFace: BODY, fontSize: 15, bold: true, color: WHITE,
    align: "center", valign: "middle", margin: 0, isTextBox: true });
}

// 1. Title -------------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "DARK" });
  s.addText("CFPB Banking Complaints Data Platform", { x: 0.8, y: 1.3, w: 11.7, h: 1.1, fontFace: HEAD, fontSize: 44,
    bold: true, color: WHITE, margin: 0, isTextBox: true });
  s.addText("Checking and savings accounts: from 19.5 million public records to a tested, reproducible, live analytical platform",
    { x: 0.8, y: 2.5, w: 10.8, h: 0.9, fontFace: BODY, fontSize: 20, color: "C9D8E4", margin: 0, isTextBox: true });
  const team = [
    ["Ghandi Mahmoud", "Data acquisition"], ["Ghadi El Basha", "Data engineering"], ["Wassim Youssef", "Database"],
    ["Noura Chamas", "Analytics"], ["Abed El Rahmane Jaafir", "Visualisation and delivery"],
  ];
  team.forEach((t, i) => {
    const x = 0.8 + i * 2.38;
    s.addShape(pres.ShapeType.roundRect, { x, y: 4.2, w: 2.2, h: 1.25, fill: { color: "17395A" },
      line: { color: "17395A" }, rectRadius: 0.08 });
    s.addText(t[0], { x: x + 0.15, y: 4.3, w: 1.9, h: 0.6, fontFace: BODY, fontSize: 14, bold: true, color: WHITE,
      margin: 0, valign: "middle", isTextBox: true });
    s.addText(t[1], { x: x + 0.15, y: 4.9, w: 1.9, h: 0.45, fontFace: BODY, fontSize: 12, color: "F4C27A", margin: 0,
      valign: "top", isTextBox: true });
  });
  s.addText("Group 11  |  020IABDM2 Big Data Frameworks  |  Dr. Yehia Taher  |  Saint Joseph University of Beirut  |  4 December 2026",
    { x: 0.8, y: 6.3, w: 11.7, h: 0.4, fontFace: BODY, fontSize: 13, color: "C9D8E4", margin: 0, isTextBox: true });
  s.addNotes(NOTES[1]);
}

// 2. Problem and scope ---------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "One public database, one product, every record accounted for", "Abed");
  s.addText("The brief: build an end-to-end platform on the CFPB Consumer Complaint Database for one banking product, with a historical load, a scheduled incremental collector, Spark processing, MongoDB serving and a dashboard.",
    { x: 0.6, y: 1.5, w: 7.2, h: 1.3, fontFace: BODY, fontSize: 16, color: INK, margin: 0, valign: "top", isTextBox: true });
  heading(s, "Our scope", 0.6, 2.95, 7.2, TEAL);
  bullets(s, [
    "Product: checking and savings accounts, under both names the CFPB has used (before and after April 2017)",
    "Period: March 2012 to 27 November 2026, refreshed from the live API",
    "Aggregates only: no consumer narratives, no personal data, no company quality ranking, no causal claims",
  ], 0.6, 3.4, 7.2, 2.6, 15);
  card(s, 8.3, 1.5, 4.43, 5.1);
  stat(s, 8.6, 1.7, 3.9, facts.archive_rows, "rows in the CFPB bulk archive (5.9 GB of CSV)", INK);
  stat(s, 8.6, 3.3, 3.9, facts.in_scope, "complaints in scope, identical in every layer");
  stat(s, 8.6, 4.9, 3.9, "$0", "budget: open source, one laptop, Docker Compose", AMBER);
  s.addNotes(NOTES[2]);
}

// 3. Architecture --------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "Architecture: a small lakehouse that runs on one laptop", "Abed");
  const boxes = [
    ["Sources", "CFPB bulk archive (373 MB ZIP)\nCFPB search API"],
    ["Ingestion", "Python collector\nScheduler every 12 h\nManifests + SHA-256"],
    ["MinIO lake", "raw / staging /\ncurated / quality /\nstate"],
    ["PySpark 4", "Clean, map, deduplicate\nQuality gate\nAggregates"],
    ["MongoDB 8", "complaints\n+ 4 aggregate collections\n14 indexes"],
    ["Streamlit", "6 views, 5 filters\nFreshness badge\nRead-only"],
  ];
  boxes.forEach((b, i) => {
    const x = 0.6 + i * 2.06;
    const dark = i === 2 || i === 4;
    card(s, x, 1.65, 1.8, 2.3, dark ? INK : MIST);
    s.addText(b[0], { x: x + 0.1, y: 1.75, w: 1.6, h: 0.45, fontFace: BODY, fontSize: 16, bold: true,
      color: dark ? WHITE : TEAL, margin: 0, align: "center", isTextBox: true });
    s.addText(b[1], { x: x + 0.1, y: 2.3, w: 1.6, h: 1.55, fontFace: BODY, fontSize: 12, color: dark ? "C9D8E4" : INK,
      margin: 0, align: "center", valign: "top", isTextBox: true });
    if (i < boxes.length - 1) {
      s.addShape(pres.ShapeType.rightArrow, { x: x + 1.82, y: 2.68, w: 0.22, h: 0.24, fill: { color: AMBER },
        line: { color: AMBER } });
    }
  });
  const rules = [
    ["Raw first", "Every byte is stored with a checksum and a manifest before anything is processed."],
    ["Curated is a pure function of raw", "Any run can be rebuilt from the raw layer; a replay cannot inflate counts."],
    ["Publish last", "A pointer file and an atomic collection swap: readers never see a half-written dataset."],
  ];
  rules.forEach((r, i) => {
    const x = 0.6 + i * 4.11;
    badge(s, i + 1, x, 4.5);
    s.addText(r[0], { x: x + 0.6, y: 4.45, w: 3.3, h: 0.55, fontFace: BODY, fontSize: 16, bold: true, color: INK,
      margin: 0, valign: "middle", isTextBox: true });
    s.addText(r[1], { x: x + 0.6, y: 5.05, w: 3.3, h: 1.3, fontFace: BODY, fontSize: 14, color: SLATE, margin: 0,
      valign: "top", isTextBox: true });
  });
  s.addNotes(NOTES[3]);
}

// 4. Acquisition ---------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "Acquisition: load everything once, then only what is new", "Abed");
  card(s, 0.6, 1.5, 5.9, 2.45);
  heading(s, "Historical full load", 0.85, 1.65, 5.4, TEAL);
  bullets(s, [
    "Archive streamed into MinIO untouched, then extracted",
    "Size and SHA-256 verified by reading the objects back",
    "Running it again reports already ingested",
  ], 0.85, 2.1, 5.4, 1.75, 14);
  card(s, 0.6, 4.15, 5.9, 2.55);
  heading(s, "Incremental API collector", 0.85, 4.3, 5.4, TEAL);
  bullets(s, [
    "High-water mark on the received date, with an overlap window that re-reads recent days",
    "Bounded retries with back-off; a failed run never moves the mark",
    "Raw pages stored before any processing",
  ], 0.85, 4.75, 5.4, 1.85, 14);
  stat(s, 7.1, 1.6, 5.6, facts.historical_seconds + " s", "to ingest and verify the full archive", INK);
  stat(s, 7.1, 3.2, 5.6, facts.api_records, "records collected live from the API for 20 to 28 November");
  stat(s, 7.1, 4.8, 5.6, "0 new rows", "after deduplication: all of them were already in the archive, so the replay did not inflate any count", AMBER);
  s.addNotes(NOTES[4]);
}

// 5. Spark and quality ----------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "Spark turns raw rows into a curated set that balances", "Ghadi");
  const steps = [
    [facts.archive_rows, "rows read from the raw archive"],
    [facts.in_scope_inputs, "in-scope inputs (archive + API)"],
    [facts.duplicates, "exact duplicates removed, 0 rejected"],
    [facts.in_scope, "curated complaints"],
  ];
  steps.forEach((st, i) => {
    const x = 0.6 + i * 3.08;
    const last = i === steps.length - 1;
    card(s, x, 1.55, 2.85, 1.6, last ? INK : MIST);
    s.addText(st[0], { x: x + 0.15, y: 1.65, w: 2.55, h: 0.7, fontFace: HEAD, fontSize: 28, bold: true,
      color: last ? WHITE : TEAL, margin: 0, align: "center", valign: "middle", isTextBox: true });
    s.addText(st[1], { x: x + 0.15, y: 2.35, w: 2.55, h: 0.7, fontFace: BODY, fontSize: 13,
      color: last ? "C9D8E4" : SLATE, margin: 0, align: "center", valign: "top", isTextBox: true });
    if (!last) {
      s.addShape(pres.ShapeType.rightArrow, { x: x + 2.87, y: 2.23, w: 0.2, h: 0.24, fill: { color: AMBER },
        line: { color: AMBER } });
    }
  });
  heading(s, "What the job does", 0.6, 3.5, 5.8, TEAL);
  bullets(s, [
    "Explicit schema, typed dates, trimmed and normalised text",
    "Two CFPB taxonomies mapped to six issue groups by a versioned YAML file",
    "Deduplication on Complaint ID: the same record hash is a duplicate, a different one is a conflict that is counted",
    "Bad records are quarantined with a reason, never dropped silently",
  ], 0.6, 3.95, 5.9, 2.8, 14);
  heading(s, "Quality gate before anything is published", 7.0, 3.5, 5.7, TEAL);
  bullets(s, [
    "Blocking checks stop the pipeline with exit code 2 and the load is skipped",
    "Warning checks are reported and shown on the dashboard",
    "Latest run: every blocking check passes; one warning, 5 real rows with an empty issue",
    "Honest numbers: 2,807 rows (0.56 %) carry a label from another product and are kept in their own group",
  ], 7.0, 3.95, 5.7, 2.8, 14);
  s.addNotes(NOTES[5]);
}

// 6. MongoDB -------------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "MongoDB serves it: idempotent loads and measured indexes", "Wassim");
  heading(s, "Model and load", 0.6, 1.5, 5.2, TEAL);
  bullets(s, [
    "One document per complaint, unique index on Complaint ID",
    "Upserts only where the record hash changed: a repeat load takes under a minute instead of about 3",
    "Four aggregate collections rebuilt and swapped atomically",
    "Ten named aggregation queries, five more than required",
  ], 0.6, 1.95, 5.2, 3.0, 14);
  card(s, 0.6, 5.1, 5.2, 1.6);
  s.addText("One index does not help, and we say so: the most common response matches half of the collection, so the index scan costs as much as reading everything.",
    { x: 0.8, y: 5.2, w: 4.8, h: 1.4, fontFace: BODY, fontSize: 14, italic: true, color: INK, margin: 0,
      valign: "middle", isTextBox: true });
  const b = benchmarkRows();
  const pick = [
    ["state_monthly_trend", "State trend"], ["state_period_count", "State KPI count"],
    ["company_profile", "Company profile"], ["sub_product_issue_responses", "Sub-product + issue"],
    ["recent_period_by_channel", "Last 12 months"], ["dominant_response_sub_products", "Common response"],
    ["dashboard_month_by_state", "Dashboard: geography"], ["dashboard_mixed_month_eras", "Dashboard: issues"],
  ].filter((p) => b[p[0]]);
  s.addChart(pres.charts.BAR, [
    { name: "No index", labels: pick.map((p) => p[1]), values: pick.map((p) => Math.round(b[p[0]]["no index"])) },
    { name: "Indexed", labels: pick.map((p) => p[1]), values: pick.map((p) => Math.round(b[p[0]]["indexed"])) },
  ], {
    x: 6.2, y: 1.45, w: 6.55, h: 5.3, barDir: "bar", barGrouping: "clustered", chartColors: ["B8C4CE", TEAL],
    showTitle: true, title: "Median query time in ms, 9 runs each, same data", titleFontFace: BODY, titleFontSize: 14,
    titleColor: INK, showLegend: true, legendPos: "b", legendFontFace: BODY, legendFontSize: 12, legendColor: SLATE,
    showValue: true, dataLabelPosition: "outEnd", dataLabelFontFace: BODY, dataLabelFontSize: 11, dataLabelColor: INK,
    catAxisLabelFontFace: BODY, catAxisLabelFontSize: 12, catAxisLabelColor: INK, catAxisOrientation: "maxMin",
    valAxisLabelFontFace: BODY, valAxisLabelFontSize: 11, valAxisLabelColor: SLATE,
    valGridLine: { color: LINE, size: 0.5 }, catGridLine: { style: "none" },
  });
  s.addNotes(NOTES[6]);
}

// 7. Findings ------------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "What the data say: five questions declared before any result", "Noura");
  const a = annualTotals();
  s.addChart(pres.charts.BAR, [{ name: "Complaints", labels: a.map((r) => r.year), values: a.map((r) => r.n) }], {
    x: 0.6, y: 1.45, w: 6.3, h: 5.3, barDir: "col", chartColors: [TEAL], showLegend: false,
    showTitle: true, title: "Complaints received per complete year", titleFontFace: BODY, titleFontSize: 14,
    titleColor: INK, showValue: false,
    catAxisLabelFontFace: BODY, catAxisLabelFontSize: 12, catAxisLabelColor: INK,
    valAxisLabelFontFace: BODY, valAxisLabelFontSize: 11, valAxisLabelColor: SLATE, valAxisLabelFormatCode: "#,##0",
    valGridLine: { color: LINE, size: 0.5 }, catGridLine: { style: "none" },
  });
  const f = [
    ["Q1  Volume", "13,388 in 2013, 84,195 in 2025. One month, January 2025, holds 18,367 complaints; checking accounts are 79.1 % of the total."],
    ["Q2  Issues", "Account management is the largest group at 41.9 %. Payments rose from 8.6 % to 14.9 % across the 2017 form change."],
    ["Q3  States", "California leads on counts but is 11th per 100,000 residents; the District of Columbia is 33rd by count and 1st by rate."],
    ["Q4 and Q5  Responses, concentration", "76.7 % closed with explanation, 98.78 % answered on time. The ten largest company labels hold 64.3 % of the volume."],
  ];
  f.forEach((r, i) => {
    const y = 1.45 + i * 1.34;
    card(s, 7.2, y, 5.53, 1.22);
    s.addText(r[0], { x: 7.4, y: y + 0.06, w: 5.15, h: 0.34, fontFace: BODY, fontSize: 14, bold: true, color: TEAL,
      margin: 0, isTextBox: true });
    s.addText(r[1], { x: 7.4, y: y + 0.4, w: 5.15, h: 0.78, fontFace: BODY, fontSize: 12.5, color: INK, margin: 0,
      valign: "top", isTextBox: true });
  });
  s.addNotes(NOTES[7]);
}

// 8. Demo ----------------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "Live demonstration", "Abed");
  const shot = path.join(REPO, "docs", "assets", "screenshots", "overview.png");
  s.addShape(pres.ShapeType.rect, { x: 0.58, y: 1.48, w: 7.44, h: 4.67, fill: { color: WHITE }, line: { color: LINE, width: 1 } });
  s.addImage({ path: shot, x: 0.6, y: 1.5, w: 7.4, h: 4.63, altText: "Dashboard overview page" });
  s.addText("The dashboard reads MongoDB aggregates only; every tile reconciles with the analysis report.",
    { x: 0.6, y: 6.25, w: 7.4, h: 0.5, fontFace: BODY, fontSize: 12, color: SLATE, margin: 0, isTextBox: true });
  const steps = [
    "Status: one count in every layer",
    "Incremental replay: collected again, nothing inflated",
    "Known bad records: rejected with a reason",
    "Aggregation query with and without its index",
    "Dashboard: Q1 and Q2 answered live, filters, freshness",
  ];
  steps.forEach((t, i) => {
    const y = 1.55 + i * 0.98;
    badge(s, i + 1, 8.4, y);
    s.addText(t, { x: 9.05, y: y - 0.12, w: 3.7, h: 0.7, fontFace: BODY, fontSize: 15, color: INK, margin: 0,
      valign: "middle", isTextBox: true });
  });
  s.addNotes(NOTES[8]);
}

// 9. Engineering quality ---------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "CONTENT" });
  title(s, "Built to be trusted: tests, CI and written evidence", "Ghadi");
  const st = [
    [facts.tests, "automated tests: unit, integration, dashboard and end to end"],
    [facts.coverage, "line coverage of the pipeline modules, lowest module"],
    [facts.defects, "defects found, logged and resolved or disclosed"],
  ];
  st.forEach((r, i) => {
    const x = 0.6 + i * 4.11;
    card(s, x, 1.55, 3.9, 1.9);
    stat(s, x + 0.25, 1.7, 3.4, r[0], r[1], i === 2 ? AMBER : TEAL);
  });
  heading(s, "Engineering practice", 0.6, 3.8, 5.8, TEAL);
  bullets(s, [
    "A fixture of deliberately bad records proves each rejection rule",
    "The end-to-end test runs the whole pipeline on a sample and compares every layer",
    "GitHub Actions runs lint, unit and integration tests on every push",
  ], 0.6, 4.25, 5.9, 2.4, 14);
  heading(s, "Reproducibility", 7.0, 3.8, 5.7, TEAL);
  bullets(s, [
    "One command starts the stack; pinned images and dependencies",
    "Every run leaves a manifest; documentation tables are generated from the code and checked by a test",
    "Requirements traceability: each line of the brief points to code and evidence",
  ], 7.0, 4.25, 5.7, 2.4, 14);
  s.addNotes(NOTES[9]);
}

// 10. Close ---------------------------------------------------------------------
{
  const s = pres.addSlide({ masterName: "DARK" });
  s.addText("What we can claim, and what we cannot", { x: 0.8, y: 0.6, w: 11.7, h: 0.9, fontFace: HEAD, fontSize: 36,
    bold: true, color: WHITE, margin: 0, isTextBox: true });
  const cols = [
    ["Limits we state openly", [
      "Complaints are not a sample of customers: counts describe complaints, not banks",
      "The 2017 form change can move shares by itself",
      "Recent months grow as the CFPB publishes late records",
    ]],
    ["What changes at scale", [
      "The same Spark jobs run on a cluster; only the session configuration changes",
      "MinIO is replaced by any S3 store, MongoDB by a replica set",
      "The scheduler becomes an orchestrator such as Airflow",
    ]],
  ];
  cols.forEach((c, i) => {
    const x = 0.8 + i * 6.0;
    s.addShape(pres.ShapeType.roundRect, { x, y: 1.8, w: 5.7, h: 3.5, fill: { color: "17395A" },
      line: { color: "17395A" }, rectRadius: 0.06 });
    s.addText(c[0], { x: x + 0.3, y: 1.95, w: 5.1, h: 0.5, fontFace: BODY, fontSize: 18, bold: true, color: "F4C27A",
      margin: 0, isTextBox: true });
    s.addText(c[1].map((t, k) => ({ text: t, options: { bullet: true, breakLine: k < c[1].length - 1 } })),
      { x: x + 0.3, y: 2.55, w: 5.1, h: 2.6, fontFace: BODY, fontSize: 15, color: WHITE, paraSpaceAfter: 8,
        valign: "top", margin: 0, isTextBox: true });
  });
  s.addText("Thank you. Questions?", { x: 0.8, y: 5.6, w: 6.5, h: 0.7, fontFace: HEAD, fontSize: 30, bold: true,
    color: WHITE, margin: 0, isTextBox: true });
  s.addText("github.com/abed-r-j/cfpb-banking-complaints-platform", { x: 0.8, y: 6.35, w: 11.7, h: 0.4, fontFace: BODY,
    fontSize: 16, color: "C9D8E4", margin: 0, isTextBox: true });
  s.addNotes(NOTES[10]);
}

pres.writeFile({ fileName: OUT }).then((f) => console.log("written " + f));
