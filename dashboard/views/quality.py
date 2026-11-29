"""View 5: data quality and lineage.

Shows how fresh the served data is, whether every layer reconciles, the
checks of the latest quality report with their pass / warn / fail status, the
high-water mark of the incremental collection and the latest pipeline runs.
Everything is read from MongoDB (``platform_meta``, ``quality_reports``,
``pipeline_runs`` and the aggregate totals); the sidebar filters do not apply.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd
import streamlit as st

from dashboard import components as ui
from dashboard import data_access
from database.client import COMPLAINTS

STATUS_COLOURS = {"pass": "#d8f0e1", "warn": "#fdecc8", "fail": "#f9d2d2"}
RECONCILIATION_LABELS = (
    ("raw_full_rows_total", "Rows in the bulk archive (all products)"),
    ("out_of_scope", "Out of scope (other products)"),
    ("raw_full_rows_in_scope", "In scope, from the bulk archive"),
    ("raw_api_rows_in_scope", "In scope, from the API (incremental)"),
    ("in_scope_inputs", "In-scope input rows"),
    ("rejected", "Rejected (quarantined)"),
    ("exact_duplicates_removed", "Exact duplicates removed"),
    ("conflicting_duplicates_removed", "Conflicting duplicates removed"),
    ("curated_rows", "Curated rows"),
    ("difference", "Difference (must be 0)"),
)
UNMAPPED_SECTIONS = (
    ("unmapped_issue_combinations", "Source issue labels that the mapping does not know"),
    ("unmapped_sub_product_pairs", "Source sub-product labels that the mapping does not know"),
)


def _timestamp(value: Any) -> str:
    return (
        f"{value:%Y-%m-%d %H:%M} UTC"
        if isinstance(value, datetime)
        else (str(value) if value else ui.EM_DASH)
    )


def _day(value: Any) -> str:
    return f"{value:%d %b %Y}" if isinstance(value, datetime) else ui.EM_DASH


def _clock(value: Any) -> str:
    return f"{value:%H:%M} UTC" if isinstance(value, datetime) else "time unknown"


def _colour_status(value: Any) -> str:
    colour = STATUS_COLOURS.get(str(value).lower())
    return f"background-color: {colour}; color: #0b0b0b; font-weight: 600" if colour else ""


def freshness_section(context: ui.Context) -> None:
    """Freshness tiles and the source the data came from."""
    freshness, status = context.freshness, context.status
    if status.level == "stale":
        st.warning(status.message, icon=":material/warning:")
    age = (
        f"{status.age_days:,} day{'s' if status.age_days != 1 else ''} old"
        if status.age_days is not None
        else "age unknown"
    )
    ui.kpi_row(
        [
            (
                "Latest complaint received",
                f"{freshness.latest_date_received:%d %b %Y}"
                if freshness.latest_date_received
                else ui.EM_DASH,
                f"{age}; warning above {status.threshold_days} days",
                "Greatest date_received in the served dataset.",
            ),
            (
                "Latest ingestion",
                _day(freshness.latest_ingestion_at),
                f"{_clock(freshness.latest_ingestion_at)}; start of the newest collection run",
                None,
            ),
            (
                "Latest curation",
                _day(freshness.latest_curation_at),
                f"{_clock(freshness.latest_curation_at)}; run {freshness.curation_run_id or 'n/a'}",
                None,
            ),
            (
                "Serving layer refreshed",
                _day(freshness.latest_serving_refresh_at),
                f"{_clock(freshness.latest_serving_refresh_at)}; load {freshness.load_run_id or 'n/a'}",
                "Every cached query result is keyed on this timestamp, so a new load is shown immediately.",
            ),
            (
                "Quality status",
                (freshness.quality_status or "n/a").upper(),
                f"mapping version {freshness.mapping_version or 'n/a'}",
                "Overall status of the latest quality report: PASS, WARN or FAIL.",
            ),
        ]
    )


def reconciliation_section(context: ui.Context, report: dict[str, Any] | None) -> None:
    """Row counts of every layer, which must agree."""
    st.subheader("Reconciliation: do the layers agree?")
    expected = context.freshness.curated_rows
    totals = data_access.collection_totals(context.source)
    rows = [
        {
            "status": "pass" if observed == expected else "fail",
            "collection": name,
            "observed": observed,
            "expected": expected,
        }
        for name, observed in totals.items()
    ]
    serving = pd.DataFrame(rows)
    left, right = st.columns(2, gap="large")
    with left:
        st.markdown("**Serving layer against the curated row count**")
        st.dataframe(
            serving.style.map(_colour_status, subset=["status"]).format(
                {"observed": "{:,}", "expected": "{:,}"}, na_rep=ui.EM_DASH
            ),
            hide_index=True,
            width="stretch",
        )
        ui.download_table(serving, "reconciliation_serving_layer", "Download this table (CSV)")
        st.caption(
            f"observed = documents in `{COMPLAINTS}`, sum of complaints in each aggregate; "
            "expected = curated row count."
        )
        if len(serving) and (serving["status"] == "pass").all():
            st.caption(
                "Every collection holds exactly the curated row count: no complaint is lost or counted twice."
            )
    with right:
        st.markdown("**From raw input to curated rows (latest quality report)**")
        numbers = (report or {}).get("reconciliation") or {}
        if not numbers:
            st.info("The quality report holds no reconciliation section.")
            return
        lineage = pd.DataFrame(
            [{"step": label, "rows": numbers[key]} for key, label in RECONCILIATION_LABELS if key in numbers]
        )
        st.dataframe(lineage.style.format({"rows": "{:,}"}), hide_index=True, width="stretch")
        ui.download_table(lineage, "reconciliation_raw_to_curated", "Download this table (CSV)")
        balanced = numbers.get("balanced")
        st.caption(
            "in-scope inputs - rejected - duplicates removed = curated rows: "
            f"**{'balanced' if balanced else 'NOT balanced' if balanced is not None else 'n/a'}**"
        )


def checks_section(report: dict[str, Any] | None) -> None:
    """The checks of the latest quality report."""
    st.subheader("Quality checks of the latest curation run")
    if not report:
        st.info("No quality report has been loaded into MongoDB yet.")
        return
    checks = pd.DataFrame(report.get("checks") or [])
    generated = report.get("generated_at")
    st.caption(
        f"Report {report.get('run_id', 'n/a')}, generated {generated or 'n/a'}, overall status "
        f"**{str(report.get('status', 'n/a')).upper()}**. A failed check of severity 'fail' stops the "
        "pipeline before the dataset is published; 'warn' is recorded and the run continues."
    )
    if checks.empty:
        st.info("The report lists no individual check.")
        return
    counts = checks["status"].str.lower().value_counts()
    ui.kpi_row(
        [
            ("Checks passed", ui.fmt_int(counts.get("pass", 0)), f"of {len(checks)} checks", None),
            ("Warnings", ui.fmt_int(counts.get("warn", 0)), "recorded; the run continues", None),
            ("Failures", ui.fmt_int(counts.get("fail", 0)), "a failure blocks publication", None),
        ]
    )
    columns = [
        name
        for name in (
            "status",
            "name",
            "dimension",
            "severity",
            "observed",
            "operator",
            "threshold",
            "unit",
            "description",
        )
        if name in checks.columns
    ]
    table = checks[columns]
    st.dataframe(table.style.map(_colour_status, subset=["status"]), hide_index=True, width="stretch")
    ui.download_table(table, "quality_checks", "Download this table (CSV)")
    not_passed = checks[checks["status"].str.lower().isin(["warn", "fail"])]
    if len(not_passed):
        warning_detail(report, not_passed)


def warning_detail(report: dict[str, Any], not_passed: pd.DataFrame) -> None:
    """Say on screen what each warning or failure is about, with the offending source labels."""
    names = ", ".join(f"`{name}`" for name in not_passed["name"]) if "name" in not_passed else "n/a"
    st.markdown(
        f"**Why the status is not PASS:** {names}. A warning never stops a run: the dataset is "
        "published and the warning stays visible here until its cause is gone. A check of severity "
        "'fail' stops the run before publication."
    )
    consistency = report.get("consistency") or {}
    for key, title in UNMAPPED_SECTIONS:
        rows = consistency.get(key) or []
        if rows:
            st.markdown(f"**{title}**")
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
            st.caption(
                "These complaints are kept in the dataset and counted in every total, under the issue "
                "group or sub-product 'Unmapped'. The mapping (config/taxonomy_mapping.yaml) is not "
                "extended to hide a defect of the source."
            )


def completeness_section(report: dict[str, Any] | None) -> None:
    """Field coverage of the curated dataset, from the latest quality report."""
    fields = (report or {}).get("completeness") or {}
    if not fields:
        return
    st.subheader("Completeness: field coverage of the curated dataset")
    rows = []
    for name, entry in fields.items():
        applicable, missing = int(entry.get("applicable_rows") or 0), int(entry.get("null_count") or 0)
        rows.append(
            {
                "field": name,
                "coverage_pct": (applicable - missing) / applicable * 100 if applicable else None,
                "filled": applicable - missing,
                "missing": missing,
                "applicable_rows": applicable,
                "not_applicable": int(entry.get("not_applicable") or 0),
                "note": entry.get("note") or "",
            }
        )
    table = pd.DataFrame(rows).sort_values(["coverage_pct", "field"], ignore_index=True)
    st.dataframe(
        table,
        hide_index=True,
        width="stretch",
        column_config={
            "coverage_pct": st.column_config.NumberColumn("coverage", format="%.3f%%"),
            **{
                name: st.column_config.NumberColumn(format="localized")
                for name in ("filled", "missing", "applicable_rows", "not_applicable")
            },
        },
    )
    ui.download_table(table, "field_coverage", "Download this table (CSV)")
    st.caption(
        "coverage = filled / applicable rows. A field that is optional by design (tags, public response) "
        "has a low coverage without being a defect; not_applicable rows are outside the denominator."
    )


def lineage_section(context: ui.Context) -> None:
    """High-water mark, source archive and the latest runs."""
    st.subheader("Lineage: where the served data came from")
    source_meta = context.freshness.source_meta or {}
    archive, api = source_meta.get("full_load") or {}, source_meta.get("api") or {}
    mark = data_access.high_water_mark(context.source)
    left, middle, right = st.columns(3, gap="large")
    with left:
        st.markdown("**High-water mark (incremental collection)**")
        if mark:
            st.markdown(
                f"- date_received: `{mark.get('date_received', 'n/a')}`\n"
                f"- complaint_id: `{mark.get('complaint_id', 'n/a')}`\n"
                f"- updated by run: `{mark.get('updated_by_run', 'n/a')}`\n"
                f"- updated at: `{mark.get('updated_at', 'n/a')}`"
            )
            st.caption(
                "The latest record collected. The next run restarts 60 days before it (overlap window)."
            )
        else:
            st.caption("No incremental run has recorded a high-water mark in MongoDB yet.")
    with middle:
        st.markdown("**Bulk archive (historical load)**")
        if archive:
            records = archive.get("record_count")
            st.markdown(
                f"- run: `{archive.get('run_id', 'n/a')}`\n"
                f"- Last-Modified: `{archive.get('last_modified', 'n/a')}`\n"
                f"- ETag: `{archive.get('etag', 'n/a')}`\n"
                f"- rows in the archive: `{ui.fmt_int(records)}`\n"
                f"- SHA-256: `{str(archive.get('archive_sha256', 'n/a'))[:16]}...`"
            )
        else:
            st.caption("No archive metadata recorded.")
    with right:
        st.markdown("**API (newest incremental run)**")
        if api:
            meta = api.get("api_meta") or {}
            st.markdown(
                f"- run: `{api.get('run_id', 'n/a')}` ({api.get('status', 'n/a')})\n"
                f"- records collected: `{ui.fmt_int(api.get('record_count'))}`\n"
                f"- CFPB last updated: `{meta.get('last_updated', 'n/a')}`\n"
                f"- CFPB data stale flag: `{meta.get('is_data_stale', 'n/a')}`\n"
                f"- CFPB data issue flag: `{meta.get('has_data_issue', 'n/a')}`"
            )
        else:
            st.caption("No API run metadata recorded.")

    st.markdown("**Latest pipeline runs**")
    runs = data_access.recent_runs(context.source)
    if not runs:
        st.caption("The run log is empty.")
        return
    table = pd.DataFrame(
        [
            {
                "status": run.get("status"),
                "run_type": run.get("run_type"),
                "started_at": _timestamp(run.get("started_at")),
                "duration_seconds": run.get("duration_seconds"),
                "run_id": run.get("run_id") or run.get("_id"),
                "error": run.get("error"),
            }
            for run in runs
        ]
    )
    palette = {
        "success": STATUS_COLOURS["pass"],
        "ingested": STATUS_COLOURS["pass"],
        "failed": STATUS_COLOURS["fail"],
    }

    def colour(value: Any) -> str:
        chosen = palette.get(str(value).lower(), STATUS_COLOURS["warn"] if value else None)
        return f"background-color: {chosen}; color: #0b0b0b; font-weight: 600" if chosen else ""

    st.dataframe(
        table.style.map(colour, subset=["status"]).format({"duration_seconds": "{:,.1f}"}, na_rep=""),
        hide_index=True,
        width="stretch",
    )
    ui.download_table(table, "pipeline_runs", "Download this table (CSV)")


def method_section() -> None:
    """Where the method is documented, and how fast the dashboard queries are."""
    st.subheader("Method")
    st.markdown(
        "- Quality rules, thresholds and the meaning of each check: `docs/data-quality.md` and "
        "`config/quality_thresholds.yaml` (fixed before any result was inspected).\n"
        "- Curated schema, deduplication and reconciliation rules: `docs/design/platform-contract.md`, "
        "sections 6 and 7.\n"
        "- Harmonisation of the two taxonomies: `docs/taxonomy-mapping.md` and "
        "`config/taxonomy_mapping.yaml`.\n"
        "- Collections, indexes and example queries: `database/schema.md`."
    )
    with st.expander("Dashboard query timings (this server process)"):
        timings = data_access.recent_timings()
        if not timings:
            st.caption("No query has been recorded yet.")
            return
        table = pd.DataFrame(
            [
                {
                    "query": timing.label,
                    "collection": timing.collection,
                    "milliseconds": round(timing.milliseconds, 1),
                    "served_from_cache": timing.cached,
                    "rows": timing.rows,
                }
                for timing in reversed(timings)
            ]
        )
        st.dataframe(table, hide_index=True, width="stretch", height=320)
        st.caption(
            f"Results are cached for {data_access.CACHE_TTL_SECONDS // 60} minutes and invalidated "
            "by a new load."
        )


def render() -> None:
    """Render the data quality and lineage page."""
    context = ui.get_context()
    st.title("Data quality and lineage")
    st.caption(
        "How fresh the served data is, whether every layer reconciles, which quality checks passed, and "
        "which runs produced it. The sidebar filters do not apply to this page."
    )
    freshness_section(context)
    report = data_access.latest_quality_report(context.source)
    reconciliation_section(context, report)
    checks_section(report)
    completeness_section(report)
    lineage_section(context)
    method_section()


render()
