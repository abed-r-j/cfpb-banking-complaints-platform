"""View 6: about and limitations. Scope, sources, licence, method and what the data cannot say."""

from __future__ import annotations

import streamlit as st

from config.settings import in_scope_products, load_taxonomy_mapping
from dashboard import components as ui


def render() -> None:
    """Render the about page (static text plus the data vintage read from MongoDB)."""
    context = ui.get_context()
    freshness = context.freshness
    products = " and ".join(f'"{label}"' for label in in_scope_products())
    latest = freshness.latest_date_received
    through = f"{latest:%d %b %Y}" if latest else "an unknown date"
    st.title("About and limitations")
    st.caption(
        "Public Banking Complaints Data Platform: course 020IABDM2 Big Data Frameworks, Saint Joseph "
        "University of Beirut (USJ), Group 11, option 2 'Checking and savings accounts'."
    )

    left, right = st.columns(2, gap="large")
    with left:
        st.subheader("Scope")
        st.markdown(
            f"- **What:** complaints about checking and savings accounts received by the US Consumer "
            f"Financial Protection Bureau (CFPB): source products {products}, selected by exact label.\n"
            f"- **When:** {ui.month_label(context.options.months[0])} to "
            f"{through} ({ui.fmt_int(freshness.curated_rows)} complaints).\n"
            "- **Grain shown:** aggregates only. The dashboard never displays an individual complaint, and "
            "the published data holds no consumer narrative.\n"
            "- **Views:** overview and trends, issue composition, geography, companies and responses, data "
            "quality and lineage."
        )
        st.subheader("Sources and licence")
        st.markdown(
            "- **CFPB Consumer Complaint Database** (bulk archive and public API), a work of the US "
            "Government released under **CC0** (public domain dedication). The CFPB does not verify the "
            "facts alleged in complaints.\n"
            "- **US Census Bureau** state resident population estimates (public domain), used only as the "
            "denominator of complaints per 100,000 residents.\n"
            "- This platform is a student project and is not affiliated with or endorsed by the CFPB."
        )
        st.subheader("How the data reaches this dashboard")
        st.markdown(
            "1. **Ingestion:** the full archive is stored unchanged in object storage; every 12 hours an "
            "incremental collector reads the API from 60 days before its high-water mark.\n"
            "2. **Processing (Spark):** scope filter, cleaning, deduplication (one row per complaint), "
            "taxonomy harmonisation and quality checks. A failed check blocks publication.\n"
            "3. **Serving (MongoDB):** the curated complaints and four aggregate collections, reconciled "
            "to the row. This dashboard reads MongoDB only.\n"
            f"4. **Vintage on screen:** curation run `{freshness.curation_run_id or 'n/a'}`, mapping "
            f"version `{freshness.mapping_version or load_taxonomy_mapping().get('mapping_version', 'n/a')}`."
        )
    with right:
        st.subheader("What the data cannot say")
        for heading, text in ui.LIMITATIONS:
            st.markdown(f"**{heading}** {text}")
        st.subheader("The taxonomy judgement")
        st.markdown(
            "The CFPB publishes no crosswalk between the product 'Bank account or service' (used until "
            "April 2017) and 'Checking or savings account' (used since). The team mapped the sub-products "
            "and grouped the issues into six harmonised groups; the rules are in "
            "`config/taxonomy_mapping.yaml` and explained in `docs/taxonomy-mapping.md`. The verbatim "
            "source labels are always kept and can be inspected on the Issue composition page. "
            "Complaints with credit-reporting issues filed under this product are kept and shown as an "
            "anomaly group, never dropped."
        )
        st.subheader("Analytical questions")
        st.markdown(
            "Five questions were written down in `docs/analysis/questions.md` before any result existed. "
            "Two are answered live here: **Q1** (volume over time and its split by sub-product) on "
            "*Overview and trends*, and **Q2** (issue mix across the taxonomy change) on *Issue "
            "composition*. All five are answered in `analytics/outputs/analysis_report.md`, with the "
            "same measure definitions (`analytics/metrics.py`)."
        )
        st.subheader("Team and course")
        st.markdown(
            "Group 11, course 020IABDM2 Big Data Frameworks (lecturer: Dr. Yehia Taher), USJ. Roles "
            "(acquisition, data engineering, database, analytics, visualisation and delivery) and each "
            "member's contributions are recorded in `docs/team/`."
        )
    ui.limitations_expander()


render()
