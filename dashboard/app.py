"""Entry point of the Streamlit dashboard.

Run with ``streamlit run dashboard/app.py`` (the ``dashboard`` Compose service
does exactly that) and open http://localhost:8501.

On every run this script:

1. checks that MongoDB answers (a short timeout, then a full-page message with
   the command that starts the stack, never a stack trace);
2. reads the freshness document, whose refresh timestamp is part of every
   cache key, so a new load shows up without restarting the dashboard;
3. renders the global sidebar filters (kept in session state across pages);
4. hands the selection to the page chosen in the navigation.

The dashboard reads MongoDB only, and only aggregates.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import streamlit as st

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:  # ``streamlit run`` puts dashboard/ on the path, not the repository root
    sys.path.insert(0, str(REPO_ROOT))

from dashboard import components, data_access  # noqa: E402

log = logging.getLogger("dashboard")
VIEWS_DIR = Path(__file__).resolve().parent / "views"

# File, title, URL path and icon of each page, in navigation order.
PAGES: tuple[tuple[str, str, str, str], ...] = (
    ("overview.py", "Overview and trends", "overview", ":material/monitoring:"),
    ("issues.py", "Issue composition", "issues", ":material/category:"),
    ("geography.py", "Geography", "geography", ":material/map:"),
    ("responses.py", "Companies and responses", "companies-responses", ":material/apartment:"),
    ("quality.py", "Data quality and lineage", "data-quality", ":material/verified:"),
    ("about.py", "About and limitations", "about", ":material/info:"),
)


def build_navigation() -> st.navigation:
    """Declare the six pages (the first one is the landing page at ``/``)."""
    pages = [
        st.Page(VIEWS_DIR / file, title=title, url_path=url_path, icon=icon, default=(index == 0))
        for index, (file, title, url_path, icon) in enumerate(PAGES)
    ]
    return st.navigation({"Views": pages[:4], "Platform": pages[4:]})


def main() -> None:
    """Render the frame of the application and run the selected page."""
    st.set_page_config(
        page_title=components.APP_TITLE,
        page_icon=":material/account_balance:",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    navigation = build_navigation()
    source = data_access.configured_source()
    try:
        freshness = data_access.read_freshness(source)
        if freshness is None:
            components.no_data_state(source)
            return
        source = data_access.configured_source(freshness.token)
        options = data_access.filter_options(source)
        if not options.months:
            components.no_data_state(source)
            return
        status = components.freshness_status(
            freshness.latest_date_received, components.today_utc(), components.freshness_threshold_days()
        )
        components.inject_style()
        components.freshness_badge(freshness, status)
        filters = components.render_filters(options)
        components.set_context(components.Context(source, filters, options, freshness, status))
        navigation.run()
    except data_access.DatabaseUnavailable as error:
        components.database_unavailable_state(source, str(error))
    except Exception as error:  # the audience never sees a stack trace; the log keeps it
        log.exception("unexpected dashboard error")
        components.unexpected_error_state(error)


main()
