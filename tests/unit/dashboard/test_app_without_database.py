"""Every page with MongoDB unreachable: a clear full-page message, never a stack trace.

No service is needed: the application is pointed at a port where nothing listens.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from dashboard import components, data_access

pytestmark = pytest.mark.unit

APP = str(Path(__file__).resolve().parents[3] / "dashboard" / "app.py")
PAGES = ["overview", "issues", "geography", "responses", "quality", "about"]
UNREACHABLE_URI = "mongodb://127.0.0.1:9/?directConnection=true"


@pytest.fixture
def unreachable_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the dashboard at a closed port, with a short server selection timeout."""
    monkeypatch.setenv("MONGO_URI", UNREACHABLE_URI)
    monkeypatch.setenv(data_access.TIMEOUT_VARIABLE, "300")


def _all_text(at: AppTest) -> str:
    groups = (at.title, at.markdown, at.error, at.warning, at.info, at.text, at.code, at.caption)
    return "\n".join(str(element.value) for group in groups for element in group)


@pytest.mark.parametrize("page", PAGES)
def test_page_shows_the_start_command_when_mongodb_is_down(page: str, unreachable_database: None) -> None:
    at = AppTest.from_file(APP, default_timeout=60).run()
    at.switch_page(f"views/{page}.py").run()

    assert not at.exception
    assert [title.value for title in at.title] == ["The database is not available"]
    assert any("could not reach MongoDB" in error.value for error in at.error)
    assert components.START_COMMAND in [block.value for block in at.code]
    assert not at.metric, "no figure may be shown without data"
    text = _all_text(at)
    assert "Traceback" not in text and 'File "' not in text
    assert [button.label for button in at.button] == ["Retry"]


def test_read_freshness_raises_the_dashboard_error_not_a_driver_error(unreachable_database: None) -> None:
    source = data_access.configured_source()
    assert source.uri == UNREACHABLE_URI
    with pytest.raises(data_access.DatabaseUnavailable):
        data_access.read_freshness(source)
    with pytest.raises(data_access.DatabaseUnavailable):
        data_access.cube_frame(source, data_access.Filters(), ("year_month",))
