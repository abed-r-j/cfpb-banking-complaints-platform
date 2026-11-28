"""Unit tests of the CFPB API client (HTTP mocked with ``responses``)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from urllib.parse import parse_qsl, urlsplit

import pytest
import requests
import responses
from responses.registries import OrderedRegistry

from ingestion.api_client import (
    BACKOFF_CAP_SECONDS,
    RETRY_AFTER_CAP_SECONDS,
    CFPBClient,
    FatalAPIError,
    RawPage,
    backoff_seconds,
    parse_page,
    parse_retry_after,
)
from tests.unit.ingestion.conftest import API_BASE, PRODUCTS, cursor_of, make_body, make_hit

pytestmark = pytest.mark.unit

D1, D2 = date(2026, 11, 20), date(2026, 11, 28)
HITS = [make_hit(100 + i, f"2026-11-2{i}T10:00:0{i}.000Z") for i in range(5)]


def query_of(call: responses.Call) -> list[tuple[str, str]]:
    """Return the query parameters of a recorded request, in the order they were sent."""
    return parse_qsl(urlsplit(call.request.url).query)


@responses.activate
def test_known_window_sends_exact_parameters(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))

    pages = list(make_client().iter_pages(D1, D2))

    assert len(pages) == 1
    assert len(responses.calls) == 1
    assert query_of(responses.calls[0]) == [
        ("product", "Checking or savings account"),
        ("product", "Bank account or service"),
        ("date_received_min", "2026-11-20"),
        ("date_received_max", "2026-11-28"),
        ("sort", "created_date_asc"),
        ("size", "2"),
        ("no_aggs", "true"),
    ]


@responses.activate
def test_default_user_agent_of_requests_is_kept(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, body=make_body([], total=0))

    list(make_client().iter_pages(D1, D2))

    assert responses.calls[0].request.headers["User-Agent"] == requests.utils.default_user_agent()


@responses.activate(registry=OrderedRegistry)
def test_three_pages_are_chained_with_search_after(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, body=make_body(HITS[0:2], total=5))
    responses.get(API_BASE, body=make_body(HITS[2:4], total=5))
    responses.get(API_BASE, body=make_body(HITS[4:5], total=5))
    client = make_client()

    pages = list(client.iter_pages(D1, D2))

    assert [page.records for page in pages] == [2, 2, 1]
    assert [page.raw.number for page in pages] == [1, 2, 3]
    assert "search_after" not in dict(query_of(responses.calls[0]))
    assert dict(query_of(responses.calls[1]))["search_after"] == cursor_of(HITS[1])
    assert dict(query_of(responses.calls[2]))["search_after"] == cursor_of(HITS[3])
    assert pages[1].raw.search_after == cursor_of(HITS[1])
    assert client.last_search_after == cursor_of(HITS[3])
    assert len(responses.calls) == 3
    assert client.http_statuses == {"200": 3}


@responses.activate(registry=OrderedRegistry)
def test_full_last_page_is_followed_by_one_empty_page(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, body=make_body(HITS[0:2], total=2))
    responses.get(API_BASE, body=make_body([], total=2))

    pages = list(make_client().iter_pages(D1, D2))

    assert [page.records for page in pages] == [2, 0]
    assert pages[1].next_search_after is None


@responses.activate(registry=OrderedRegistry)
def test_raw_body_is_returned_verbatim_and_handed_over_before_parsing(
    make_client: Callable[..., CFPBClient], api_page_sample_bytes: bytes
) -> None:
    responses.get(API_BASE, body=api_page_sample_bytes)
    seen: list[RawPage] = []

    pages = list(make_client(page_size=1000).iter_pages(D1, D2, before_parse=seen.append))

    assert seen[0].body == api_page_sample_bytes
    assert pages[0].raw is seen[0]
    assert pages[0].records == 5
    assert pages[0].total == 257
    assert pages[0].meta["total_record_count"] == 19514116


@responses.activate(registry=OrderedRegistry)
def test_timeout_then_success(make_client: Callable[..., CFPBClient], sleeps: list[float]) -> None:
    responses.get(API_BASE, body=requests.Timeout("read timed out"))
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))
    client = make_client()

    pages = list(client.iter_pages(D1, D2))

    assert pages[0].records == 1
    assert pages[0].raw.attempts == 2
    assert client.retry_count == 1
    assert client.request_count == 2
    assert client.http_statuses == {"Timeout": 1, "200": 1}
    assert sleeps == [backoff_seconds(1, 0.0)]


@responses.activate(registry=OrderedRegistry)
def test_connection_error_then_success(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, body=requests.ConnectionError("connection reset"))
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))
    client = make_client()

    assert next(client.iter_pages(D1, D2)).records == 1
    assert client.retry_count == 1


@responses.activate
def test_http_500_until_retries_are_exhausted(
    make_client: Callable[..., CFPBClient], sleeps: list[float]
) -> None:
    responses.get(API_BASE, status=500, body="upstream error")
    client = make_client(max_retries=3)

    with pytest.raises(FatalAPIError) as failure:
        list(client.iter_pages(D1, D2))

    assert failure.value.status_code == 500
    assert failure.value.attempts == 4
    assert len(responses.calls) == 4
    assert client.retry_count == 3
    assert client.http_statuses == {"500": 4}
    assert sleeps == [backoff_seconds(n, 0.0) for n in (1, 2, 3)]


@responses.activate(registry=OrderedRegistry)
def test_http_429_honours_retry_after(make_client: Callable[..., CFPBClient], sleeps: list[float]) -> None:
    responses.get(API_BASE, status=429, headers={"Retry-After": "38"}, json={"detail": "throttled"})
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))
    client = make_client()

    pages = list(client.iter_pages(D1, D2))

    assert pages[0].records == 1
    assert sleeps == [38.0]
    assert client.http_statuses == {"429": 1, "200": 1}


@responses.activate(registry=OrderedRegistry)
def test_http_424_is_retried(make_client: Callable[..., CFPBClient]) -> None:
    responses.get(API_BASE, status=424, json={"error": "There was an error calling OpenSearch"})
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))
    client = make_client()

    assert next(client.iter_pages(D1, D2)).records == 1
    assert client.retry_count == 1


@responses.activate
@pytest.mark.parametrize("status", [400, 403, 404])
def test_client_errors_are_fatal_without_retry(make_client: Callable[..., CFPBClient], status: int) -> None:
    responses.get(API_BASE, status=status, body="denied")
    client = make_client()

    with pytest.raises(FatalAPIError) as failure:
        list(client.iter_pages(D1, D2))

    assert failure.value.status_code == status
    assert len(responses.calls) == 1
    assert client.retry_count == 0


@responses.activate
def test_body_that_is_not_a_search_response_is_fatal_after_the_hook(
    make_client: Callable[..., CFPBClient],
) -> None:
    responses.get(API_BASE, body=b"<html>Access Denied</html>")
    seen: list[RawPage] = []

    with pytest.raises(FatalAPIError):
        list(make_client().iter_pages(D1, D2, before_parse=seen.append))

    assert seen[0].body == b"<html>Access Denied</html>"


@responses.activate
def test_minimum_interval_between_requests_is_enforced(sleeps: list[float]) -> None:
    responses.get(API_BASE, body=make_body(HITS[:1], total=1))
    ticks = iter([100.0, 100.2, 100.4, 100.6, 100.8])
    client = CFPBClient(
        API_BASE,
        PRODUCTS,
        page_size=2,
        min_interval_seconds=1.5,
        max_retries=0,
        timeout_seconds=5,
        sleep=sleeps.append,
        clock=lambda: next(ticks),
    )

    client.fetch_page(D1, D2)
    client.fetch_page(D1, D2)

    assert sleeps == [pytest.approx(1.5 - 0.4)]


def test_iter_pages_rejects_an_inverted_window(make_client: Callable[..., CFPBClient]) -> None:
    with pytest.raises(ValueError, match="after"):
        list(make_client().iter_pages(D2, D1))


def test_client_requires_a_product() -> None:
    with pytest.raises(ValueError, match="product"):
        CFPBClient(API_BASE, (), page_size=1, min_interval_seconds=0, max_retries=0, timeout_seconds=1)


def test_from_settings_uses_scope_and_limits(make_settings: Callable[..., object]) -> None:
    settings = make_settings(API_PAGE_SIZE="250", API_MAX_RETRIES="4", API_MIN_INTERVAL_SECONDS="0")

    client = CFPBClient.from_settings(settings)  # type: ignore[arg-type]

    assert client.products == PRODUCTS
    assert client.page_size == 250
    assert client.max_retries == 4
    assert client.base_url.endswith("/api/v1/")


def test_parse_page_builds_the_cursor_from_the_last_hit(api_page_sample_bytes: bytes) -> None:
    raw = RawPage(1, API_BASE, 200, api_page_sample_bytes, None, 1, 0.1)

    page = parse_page(raw)

    last = page.hits[-1]
    assert page.next_search_after == f"{last['sort'][0]}_{last['sort'][1]}"
    assert page.hits[0]["_source"]["complaint_id"] == "3262046"


def test_parse_page_rejects_a_hit_without_sort_key() -> None:
    hit = make_hit(1, "2026-11-20T00:00:00.000Z")
    del hit["sort"]

    with pytest.raises(FatalAPIError, match="sort key"):
        parse_page(RawPage(1, API_BASE, 200, make_body([hit], total=1), None, 1, 0.1))


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("38", 38.0),
        (" 2 ", 2.0),
        ("0", 0.0),
        ("-5", 0.0),
        ("99999", RETRY_AFTER_CAP_SECONDS),
        ("Sat, 28 Nov 2026 12:00:30 GMT", 30.0),
        ("soon", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_retry_after(header: str | None, expected: float | None) -> None:
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)

    assert parse_retry_after(header, now) == expected


def test_backoff_grows_exponentially_with_bounded_jitter() -> None:
    assert [backoff_seconds(n, 0.0) for n in (1, 2, 3)] == [1.0, 2.0, 4.0]
    assert [backoff_seconds(n, 1.0) for n in (1, 2, 3)] == [2.0, 4.0, 8.0]
    assert backoff_seconds(30, 1.0) == BACKOFF_CAP_SECONDS
    assert backoff_seconds(30, 0.0) == BACKOFF_CAP_SECONDS / 2
