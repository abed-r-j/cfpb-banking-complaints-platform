"""Client of the CFPB consumer-complaint search API.

Facts this client relies on (probed live, see ``docs/design/platform-contract.md`` section 1):

- only ``search_after`` paginates (``frm`` is ignored); the cursor is ``<sort[0]>_<sort[1]>`` of the last hit;
- ``date_received_min`` and ``date_received_max`` are both inclusive UTC days;
- ``product`` is an exact label and is repeated once per label for an OR filter;
- the edge rejects browser-like and custom User-Agents, so the session keeps the default of ``requests``;
- throttling answers HTTP 429 with ``Retry-After``.

The raw body of every page is handed to the caller before it is parsed, so it
can be stored verbatim first.
"""

from __future__ import annotations

import json
import random
import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import requests

from config.logging import get_logger
from config.settings import Settings, in_scope_products

SORT_ORDER = "created_date_asc"
RETRYABLE_STATUS_CODES = frozenset({424, 429})
BACKOFF_BASE_SECONDS = 2.0
BACKOFF_CAP_SECONDS = 120.0
RETRY_AFTER_CAP_SECONDS = 120.0
"""Longest ``Retry-After`` honoured: a server asking for more makes the run fail instead of hang."""
CONNECT_TIMEOUT_SECONDS = 10.0
"""Time allowed to open the connection; ``API_TIMEOUT_SECONDS`` bounds the wait for the response."""

log = get_logger(__name__)


class APIError(Exception):
    """Base class of the errors raised by :class:`CFPBClient`."""


class RetryableError(APIError):
    """A request failed in a way that is worth retrying (429, 424, 5xx, timeout, connection error)."""

    def __init__(self, message: str, *, status_code: int | None = None, retry_after: float | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


class FatalAPIError(APIError):
    """A request failed in a way that retrying cannot fix, or the retries are exhausted."""

    def __init__(self, message: str, *, status_code: int | None = None, attempts: int = 1):
        super().__init__(message)
        self.status_code = status_code
        self.attempts = attempts


@dataclass(frozen=True, slots=True)
class RawPage:
    """One HTTP 200 response, exactly as received."""

    number: int
    url: str
    status_code: int
    body: bytes
    search_after: str | None
    attempts: int
    elapsed_seconds: float


@dataclass(frozen=True, slots=True)
class Page:
    """A raw page together with its parsed content."""

    raw: RawPage
    payload: dict[str, Any]
    hits: list[dict[str, Any]]
    total: int
    meta: dict[str, Any]
    next_search_after: str | None

    @property
    def records(self) -> int:
        """Number of complaints on this page."""
        return len(self.hits)


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Return the delay in seconds of a ``Retry-After`` header (delta-seconds or HTTP date)."""
    if value is None or not value.strip():
        return None
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        try:
            moment = parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        seconds = (moment - (now or datetime.now(UTC))).total_seconds()
    return min(max(seconds, 0.0), RETRY_AFTER_CAP_SECONDS)


def backoff_seconds(attempt: int, jitter: float) -> float:
    """Return the wait before retry number ``attempt`` (1-based): capped exponential with jitter.

    ``jitter`` is a number in ``[0, 1)``; the result lies between half of the
    exponential step and the full step ("equal jitter").
    """
    step = min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * 2 ** (attempt - 1))
    return step / 2 + step / 2 * jitter


def parse_page(raw: RawPage) -> Page:
    """Parse the body of ``raw``; raise :class:`FatalAPIError` when it is not a search response."""
    try:
        payload = json.loads(raw.body)
        hits = payload["hits"]["hits"]
        total = int(payload["hits"]["total"]["value"])
    except (ValueError, KeyError, TypeError) as error:
        raise FatalAPIError(
            f"page {raw.number} is not a valid search response ({type(error).__name__}: {error})",
            status_code=raw.status_code,
            attempts=raw.attempts,
        ) from error
    if not isinstance(hits, list):
        raise FatalAPIError(f"page {raw.number}: hits.hits is not a list", status_code=raw.status_code)
    return Page(
        raw=raw,
        payload=payload,
        hits=hits,
        total=total,
        meta=payload.get("_meta") or {},
        next_search_after=_cursor_of_last_hit(hits),
    )


def _cursor_of_last_hit(hits: list[dict[str, Any]]) -> str | None:
    """Return the ``search_after`` value that continues after the last hit, if any."""
    if not hits:
        return None
    sort_key = hits[-1].get("sort")
    if not isinstance(sort_key, list) or len(sort_key) != 2:
        raise FatalAPIError(f"last hit has no usable sort key: {sort_key!r}")
    return f"{sort_key[0]}_{sort_key[1]}"


class CFPBClient:
    """Rate-limited, retrying reader of the complaint search endpoint.

    ``sleep``, ``clock`` and ``jitter`` are injectable so tests run instantly
    and deterministically.
    """

    def __init__(
        self,
        base_url: str,
        products: Sequence[str],
        *,
        page_size: int,
        min_interval_seconds: float,
        max_retries: int,
        timeout_seconds: float,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        if not products:
            raise ValueError("at least one product label is required")
        self.base_url = base_url
        self.products = tuple(products)
        self.page_size = page_size
        self.min_interval_seconds = min_interval_seconds
        self.max_retries = max_retries
        self.timeout_seconds = timeout_seconds
        self.session = session or requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._jitter = jitter
        self._last_request_at: float | None = None
        self.request_count = 0
        self.retry_count = 0
        self.http_statuses: Counter[str] = Counter()
        self.last_search_after: str | None = None

    @classmethod
    def from_settings(cls, settings: Settings, **overrides: Any) -> CFPBClient:
        """Return a client for the endpoint, scope and limits configured in ``settings``."""
        return cls(
            settings.cfpb_api_base,
            in_scope_products(),
            page_size=settings.api_page_size,
            min_interval_seconds=settings.api_min_interval_seconds,
            max_retries=settings.api_max_retries,
            timeout_seconds=settings.api_timeout_seconds,
            **overrides,
        )

    def build_params(
        self, date_min: date, date_max: date, search_after: str | None = None
    ) -> list[tuple[str, str]]:
        """Return the query parameters of one page (``product`` repeated once per label)."""
        params = [("product", label) for label in self.products]
        params += [
            ("date_received_min", date_min.isoformat()),
            ("date_received_max", date_max.isoformat()),
            ("sort", SORT_ORDER),
            ("size", str(self.page_size)),
            ("no_aggs", "true"),
        ]
        if search_after is not None:
            params.append(("search_after", search_after))
        return params

    def describe_params(self, date_min: date, date_max: date) -> dict[str, Any]:
        """Return the non-secret parameters of a collection, for logs and manifests."""
        return {
            "product": list(self.products),
            "date_received_min": date_min.isoformat(),
            "date_received_max": date_max.isoformat(),
            "sort": SORT_ORDER,
            "size": self.page_size,
            "no_aggs": "true",
        }

    def fetch_page(
        self, date_min: date, date_max: date, search_after: str | None = None, number: int = 1
    ) -> RawPage:
        """Fetch one page, retrying transient failures; raise :class:`FatalAPIError` otherwise."""
        params = self.build_params(date_min, date_max, search_after)
        attempts_allowed = self.max_retries + 1
        for attempt in range(1, attempts_allowed + 1):
            try:
                return self._request_once(params, search_after, number, attempt)
            except RetryableError as error:
                if attempt == attempts_allowed:
                    raise FatalAPIError(
                        f"page {number} still failing after {attempt} attempts: {error}",
                        status_code=error.status_code,
                        attempts=attempt,
                    ) from error
                wait = self._retry_wait(attempt, error)
                self.retry_count += 1
                log.warning(
                    "request failed, retrying",
                    extra={
                        "endpoint": self.base_url,
                        "page": number,
                        "attempt": attempt,
                        "max_attempts": attempts_allowed,
                        "http_status": error.status_code,
                        "retry_after": error.retry_after,
                        "wait_seconds": round(wait, 3),
                        "error": str(error),
                    },
                )
                self._sleep(wait)
        raise AssertionError("unreachable: the retry loop either returns or raises")

    def iter_pages(
        self,
        date_min: date,
        date_max: date,
        *,
        first_page_number: int = 1,
        before_parse: Callable[[RawPage], None] | None = None,
    ) -> Iterator[Page]:
        """Yield every page of ``[date_min, date_max]`` (inclusive) in ``created_date_asc`` order.

        ``before_parse`` receives the raw page before its body is parsed; the
        collector uses it to store the bytes verbatim. Iteration stops after
        the first page that holds fewer than ``page_size`` hits.
        """
        if date_min > date_max:
            raise ValueError(f"date_min {date_min} is after date_max {date_max}")
        search_after: str | None = None
        number = first_page_number
        while True:
            raw = self.fetch_page(date_min, date_max, search_after, number)
            if before_parse is not None:
                before_parse(raw)
            page = parse_page(raw)
            yield page
            if page.records < self.page_size or page.next_search_after is None:
                return
            search_after = page.next_search_after
            self.last_search_after = search_after
            number += 1

    def _retry_wait(self, attempt: int, error: RetryableError) -> float:
        """Return the wait before the next attempt: backoff, but never shorter than ``Retry-After``."""
        wait = backoff_seconds(attempt, self._jitter())
        if error.retry_after is not None:
            wait = max(wait, error.retry_after)
        return wait

    def _respect_min_interval(self) -> None:
        """Sleep until at least ``min_interval_seconds`` have passed since the previous request."""
        if self._last_request_at is not None:
            remaining = self.min_interval_seconds - (self._clock() - self._last_request_at)
            if remaining > 0:
                self._sleep(remaining)

    def _request_once(
        self, params: list[tuple[str, str]], search_after: str | None, number: int, attempt: int
    ) -> RawPage:
        """Send one request; classify the outcome as a page, a retryable or a fatal error."""
        self._respect_min_interval()
        started = self._clock()
        self._last_request_at = started
        self.request_count += 1
        try:
            # (connect, read): an unreachable host fails in seconds, a slow answer may take longer.
            timeout = (min(CONNECT_TIMEOUT_SECONDS, self.timeout_seconds), self.timeout_seconds)
            response = self.session.get(self.base_url, params=params, timeout=timeout)
            body = response.content
        except (
            requests.Timeout,
            requests.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
        ) as error:
            self.http_statuses[type(error).__name__] += 1
            raise RetryableError(f"{type(error).__name__}: {error}") from error
        status = response.status_code
        self.http_statuses[str(status)] += 1
        if status == requests.codes.ok:
            return RawPage(
                number=number,
                url=response.url,
                status_code=status,
                body=body,
                search_after=search_after,
                attempts=attempt,
                elapsed_seconds=round(self._clock() - started, 3),
            )
        if status in RETRYABLE_STATUS_CODES or status >= 500:
            raise RetryableError(
                f"HTTP {status} from {self.base_url}",
                status_code=status,
                retry_after=parse_retry_after(response.headers.get("Retry-After")),
            )
        raise FatalAPIError(
            f"HTTP {status} from {self.base_url}: {response.text[:200]}",
            status_code=status,
            attempts=attempt,
        )
