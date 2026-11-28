"""Download US Census Bureau state population estimates and build the reference file.

Sources (Population Estimates Program, public domain):

* Vintage 2020 state totals: 1 July estimates for 2010-2020 (2010 Census base).
  Used for the years before 2020.
* Vintage 2025 state totals: 1 July estimates for 2020-2025 (2020 Census base).
  Used for 2020 onwards.
* Vintage 2021 state totals: only its 1 April 2020 estimates base, which equals
  the 2020 Census count, is used as a validation control (not stored per year).

Output: ``config/reference/state_population.csv`` (one row per state, DC and
Puerto Rico per year) and ``state_population_provenance.json`` with the
checksums and control totals of this retrieval.

The HTTP client keeps its default User-Agent. Run inside the project image::

    docker compose run --rm -v ./config/reference:/app/config/reference app \
        python -m scripts.fetch_state_population
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from config.logging import get_logger, setup_logging
from config.settings import REFERENCE_DIR, STATE_CODES_FILE, STATE_POPULATION_FILE

LOG = get_logger("scripts.fetch_state_population")

_BASE_URL = "https://www2.census.gov/programs-surveys/popest/datasets"
CENSUS_2020_US_RESIDENT_POPULATION = 331_449_281
"""2020 Census resident population of the 50 states and the District of Columbia."""

FIRST_YEAR = 2012
STATE_SUMMARY_LEVEL = "040"
PUERTO_RICO_FIPS = "72"
EXPECTED_AREAS = 52
PROVENANCE_FILE = REFERENCE_DIR / "state_population_provenance.json"
_REQUEST_PAUSE_SECONDS = 1.5
_TIMEOUT_SECONDS = 60


@dataclass(frozen=True, slots=True)
class SourceFile:
    """One Census Bureau file and the estimate years taken from it."""

    vintage: str
    url: str
    years: tuple[int, ...]
    description: str


VINTAGE_2020 = SourceFile(
    vintage="Vintage 2020",
    url=f"{_BASE_URL}/2010-2020/state/totals/nst-est2020-alldata.csv",
    years=tuple(range(FIRST_YEAR, 2020)),
    description="Annual resident population estimates, 1 July, 2010 Census base",
)
VINTAGE_2025 = SourceFile(
    vintage="Vintage 2025",
    url=f"{_BASE_URL}/2020-2025/state/totals/NST-EST2025-ALLDATA.csv",
    years=tuple(range(2020, 2026)),
    description="Annual resident population estimates, 1 July, 2020 Census base",
)
VINTAGE_2021_CONTROL = SourceFile(
    vintage="Vintage 2021",
    url=f"{_BASE_URL}/2020-2021/state/totals/NST-EST2021-alldata.csv",
    years=(),
    description="1 April 2020 estimates base (equals the 2020 Census count); validation only",
)


def download(session: requests.Session, source: SourceFile) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """Download one source file; return its state-level rows and its provenance record."""
    response = session.get(source.url, timeout=_TIMEOUT_SECONDS)
    response.raise_for_status()
    body = response.content
    rows = [
        row
        for row in csv.DictReader(io.StringIO(body.decode("latin-1")))
        if row["SUMLEV"] == STATE_SUMMARY_LEVEL
    ]
    provenance = {
        "vintage": source.vintage,
        "description": source.description,
        "url": source.url,
        "retrieved_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "http_status": response.status_code,
        "last_modified": response.headers.get("Last-Modified"),
        "size_bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
        "years_used": list(source.years),
        "state_level_rows": len(rows),
    }
    return rows, provenance


def load_state_codes() -> dict[str, str]:
    """Return ``{state name: two-letter code}`` from the reference file."""
    with STATE_CODES_FILE.open(encoding="utf-8", newline="") as handle:
        return {row["name"]: row["code"] for row in csv.DictReader(handle)}


def build_rows(
    sources: list[tuple[SourceFile, list[dict[str, str]]]], codes_by_name: dict[str, str]
) -> list[dict[str, Any]]:
    """Return one output row per area and year, sorted by state code then year."""
    output: list[dict[str, Any]] = []
    for source, rows in sources:
        for row in rows:
            code = codes_by_name[row["NAME"]]
            output.extend(
                {
                    "state": code,
                    "state_name": row["NAME"],
                    "state_fips": row["STATE"],
                    "year": year,
                    "population": int(row[f"POPESTIMATE{year}"]),
                    "reference_date": f"{year}-07-01",
                    "vintage": source.vintage,
                }
                for year in source.years
            )
    return sorted(output, key=lambda item: (item["state"], item["year"]))


def control_totals(rows: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    """Return, per year, the number of areas and the population of the 50 states plus DC."""
    totals: dict[str, dict[str, int]] = {}
    for row in rows:
        year = totals.setdefault(
            str(row["year"]), {"areas": 0, "states_and_dc_population": 0, "puerto_rico": 0}
        )
        year["areas"] += 1
        if row["state_fips"] == PUERTO_RICO_FIPS:
            year["puerto_rico"] = row["population"]
        else:
            year["states_and_dc_population"] += row["population"]
    return totals


def validate(rows: list[dict[str, Any]], census_base_rows: list[dict[str, str]]) -> dict[str, Any]:
    """Run the quality checks; raise ``ValueError`` on any failure."""
    census_2020_total = sum(
        int(row["ESTIMATESBASE2020"]) for row in census_base_rows if row["STATE"] != PUERTO_RICO_FIPS
    )
    totals = control_totals(rows)
    keys = {(row["state"], row["year"]) for row in rows}
    checks = {
        "areas_per_year_equal_52": all(year["areas"] == EXPECTED_AREAS for year in totals.values()),
        "no_duplicate_state_year": len(keys) == len(rows),
        "all_populations_positive": all(row["population"] > 0 for row in rows),
        "census_2020_states_and_dc_total": census_2020_total,
        "census_2020_total_matches_published_count": census_2020_total == CENSUS_2020_US_RESIDENT_POPULATION,
    }
    failed = [name for name, passed in checks.items() if passed is False]
    if failed:
        raise ValueError(f"population reference checks failed: {failed}")
    return {"checks": checks, "control_totals_per_year": totals}


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    """Write the reference CSV with LF line endings."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=STATE_POPULATION_FILE, help="output CSV")
    parser.add_argument("--provenance-out", type=Path, default=PROVENANCE_FILE, help="provenance JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Download, validate and write the state population reference."""
    args = parse_args(argv)
    setup_logging()
    session = requests.Session()
    downloaded: list[tuple[SourceFile, list[dict[str, str]]]] = []
    provenance: list[dict[str, Any]] = []
    for source in (VINTAGE_2020, VINTAGE_2025, VINTAGE_2021_CONTROL):
        rows, record = download(session, source)
        LOG.info("downloaded census file", extra=record)
        downloaded.append((source, rows))
        provenance.append(record)
        time.sleep(_REQUEST_PAUSE_SECONDS)

    output = build_rows(downloaded[:2], load_state_codes())
    report = validate(output, downloaded[2][1])
    write_csv(args.out, output)
    payload = {
        "generated_by": "python -m scripts.fetch_state_population",
        "output_file": args.out.name,
        "output_rows": len(output),
        "output_sha256": hashlib.sha256(args.out.read_bytes()).hexdigest(),
        "years": sorted({row["year"] for row in output}),
        "sources": provenance,
        **report,
    }
    args.provenance_out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    LOG.info("state population written", extra={"rows": len(output), "checks": report["checks"]})
    return 0


if __name__ == "__main__":
    sys.exit(main())
