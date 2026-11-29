# Contributing

This repository is a course project (020IABDM2 Big Data Frameworks, USJ, Group 11). It is developed by the
five members of the group; this page is the working procedure for them and for anyone who wants to
reproduce or extend the platform.

Read first: [`docs/design/platform-contract.md`](docs/design/platform-contract.md) (binding rules shared
by all modules) and [`docs/team/roles.md`](docs/team/roles.md) (who owns what).

## Set up

Requirements: Docker Desktop (or Docker Engine with Compose v2) with at least 8 GB of memory for Docker,
and Git. No local Python is needed: everything runs in containers.

```powershell
Copy-Item .env.example .env        # then replace the placeholder credentials
.\scripts\tasks.ps1 build          # two images; the first build downloads PySpark (434 MB)
.\scripts\tasks.ps1 up             # MinIO, bucket initialisation, MongoDB
.\scripts\tasks.ps1 historical --sample
.\scripts\tasks.ps1 test -m unit
```

If PowerShell refuses to run the script (execution policy), run
`Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` once in that window, or call
`powershell -ExecutionPolicy Bypass -File .\scripts\tasks.ps1 <task>`. If the repository was downloaded
as a ZIP file, also run `Unblock-File .\scripts\tasks.ps1`.

On Linux and macOS, `make <task>` has the same targets (`make help`). The containers run as uid 1000; a
host user with another uid first runs `chmod -R a+rwX analytics/outputs docs/evidence data/sample`.

## Rules that protect the data and the machine

- **One Spark job or test run at a time.** Two Spark containers do not fit in 8 GB of Docker memory and
  crash each other ([`docs/defects-log.md`](docs/defects-log.md), D-04).
- **Tests never touch real data.** They use `cfpb-lake-test` and `cfpb_test` (or scratch names ending in
  `-test` / `_test`); the settings refuse anything else in the test environment. Do not work around it.
- **Do not call the CFPB API from tests.** Use the stored responses in `tests/fixtures/`. Manual collection
  keeps at least 1.5 s between requests and the default `python-requests` User-Agent.
- **Never commit** `.env`, credentials, the full dataset, or a file above 1 MB under `analytics/outputs/`.
- **The raw layer is immutable.** Nothing in `raw/` is ever modified or overwritten.

## Workflow

1. Create a branch `<area>/<topic>` from `main`.
2. Make the change with its tests. If it alters something another module relies on (an object key, a
   field, an exit code, a collection), edit `docs/design/platform-contract.md` in the same pull request.
3. Run the checks below.
4. Open a pull request using the template. The owners of the touched paths are requested automatically
   (`.github/CODEOWNERS`). CI must pass.
5. Squash or keep the commits as long as each one is a logical unit under your own name.

Commit messages follow the existing history: `type(area): summary`, with `type` one of `feat`, `fix`,
`docs`, `test`, `chore`, `data`.

## Checks before a pull request

```sh
docker compose run --rm --no-deps app ruff check .
docker compose run --rm --no-deps app ruff format --check .
docker compose run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache <the directories you touched>
docker compose run --rm --no-deps app python -m scripts.build_docs --check
```

`.\scripts\tasks.ps1 lint` (`make lint`) runs the first two commands, as the CI lint job does.

The repository is mounted read-only in the containers. To let a tool write (formatting, regenerating
documentation), mount the directory it writes to, for example:

```powershell
docker compose run --rm --no-deps -v "${PWD}:/work" -w /work app ruff format .
docker compose run --rm --no-deps -v "${PWD}/docs:/app/docs" app python -m scripts.build_docs
```

Optional: `pre-commit install` runs the same ruff checks on each commit (`.pre-commit-config.yaml`).

## Code standards

- Python 3.12, type hints on every function, docstrings on public functions, `pathlib` for paths.
- `ruff` is the only linter and formatter; its configuration is in `pyproject.toml` (line length 110).
- Logging is structured JSON through `config.logging`, with the `run_id` on every line. No `print` in
  library code (command-line entry points print one JSON summary).
- Configuration comes from environment variables through `config.settings.get_settings()`; object keys are
  built only through `get_settings().lake`.
- Business rules live in `config/*.yaml` and `processing/`; other modules do not re-implement them.
- Text files use LF line endings (`.gitattributes`); PowerShell scripts use CRLF.
- Dependencies are pinned exactly in `requirements/*.txt`. Adding one means rebuilding the images.

## Tests

- Mark every test `unit`, `integration` or `e2e` (`pytestmark = pytest.mark.unit`). Unit tests need no
  service and no network.
- A defect that is fixed gets a test that fails without the fix, and an entry in
  [`docs/defects-log.md`](docs/defects-log.md).
- A new curation rule gets a row in `tests/fixtures/bad_records.csv` or a case in the transform tests,
  with the expected outcome written down first.

## Documentation

- Tables that restate code, configuration or evidence are generated: run `python -m scripts.build_docs`
  after changing a schema, the taxonomy mapping, the quality thresholds or `docs/evidence/`.
- Quote real numbers only, and say where they come from.
- When writing about results: give counts and shares together; make no causal claim; never rank companies
  as better or worse or present complaint counts as a measure of quality; complaints are not a sample of
  customers; `days_to_referral` is CFPB receipt-to-referral time; population rates are per resident.

## Changing the taxonomy mapping or the quality thresholds

Both are analytical decisions, not implementation details. A change needs the review of the data
engineering lead and the analytics lead, a bump of `mapping_version` or of the thresholds `version`, and a
re-run of `curate` and `load`. Thresholds are not adjusted to make a failing run pass.
