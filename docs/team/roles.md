# Team roles and ownership

Group 11, course 020IABDM2 Big Data Frameworks (Dr. Yehia Taher), USJ Saint Joseph University of Beirut.
Project option 2: checking and savings accounts.

Each member holds one primary role (brief, section 9). A role means being accountable for a part of the
platform: deciding, reviewing and being able to explain it. It does not mean working alone on it, and
everyone is expected to understand the complete pipeline and to take part in integration, testing and the
demonstration.

## 1. Roles

| Role | Member | GitHub | Primary responsibility | Individual evidence asked for by the brief |
|---|---|---|---|---|
| Data acquisition lead | Ghandi Mahmoud | `@Ghandiiii` | Historical download, API collector, scheduling, run metadata, failure handling | Collector code, an example run log, an explanation of the incremental logic |
| Data engineering lead | Ghadi El Basha | `@ghadielbasha` | Raw and curated layers, Spark transformations, schema, deduplication, data quality | Spark job, quality report, an explanation of record lineage |
| Database lead | Wassim Youssef | to be added | MongoDB document model, loading, indexes, queries | Schema rationale, query examples, index measurements |
| Analytics lead | Noura Chamas | to be added | Question design, metric definitions, analysis, interpretation | Reproducible notebook or script, an explanation of the findings |
| Visualisation and delivery lead | Abed El Rahmane Jaafir | `@abed-r-j` (repository owner) | Dashboard, service integration, documentation, demonstration coordination | Dashboard contribution, deployment files, operating guide |

The group sheet spells the last name of the fifth member "Abed Al Rahman Jaafir"; it is the same person.

## 2. Ownership per directory

The owner reviews every change to the path and keeps its documentation and tests current. The same table
is enforced for review requests by [`.github/CODEOWNERS`](../../.github/CODEOWNERS); where a member has no
GitHub handle on record yet, the repository owner is listed there until the handle is added.

| Path | Owner (role) | Where to find the evidence |
|---|---|---|
| `ingestion/`, `tests/unit/ingestion/`, `tests/integration/ingestion/` | Data acquisition lead | `docs/evidence/full_load_manifest.json`, `incremental_run_manifest.json`; [architecture.md](../architecture.md) section 3 |
| `processing/`, `tests/unit/processing/`, `tests/integration/processing/`, `config/taxonomy_mapping.yaml`, `config/quality_thresholds.yaml`, `config/scope.yaml` | Data engineering lead | `docs/evidence/quality_report.json`; [data-quality.md](../data-quality.md); [taxonomy-mapping.md](../taxonomy-mapping.md) |
| `database/`, `tests/unit/database/`, `tests/integration/database/` | Database lead | `database/schema.md`, `database/example_queries.md`, `docs/evidence/index_benchmark.md` |
| `analytics/`, `docs/analysis/` | Analytics lead | saved outputs in `analytics/outputs/` |
| `dashboard/`, `docker-compose.yml`, `docker/`, `scripts/`, `.github/`, `README.md`, `docs/` (except `docs/analysis/`) | Visualisation and delivery lead | the running dashboard; the operating guide |
| `config/settings.py`, `config/reference/`, `requirements/`, `tests/conftest.py`, `tests/fixtures/`, `data/sample/` | Shared: a change needs the review of the lead whose module reads it | `config/reference/SOURCE.md`, `tests/fixtures/README.md` |
| `docs/design/platform-contract.md` | Shared: binding for every module | changed only together with the code it describes |

## 3. Shared responsibilities

Every member, whatever the role:

- can start the stack, run the sample pipeline and the tests from an empty environment;
- can explain the path of one complaint from the raw archive to a number on the dashboard
  ([architecture.md](../architecture.md), "Lineage of one number");
- reviews at least one pull request outside the own module before the demonstration;
- keeps a personal contribution log and writes the own reflection (section 6);
- takes one part of the 15-minute demonstration and can answer questions on any part.

## 4. Working agreement

- **Branches and pull requests.** Work happens on short-lived branches named `<area>/<topic>`
  (for example `ingestion/retry-after`). `main` always passes CI. A pull request needs the review of the
  owner of every path it touches.
- **Commits.** Conventional prefixes (`feat`, `fix`, `docs`, `test`, `chore`, `data`) with the area in
  brackets, as in the existing history. One logical change per commit. Commit under your own name and
  e-mail so that the history shows who did what; never commit on behalf of another member.
- **The contract first.** A change that affects another module (a path, a field, an exit code) starts with
  an edit of `docs/design/platform-contract.md` in the same pull request, reviewed by the owners affected.
- **Definition of done.** Code has type hints and docstrings, `ruff check` and `ruff format --check` pass,
  tests for the change exist and pass, generated documentation is refreshed
  (`python -m scripts.build_docs`), and real numbers quoted in documentation come from a run, with the
  evidence saved under `docs/evidence/`.
- **Honest reporting.** Failures, gaps and things not verified are written down
  ([defects-log.md](../defects-log.md)), not left out.
- **Data and secrets.** No credential and no full dataset in Git. Tests use the test bucket and the test
  database only.
- **One Spark job at a time** on the shared development laptop; announce a long run in the team channel
  before starting it.
- **Meetings.** A short synchronisation at least twice a week during the build and daily in the week
  before the demonstration; notes are kept with
  [meeting-notes-template.md](meeting-notes-template.md) under `docs/team/meetings/`.
- **Language.** Code, comments, documentation and commit messages are in English.

## 5. Changing the assignment

Roles can change (illness, workload, a member wanting to learn another part). To change one:

1. Agree it in a team meeting and record the decision, the date and the reason in the meeting notes.
2. In one pull request: update the table in section 1, the table in section 2 if ownership moves, and
   `.github/CODEOWNERS`. Add GitHub handles here and in `CODEOWNERS` as soon as they are known.
3. The outgoing owner walks the incoming owner through the module, its tests and its open items
   ([requirements-traceability.md](../requirements-traceability.md), "Open items at a glance").
4. Both members note the hand-over in their contribution logs, so that the history stays truthful about
   who did what before and after.
5. Tell the lecturer if the change happens after roles were communicated.

## 6. Individual evidence

Each member keeps and submits personally:

- a contribution log: [contribution-log-template.md](contribution-log-template.md);
- a reflection of 500 to 750 words: [individual-reflection-template.md](individual-reflection-template.md).

These documents are written by the member concerned, in their own words, about work they did themselves.
Nobody fills them in for someone else. Version-control history supports them, and commit counts alone do
not establish the quality or extent of a contribution (brief, section 9).
