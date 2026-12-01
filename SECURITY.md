# Security

## Scope

This is a course project that runs on a developer's machine with Docker Compose. It is not operated as a
service and is not hardened for exposure to a network. It processes public data only (the CFPB Consumer
Complaint Database and US Census population estimates): no personal data beyond what the CFPB
publishes, and no complaint narratives. The technical report in `report/` names the five group members
with their student IDs, published by their decision.

## Credentials

- The only credentials are the MinIO root user and password of the local stack. They are read from `.env`,
  which is git-ignored. `.env.example` contains placeholders only (`change-me-...`); replace them when you
  copy the file.
- These are **local development credentials**. They protect nothing outside the developer's machine: the
  published ports of MinIO (9000, 9001), MongoDB (27017) and the dashboard (8501) are bound to
  `127.0.0.1`.
- MongoDB runs without authentication, which is acceptable only because it listens on the loopback
  interface. Do not change the port bindings to `0.0.0.0` and do not reuse this Compose file on a shared
  or public host without adding authentication and TLS.
- The CFPB API and archive need no key. The Census data is read from public flat files, so no API key is
  stored either.
- CI uses the placeholder values of `.env.example` for a throw-away stack on the runner and needs no
  repository secret.

## What must never be committed

`.env`, any real credential or token, the full dataset (`data/` is git-ignored except `data/sample/`), and
private keys. If a secret is committed by mistake: rotate it first, then remove it from the history, and
tell the repository owner.

## Design choices that limit damage

- Containers run as a non-root user; the repository is mounted read-only into them.
- Tests are confined to a test bucket and a test database by the settings themselves.
- The raw layer is never overwritten, so a faulty job cannot destroy source data.
- Dependencies and image tags are pinned; the Spark connector jars are verified against the checksums
  published on Maven Central when the image is built. Dependabot proposes updates monthly.
- The collector identifies itself with the default `python-requests` User-Agent and rate-limits itself
  (at least 1.5 s between requests).

## Reporting a problem

Report a vulnerability privately to the repository owner: use the "Report a vulnerability" button on the
repository's Security tab when it is shown (it appears only while private vulnerability reporting is
enabled in the repository settings), or contact `@abed-r-j` directly on GitHub. Please do not open a
public issue for a vulnerability. As a student project there is no
guaranteed response time; reports are read and answered as soon as a team member can.
