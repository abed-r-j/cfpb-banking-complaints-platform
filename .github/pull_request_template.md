## What and why

<!-- One or two sentences: the problem and the change. Link the issue if there is one. -->

## Area

- [ ] ingestion
- [ ] processing (Spark, quality, mapping)
- [ ] database (MongoDB, orchestrator)
- [ ] analytics
- [ ] dashboard
- [ ] configuration, Docker, CI
- [ ] documentation

## How it was verified

<!-- Commands you ran and what they showed. Real numbers, not "works for me". -->

```
docker compose run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache <paths>
```

## Checklist

- [ ] `ruff check .` and `ruff format --check .` pass
- [ ] Tests for the change exist and pass; I ran only one Spark job or test run at a time
- [ ] No secret, no `.env`, no full dataset and no file above 1 MB under `analytics/outputs/`
- [ ] If an interface changed (path, field, exit code): `docs/design/platform-contract.md` is updated in this pull request
- [ ] If a schema, mapping, threshold or evidence file changed: `python -m scripts.build_docs` was run
- [ ] Numbers quoted in documentation come from a run, with the evidence under `docs/evidence/`
- [ ] Wording: counts and shares together; no causal claim; no ranking of companies as better or worse
- [ ] I am the author of these commits and they are under my own name

## Notes for the reviewer

<!-- Anything not obvious: trade-offs, things deliberately left out, follow-ups. -->
