# Task runner for Linux, macOS and CI (same targets as scripts/tasks.ps1).
# Extra arguments:  make test ARGS="-m unit"    make historical ARGS="--sample"

SHELL := /bin/sh
COMPOSE := docker compose
ALL_PROFILES := --profile jobs --profile scheduler --profile dashboard
PIPELINE := $(COMPOSE) run --rm app python -m scripts.pipeline
CACHE_FILE := data/cache/complaints.csv.zip
ARGS ?=

.DEFAULT_GOAL := help
.PHONY: help up down build status logs reset historical incremental curate load bad-records scheduler dashboard analysis test lint sample curated-sample

help: ## Show this help
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-12s %s\n", $$1, $$2}'

up: ## Start MinIO, create the buckets, start MongoDB (waits until healthy)
	@test -f .env || { echo "No .env file. Copy .env.example to .env and set the credentials first."; exit 1; }
	$(COMPOSE) up -d --wait minio mongo
	$(COMPOSE) up minio-init

down: ## Stop every container (volumes and data are kept)
	$(COMPOSE) $(ALL_PROFILES) down

build: ## Build the two images (cfpb-platform-spark, cfpb-platform-base)
	$(COMPOSE) $(ALL_PROFILES) build app dashboard

status: ## Container status and the pipeline status summary
	$(COMPOSE) $(ALL_PROFILES) ps --all
	@if [ -f scripts/pipeline.py ]; then $(PIPELINE) status $(ARGS); fi

logs: ## Follow the logs (ARGS=<service> to pick one)
	$(COMPOSE) $(ALL_PROFILES) logs --follow --tail 100 $(ARGS)

reset: ## Stop everything AND DELETE the data volumes (asks for confirmation)
	@echo "This stops the stack and DELETES the volumes minio-data, mongo-data and spark-tmp"
	@echo "(the raw archive copies, the curated dataset and the MongoDB database)."
	@printf 'Type "reset" to confirm: '; read answer; \
	if [ "$$answer" = "reset" ]; then $(COMPOSE) $(ALL_PROFILES) down --volumes; \
	else echo "Aborted; nothing was deleted."; fi

historical: ## Full historical load: raw archive, staging, curation, MongoDB (ARGS=--sample: empty stack only)
	@case " $(ARGS) " in \
	  *" --sample "*|*" --cache-file "*) set -- $(ARGS) ;; \
	  *) if [ -f $(CACHE_FILE) ]; then echo "reusing $(CACHE_FILE)"; set -- --cache-file $(CACHE_FILE) $(ARGS); else set -- $(ARGS); fi ;; \
	esac; \
	echo "$(PIPELINE) historical $$*"; $(PIPELINE) historical "$$@"

incremental: ## Incremental API collection, curation, MongoDB (ARGS="--from D --to D")
	$(PIPELINE) incremental $(ARGS)

curate: ## Rebuild the curated dataset and aggregates from the raw layer
	$(PIPELINE) curate $(ARGS)

load: ## Load the curated dataset into MongoDB
	$(PIPELINE) load $(ARGS)

bad-records: ## Curate the 17 known bad records locally and print the rejects (no lake, no MongoDB)
	$(COMPOSE) run --rm --no-deps app python -m scripts.pipeline demo-bad-records

scheduler: ## Start the 12-hourly incremental scheduler in the background
	$(COMPOSE) --profile scheduler up -d scheduler

dashboard: ## Start the Streamlit dashboard on http://localhost:8501
	$(COMPOSE) --profile dashboard up -d --wait dashboard
	@echo "Dashboard: http://localhost:8501"

analysis: ## Answer the five analytical questions into analytics/outputs (tables, figures, report)
	$(COMPOSE) run --rm app python -m analytics.analysis $(ARGS)

test: ## Run the test suite against the test bucket and database (ARGS go to pytest)
	$(COMPOSE) run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache $(ARGS)

lint: ## ruff check and ruff format --check (as in CI); refuse files above 1 MB in analytics/outputs
	$(COMPOSE) run --rm --no-deps app ruff check .
	$(COMPOSE) run --rm --no-deps app ruff format --check .
	@large=$$(find analytics/outputs -type f -size +1024k 2>/dev/null); \
	if [ -n "$$large" ]; then echo "$$large"; echo "analytics/outputs contains files above 1 MB; remove them or add them to .gitignore."; exit 1; fi

sample: ## Rebuild data/sample and docs/evidence/full_archive_profile.json from the cached archive
	$(COMPOSE) run --rm --no-deps -v "$(CURDIR)/data/sample:/app/data/sample" app python -m scripts.make_sample $(ARGS)

curated-sample: ## Rebuild data/sample/curated_sample.csv from the committed raw sample (ARGS=--check)
	$(COMPOSE) run --rm --no-deps -v "$(CURDIR)/data/sample:/app/data/sample" app python -m scripts.make_curated_sample $(ARGS)
