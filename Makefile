# Local development workflow for IPTV-API.
# Docker targets are the default path; `service`/`test` run on the host.

COMPOSE_DEV := docker compose -f docker-compose.dev.yml
COMPOSE_PROD := docker compose

# Host Python: pipenv (project standard) -> local venv -> system python3.
# Override for one call: `make test PY=/path/to/python`.
PY ?= $(shell if command -v pipenv >/dev/null 2>&1; then echo "pipenv run python"; \
	elif [ -x .venv/bin/python ]; then echo .venv/bin/python; \
	elif [ -x .debugvenv/bin/python ]; then echo .debugvenv/bin/python; \
	else echo python3; fi)

.DEFAULT_GOAL := help

.PHONY: help dev dev-build dev-up dev-restart dev-logs dev-shell dev-ps dev-down \
        build deploy service test clean

help:  ## List available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ---- Docker dev (source mounted, single dev subscribe source) ----

dev:  ## Build + run dev stack in foreground (Ctrl-C to stop)
	$(COMPOSE_DEV) up --build

dev-build:  ## Rebuild the dev image without starting it
	$(COMPOSE_DEV) build

dev-up:  ## Build + start dev stack detached
	$(COMPOSE_DEV) up --build -d

dev-restart:  ## Restart dev container to pick up mounted source/config edits
	$(COMPOSE_DEV) restart

dev-logs:  ## Follow dev container logs
	$(COMPOSE_DEV) logs -f

dev-shell:  ## Open a shell inside the running dev container
	$(COMPOSE_DEV) exec iptv-api-dev sh

dev-ps:  ## Show dev container status
	$(COMPOSE_DEV) ps

dev-down:  ## Stop and remove dev container + network (keeps output/)
	$(COMPOSE_DEV) down

# ---- Production-ish ----

build:  ## Build production image (tag: iptv-api)
	docker build -t iptv-api .

deploy:  ## Start production compose stack detached
	$(COMPOSE_PROD) up -d --build

# ---- Host ----

service:  ## Run the Flask service on the host
	$(PY) service/app.py

test:  ## Run the test suite (override args with `make test PYTEST_ARGS=...`)
	$(PY) -m pytest $(PYTEST_ARGS)

# ---- Housekeeping ----

clean:  ## Remove generated output (results, cache, logs)
	@rm -rf output/data output/epg output/log output/*.log
	@echo "Cleaned output data"
