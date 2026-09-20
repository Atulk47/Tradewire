# Tradewire developer workflow.
# Targets that belong to a later phase print a notice until that phase lands.

.DEFAULT_GOAL := help
.PHONY: help install up down restart logs ps lint fmt typecheck test test-unit \
        test-property test-integration test-replay cov seed demo reconcile replay \
        plots topics clean

help: ## Show available targets
	@echo "Tradewire targets:"
	@echo "  make install      - sync the Python environment [uv]"
	@echo "  make up           - start the infra stack and wait until healthy"
	@echo "  make down         - stop the stack"
	@echo "  make restart      - down then up"
	@echo "  make logs         - follow container logs"
	@echo "  make ps           - list containers"
	@echo "  make lint         - ruff lint check"
	@echo "  make fmt          - ruff format + autofix"
	@echo "  make typecheck    - mypy"
	@echo "  make test         - run the full test suite"
	@echo "  make cov          - unit tests with coverage on core/"
	@echo "  make seed         - seed traders/instruments/deposits   [phase 2]"
	@echo "  make demo         - run trading bots for 60s            [phase 9]"
	@echo "  make reconcile    - run invariant checks now            [phase 8]"
	@echo "  make replay       - rebuild engine state from offset 0  [phase 6]"
	@echo "  make plots        - render benchmark charts             [phase 8]"

# --- environment ---------------------------------------------------------
install: ## Sync the uv-managed virtualenv
	uv sync

# --- infrastructure ------------------------------------------------------
up: ## Start infra and block until every container is healthy
	docker compose up -d --wait

down: ## Stop and remove containers
	docker compose down

restart: down up ## Restart the stack

logs: ## Follow all container logs
	docker compose logs -f

ps: ## Show container status
	docker compose ps

# --- code quality --------------------------------------------------------
lint: ## Lint with ruff
	uv run ruff check .

fmt: ## Format and autofix with ruff
	uv run ruff format .
	uv run ruff check --fix .

typecheck: ## Type-check with mypy
	uv run mypy core services shared

# --- tests ---------------------------------------------------------------
test: ## Run the full test suite
	uv run pytest

test-unit: ## Unit tests only
	uv run pytest tests/unit

test-property: ## Property-based tests only
	uv run pytest tests/property

test-integration: ## Integration tests (needs Docker for Testcontainers)
	uv run pytest -m integration tests/integration

test-replay: ## Replay/determinism tests
	uv run pytest -m replay tests/replay

cov: ## Unit tests with coverage on core/
	uv run pytest --cov=core --cov-report=term-missing tests/unit

# --- database ------------------------------------------------------------
migrate: ## Apply all database migrations
	uv run alembic upgrade head

migrate-down: ## Roll back the last migration
	uv run alembic downgrade -1

revision: ## Autogenerate a migration: make revision NAME="what changed"
	uv run alembic revision --autogenerate -m "$(NAME)"

seed: ## Seed demo traders, instruments and opening deposits
	uv run python -m scripts.seed

seed-reset: ## Wipe data tables and re-seed
	uv run python -m scripts.seed --reset

topics: ## Create the Kafka topics
	uv run python -m scripts.create_topics

replay: ## Rebuild engine state from orders.commands (offset 0); --verify diffs vs the live log
	uv run python -m scripts.replay --verify

# --- phase-gated targets (implemented in the noted phase) ----------------

demo: ## Run three trading bots against the API for 60 seconds
	uv run python bench/demo.py

bench: ## Run the engine-throughput and recovery benchmarks
	uv run python -m bench.engine_throughput
	uv run python -m bench.recovery_time

reconcile: ## Run every invariant check against Postgres once (exit 1 on any failure)
	uv run python -m services.reconciler --once

plots: ## Render benchmark charts into docs/images/
	uv run python bench/plots.py

clean: ## Remove caches
	docker compose down -v
