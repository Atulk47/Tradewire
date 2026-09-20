# make.ps1 — Windows fallback for running Makefile targets without GNU Make.
# Usage:  .\make.ps1 up     |  .\make.ps1 test  |  .\make.ps1 lint
# If GNU Make is installed (winget install ezwinports.make) you can use `make` directly.
param(
    [Parameter(Position = 0)]
    [string]$Target = "help"
)

$ErrorActionPreference = "Stop"

switch ($Target) {
    "install"   { uv sync }
    "up"        { docker compose up -d --wait }
    "down"      { docker compose down }
    "restart"   { docker compose down; docker compose up -d --wait }
    "logs"      { docker compose logs -f }
    "ps"        { docker compose ps }
    "lint"      { uv run ruff check . }
    "fmt"       { uv run ruff format .; uv run ruff check --fix . }
    "typecheck" { uv run mypy core services shared }
    "test"      { uv run pytest }
    "test-unit" { uv run pytest tests/unit }
    "cov"       { uv run pytest --cov=core --cov-report=term-missing tests/unit }
    "migrate"   { uv run alembic upgrade head }
    "seed"      { uv run python -m scripts.seed }
    "seed-reset" { uv run python -m scripts.seed --reset }
    "topics"    { uv run python -m scripts.create_topics }
    "demo"      { uv run python bench/demo.py }
    "bench"     { uv run python -m bench.engine_throughput; uv run python -m bench.recovery_time }
    "reconcile" { uv run python -m services.reconciler --once }
    "replay"    { uv run python -m scripts.replay --verify }
    "plots"     { uv run python bench/plots.py }
    default {
        Write-Host "Tradewire (make.ps1). Targets: install up down restart logs ps lint fmt typecheck test cov seed demo bench reconcile replay plots"
    }
}
