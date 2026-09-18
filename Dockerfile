# Shared application image for the worker and market-data services (spec §6).
# Build context is the repo root. Each compose service overrides the command,
# e.g. `python -m services.engine`. The one-shot `init` service also runs
# migrations, the seed and topic creation from this same image.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONPATH=/app PYTHONUNBUFFERED=1

# Dependencies first (cached until pyproject/uv.lock change).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Application code, migrations and scripts (non-package app; runs from PYTHONPATH).
COPY core ./core
COPY shared ./shared
COPY services ./services
COPY scripts ./scripts
COPY migrations ./migrations
COPY alembic.ini ./

# Default command is overridden per compose service.
CMD ["uv", "run", "python", "-m", "services.engine"]
