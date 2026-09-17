# Order API image. Build context is the repo root:
#   docker build -f services/api/Dockerfile -t tradewire-api .
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONPATH=/app PYTHONUNBUFFERED=1

# Install dependencies first (cached until pyproject/uv.lock change).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Application code (this is a non-package app; it runs from PYTHONPATH).
COPY core ./core
COPY shared ./shared
COPY services ./services

EXPOSE 8000
CMD ["uv", "run", "--no-dev", "uvicorn", "services.api.app:app", \
     "--host", "0.0.0.0", "--port", "8000"]
