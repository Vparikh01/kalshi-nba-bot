# Alternative to systemd. Build from the repo root:
#   docker compose -f deploy/docker-compose.yml up -d --build
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 PYTHONUNBUFFERED=1

RUN useradd --create-home --uid 1000 knba
WORKDIR /opt/knba
COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY config ./config
RUN uv sync --frozen --no-dev && chown -R knba:knba /opt/knba
USER knba

STOPSIGNAL SIGTERM
CMD ["uv", "run", "--frozen", "--no-dev", "python", "-m", "knba.run.record", "--config", "config/settings.yaml"]
