# AEGIS v2 image: the worker, the cloud API and the admin commands. Build from the repository root:
#
#   docker build -f deploy/Dockerfile -t aegis:local .
#
# Base images are pinned by digest. To update: pull the tag, then copy its new digest here.
FROM ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f AS uv

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS build
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
# Without compiled bytecode every start recompiles all libraries, which takes seconds (roadmap §6, Phase 6).
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_NO_CACHE=1
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --extra postgres --extra pubsub
COPY src ./src
RUN python -m compileall -q src

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14
WORKDIR /app
COPY --from=build /app /app
# Run from the source tree, not installed: AEGIS finds policy.yaml, workspace/ and data/ next to src/.
COPY policy.yaml LICENSE NOTICE ./
COPY workspace ./workspace
COPY data/seed ./data/seed
# Everything above belongs to root, so the process can change neither its code nor its policy.
# Its only writable folder is AEGIS_VAR_DIR, in memory on Cloud Run.
ENV PATH=/app/.venv/bin:$PATH PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    AEGIS_VAR_DIR=/tmp/aegis AEGIS_LOG_FORMAT=cloud
USER 10001:10001
ENTRYPOINT ["python", "-m", "aegis.cli"]
CMD ["--help"]
