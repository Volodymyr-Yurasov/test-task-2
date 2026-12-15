# Build from the repo root: docker build -f services/gateway/Dockerfile .
# (the image needs libs/shopflow_common from the uv workspace)
FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.6.4 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
WORKDIR /src
COPY pyproject.toml uv.lock ./
COPY libs ./libs
COPY services ./services
# The uv cache mount keeps rebuilds fast (any source change invalidates the sync layer).
# sharing=locked: compose builds the images in parallel; one sync at a time on the shared
# cache mount (concurrent ones were seen failing transiently with `uv sync --locked`).
RUN --mount=type=cache,target=/root/.cache/uv,sharing=locked uv sync --locked --no-dev --no-editable --package gateway

FROM python:3.12-slim AS runtime
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
# Unprivileged runtime user "app" (uid/gid 10001); numeric USER so runtimes can verify non-root.
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin app
USER 10001:10001
EXPOSE 8000
# The gateway is stateless (Redis holds the rate-limit windows and the product cache), so
# replicas can be added freely; breakers are per replica by design.
CMD ["uvicorn", "gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
