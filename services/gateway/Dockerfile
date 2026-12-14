# Build from the repo root: docker build -f services/gateway/Dockerfile .
# (the image needs libs/shopflow_common from the uv workspace)
FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.6.4 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
WORKDIR /src
COPY pyproject.toml uv.lock ./
COPY libs ./libs
COPY services ./services
RUN uv sync --frozen --no-dev --no-editable --package gateway

FROM python:3.12-slim AS runtime
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
USER 10001
EXPOSE 8000
# The gateway is stateless (Redis holds the rate-limit windows and the product cache), so
# replicas can be added freely; breakers are per replica by design.
CMD ["uvicorn", "gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
