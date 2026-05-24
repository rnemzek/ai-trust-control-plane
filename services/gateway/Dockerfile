# syntax=docker/dockerfile:1
# Standardized multi-stage build for the gateway microservice.
# Build context is the repository root so both shared/ and the service package
# are available.

FROM python:3.12-slim AS builder
WORKDIR /app
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
COPY requirements.txt ./
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir -r requirements.txt

FROM python:3.12-slim AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PATH="/opt/venv/bin:$PATH"
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY shared/ /app/shared/
COPY services/__init__.py /app/services/__init__.py
COPY services/gateway/ /app/services/gateway/
# Workflow run-state store (UOW 05): submission seeds it, polling reads it.
COPY services/workflow/__init__.py /app/services/workflow/__init__.py
COPY services/workflow/store.py /app/services/workflow/store.py
RUN useradd --create-home --uid 10001 appuser
USER appuser
EXPOSE 8100
CMD ["uvicorn", "services.gateway.main:app", "--host", "0.0.0.0", "--port", "8100"]
