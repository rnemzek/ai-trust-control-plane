# syntax=docker/dockerfile:1
# Standardized multi-stage build for the integrations worker microservice.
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
COPY services/integrations/ /app/services/integrations/
RUN useradd --create-home --uid 10001 appuser
USER appuser
CMD ["python", "-m", "services.integrations.main"]
