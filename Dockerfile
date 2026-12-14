# CDEBite Unified Data Platform
# Runtime image

FROM python:3.12-slim

LABEL maintainer="CDEBite Data Engineering"
LABEL description="CDEBite Unified Data Platform"

ARG APP_UID=10001

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src

WORKDIR /app

# Create an unprivileged application user
RUN groupadd --system app && \
    useradd \
    --uid "${APP_UID}" \
    --gid app \
    --home-dir /home/app \
    --create-home \
    --shell /usr/sbin/nologin \
    app

# Install Python dependencies
COPY requirements.txt .

RUN python -m pip install --upgrade pip && \
    python -m pip install -r requirements.txt

# Copy application files
COPY config/ ./config/
COPY scripts/ ./scripts/
COPY src/ ./src/

# Set application ownership
RUN chown -R app:app /app

# Run as non-root
USER app

# PostgreSQL ingestion CLI
ENTRYPOINT ["python", "scripts/run_postgres_ingestion.py"]

# Default operation is a configuration readiness check
CMD ["--check"]
