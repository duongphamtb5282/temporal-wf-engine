FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/docker/host DJANGO_SETTINGS_MODULE=settings
WORKDIR /app
COPY pyproject.toml README.md ./
COPY flow_common ./flow_common
COPY flow_core ./flow_core
COPY flow_integrations ./flow_integrations
COPY flow_api ./flow_api
COPY flow_legacy ./flow_legacy
COPY flow_temporal ./flow_temporal
COPY docker/host ./docker/host
RUN pip install --no-cache-dir ".[temporal]" "psycopg[binary]>=3.1"
USER 65534
