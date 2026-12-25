FROM apache/airflow:2.11.0-python3.11

USER root

RUN mkdir -p /opt/nyc-mobility/data/raw \
    /opt/nyc-mobility/data/processed \
    /opt/nyc-mobility/data/quarantine \
    /opt/nyc-mobility/logs \
    && chown -R airflow:0 /opt/nyc-mobility

USER airflow

WORKDIR /opt/nyc-mobility

COPY --chown=airflow:0 pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv

RUN uv sync \
    --frozen \
    --no-dev \
    --no-install-project

COPY --chown=airflow:0 configs/ ./configs/
COPY --chown=airflow:0 src/ ./src/

RUN /opt/nyc-mobility/.venv/bin/python \
    -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')"

ENV PYTHONPATH=/opt/nyc-mobility
ENV PYTHONUNBUFFERED=1

WORKDIR /opt/airflow