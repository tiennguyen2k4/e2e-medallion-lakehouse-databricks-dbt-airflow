FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/dbt-venv \
    && chown -R airflow:0 /opt/dbt-venv \
    && chmod -R g=u /opt/dbt-venv

USER airflow

COPY docker/airflow/requirements-ingest.txt /tmp/requirements-ingest.txt
COPY docker/airflow/requirements-dbt.txt /tmp/requirements-dbt.txt

# Install PostgreSQL, MinIO (boto3/pyarrow), and Databricks connector libraries in Airflow Python
RUN pip install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements-ingest.txt

# Install dbt-core and dbt-databricks in an isolated virtualenv to avoid dependency conflicts with Airflow
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir --retries 10 --timeout 120 --upgrade pip \
    && /opt/dbt-venv/bin/pip install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements-dbt.txt \
    && chmod -R g=u /opt/dbt-venv

ENV DBT_BIN=/opt/dbt-venv/bin/dbt \
    DBT_PROJECT_DIR=/opt/airflow/dbt \
    DBT_PROFILES_DIR=/opt/airflow/dbt \
    PYTHONPATH=/opt/airflow
