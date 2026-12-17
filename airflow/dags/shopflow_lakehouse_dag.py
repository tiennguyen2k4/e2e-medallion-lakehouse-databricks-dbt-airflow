"""End-to-End ShopFlow Lakehouse Orchestration DAG.

Pipeline flow:
  1. PostgreSQL (raw OLTP)   -> Python -> MinIO `bronze` bucket (Parquet + manifest)
  2. MinIO `bronze`          -> Python -> Databricks UC Volume & `workspace.bronze` Delta tables
  3. Databricks Compute+dbt  -> deps -> source freshness -> snapshot (SCD2) -> run -> test
  4. Quality Gate (dbt test) -> Sync Databricks `silver` & `gold` -> MinIO `silver` & `gold` buckets
                               + Generate dbt docs catalog/lineage
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from ingestion.databricks_to_minio import sync_databricks_layer_to_minio
from ingestion.minio_to_databricks import sync_minio_bronze_to_databricks
from ingestion.pg_to_minio import ingest_postgres_to_minio

logger = logging.getLogger(__name__)

# Strict allow-list of dbt subcommands to prevent arbitrary command execution
ALLOWED_DBT_SUBCOMMANDS: dict[str, tuple[str, ...]] = {
    "deps": ("deps",),
    "source_freshness": ("source", "freshness"),
    "snapshot": ("snapshot",),
    "run": ("run",),
    "test": ("test",),
    "docs_generate": ("docs", "generate"),
}

ALLOWED_DBT_TARGETS: frozenset[str] = frozenset({"dev", "prod"})


def _run_dbt_task(command_key: str) -> None:
    """Execute an allow-listed dbt CLI command inside the isolated dbt virtualenv."""
    if command_key not in ALLOWED_DBT_SUBCOMMANDS:
        raise ValueError(f"Disallowed dbt command key: {command_key!r}")

    dbt_bin = Path(os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")).resolve()
    project_dir = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")).resolve()
    profiles_dir = Path(os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")).resolve()
    target = os.environ.get("DBT_TARGET", "dev").strip()

    if target not in ALLOWED_DBT_TARGETS:
        raise ValueError(f"Disallowed DBT_TARGET: {target!r}")
    if not dbt_bin.is_file():
        raise FileNotFoundError(f"dbt binary not found at {dbt_bin}")
    if not (project_dir / "dbt_project.yml").is_file():
        raise FileNotFoundError(f"dbt_project.yml not found in {project_dir}")

    cmd = [
        str(dbt_bin),
        *ALLOWED_DBT_SUBCOMMANDS[command_key],
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    if command_key != "deps":
        cmd.extend(["--target", target])

    logger.info("Executing dbt command: %s", " ".join(cmd))
    completed = subprocess.run(
        cmd,
        cwd=str(project_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.stdout:
        logger.info("dbt stdout:\n%s", completed.stdout)
    if completed.stderr:
        logger.warning("dbt stderr:\n%s", completed.stderr)
    if completed.returncode != 0:
        raise RuntimeError(
            f"dbt command '{command_key}' failed with exit code {completed.returncode}."
        )


def _task_ingest_postgres_to_minio(**context: Any) -> dict[str, Any]:
    return ingest_postgres_to_minio(
        ingestion_date=context["ds"],
        run_id=context["dag_run"].run_id,
    )


def _task_sync_bronze_to_databricks(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    manifest = ti.xcom_pull(task_ids="ingest_postgres_to_minio_bronze")
    return sync_minio_bronze_to_databricks(
        ingestion_date=context["ds"],
        run_id=context["dag_run"].run_id,
        expected_manifest=manifest,
    )


def _task_sync_layer_to_minio(layer: str, **context: Any) -> dict[str, Any]:
    return sync_databricks_layer_to_minio(
        layer=layer,
        snapshot_date=context["ds"],
        run_id=context["dag_run"].run_id,
    )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="shopflow_lakehouse_e2e",
    description="PostgreSQL -> MinIO (bronze) -> Databricks Delta + dbt -> MinIO (silver/gold)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "postgres", "minio", "databricks", "dbt", "medallion"],
) as dag:
    ingest_pg_bronze = PythonOperator(
        task_id="ingest_postgres_to_minio_bronze",
        python_callable=_task_ingest_postgres_to_minio,
    )

    bridge_bronze_databricks = PythonOperator(
        task_id="sync_minio_bronze_to_databricks",
        python_callable=_task_sync_bronze_to_databricks,
    )

    with TaskGroup(group_id="dbt_databricks_transform") as dbt_group:
        dbt_deps = PythonOperator(
            task_id="dbt_deps",
            python_callable=_run_dbt_task,
            op_kwargs={"command_key": "deps"},
        )
        dbt_freshness = PythonOperator(
            task_id="dbt_source_freshness",
            python_callable=_run_dbt_task,
            op_kwargs={"command_key": "source_freshness"},
        )
        dbt_snapshot = PythonOperator(
            task_id="dbt_snapshot",
            python_callable=_run_dbt_task,
            op_kwargs={"command_key": "snapshot"},
        )
        dbt_run = PythonOperator(
            task_id="dbt_run",
            python_callable=_run_dbt_task,
            op_kwargs={"command_key": "run"},
        )
        dbt_test = PythonOperator(
            task_id="dbt_test",
            python_callable=_run_dbt_task,
            op_kwargs={"command_key": "test"},
        )

        dbt_deps >> dbt_freshness >> dbt_snapshot >> dbt_run >> dbt_test

    with TaskGroup(group_id="publish_curated_to_minio") as publish_minio_group:
        sync_silver = PythonOperator(
            task_id="sync_databricks_silver_to_minio",
            python_callable=_task_sync_layer_to_minio,
            op_kwargs={"layer": "silver"},
        )
        sync_gold = PythonOperator(
            task_id="sync_databricks_gold_to_minio",
            python_callable=_task_sync_layer_to_minio,
            op_kwargs={"layer": "gold"},
        )

    dbt_docs_generate = PythonOperator(
        task_id="dbt_docs_generate",
        python_callable=_run_dbt_task,
        op_kwargs={"command_key": "docs_generate"},
    )

    # End-to-end orchestration with dbt test acting as Write-Audit-Publish quality gate
    ingest_pg_bronze >> bridge_bronze_databricks >> dbt_group >> [publish_minio_group, dbt_docs_generate]
