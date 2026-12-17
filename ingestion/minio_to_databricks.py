"""Step 2: Bridge MinIO bronze Parquet -> Databricks Delta tables (`workspace.bronze.*`).

Upload strategy (automatic resilience across Databricks PAT permission scopes):
  1. Primary : Databricks SQL Warehouse native `PUT ... INTO '/Volumes/...'` + `read_files(...)`
  2. Fallback: Databricks Files REST API (`WorkspaceClient.files.upload`) + `read_files(...)`
  3. Fallback: Direct parameterized Databricks SQL Delta load from the MinIO Parquet payload
               (works even with SQL-only PAT tokens that lack the `files` scope).
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import tempfile
from pathlib import Path
from typing import Any

from databricks import sql as databricks_sql
from databricks.sdk import WorkspaceClient
import pyarrow.parquet as pq

from ingestion.config import (
    BRONZE_DATABRICKS_SELECT,
    RAW_TABLES,
    DatabricksConfig,
    MinIOConfig,
    sanitize_run_id,
    validate_date_str,
    validate_identifier,
    validate_table_name,
)
from ingestion.minio_client import build_s3_client, get_bytes

logger = logging.getLogger(__name__)

# Databricks native qmark parameters allow at most 255 markers per SQL statement
MAX_SQL_PARAMS_PER_BATCH = 240


def _build_bronze_ctas_sql(
    cfg: DatabricksConfig,
    *,
    table: str,
    volume_path: str,
    ingestion_date: str,
    run_id: str,
) -> str:
    """Build a strictly allow-listed CREATE OR REPLACE TABLE ... USING DELTA from read_files."""
    safe_table = validate_table_name(table, RAW_TABLES)
    safe_date = validate_date_str(ingestion_date)
    safe_run_id = sanitize_run_id(run_id)
    projections = BRONZE_DATABRICKS_SELECT[safe_table]

    select_cols = ",\n    ".join(
        f"CAST(`{validate_identifier(col, 'column')}` AS {dtype}) AS `{col}`"
        for col, dtype in projections
    )

    return f"""
CREATE OR REPLACE TABLE `{cfg.catalog}`.`{cfg.bronze_schema}`.`{safe_table}`
USING DELTA
COMMENT 'Bronze raw {safe_table} ingested from PostgreSQL via MinIO'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'shopflow.layer' = 'bronze',
    'shopflow.source' = 'postgres_minio',
    'shopflow.ingestion_date' = '{safe_date}',
    'shopflow.batch_run_id' = '{safe_run_id}'
)
AS
SELECT
    {select_cols}
FROM read_files('{volume_path}', format => 'parquet')
""".strip()


def _build_bronze_ddl_sql(
    cfg: DatabricksConfig,
    *,
    table: str,
    ingestion_date: str,
    run_id: str,
) -> str:
    """Build CREATE OR REPLACE TABLE DDL for direct parameterized Delta loading."""
    safe_table = validate_table_name(table, RAW_TABLES)
    safe_date = validate_date_str(ingestion_date)
    safe_run_id = sanitize_run_id(run_id)
    projections = BRONZE_DATABRICKS_SELECT[safe_table]

    col_defs = ",\n    ".join(
        f"`{validate_identifier(col, 'column')}` {dtype}"
        for col, dtype in projections
    )

    return f"""
CREATE OR REPLACE TABLE `{cfg.catalog}`.`{cfg.bronze_schema}`.`{safe_table}` (
    {col_defs}
)
USING DELTA
COMMENT 'Bronze raw {safe_table} ingested from PostgreSQL via MinIO'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'shopflow.layer' = 'bronze',
    'shopflow.source' = 'postgres_minio',
    'shopflow.ingestion_date' = '{safe_date}',
    'shopflow.batch_run_id' = '{safe_run_id}'
)
""".strip()


def _load_parquet_via_direct_sql(
    cur,
    cfg: DatabricksConfig,
    *,
    table: str,
    parquet_bytes: bytes,
    ingestion_date: str,
    run_id: str,
) -> None:
    """Load Bronze Parquet rows directly into a Databricks Delta table via parameterized SQL."""
    safe_table = validate_table_name(table, RAW_TABLES)
    projections = BRONZE_DATABRICKS_SELECT[safe_table]
    col_names = [validate_identifier(col, "column") for col, _ in projections]

    ddl_sql = _build_bronze_ddl_sql(
        cfg,
        table=safe_table,
        ingestion_date=ingestion_date,
        run_id=run_id,
    )
    cur.execute(ddl_sql)

    arrow_table = pq.read_table(io.BytesIO(parquet_bytes))
    records = arrow_table.to_pylist()
    if not records:
        return

    num_cols = len(col_names)
    rows_per_batch = max(1, MAX_SQL_PARAMS_PER_BATCH // num_cols)
    quoted_cols = ", ".join(f"`{col}`" for col in col_names)
    row_placeholder = "(" + ", ".join("?" for _ in col_names) + ")"

    for start in range(0, len(records), rows_per_batch):
        chunk = records[start : start + rows_per_batch]
        values_clause = ", ".join(row_placeholder for _ in chunk)
        params: list[Any] = []
        for rec in chunk:
            params.extend(rec[col] for col in col_names)

        insert_sql = (
            f"INSERT INTO `{cfg.catalog}`.`{cfg.bronze_schema}`.`{safe_table}` "
            f"({quoted_cols}) VALUES {values_clause}"
        )
        cur.execute(insert_sql, params)


def _upload_and_load_table(
    cur,
    workspace_client: WorkspaceClient,
    dbx_cfg: DatabricksConfig,
    *,
    table: str,
    parquet_bytes: bytes,
    staging_dir: Path,
    volume_path: str,
    ingestion_date: str,
    run_id: str,
) -> str:
    """Load one Bronze Parquet object into Databricks Delta with automatic scope fallback."""
    ctas_sql = _build_bronze_ctas_sql(
        dbx_cfg,
        table=table,
        volume_path=volume_path,
        ingestion_date=ingestion_date,
        run_id=run_id,
    )

    # 1. Try SQL Warehouse native PUT into Unity Catalog Volume
    local_file = staging_dir / f"{table}.parquet"
    local_file.write_bytes(parquet_bytes)
    try:
        cur.execute(f"PUT '{local_file}' INTO '{volume_path}' OVERWRITE")
        cur.execute(ctas_sql)
        logger.info("Loaded %s via SQL Warehouse UC Volume PUT: %s", table, volume_path)
        return "uc_volume_put"
    except Exception as put_err:
        logger.warning(
            "UC Volume SQL PUT unavailable for %s (%s); trying Files SDK upload.",
            table,
            type(put_err).__name__,
        )

    # 2. Try Databricks SDK Files REST API upload into Unity Catalog Volume
    try:
        workspace_client.files.upload(
            file_path=volume_path,
            contents=io.BytesIO(parquet_bytes),
            overwrite=True,
        )
        cur.execute(ctas_sql)
        logger.info("Loaded %s via Databricks Files SDK UC Volume: %s", table, volume_path)
        return "uc_volume_sdk"
    except Exception as sdk_err:
        logger.warning(
            "UC Volume Files SDK unavailable for %s (%s); falling back to direct SQL Delta load.",
            table,
            type(sdk_err).__name__,
        )

    # 3. Universal fallback: parameterized SQL INSERT into Delta table (works with SQL-only PAT)
    _load_parquet_via_direct_sql(
        cur,
        dbx_cfg,
        table=table,
        parquet_bytes=parquet_bytes,
        ingestion_date=ingestion_date,
        run_id=run_id,
    )
    logger.info("Loaded %s via direct parameterized Databricks SQL Delta load.", table)
    return "sql_direct_delta"


def sync_minio_bronze_to_databricks(
    *,
    ingestion_date: str,
    run_id: str,
    expected_manifest: dict[str, Any] | None = None,
    tables: tuple[str, ...] = RAW_TABLES,
) -> dict[str, Any]:
    """Read MinIO bronze Parquet objects and materialize Databricks Bronze Delta tables."""
    part_date = validate_date_str(ingestion_date)
    safe_run_id = sanitize_run_id(run_id)

    minio_cfg = MinIOConfig.from_env()
    dbx_cfg = DatabricksConfig.from_env()
    s3 = build_s3_client(minio_cfg)

    if expected_manifest is None:
        manifest_key = (
            f"{minio_cfg.prefix}/_metadata/bronze_manifest_{part_date}_{safe_run_id}.json"
        )
        try:
            expected_manifest = json.loads(
                get_bytes(s3, bucket=minio_cfg.bucket_bronze, key=manifest_key).decode("utf-8")
            )
        except Exception:
            logger.warning(
                "Bronze manifest not found at s3://%s/%s; proceeding with deterministic keys.",
                minio_cfg.bucket_bronze,
                manifest_key,
            )
            expected_manifest = {}

    workspace_client = WorkspaceClient(host=dbx_cfg.workspace_url, token=dbx_cfg.token)

    summary: dict[str, Any] = {
        "catalog": dbx_cfg.catalog,
        "schema": dbx_cfg.bronze_schema,
        "volume": dbx_cfg.landing_volume,
        "ingestion_date": part_date,
        "run_id": safe_run_id,
        "tables": {},
    }

    with tempfile.TemporaryDirectory(prefix="shopflow_stage_") as tmp_dir:
        staging_dir = Path(tmp_dir).resolve()

        with databricks_sql.connect(
            server_hostname=dbx_cfg.server_hostname,
            http_path=dbx_cfg.http_path,
            access_token=dbx_cfg.token,
            staging_allowed_local_path=str(staging_dir),
        ) as conn:
            with conn.cursor() as cur:
                # Ensure Medallion schemas and UC landing volume exist
                for schema_name in (
                    dbx_cfg.bronze_schema,
                    dbx_cfg.silver_schema,
                    dbx_cfg.gold_schema,
                ):
                    cur.execute(
                        f"CREATE SCHEMA IF NOT EXISTS `{dbx_cfg.catalog}`.`{schema_name}`"
                    )
                try:
                    cur.execute(
                        f"CREATE VOLUME IF NOT EXISTS "
                        f"`{dbx_cfg.catalog}`.`{dbx_cfg.bronze_schema}`.`{dbx_cfg.landing_volume}`"
                    )
                except Exception as vol_err:
                    logger.warning(
                        "Skipping UC Volume creation (%s); direct SQL fallback remains active.",
                        type(vol_err).__name__,
                    )

                manifest_tables = expected_manifest.get("tables", {}) if expected_manifest else {}

                for raw_table in tables:
                    table = validate_table_name(raw_table, RAW_TABLES)
                    object_key = manifest_tables.get(table, {}).get(
                        "object_key",
                        (
                            f"{minio_cfg.prefix}/{table}/"
                            f"ingestion_date={part_date}/run_id={safe_run_id}/{table}.parquet"
                        ),
                    )
                    parquet_bytes = get_bytes(
                        s3, bucket=minio_cfg.bucket_bronze, key=object_key
                    )

                    volume_path = (
                        f"/Volumes/{dbx_cfg.catalog}/{dbx_cfg.bronze_schema}/"
                        f"{dbx_cfg.landing_volume}/{table}/"
                        f"ingestion_date={part_date}/run_id={safe_run_id}/{table}.parquet"
                    )
                    load_method = _upload_and_load_table(
                        cur,
                        workspace_client,
                        dbx_cfg,
                        table=table,
                        parquet_bytes=parquet_bytes,
                        staging_dir=staging_dir,
                        volume_path=volume_path,
                        ingestion_date=part_date,
                        run_id=safe_run_id,
                    )

                    cur.execute(
                        f"SELECT COUNT(*) FROM `{dbx_cfg.catalog}`.`{dbx_cfg.bronze_schema}`.`{table}`"
                    )
                    row_count = int(cur.fetchone()[0])

                    expected_rows = manifest_tables.get(table, {}).get("row_count")
                    if expected_rows is not None and row_count != int(expected_rows):
                        raise ValueError(
                            f"Row count mismatch for {table}: expected {expected_rows} from MinIO, "
                            f"loaded {row_count} in Databricks."
                        )

                    delta_version: int | None = None
                    try:
                        cur.execute(
                            f"DESCRIBE HISTORY `{dbx_cfg.catalog}`.`{dbx_cfg.bronze_schema}`.`{table}` LIMIT 1"
                        )
                        hist_row = cur.fetchone()
                        if hist_row is not None:
                            delta_version = int(hist_row[0])
                    except Exception:
                        logger.warning("Could not read DESCRIBE HISTORY for bronze.%s", table)

                    summary["tables"][table] = {
                        "databricks_table": f"{dbx_cfg.catalog}.{dbx_cfg.bronze_schema}.{table}",
                        "volume_path": volume_path,
                        "load_method": load_method,
                        "row_count": row_count,
                        "delta_version": delta_version,
                    }
                    logger.info(
                        "Loaded Delta table %s.%s.%s (method=%s, rows=%d, delta_version=%s)",
                        dbx_cfg.catalog,
                        dbx_cfg.bronze_schema,
                        table,
                        load_method,
                        row_count,
                        delta_version,
                    )

    return summary


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Sync MinIO bronze Parquet files into Databricks Delta tables."
    )
    parser.add_argument("--ingestion-date", required=True, help="Partition date (YYYY-MM-DD)")
    parser.add_argument("--run-id", required=True, help="Pipeline batch run identifier")
    args = parser.parse_args()

    result = sync_minio_bronze_to_databricks(
        ingestion_date=args.ingestion_date,
        run_id=args.run_id,
    )
    logger.info(
        "Completed MinIO bronze -> Databricks Delta sync: tables=%d",
        len(result["tables"]),
    )


if __name__ == "__main__":
    main()
