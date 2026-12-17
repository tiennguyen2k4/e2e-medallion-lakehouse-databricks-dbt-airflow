"""Step 1: Ingest raw OLTP tables from PostgreSQL into MinIO (bronze bucket) as Parquet."""

from __future__ import annotations

import argparse
import io
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import psycopg2
from psycopg2 import sql
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.config import (
    BRONZE_SOURCE_COLUMNS,
    RAW_TABLES,
    MinIOConfig,
    PostgresConfig,
    get_bronze_arrow_schema,
    sanitize_run_id,
    validate_date_str,
    validate_table_name,
)
from ingestion.minio_client import build_s3_client, put_bytes, put_json

logger = logging.getLogger(__name__)
SOURCE_SYSTEM = "postgres_shopflow_raw"


def _coerce_value(value: Any, arrow_type: pa.DataType) -> Any:
    """Coerce Python DBAPI values (e.g. Decimal) to match the target PyArrow type."""
    if value is None:
        return None
    if pa.types.is_floating(arrow_type) and isinstance(value, Decimal):
        return float(value)
    if pa.types.is_integer(arrow_type) and isinstance(value, Decimal):
        return int(value)
    return value


def _rows_to_arrow_table(
    table_name: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
    *,
    ingested_at: datetime,
    run_id: str,
) -> pa.Table:
    """Convert raw PostgreSQL rows into a typed PyArrow table with Bronze metadata."""
    schema = get_bronze_arrow_schema(table_name)
    col_index = {name: idx for idx, name in enumerate(columns)}
    n_rows = len(rows)

    arrays: list[pa.Array] = []
    for field in schema:
        if field.name == "_ingested_at":
            values = [ingested_at] * n_rows
        elif field.name == "_source_system":
            values = [SOURCE_SYSTEM] * n_rows
        elif field.name == "_batch_run_id":
            values = [run_id] * n_rows
        else:
            if field.name not in col_index:
                raise KeyError(
                    f"Expected column '{field.name}' missing from PostgreSQL table '{table_name}'."
                )
            idx = col_index[field.name]
            values = [_coerce_value(row[idx], field.type) for row in rows]
        arrays.append(pa.array(values, type=field.type))

    return pa.Table.from_arrays(arrays, schema=schema)


def ingest_postgres_to_minio(
    *,
    ingestion_date: str | None = None,
    run_id: str | None = None,
    tables: tuple[str, ...] = RAW_TABLES,
) -> dict[str, Any]:
    """Extract allow-listed raw tables from PostgreSQL and write Parquet files to MinIO bronze."""
    now_utc = datetime.now(timezone.utc)
    part_date = validate_date_str(ingestion_date or now_utc.strftime("%Y-%m-%d"))
    safe_run_id = sanitize_run_id(run_id or now_utc.strftime("manual_%Y%m%dT%H%M%SZ"))

    pg_cfg = PostgresConfig.from_env(write_access=False)
    minio_cfg = MinIOConfig.from_env()
    s3 = build_s3_client(minio_cfg)

    manifest: dict[str, Any] = {
        "layer": "bronze",
        "source_system": SOURCE_SYSTEM,
        "ingestion_date": part_date,
        "run_id": safe_run_id,
        "ingested_at_utc": now_utc.isoformat(),
        "bucket": minio_cfg.bucket_bronze,
        "tables": {},
    }

    # TODO(security): In production, set sslmode='verify-full' and configure root cert / mTLS.
    conn = psycopg2.connect(
        host=pg_cfg.host,
        port=pg_cfg.port,
        dbname=pg_cfg.database,
        user=pg_cfg.user,
        password=pg_cfg.password,
        connect_timeout=15,
    )
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            for raw_table in tables:
                table = validate_table_name(raw_table, RAW_TABLES)
                source_cols = list(BRONZE_SOURCE_COLUMNS[table])

                query = sql.SQL("SELECT {fields} FROM {schema}.{table}").format(
                    fields=sql.SQL(", ").join(sql.Identifier(c) for c in source_cols),
                    schema=sql.Identifier(pg_cfg.schema),
                    table=sql.Identifier(table),
                )
                cur.execute(query)
                rows = cur.fetchall()

                arrow_table = _rows_to_arrow_table(
                    table,
                    source_cols,
                    rows,
                    ingested_at=now_utc,
                    run_id=safe_run_id,
                )

                buf = io.BytesIO()
                pq.write_table(
                    arrow_table,
                    buf,
                    compression="snappy",
                    coerce_timestamps="us",
                    allow_truncated_timestamps=True,
                )
                parquet_bytes = buf.getvalue()

                object_key = (
                    f"{minio_cfg.prefix}/{table}/"
                    f"ingestion_date={part_date}/run_id={safe_run_id}/{table}.parquet"
                )
                sha256 = put_bytes(
                    s3,
                    bucket=minio_cfg.bucket_bronze,
                    key=object_key,
                    payload=parquet_bytes,
                    content_type="application/octet-stream",
                    metadata={
                        "table": table,
                        "row-count": str(arrow_table.num_rows),
                        "run-id": safe_run_id,
                    },
                )

                manifest["tables"][table] = {
                    "object_key": object_key,
                    "row_count": arrow_table.num_rows,
                    "size_bytes": len(parquet_bytes),
                    "sha256": sha256,
                }
                logger.info(
                    "Extracted %s: %d rows -> s3://%s/%s",
                    table,
                    arrow_table.num_rows,
                    minio_cfg.bucket_bronze,
                    object_key,
                )
    finally:
        conn.close()

    manifest_key = (
        f"{minio_cfg.prefix}/_metadata/bronze_manifest_{part_date}_{safe_run_id}.json"
    )
    put_json(s3, bucket=minio_cfg.bucket_bronze, key=manifest_key, document=manifest)
    manifest["manifest_key"] = manifest_key
    return manifest


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Ingest raw PostgreSQL tables into MinIO bronze.")
    parser.add_argument("--ingestion-date", default=None, help="Partition date (YYYY-MM-DD)")
    parser.add_argument("--run-id", default=None, help="Pipeline batch run identifier")
    args = parser.parse_args()

    result = ingest_postgres_to_minio(
        ingestion_date=args.ingestion_date,
        run_id=args.run_id,
    )
    logger.info(
        "Completed PostgreSQL -> MinIO bronze ingestion: run_id=%s, tables=%d",
        result["run_id"],
        len(result["tables"]),
    )


if __name__ == "__main__":
    main()
