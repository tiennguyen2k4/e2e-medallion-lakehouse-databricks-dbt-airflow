"""Step 4: Sync curated Silver and Gold outputs from Databricks back to MinIO buckets."""

from __future__ import annotations

import argparse
import io
import logging
from datetime import datetime, timezone
from typing import Any

from databricks import sql as databricks_sql
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.config import (
    GOLD_TABLES,
    SILVER_TABLES,
    DatabricksConfig,
    MinIOConfig,
    sanitize_run_id,
    validate_date_str,
    validate_table_name,
)
from ingestion.minio_client import build_s3_client, put_bytes, put_json

logger = logging.getLogger(__name__)

LAYER_ALLOWLISTS: dict[str, tuple[str, ...]] = {
    "silver": SILVER_TABLES,
    "gold": GOLD_TABLES,
}


def _fetch_table_as_arrow(cur, *, catalog: str, schema: str, table: str) -> pa.Table:
    """Execute SELECT * on a validated Databricks table/view and return a PyArrow table."""
    cur.execute(f"SELECT * FROM `{catalog}`.`{schema}`.`{table}`")
    arrow_table = cur.fetchall_arrow()
    if arrow_table is not None:
        return arrow_table

    # Fallback for empty result sets if driver returns None
    col_names = [desc[0] for desc in (cur.description or [])]
    return pa.table({name: pa.array([], type=pa.string()) for name in col_names})


def _fetch_delta_metadata(cur, *, catalog: str, schema: str, table: str) -> dict[str, Any] | None:
    """Query Delta Lake transaction log metadata (version, timestamp, operation) if available."""
    try:
        cur.execute(f"DESCRIBE HISTORY `{catalog}`.`{schema}`.`{table}` LIMIT 1")
        row = cur.fetchone()
        if not row:
            return None
        col_names = [desc[0] for desc in cur.description]
        rec = dict(zip(col_names, row))
        return {
            "version": int(rec["version"]) if rec.get("version") is not None else None,
            "timestamp": str(rec.get("timestamp", "")),
            "operation": str(rec.get("operation", "")),
        }
    except Exception:
        # Views (such as silver staging/intermediate views) do not have Delta history
        return None


def sync_databricks_layer_to_minio(
    *,
    layer: str,
    snapshot_date: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Export Databricks silver or gold layer relations to the corresponding MinIO bucket."""
    if layer not in LAYER_ALLOWLISTS:
        raise ValueError(f"Unsupported layer {layer!r}; expected one of {tuple(LAYER_ALLOWLISTS)}.")

    now_utc = datetime.now(timezone.utc)
    part_date = validate_date_str(snapshot_date or now_utc.strftime("%Y-%m-%d"))
    safe_run_id = sanitize_run_id(run_id or now_utc.strftime("manual_%Y%m%dT%H%M%SZ"))

    dbx_cfg = DatabricksConfig.from_env()
    minio_cfg = MinIOConfig.from_env()
    s3 = build_s3_client(minio_cfg)

    allowed_tables = LAYER_ALLOWLISTS[layer]
    target_schema = dbx_cfg.silver_schema if layer == "silver" else dbx_cfg.gold_schema
    target_bucket = minio_cfg.bucket_silver if layer == "silver" else minio_cfg.bucket_gold

    manifest: dict[str, Any] = {
        "layer": layer,
        "databricks_catalog": dbx_cfg.catalog,
        "databricks_schema": target_schema,
        "snapshot_date": part_date,
        "run_id": safe_run_id,
        "synced_at_utc": now_utc.isoformat(),
        "bucket": target_bucket,
        "tables": {},
    }

    with databricks_sql.connect(
        server_hostname=dbx_cfg.server_hostname,
        http_path=dbx_cfg.http_path,
        access_token=dbx_cfg.token,
    ) as conn:
        with conn.cursor() as cur:
            for table_name in allowed_tables:
                table = validate_table_name(table_name, allowed_tables)
                arrow_table = _fetch_table_as_arrow(
                    cur,
                    catalog=dbx_cfg.catalog,
                    schema=target_schema,
                    table=table,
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
                    f"snapshot_date={part_date}/run_id={safe_run_id}/{table}.parquet"
                )
                sha256 = put_bytes(
                    s3,
                    bucket=target_bucket,
                    key=object_key,
                    payload=parquet_bytes,
                    content_type="application/octet-stream",
                    metadata={
                        "layer": layer,
                        "table": table,
                        "row-count": str(arrow_table.num_rows),
                        "run-id": safe_run_id,
                    },
                )

                delta_meta = (
                    _fetch_delta_metadata(
                        cur,
                        catalog=dbx_cfg.catalog,
                        schema=target_schema,
                        table=table,
                    )
                    if layer == "gold"
                    else None
                )

                manifest["tables"][table] = {
                    "databricks_relation": f"{dbx_cfg.catalog}.{target_schema}.{table}",
                    "object_key": object_key,
                    "row_count": arrow_table.num_rows,
                    "columns": list(arrow_table.column_names),
                    "size_bytes": len(parquet_bytes),
                    "sha256": sha256,
                    "delta_metadata": delta_meta,
                }
                logger.info(
                    "Synced %s.%s.%s (%d rows) -> s3://%s/%s",
                    dbx_cfg.catalog,
                    target_schema,
                    table,
                    arrow_table.num_rows,
                    target_bucket,
                    object_key,
                )

    manifest_key = (
        f"{minio_cfg.prefix}/_metadata/{layer}_manifest_{part_date}_{safe_run_id}.json"
    )
    put_json(s3, bucket=target_bucket, key=manifest_key, document=manifest)
    manifest["manifest_key"] = manifest_key
    return manifest


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Sync Databricks silver or gold relations to MinIO."
    )
    parser.add_argument("--layer", choices=("silver", "gold"), required=True)
    parser.add_argument("--snapshot-date", default=None, help="Partition date (YYYY-MM-DD)")
    parser.add_argument("--run-id", default=None, help="Pipeline batch run identifier")
    args = parser.parse_args()

    result = sync_databricks_layer_to_minio(
        layer=args.layer,
        snapshot_date=args.snapshot_date,
        run_id=args.run_id,
    )
    logger.info(
        "Completed Databricks %s -> MinIO sync: tables=%d",
        args.layer,
        len(result["tables"]),
    )


if __name__ == "__main__":
    main()
