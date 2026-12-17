"""Centralized configuration, validation, and allow-lists for the Lakehouse pipeline.

All credentials are loaded strictly from environment variables (no hardcoded defaults).
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow as pa

# Strict identifier & path-segment validation patterns
_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

# Allow-listed tables per Medallion layer
RAW_TABLES: tuple[str, ...] = (
    "raw_customers",
    "raw_products",
    "raw_orders",
    "raw_order_items",
)

SILVER_TABLES: tuple[str, ...] = (
    "stg_orders",
    "stg_order_items",
    "stg_products",
    "int_orders_enriched",
    "int_order_items_with_product",
)

GOLD_TABLES: tuple[str, ...] = (
    "fct_orders",
    "fct_order_items",
    "dim_products",
    "scd_customers",
)

# Explicit Bronze column names (excluding _metadata columns)
BRONZE_SOURCE_COLUMNS: dict[str, tuple[str, ...]] = {
    "raw_customers": (
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "country",
        "created_at",
        "updated_at",
    ),
    "raw_products": (
        "product_id",
        "product_name",
        "category",
        "price",
        "updated_at",
    ),
    "raw_orders": (
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "total_amount",
        "updated_at",
    ),
    "raw_order_items": (
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "updated_at",
    ),
}


def get_bronze_arrow_schema(table_name: str) -> pa.Schema:
    """Return the explicit PyArrow schema for an allow-listed Bronze table.

    Uses microsecond timestamps (`us`) for native Databricks Spark Parquet compatibility.
    """
    import pyarrow as pa  # noqa: PLC0415

    safe_table = validate_table_name(table_name, RAW_TABLES)
    schemas: dict[str, pa.Schema] = {
        "raw_customers": pa.schema(
            [
                pa.field("customer_id", pa.string(), nullable=False),
                pa.field("first_name", pa.string(), nullable=False),
                pa.field("last_name", pa.string(), nullable=False),
                pa.field("email", pa.string(), nullable=False),
                pa.field("country", pa.string(), nullable=False),
                pa.field("created_at", pa.timestamp("us"), nullable=False),
                pa.field("updated_at", pa.timestamp("us"), nullable=False),
                pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("_source_system", pa.string(), nullable=False),
                pa.field("_batch_run_id", pa.string(), nullable=False),
            ]
        ),
        "raw_products": pa.schema(
            [
                pa.field("product_id", pa.string(), nullable=False),
                pa.field("product_name", pa.string(), nullable=False),
                pa.field("category", pa.string(), nullable=False),
                pa.field("price", pa.float64(), nullable=False),
                pa.field("updated_at", pa.timestamp("us"), nullable=False),
                pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("_source_system", pa.string(), nullable=False),
                pa.field("_batch_run_id", pa.string(), nullable=False),
            ]
        ),
        "raw_orders": pa.schema(
            [
                pa.field("order_id", pa.string(), nullable=False),
                pa.field("customer_id", pa.string(), nullable=False),
                pa.field("order_date", pa.date32(), nullable=False),
                pa.field("status", pa.string(), nullable=False),
                pa.field("total_amount", pa.float64(), nullable=False),
                pa.field("updated_at", pa.timestamp("us"), nullable=False),
                pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("_source_system", pa.string(), nullable=False),
                pa.field("_batch_run_id", pa.string(), nullable=False),
            ]
        ),
        "raw_order_items": pa.schema(
            [
                pa.field("order_item_id", pa.string(), nullable=False),
                pa.field("order_id", pa.string(), nullable=False),
                pa.field("product_id", pa.string(), nullable=False),
                pa.field("quantity", pa.int32(), nullable=False),
                pa.field("unit_price", pa.float64(), nullable=False),
                pa.field("updated_at", pa.timestamp("us"), nullable=False),
                pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("_source_system", pa.string(), nullable=False),
                pa.field("_batch_run_id", pa.string(), nullable=False),
            ]
        ),
    }
    return schemas[safe_table]

# Explicit Databricks SQL projections matching the dbt bronze contract
BRONZE_DATABRICKS_SELECT: dict[str, tuple[tuple[str, str], ...]] = {
    "raw_customers": (
        ("customer_id", "STRING"),
        ("first_name", "STRING"),
        ("last_name", "STRING"),
        ("email", "STRING"),
        ("country", "STRING"),
        ("created_at", "TIMESTAMP"),
        ("updated_at", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
        ("_batch_run_id", "STRING"),
    ),
    "raw_products": (
        ("product_id", "STRING"),
        ("product_name", "STRING"),
        ("category", "STRING"),
        ("price", "DOUBLE"),
        ("updated_at", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
        ("_batch_run_id", "STRING"),
    ),
    "raw_orders": (
        ("order_id", "STRING"),
        ("customer_id", "STRING"),
        ("order_date", "DATE"),
        ("status", "STRING"),
        ("total_amount", "DOUBLE"),
        ("updated_at", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
        ("_batch_run_id", "STRING"),
    ),
    "raw_order_items": (
        ("order_item_id", "STRING"),
        ("order_id", "STRING"),
        ("product_id", "STRING"),
        ("quantity", "INT"),
        ("unit_price", "DOUBLE"),
        ("updated_at", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
        ("_batch_run_id", "STRING"),
    ),
}


def require_env(name: str) -> str:
    """Return a required non-empty environment variable or fail closed."""
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Required environment variable '{name}' is not set or empty.")
    return value


def validate_identifier(value: str, label: str = "identifier") -> str:
    """Validate SQL/catalog/schema/table identifiers against a strict allow-list regex."""
    if not _IDENTIFIER_RE.match(value):
        raise ValueError(f"Invalid {label}: {value!r}")
    return value


def validate_table_name(table: str, allowed: tuple[str, ...]) -> str:
    """Ensure a table name belongs to an explicit allow-list."""
    if table not in allowed:
        raise ValueError(f"Table {table!r} is not in allow-list {allowed}.")
    return table


def validate_date_str(date_str: str) -> str:
    """Validate YYYY-MM-DD partition date string."""
    if not _DATE_RE.match(date_str):
        raise ValueError(f"Invalid date string (expected YYYY-MM-DD): {date_str!r}")
    return date_str


def sanitize_run_id(run_id: str) -> str:
    """Normalize an Airflow/CLI run_id to safe path-segment characters."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]", "_", run_id)[:64]
    if not cleaned or not _RUN_ID_RE.match(cleaned):
        raise ValueError(f"Invalid run_id after sanitization: {run_id!r}")
    return cleaned


@dataclass(frozen=True)
class PostgresConfig:
    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str = "raw"

    @classmethod
    def from_env(cls, *, write_access: bool = False) -> PostgresConfig:
        """Load PostgreSQL settings. Defaults to least-privilege read-only user."""
        user_var = "POSTGRES_SOURCE_USER" if write_access else "POSTGRES_READER_USER"
        pass_var = "POSTGRES_SOURCE_PASSWORD" if write_access else "POSTGRES_READER_PASSWORD"
        return cls(
            host=os.environ.get("POSTGRES_SOURCE_HOST", "postgres-source").strip(),
            port=int(os.environ.get("POSTGRES_SOURCE_PORT", "5432")),
            database=require_env("POSTGRES_SOURCE_DB"),
            user=require_env(user_var),
            password=require_env(pass_var),
            schema=validate_identifier(
                os.environ.get("POSTGRES_SOURCE_SCHEMA", "raw").strip(),
                label="postgres schema",
            ),
        )


@dataclass(frozen=True)
class MinIOConfig:
    endpoint_url: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"
    bucket_bronze: str = "bronze"
    bucket_silver: str = "silver"
    bucket_gold: str = "gold"
    prefix: str = "shopflow"

    @classmethod
    def from_env(cls) -> MinIOConfig:
        # Prefer least-privilege pipeline user; fallback to root only if app credentials are unset
        access_key = (
            os.environ.get("MINIO_APP_USER", "").strip()
            or require_env("MINIO_ROOT_USER")
        )
        secret_key = (
            os.environ.get("MINIO_APP_PASSWORD", "").strip()
            or require_env("MINIO_ROOT_PASSWORD")
        )
        return cls(
            endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000").strip(),
            access_key=access_key,
            secret_key=secret_key,
            region=os.environ.get("MINIO_REGION", "us-east-1").strip(),
            bucket_bronze=os.environ.get("MINIO_BUCKET_BRONZE", "bronze").strip(),
            bucket_silver=os.environ.get("MINIO_BUCKET_SILVER", "silver").strip(),
            bucket_gold=os.environ.get("MINIO_BUCKET_GOLD", "gold").strip(),
            prefix=validate_identifier(
                os.environ.get("MINIO_PROJECT_PREFIX", "shopflow").strip(),
                label="minio prefix",
            ),
        )


@dataclass(frozen=True)
class DatabricksConfig:
    server_hostname: str
    http_path: str
    token: str
    catalog: str = "workspace"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    landing_volume: str = "raw_landing"

    @property
    def workspace_url(self) -> str:
        return f"https://{self.server_hostname}"

    @classmethod
    def from_env(cls) -> DatabricksConfig:
        raw_host = require_env("DATABRICKS_HOST")
        # Normalize host: strip protocol and trailing slashes for SQL connector
        host = re.sub(r"^https?://", "", raw_host).rstrip("/")
        if not host or "/" in host:
            raise ValueError("Invalid DATABRICKS_HOST format (expected hostname only).")
        return cls(
            server_hostname=host,
            http_path=require_env("DATABRICKS_HTTP_PATH"),
            token=require_env("DATABRICKS_TOKEN"),
            catalog=validate_identifier(
                os.environ.get("DATABRICKS_CATALOG", "workspace").strip(),
                label="databricks catalog",
            ),
            bronze_schema=validate_identifier(
                os.environ.get("DATABRICKS_BRONZE_SCHEMA", "bronze").strip(),
                label="databricks bronze schema",
            ),
            silver_schema=validate_identifier(
                os.environ.get("DATABRICKS_SILVER_SCHEMA", "silver").strip(),
                label="databricks silver schema",
            ),
            gold_schema=validate_identifier(
                os.environ.get("DATABRICKS_GOLD_SCHEMA", "gold").strip(),
                label="databricks gold schema",
            ),
            landing_volume=validate_identifier(
                os.environ.get("DATABRICKS_LANDING_VOLUME", "raw_landing").strip(),
                label="databricks landing volume",
            ),
        )
