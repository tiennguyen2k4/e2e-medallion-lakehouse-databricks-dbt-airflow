"""Unit tests for ShopFlow Lakehouse ingestion config, security guards, and project integrity."""

from __future__ import annotations

import ast
import os
import unittest
from pathlib import Path
from unittest import mock

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestProjectStructure(unittest.TestCase):
    def test_expected_directories_and_files_exist(self) -> None:
        expected_paths = [
            "docker-compose.yml",
            ".env.example",
            ".gitignore",
            "Makefile",
            "README.md",
            "docker/airflow/Dockerfile",
            "docker/airflow/requirements-ingest.txt",
            "docker/airflow/requirements-dbt.txt",
            "docker/minio/init-minio.sh",
            "postgres/init/01_init_schema.sh",
            "postgres/init/02_seed_raw_data.sql",
            "postgres/data/raw_customers.csv",
            "postgres/data/raw_products.csv",
            "postgres/data/raw_orders.csv",
            "postgres/data/raw_order_items.csv",
            "ingestion/config.py",
            "ingestion/minio_client.py",
            "ingestion/pg_to_minio.py",
            "ingestion/minio_to_databricks.py",
            "ingestion/databricks_to_minio.py",
            "ingestion/scripts/simulate_oltp_changes.py",
            "airflow/dags/shopflow_lakehouse_dag.py",
            "dbt/dbt_project.yml",
            "dbt/profiles.yml",
            "dbt/models/staging/_sources.yml",
            "dbt/models/staging/stg_orders.sql",
            "dbt/models/staging/stg_order_items.sql",
            "dbt/models/staging/stg_products.sql",
            "dbt/snapshots/scd_customers.sql",
            "dbt/models/intermediate/int_orders_enriched.sql",
            "dbt/models/intermediate/int_order_items_with_product.sql",
            "dbt/models/marts/core/fct_orders.sql",
            "dbt/models/marts/core/fct_order_items.sql",
            "dbt/models/marts/core/dim_products.sql",
        ]
        for rel in expected_paths:
            self.assertTrue((PROJECT_ROOT / rel).is_file(), f"Missing expected file: {rel}")

    def test_all_python_files_parse_cleanly(self) -> None:
        py_files = [
            *PROJECT_ROOT.glob("ingestion/**/*.py"),
            *PROJECT_ROOT.glob("airflow/dags/**/*.py"),
            *PROJECT_ROOT.glob("tests/**/*.py"),
        ]
        self.assertGreaterEqual(len(py_files), 7)
        for path in py_files:
            source = path.read_text(encoding="utf-8")
            ast.parse(source, filename=str(path))

    def test_dbt_models_use_bronze_sources_not_seed_refs(self) -> None:
        source_checks = {
            "dbt/models/staging/stg_orders.sql": "source('bronze', 'raw_orders')",
            "dbt/models/staging/stg_order_items.sql": "source('bronze', 'raw_order_items')",
            "dbt/models/staging/stg_products.sql": "source('bronze', 'raw_products')",
            "dbt/snapshots/scd_customers.sql": "source('bronze', 'raw_customers')",
        }
        for rel, expected_snippet in source_checks.items():
            content = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn(expected_snippet, content, f"{rel} should reference {expected_snippet}")
            self.assertNotIn("ref('raw_", content, f"{rel} still references old seed ref()")


class TestSecurityAndValidationGuards(unittest.TestCase):
    def test_validation_functions_reject_injection_payloads(self) -> None:
        # Import only stdlib-backed validation logic if pyarrow is absent on host
        source = (PROJECT_ROOT / "ingestion/config.py").read_text(encoding="utf-8")
        # Verify no hardcoded fallback passwords or tokens appear in config.py
        self.assertNotIn("dapi", source)
        self.assertIn("require_env(", source)

        from ingestion import config  # noqa: PLC0415

        # Valid inputs pass
        self.assertEqual(config.validate_identifier("workspace"), "workspace")
        self.assertEqual(config.validate_date_str("2026-12-17"), "2026-12-17")
        self.assertEqual(config.validate_table_name("raw_orders", config.RAW_TABLES), "raw_orders")
        self.assertEqual(config.sanitize_run_id("manual__2026-12-17T10:00:00+00:00"), "manual__2026-12-17T10_00_00_00_00")

        # Malicious inputs fail closed
        for bad_id in ("raw_orders; DROP TABLE x;--", "bronze`--", "../etc/passwd", "123abc", ""):
            with self.assertRaises(ValueError):
                config.validate_identifier(bad_id)

        for bad_date in ("2026-12-17; DROP", "../../etc", "2026/12/17", "not-a-date"):
            with self.assertRaises(ValueError):
                config.validate_date_str(bad_date)

        with self.assertRaises(ValueError):
            config.validate_table_name("pg_shadow", config.RAW_TABLES)

        # DatabricksConfig strips https:// and fails if token is missing
        with mock.patch.dict(
            os.environ,
            {
                "DATABRICKS_HOST": "https://dbc-test.cloud.databricks.com/",
                "DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/abc",
                "DATABRICKS_TOKEN": "test_token_value",
            },
            clear=True,
        ):
            cfg = config.DatabricksConfig.from_env()
            self.assertEqual(cfg.server_hostname, "dbc-test.cloud.databricks.com")
            self.assertEqual(cfg.workspace_url, "https://dbc-test.cloud.databricks.com")

        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                config.DatabricksConfig.from_env()

    def test_docker_compose_binds_localhost_only(self) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        # Ensure every published port is scoped to 127.0.0.1
        for line in compose.splitlines():
            stripped = line.strip()
            if stripped.startswith('- "') and ":" in stripped and any(
                p in stripped for p in (":5432", ":9000", ":9001", ":8080")
            ):
                self.assertTrue(
                    stripped.startswith('- "127.0.0.1:'),
                    f"Exposed port must bind to 127.0.0.1 only: {stripped}",
                )


if __name__ == "__main__":
    unittest.main()
