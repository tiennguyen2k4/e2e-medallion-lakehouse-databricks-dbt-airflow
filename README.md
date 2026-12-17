# ShopFlow End-to-End Modern Data Lakehouse

An end-to-end **Medallion Data Lakehouse (Bronze → Silver → Gold)** pipeline built with **PostgreSQL**, **Python**, **MinIO (S3-compatible Object Storage)**, **Databricks (Delta Lake & Unity Catalog)**, **dbt**, **Apache Airflow**, and **Docker Compose**.

This project expands a dbt + Databricks e-commerce analytics project into a full production-style data platform—starting from an operational OLTP database, landing immutable raw batches in object storage, running scalable SQL/Delta transformations on Databricks compute, enforcing data quality gates, and publishing curated datasets with full audit metadata.

---

## Architecture Overview

![ShopFlow End-to-End Lakehouse Architecture](docs/architecture.png)

<details>
<summary>View Mermaid Architecture Diagram</summary>

```mermaid
flowchart LR
    PG["PostgreSQL 16 OLTP\n(shopflow_raw.raw.*)"]
    PY1["Python Extract\n(pg_to_minio.py)"]
    MB["MinIO Bucket: bronze\n(Parquet + Manifest)"]
    PY2["Python Bridge\n(minio_to_databricks.py)"]

    subgraph DBX["Databricks Cloud (SQL Warehouse + Delta Lake + Unity Catalog)"]
        VOL["UC Volume\n/Volumes/workspace/bronze/raw_landing"]
        DB["workspace.bronze\n(Delta Tables + CDF)"]
        DS["workspace.silver\n(dbt Staging & Intermediate Views)"]
        DG["workspace.gold\n(dbt Incremental Facts, Dim, SCD2)"]
        VOL --> DB --> DS --> DG
    end

    PY3["Python Export (WAP)\n(databricks_to_minio.py)"]
    MS["MinIO Bucket: silver\n(Curated Parquet + Manifest)"]
    MG["MinIO Bucket: gold\n(Analytics Parquet + Delta Meta)"]

    PG --> PY1 --> MB --> PY2 --> VOL
    DS --> PY3 --> MS
    DG --> PY3 --> MG
```

</details>

### Dimensional Star Schema (Gold Layer)

![ShopFlow Star Schema](docs/star_schema.png)

### Tech Stack

| Layer | Technology | Role |
| :--- | :--- | :--- |
| **Operational Source** | PostgreSQL 16 (Docker) | Stores raw OLTP e-commerce tables (`raw_customers`, `raw_products`, `raw_orders`, `raw_order_items`) with PK/FK constraints and least-privilege RBAC |
| **Object Storage (3-Tier)** | MinIO / Pigsty Silo (`pgsty/silo`) + `pgsty/mc` | Local S3-compatible Data Lake organized into 3 versioned buckets: `bronze`, `silver`, and `gold` |
| **Ingestion & Sync** | Python (`psycopg2`, `pyarrow`, `boto3`, `databricks-sql-connector`, `databricks-sdk`) | Extracts OLTP data to Parquet, reconciles row counts & SHA-256 checksums, bridges Bronze to Databricks, and publishes Silver/Gold snapshots back to MinIO |
| **Compute, Storage & Metadata** | Databricks Cloud + Delta Lake + Unity Catalog | Executes dbt SQL transformations, ACID incremental `MERGE`, SCD Type 2 history, Change Data Feed, and column/table documentation via Unity Catalog |
| **Transformation & Testing** | dbt Core 1.10 (`dbt-databricks`) | Source freshness checks, staging/intermediate models, incremental marts, SCD Type 2 snapshots, exposures, and generic + singular tests |
| **Orchestration** | Apache Airflow 2.10 (`LocalExecutor`) | Schedules and orchestrates the full DAG (`shopflow_lakehouse_e2e`) with TaskGroups and Write-Audit-Publish quality gating |
| **Containerization** | Docker & Docker Compose | Packages PostgreSQL, Airflow metadata DB, MinIO + bucket init, and a custom Airflow image with an isolated `/opt/dbt-venv` |

---

## Key Engineering Highlights

1. **Full Reuse of dbt Transformation Logic**
   - Preserves all core `dbt` models, incremental `merge` facts, Type 2 SCD snapshot, macros, exposures, and singular business-rule tests.
   - Replaces static CSV `dbt seed` inputs with live Databricks Delta Lake sources (`source('bronze', 'raw_*')`) declared in [dbt/models/staging/_sources.yml](dbt/models/staging/_sources.yml) with freshness checks on `_ingested_at`.
   - Enables `+file_format: delta` and `+persist_docs` in [dbt/dbt_project.yml](dbt/dbt_project.yml) so model and column descriptions sync directly into Databricks Unity Catalog metadata.

2. **Hybrid Local-Cloud Lakehouse Bridge (3-Tier Fallback)**
   - Because Databricks Cloud Serverless (`workspace` catalog) cannot reach a local Docker MinIO endpoint (`localhost:9000`) directly, [ingestion/minio_to_databricks.py](ingestion/minio_to_databricks.py) bridges MinIO `bronze` into Databricks using an automatic 3-tier cascade:
     1. **Primary**: SQL Warehouse native `PUT ... INTO '/Volumes/...'` + `read_files(...)` into Delta tables.
     2. **Fallback 1**: Databricks Files REST API (`WorkspaceClient.files.upload`) + `read_files(...)`.
     3. **Fallback 2**: Direct chunked parameterized SQL (`?`) load into Delta tables—so the pipeline works out of the box even with **SQL-only Databricks PATs** that lack the `files` API scope.
   - *(In cloud-native production with AWS S3 / ADLS + Unity Catalog External Locations, Databricks reads and writes object storage directly without a sync hop.)*

3. **Write-Audit-Publish (WAP) & Audit Manifests (`_metadata/`)**
   - Every ingestion and export batch writes a JSON manifest to `<bucket>/shopflow/_metadata/` recording `object_key`, `row_count`, `size_bytes`, `sha256`, timestamps, and (for Gold) Databricks Delta Lake `DESCRIBE HISTORY` version metadata.
   - Bronze ingestion reconciles MinIO manifest row counts against Databricks `SELECT COUNT(*)`—halting immediately on any mismatch.
   - Curated `silver` and `gold` layers are synced to MinIO **only after `dbt test` passes**, preventing invalid data from reaching downstream local consumers.

4. **Dependency Isolation & Security-First Local Setup**
   - `dbt-core` and `dbt-databricks` run inside an isolated virtualenv (`/opt/dbt-venv`) within the Airflow container ([docker/airflow/Dockerfile](docker/airflow/Dockerfile)), eliminating Python dependency conflicts with Airflow.
   - Dedicated least-privilege accounts: PostgreSQL read-only role (`shopflow_reader`) for extraction and a bucket-scoped MinIO pipeline user (`MINIO_APP_USER`) for S3 operations.
   - Strict SQL identifier allow-lists, parameterized queries, no hardcoded secrets, and `127.0.0.1`-only host port bindings in [docker-compose.yml](docker-compose.yml).

---

## Project Structure

```text
Databricks_dbt_end_to_end_project/
├── .env.example                    # Environment variable template (copy to .env)
├── .gitignore                      # Ignores .env, dbt artifacts, logs, caches
├── docker-compose.yml              # Full local stack (Postgres, MinIO, Airflow)
├── Makefile                        # Shortcut commands for build, run, test, demo
├── README.md
│
├── .github/workflows/              # CI validation + manual Databricks Asset Bundle deploys
│   ├── ci.yml
│   ├── deploy-bundle-dev.yml
│   └── deploy-bundle-prod.yml
│
├── docker/
│   ├── airflow/
│   │   ├── Dockerfile              # Custom Airflow 2.10 + ingestion libs + isolated /opt/dbt-venv
│   │   ├── requirements-ingest.txt # psycopg2-binary, boto3, pyarrow, databricks-*
│   │   └── requirements-dbt.txt    # dbt-core & dbt-databricks (1.10.x)
│   └── minio/
│       └── init-minio.sh           # Creates bronze/silver/gold buckets, versioning & scoped IAM user
│
├── postgres/
│   ├── data/                       # Initial e-commerce CSV datasets seeded into Postgres OLTP
│   │   ├── raw_customers.csv
│   │   ├── raw_products.csv
│   │   ├── raw_orders.csv
│   │   └── raw_order_items.csv
│   └── init/
│       ├── 01_init_schema.sh       # Creates `raw` schema, PK/FK tables & read-only user
│       └── 02_seed_raw_data.sql    # Bulk loads CSVs via PostgreSQL COPY
│
├── ingestion/
│   ├── __init__.py
│   ├── config.py                   # Env config, table allow-lists, Arrow schemas & input validators
│   ├── minio_client.py             # Shared boto3 S3 wrapper with SHA-256 & JSON manifest helpers
│   ├── pg_to_minio.py              # Step 1: PostgreSQL OLTP -> MinIO `bronze` (Parquet)
│   ├── minio_to_databricks.py      # Step 2: MinIO `bronze` -> Databricks Delta (`workspace.bronze.*`)
│   ├── databricks_to_minio.py      # Step 4: Databricks `silver`/`gold` -> MinIO `silver`/`gold`
│   └── scripts/
│       └── simulate_oltp_changes.py # Simulates new orders & customer updates for incremental/SCD2 demo
│
├── airflow/
│   ├── dags/
│   │   └── shopflow_lakehouse_dag.py # End-to-end Airflow DAG (`shopflow_lakehouse_e2e`)
│   ├── logs/
│   └── plugins/
│
├── dbt/
│   ├── dbt_project.yml             # Medallion schema routing, Delta format & Unity Catalog persist_docs
│   ├── profiles.yml                # Databricks connection via env_var()
│   ├── packages.yml                # dbt-labs/dbt_utils
│   ├── databricks.yml              # Databricks Asset Bundle configuration
│   ├── resources/
│   │   └── dbt_shopflow_job.yml    # Databricks workflow job definition
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── models/
│   │   ├── staging/                # `_sources.yml`, `_staging_models.yml`, `stg_*` (silver views)
│   │   ├── intermediate/           # `int_orders_enriched`, `int_order_items_with_product` (silver views)
│   │   └── marts/core/             # `fct_orders`, `fct_order_items`, `dim_products`, `_exposures.yml` (gold Delta)
│   ├── snapshots/
│   │   ├── _snapshots.yml
│   │   └── scd_customers.sql       # Type 2 SCD customer history (gold Delta)
│   └── tests/                      # 5 singular business-rule tests
│
├── tests/
│   └── test_pipeline.py            # Unit tests for structure, dbt source migration & security guards
└── docs/
    ├── analysis_notebook.ipynb     # Sample analytics notebook on Gold tables
    ├── architecture.png            # End-to-end system architecture diagram
    └── star_schema.png             # Dimensional model diagram
```

---

## Prerequisites

- **Docker Engine** & **Docker Compose v2**
- **GNU Make** *(optional—all `make` targets wrap standard `docker compose` commands)*
- A **Databricks Cloud workspace** with:
  - A running **SQL Warehouse** (`DATABRICKS_HOST` and `DATABRICKS_HTTP_PATH`)
  - A **Personal Access Token** (`DATABRICKS_TOKEN`)
    - Works with **SQL-only PATs** (automatically uses parameterized SQL Delta load).
    - Provide a PAT with **`files` + `sql`** (or full workspace) scope to enable Unity Catalog Volume Parquet uploads via `PUT` / Files API.
  - A Unity Catalog catalog (defaults to `workspace`).

---

## Quick Start Guide

### 1. Clone and Configure Environment Variables

```bash
git clone <your-repo-url>
cd Databricks_dbt_end_to_end_project
cp .env.example .env
chmod 600 .env
```

Edit `.env` and fill in:
1. Your Databricks credentials:
   - `DATABRICKS_HOST` (hostname only, e.g., `dbc-xxxxxxxx-xxxx.cloud.databricks.com`)
   - `DATABRICKS_HTTP_PATH` (e.g., `/sql/1.0/warehouses/xxxxxxxxxxxxxxxx`)
   - `DATABRICKS_TOKEN`
2. Strong local passwords for PostgreSQL, MinIO, and Airflow, plus cryptographic keys:
   ```bash
   # Generate AIRFLOW_FERNET_KEY
   python3 -c "import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"

   # Generate AIRFLOW_WEBSERVER_SECRET_KEY
   python3 -c "import secrets; print(secrets.token_hex(32))"
   ```
3. On Linux, set `AIRFLOW_UID` to your local user ID (`id -u`) so mounted log and `dbt/target` directories remain writable.

### 2. Build and Start the Docker Stack

```bash
make up
# Equivalent to: docker compose up -d --build
```

Verify that all core services are `healthy` and init containers exited cleanly (`0`):

```bash
make ps
docker compose ps -a
```

### 3. Verify Databricks Connectivity

```bash
make dbt-debug
```

Confirm that the output ends with **`All checks passed!`**.

### 4. Inspect Local Interfaces

All services are bound strictly to `127.0.0.1`:

| Service | Address | Credentials |
| :--- | :--- | :--- |
| **Apache Airflow UI** | http://127.0.0.1:8081 *(configurable via `AIRFLOW_WEB_PORT`)* | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` in `.env` |
| **MinIO Console** | http://127.0.0.1:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` in `.env` |
| **MinIO S3 API** | http://127.0.0.1:9000 | `MINIO_APP_USER` / `MINIO_APP_PASSWORD` in `.env` |
| **PostgreSQL OLTP** | `127.0.0.1:5433` (`shopflow_raw`, schema `raw`) | `POSTGRES_SOURCE_USER` / `POSTGRES_SOURCE_PASSWORD` in `.env` |

### 5. Trigger the End-to-End Pipeline

Trigger DAG **`shopflow_lakehouse_e2e`** from the Airflow UI (**Graph** view → **▶ Trigger DAG**) or via CLI:

```bash
make trigger-dag
```

#### Pipeline Execution Flow

```text
ingest_postgres_to_minio_bronze
  └──► sync_minio_bronze_to_databricks
        └──► dbt_databricks_transform
              ├── dbt_deps
              ├── dbt_source_freshness
              ├── dbt_snapshot            (gold.scd_customers — SCD Type 2)
              ├── dbt_run                 (silver views + gold Delta tables)
              └── dbt_test                (Quality Gate: generic + singular tests)
                    ├──► publish_curated_to_minio
                    │     ├── sync_databricks_silver_to_minio
                    │     └── sync_databricks_gold_to_minio
                    └──► dbt_docs_generate
```

### 6. Verify Results Across the Stack

1. **MinIO Console (http://127.0.0.1:9001)**:
   - `bronze/shopflow/raw_*/ingestion_date=.../*.parquet` + `_metadata/bronze_manifest_*.json`
   - `silver/shopflow/{stg_*,int_*}/snapshot_date=.../*.parquet` + `_metadata/silver_manifest_*.json`
   - `gold/shopflow/{fct_*,dim_*,scd_*}/snapshot_date=.../*.parquet` + `_metadata/gold_manifest_*.json` *(includes Databricks Delta `version` & `operation`)*
2. **Databricks Catalog (`workspace`)**:
   - `workspace.bronze`: `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items` (Delta tables with CDF) + `raw_landing` Volume
   - `workspace.silver`: `stg_orders`, `stg_order_items`, `stg_products`, `int_orders_enriched`, `int_order_items_with_product`
   - `workspace.gold`: `fct_orders`, `fct_order_items`, `dim_products`, `scd_customers` (check the **History** tab for Delta transaction logs and **Details/Columns** for Unity Catalog metadata persisted from dbt)

---

## Demo: Incremental Merge & SCD Type 2 History

After the initial run succeeds, simulate live OLTP changes in PostgreSQL (inserts a new order `ord_021` + line item and toggles `cust_001`'s `country` between `US` and `CA`):

```bash
make simulate-data
make trigger-dag
```

Verify incremental and SCD2 behavior in Databricks SQL Editor:

```sql
-- 1. Confirm Type 2 SCD history for cust_001 (2 rows with dbt_valid_from / dbt_valid_to)
SELECT customer_id, first_name, country, dbt_valid_from, dbt_valid_to
FROM workspace.gold.scd_customers
WHERE customer_id = 'cust_001'
ORDER BY dbt_valid_from;

-- 2. Confirm new order merged incrementally into fct_orders
SELECT order_id, customer_id, order_date, status, revenue, customer_country
FROM workspace.gold.fct_orders
ORDER BY order_date DESC
LIMIT 5;

-- 3. Inspect Delta Lake transaction history (CREATE / MERGE versions)
DESCRIBE HISTORY workspace.gold.fct_orders;
```

---

## Data Model Summary

| Layer | Schema / Bucket | Object | Materialization | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Bronze** | `bronze` | `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items` | Delta Table (CDF) + MinIO Parquet | Raw OLTP records enriched with `_ingested_at`, `_source_system`, `_batch_run_id` |
| **Silver** | `silver` | `stg_orders`, `stg_order_items`, `stg_products` | dbt View + MinIO Parquet | Cleaned types, trimmed strings, normalized casing |
| **Silver** | `silver` | `int_orders_enriched`, `int_order_items_with_product` | dbt View + MinIO Parquet | Business joins combining orders, active SCD2 customers, and product line items |
| **Gold** | `gold` | `scd_customers` | dbt Snapshot (Delta, Type 2 SCD) + MinIO Parquet | Full customer attribute history (`dbt_valid_from` / `dbt_valid_to`) |
| **Gold** | `gold` | `dim_products` | Delta Table + MinIO Parquet | Product dimension with surrogate key (`product_key`) |
| **Gold** | `gold` | `fct_orders` | Incremental Delta (`merge`) + MinIO Parquet | Order-grain revenue, line count, and unit metrics |
| **Gold** | `gold` | `fct_order_items` | Incremental Delta (`merge`) + MinIO Parquet | Line-item grain revenue and product/order context |

**Data Quality Tests (`dbt test`)**:
- Generic tests: `unique`, `not_null`, `relationships`, `accepted_values` across staging and core marts.
- Singular business-rule tests ([dbt/tests/](dbt/tests/)): non-negative order revenue, no future order dates, positive product prices, positive line-item quantities, and valid customer email format.
- Exposures ([dbt/models/marts/core/_exposures.yml](dbt/models/marts/core/_exposures.yml)): `ceo_dashboard`, `product_analytics`, `customer_history`.

---

## Useful Commands (`Makefile`)

```bash
make help           # List all available commands
make build          # Build custom Airflow + dbt Docker image
make up             # Start the entire Docker Compose stack
make ps             # Check container health status
make logs           # Tail Airflow scheduler & webserver logs
make dbt-debug      # Validate dbt -> Databricks connection
make trigger-dag    # Trigger shopflow_lakehouse_e2e DAG immediately
make simulate-data  # Insert new OLTP order & update cust_001 in Postgres
make psql-source    # Open psql shell in shopflow_raw PostgreSQL DB
make test           # Run local Python unit tests
make down           # Stop containers (preserves Docker volumes)
make reset          # Stop containers and wipe local Docker volumes
```

---

## CI/CD (GitHub Actions)

Workflows in [.github/workflows/](.github/workflows/):

- **Continuous Integration** ([ci.yml](.github/workflows/ci.yml)): Runs automatically on every push and pull request to `main` / `dev` to validate shell init scripts, `docker-compose.yml` syntax, and Python unit tests.
- **Databricks Asset Bundle Deploys** ([deploy-bundle-dev.yml](.github/workflows/deploy-bundle-dev.yml), [deploy-bundle-prod.yml](.github/workflows/deploy-bundle-prod.yml)): Triggered manually via `workflow_dispatch` from the GitHub Actions tab once repository/environment secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN` are configured.

---

## Troubleshooting

- **Port already in use (`8081`, `9000`, `9001`, `5433`)**: Override `AIRFLOW_WEB_PORT` in `.env` or adjust host port mappings in [docker-compose.yml](docker-compose.yml).
- **Databricks `PermissionDenied: scopes: files`**: The pipeline automatically falls back to direct parameterized SQL Delta loading. To enable UC Volume Parquet uploads, generate a Databricks PAT with `files` + `sql` (or full workspace) permissions and run `docker compose up -d`.
- **Re-seeding PostgreSQL from scratch**: PostgreSQL init scripts only run on an empty volume. Run `make reset && make up` to wipe local volumes and re-seed cleanly.
- **Note on MinIO Docker images**: Upstream MinIO removed public `minio/minio` and `minio/mc` images from Docker Hub; this stack uses `pgsty/silo:latest` and `pgsty/mc:latest`, a drop-in open-source fork preserving full S3 API compatibility and the MinIO Web Console.
