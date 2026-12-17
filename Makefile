.PHONY: help build up down reset ps logs trigger-dag dbt-debug simulate-data psql-source test

help:
	@echo "ShopFlow End-to-End Lakehouse Commands:"
	@echo "  make build          - Build custom Airflow + dbt + Ingestion Docker image"
	@echo "  make up             - Start PostgreSQL, MinIO (3 tiers), and Airflow stack"
	@echo "  make down           - Stop all containers (preserves persistent volumes)"
	@echo "  make reset          - Stop containers AND wipe local Docker volumes (fresh seed)"
	@echo "  make ps             - Show container health and status"
	@echo "  make logs           - Tail Airflow scheduler & webserver logs"
	@echo "  make trigger-dag    - Trigger the end-to-end shopflow_lakehouse_e2e DAG"
	@echo "  make dbt-debug      - Verify Databricks connection from inside Airflow container"
	@echo "  make simulate-data  - Insert a new order & update cust_001 in PostgreSQL (demo incremental & SCD2)"
	@echo "  make psql-source    - Open psql shell on raw PostgreSQL source DB"
	@echo "  make test           - Run local Python unit tests"

build:
	docker compose build

up:
	docker compose up -d --build
	@echo ""
	@echo "Services starting on localhost:"
	@echo "  - Airflow UI   : http://127.0.0.1:8081"
	@echo "  - MinIO Console: http://127.0.0.1:9001"
	@echo "  - PostgreSQL   : 127.0.0.1:5433 (db: shopflow_raw)"

down:
	docker compose down

reset:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f airflow-scheduler airflow-webserver

trigger-dag:
	docker compose exec airflow-scheduler airflow dags trigger shopflow_lakehouse_e2e

dbt-debug:
	docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt debug --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

simulate-data:
	set -a && . ./.env && set +a && \
	docker compose exec \
		-e POSTGRES_SOURCE_USER="$$POSTGRES_SOURCE_USER" \
		-e POSTGRES_SOURCE_PASSWORD="$$POSTGRES_SOURCE_PASSWORD" \
		airflow-scheduler python3 -m ingestion.scripts.simulate_oltp_changes

psql-source:
	set -a && . ./.env && set +a && \
	docker compose exec postgres-source psql -U "$$POSTGRES_SOURCE_USER" -d "$$POSTGRES_SOURCE_DB"

test:
	python3 -m unittest discover -s tests -v
