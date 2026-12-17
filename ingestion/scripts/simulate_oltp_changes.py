"""Helper script to simulate new OLTP transactions & customer updates in PostgreSQL.

Run this between Airflow DAG triggers to demonstrate:
  1. Incremental merge on dbt gold.fct_orders and gold.fct_order_items
  2. SCD Type 2 history tracking on dbt gold.scd_customers
  3. New partitioned Parquet batches across MinIO bronze / silver / gold
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone

import psycopg2

from ingestion.config import PostgresConfig

logger = logging.getLogger(__name__)


def simulate_changes() -> None:
    """Insert a new order + line item and toggle cust_001's country using parameterized SQL."""
    cfg = PostgresConfig.from_env(write_access=True)

    # TODO(security): In production, enforce sslmode='verify-full' and mTLS.
    conn = psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
        connect_timeout=15,
    )
    try:
        with conn:
            with conn.cursor() as cur:
                # Determine next sequential order & order_item IDs safely
                cur.execute(
                    """
                    SELECT COALESCE(MAX(CAST(SUBSTRING(order_id FROM 5) AS INTEGER)), 0) + 1
                    FROM raw.raw_orders
                    WHERE order_id ~ '^ord_[0-9]+$'
                    """
                )
                next_order_num = int(cur.fetchone()[0])
                order_id = f"ord_{next_order_num:03d}"

                cur.execute(
                    """
                    SELECT COALESCE(MAX(CAST(SUBSTRING(order_item_id FROM 4) AS INTEGER)), 0) + 1
                    FROM raw.raw_order_items
                    WHERE order_item_id ~ '^oi_[0-9]+$'
                    """
                )
                next_item_num = int(cur.fetchone()[0])
                order_item_id = f"oi_{next_item_num:03d}"

                today = date.today()
                now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

                # Advance order_date by 1 day from current max (capped at today)
                # so repeated demo runs trigger incremental merges without violating
                # dbt's assert_no_future_order_dates test.
                cur.execute("SELECT COALESCE(MAX(order_date), DATE '2024-07-15') FROM raw.raw_orders")
                max_order_date = cur.fetchone()[0]
                next_candidate = max_order_date + timedelta(days=1)
                order_date = min(next_candidate, today)

                # Insert new order for cust_001
                cur.execute(
                    """
                    INSERT INTO raw.raw_orders (
                        order_id, customer_id, order_date, status, total_amount, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (order_id, "cust_001", order_date, "processing", 179.00, now_utc),
                )

                # Insert matching order line item for prod_002 (Bluetooth Speaker, $89.50 x 2)
                cur.execute(
                    """
                    INSERT INTO raw.raw_order_items (
                        order_item_id, order_id, product_id, quantity, unit_price, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (order_item_id, order_id, "prod_002", 2, 89.50, now_utc),
                )

                # Toggle cust_001 country between US and CA to trigger SCD Type 2 snapshot change
                cur.execute(
                    """
                    UPDATE raw.raw_customers
                    SET country = CASE WHEN country = 'US' THEN 'CA' ELSE 'US' END,
                        updated_at = %s
                    WHERE customer_id = %s
                    RETURNING country
                    """,
                    (now_utc, "cust_001"),
                )
                new_country = cur.fetchone()[0]

                logger.info(
                    "Simulated OLTP changes: inserted order=%s (date=%s), item=%s, "
                    "updated cust_001 country=%s",
                    order_id,
                    order_date,
                    order_item_id,
                    new_country,
                )
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    simulate_changes()
