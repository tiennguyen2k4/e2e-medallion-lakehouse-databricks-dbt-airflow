#!/usr/bin/env bash
set -euo pipefail

# TODO(security): For production deployments, enable TLS/mTLS (ssl=on, ssl_ca_file,
# clientcert=verify-full in pg_hba.conf) and provision DB credentials via KMS/Vault.

: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"
: "${POSTGRES_READER_USER:?POSTGRES_READER_USER is required}"
: "${POSTGRES_READER_PASSWORD:?POSTGRES_READER_PASSWORD is required}"

if [[ ! "${POSTGRES_READER_USER}" =~ ^[a-z_][a-z0-9_]{0,62}$ ]]; then
  echo "ERROR: Invalid POSTGRES_READER_USER identifier format." >&2
  exit 1
fi

psql -v ON_ERROR_STOP=1 \
  --username "${POSTGRES_USER}" \
  --dbname "${POSTGRES_DB}" <<'EOSQL'
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.raw_customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    first_name  VARCHAR(128) NOT NULL,
    last_name   VARCHAR(128) NOT NULL,
    email       VARCHAR(255) NOT NULL,
    country     VARCHAR(16)  NOT NULL,
    created_at  TIMESTAMP    NOT NULL,
    updated_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.raw_products (
    product_id   VARCHAR(64) PRIMARY KEY,
    product_name VARCHAR(255)   NOT NULL,
    category     VARCHAR(128)   NOT NULL,
    price        NUMERIC(12, 2) NOT NULL CHECK (price > 0),
    updated_at   TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.raw_orders (
    order_id     VARCHAR(64) PRIMARY KEY,
    customer_id  VARCHAR(64)    NOT NULL REFERENCES raw.raw_customers(customer_id),
    order_date   DATE           NOT NULL,
    status       VARCHAR(64)    NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    updated_at   TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.raw_order_items (
    order_item_id VARCHAR(64) PRIMARY KEY,
    order_id      VARCHAR(64)    NOT NULL REFERENCES raw.raw_orders(order_id),
    product_id    VARCHAR(64)    NOT NULL REFERENCES raw.raw_products(product_id),
    quantity      INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price    NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    updated_at    TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_raw_orders_order_date ON raw.raw_orders (order_date);
CREATE INDEX IF NOT EXISTS idx_raw_orders_customer_id ON raw.raw_orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_raw_order_items_order_id ON raw.raw_order_items (order_id);
EOSQL

ROLE_EXISTS=$(psql -tA \
  --username "${POSTGRES_USER}" \
  --dbname "${POSTGRES_DB}" \
  -v reader_user="${POSTGRES_READER_USER}" <<'EOSQL'
SELECT 1 FROM pg_roles WHERE rolname = :'reader_user';
EOSQL
)

if [[ "${ROLE_EXISTS}" != "1" ]]; then
  psql -v ON_ERROR_STOP=1 \
    --username "${POSTGRES_USER}" \
    --dbname "${POSTGRES_DB}" \
    -v reader_user="${POSTGRES_READER_USER}" \
    -v reader_password="${POSTGRES_READER_PASSWORD}" <<'EOSQL'
CREATE ROLE :"reader_user" WITH LOGIN PASSWORD :'reader_password';
EOSQL
fi

psql -v ON_ERROR_STOP=1 \
  --username "${POSTGRES_USER}" \
  --dbname "${POSTGRES_DB}" \
  -v reader_user="${POSTGRES_READER_USER}" \
  -v target_db="${POSTGRES_DB}" <<'EOSQL'
REVOKE ALL ON DATABASE :"target_db" FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

GRANT CONNECT ON DATABASE :"target_db" TO :"reader_user";
GRANT USAGE ON SCHEMA raw TO :"reader_user";
GRANT SELECT ON ALL TABLES IN SCHEMA raw TO :"reader_user";
ALTER DEFAULT PRIVILEGES IN SCHEMA raw GRANT SELECT ON TABLES TO :"reader_user";
EOSQL

echo "Initialized schema 'raw' and least-privilege reader role '${POSTGRES_READER_USER}'."
