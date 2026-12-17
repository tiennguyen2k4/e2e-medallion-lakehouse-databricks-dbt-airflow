-- Load initial raw OLTP records from CSV seed files into PostgreSQL raw schema
COPY raw.raw_customers (customer_id, first_name, last_name, email, country, created_at)
FROM '/seed_data/raw_customers.csv'
WITH (FORMAT csv, HEADER true);

COPY raw.raw_products (product_id, product_name, category, price)
FROM '/seed_data/raw_products.csv'
WITH (FORMAT csv, HEADER true);

COPY raw.raw_orders (order_id, customer_id, order_date, status, total_amount)
FROM '/seed_data/raw_orders.csv'
WITH (FORMAT csv, HEADER true);

COPY raw.raw_order_items (order_item_id, order_id, product_id, quantity, unit_price)
FROM '/seed_data/raw_order_items.csv'
WITH (FORMAT csv, HEADER true);
