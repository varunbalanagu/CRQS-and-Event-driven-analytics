CREATE TABLE IF NOT EXISTS product_sales_view (
  product_id BIGINT PRIMARY KEY,
  total_quantity_sold BIGINT NOT NULL DEFAULT 0,
  total_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0,
  order_count BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS category_metrics_view (
  category_name VARCHAR(255) PRIMARY KEY,
  total_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0,
  total_orders BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS customer_ltv_view (
  customer_id BIGINT PRIMARY KEY,
  total_spent NUMERIC(14, 2) NOT NULL DEFAULT 0,
  order_count BIGINT NOT NULL DEFAULT 0,
  last_order_date TIMESTAMP NULL
);

CREATE TABLE IF NOT EXISTS hourly_sales_view (
  hour_timestamp TIMESTAMP PRIMARY KEY,
  total_orders BIGINT NOT NULL DEFAULT 0,
  total_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS processed_events (
  event_id VARCHAR(255) PRIMARY KEY,
  processed_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS projection_state (
  id SMALLINT PRIMARY KEY,
  last_processed_event_timestamp TIMESTAMP NULL
);

INSERT INTO projection_state (id, last_processed_event_timestamp)
VALUES (1, NULL)
ON CONFLICT (id) DO NOTHING;
