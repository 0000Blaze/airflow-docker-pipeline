CREATE TABLE IF NOT EXISTS public.orders_clean (
  order_id BIGINT PRIMARY KEY,
  order_ts TIMESTAMP NOT NULL,
  customer_id BIGINT NOT NULL,
  product TEXT NOT NULL,
  qty INTEGER NOT NULL,
  unit_price NUMERIC(12,2) NOT NULL,
  total NUMERIC(12,2) NOT NULL,
  ingested_at TIMESTAMP NOT NULL
);