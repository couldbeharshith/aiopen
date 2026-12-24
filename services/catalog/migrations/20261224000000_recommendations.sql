-- migrate:up
CREATE TABLE locations (
  store_id text PRIMARY KEY, lat float8 NOT NULL, lon float8 NOT NULL, version bigint NOT NULL
);
CREATE TABLE sales (
  reservation_id uuid PRIMARY KEY, store_id text NOT NULL, product_id text NOT NULL,
  qty integer NOT NULL, sold_at timestamptz NOT NULL
);
CREATE INDEX sales_window ON sales(store_id,sold_at);
CREATE INDEX stock_nearby ON stock(product_id,store_id);

-- migrate:down
DROP INDEX stock_nearby;
DROP TABLE locations,sales;
