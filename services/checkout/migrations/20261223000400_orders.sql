-- migrate:up
CREATE TABLE checkout_keys (
    user_id uuid NOT NULL,
    key text NOT NULL,
    reservation_id uuid NOT NULL,
    PRIMARY KEY(user_id, key)
);

CREATE TABLE orders (
    id uuid PRIMARY KEY,
    reservation_id uuid UNIQUE NOT NULL,
    user_id uuid NOT NULL,
    store_id text NOT NULL,
    product_id text NOT NULL,
    qty int NOT NULL CHECK (qty > 0),
    amount_paise bigint NOT NULL CHECK (amount_paise >= 0),
    correlation_id text NOT NULL,
    status text NOT NULL DEFAULT 'PENDING_PAYMENT' CHECK (status IN
        ('PENDING_PAYMENT','CONFIRMING','CONFIRMED','EXPIRED','FAILED','REFUNDED')),
    version bigint NOT NULL DEFAULT 1,
    deadline timestamptz NOT NULL,
    action text DEFAULT 'create' CHECK (action IN ('create','cancel')),
    run_at timestamptz DEFAULT now()
);
CREATE INDEX actions_due ON orders(run_at) WHERE run_at IS NOT NULL;
CREATE INDEX unpaid_due ON orders(deadline) WHERE status='PENDING_PAYMENT';

CREATE TABLE outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic text NOT NULL,
  key text NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  headers jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now())
WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

CREATE TABLE inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id));

-- migrate:down
DROP TABLE inbox, outbox, orders, checkout_keys;
