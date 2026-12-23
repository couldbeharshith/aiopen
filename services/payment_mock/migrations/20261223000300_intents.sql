-- migrate:up
CREATE TABLE intents (
    order_id uuid PRIMARY KEY,
    event_id uuid UNIQUE NOT NULL DEFAULT uuidv7(),
    amount_paise bigint NOT NULL CHECK (amount_paise >= 0),
    status text NOT NULL CHECK (status IN ('CAPTURED','DECLINED','CANCELLED','REFUNDED')),
    correlation_id text NOT NULL,
    deliver_at timestamptz,
    attempts int NOT NULL DEFAULT 0
);
CREATE INDEX delivery_due ON intents(deliver_at) WHERE deliver_at IS NOT NULL;

-- migrate:down
DROP TABLE intents;
