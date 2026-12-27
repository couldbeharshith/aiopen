-- migrate:up
-- Store wire JSON directly. Consumers query the typed envelope, never the outbox body.
SET LOCAL lock_timeout = '3s';
ALTER TABLE outbox ALTER COLUMN payload TYPE json USING payload::json;

-- migrate:down
SET LOCAL lock_timeout = '3s';
ALTER TABLE outbox ALTER COLUMN payload TYPE jsonb USING payload::jsonb;
