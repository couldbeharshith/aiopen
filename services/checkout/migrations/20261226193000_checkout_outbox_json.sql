-- migrate:up
-- The relay forwards JSON bytes and never filters on payload fields.
SET LOCAL lock_timeout = '3s';
ALTER TABLE outbox
    ALTER COLUMN payload TYPE json USING payload::json,
    ALTER COLUMN headers TYPE json USING headers::json,
    ALTER COLUMN headers SET DEFAULT '{}'::json;

-- migrate:down
SET LOCAL lock_timeout = '3s';
ALTER TABLE outbox
    ALTER COLUMN payload TYPE jsonb USING payload::jsonb,
    ALTER COLUMN headers TYPE jsonb USING headers::jsonb,
    ALTER COLUMN headers SET DEFAULT '{}'::jsonb;
