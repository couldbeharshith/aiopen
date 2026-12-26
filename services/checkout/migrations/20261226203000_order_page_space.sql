-- migrate:up
-- Leave space for lease, payment and confirmation updates on the same page.
SET LOCAL lock_timeout = '2s';
ALTER TABLE orders SET (fillfactor=55);

-- migrate:down
SET LOCAL lock_timeout = '2s';
ALTER TABLE orders RESET (fillfactor);
