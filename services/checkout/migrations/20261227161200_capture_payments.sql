-- migrate:up
-- An exception rolls back the entire group. The provider then retries events individually.
CREATE FUNCTION checkout.capture_payments(
  oids uuid[], eids uuid[], amounts bigint[], trace text)
RETURNS void LANGUAGE plpgsql
SET search_path = checkout, pg_temp
AS $$
DECLARE
  n integer := cardinality(oids);
  written integer;
BEGIN
  WITH incoming AS (
    SELECT * FROM unnest(oids, eids, amounts) AS x(id, eid, amount)
  ), locked AS MATERIALIZED (
    SELECT o.id, o.status, o.deadline, o.reservation_id, o.correlation_id, x.eid
    FROM orders o JOIN incoming x USING(id)
    WHERE o.amount_paise = x.amount
    ORDER BY o.id FOR UPDATE OF o
  ), claimed AS (
    INSERT INTO inbox(consumer, event_id)
    SELECT 'payments', eid FROM locked
    WHERE status = 'PENDING_PAYMENT' AND deadline > clock_timestamp()
    ORDER BY eid ON CONFLICT DO NOTHING RETURNING event_id
  ), captured AS MATERIALIZED (
    SELECT inventory.capture_batch(array_agg(reservation_id), array_agg(id),
      array_agg(eid), array_agg(correlation_id), trace) AS count
    FROM locked JOIN claimed ON eid = event_id
    HAVING count(*) = n
  )
  -- stock.sold is the single durable fact for both stock and order confirmation.
  UPDATE orders o SET status = 'CONFIRMED', version = version + 1, action = NULL, run_at = NULL
  FROM locked l WHERE l.id = o.id AND (SELECT count FROM captured) = n;
  GET DIAGNOSTICS written = ROW_COUNT;
  IF n IS NULL OR n = 0 OR written <> n THEN
    RAISE EXCEPTION 'capture batch conflict' USING ERRCODE = 'P4009';
  END IF;
END
$$;

-- migrate:down
DROP FUNCTION checkout.capture_payments(uuid[],uuid[],bigint[],text);
