-- migrate:up
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA inventory FROM PUBLIC;
CREATE OR REPLACE FUNCTION inventory.attach_reservation(
  p_reservation_id uuid,
  p_order_id uuid,
  p_user_id uuid,
  p_hold interval)
RETURNS TABLE (
  outcome text,
  reservation_id uuid,
  store_id text,
  product_id text,
  user_id uuid,
  qty integer,
  unit_price_paise bigint,
  status reservation_status,
  order_id uuid,
  expires_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
#variable_conflict use_column
DECLARE
  res reservations%ROWTYPE;
  result text := 'ATTACHED';
BEGIN
  IF p_reservation_id IS NULL OR p_order_id IS NULL OR p_user_id IS NULL OR p_hold IS NULL THEN
    RAISE EXCEPTION 'attach_reservation: all arguments are required' USING ERRCODE = '22023';
  END IF;

  -- Lock by primary key before checking status. After a quiet period the planner
  -- can otherwise scan the entire expiry index for each incoming checkout.
  SELECT r.* INTO res FROM reservations r
  WHERE r.id = p_reservation_id AND r.user_id = p_user_id FOR UPDATE;

  IF NOT FOUND THEN
    RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::uuid, NULL::text, NULL::text, NULL::uuid,
      NULL::integer, NULL::bigint, NULL::reservation_status, NULL::uuid, NULL::timestamptz;
    RETURN;
  ELSIF res.status = 'HELD' AND res.expires_at > clock_timestamp() THEN
    UPDATE reservations r
    SET status = 'PENDING_PAYMENT', order_id = p_order_id,
        expires_at = clock_timestamp() + p_hold, updated_at = clock_timestamp()
    WHERE r.id = p_reservation_id RETURNING r.* INTO res;
  ELSIF res.order_id = p_order_id AND (res.status = 'CONFIRMED'
        OR (res.status = 'PENDING_PAYMENT' AND res.expires_at > clock_timestamp())) THEN
    result := 'ALREADY_ATTACHED';
  ELSE
    result := 'NOT_ACTIVE';
  END IF;

  RETURN QUERY SELECT result, res.id, res.store_id, res.product_id, res.user_id, res.qty,
    res.unit_price_paise, res.status, res.order_id, res.expires_at;
END
$$;
GRANT EXECUTE ON FUNCTION inventory.attach_reservation(uuid,uuid,uuid,interval) TO checkout;

-- Checkout owns the payment inbox claim and rolls back the transaction on a miss.
CREATE FUNCTION inventory.capture_batch(
  p_reservations uuid[], p_orders uuid[], p_events uuid[], p_correlations text[], p_trace text)
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  n constant integer := coalesce(cardinality(p_reservations), 0);
  event_headers constant jsonb := jsonb_strip_nulls(
    jsonb_build_object('has_order', '0', 'traceparent', nullif(p_trace, '')));
  captured integer;
  updated_groups integer;
  expected_groups integer;
  emitted integer;
BEGIN
  IF n = 0 OR cardinality(p_orders) IS DISTINCT FROM n
     OR cardinality(p_events) IS DISTINCT FROM n
     OR coalesce(cardinality(p_correlations), n) <> n THEN
    RETURN 0;
  END IF;

  WITH locked AS MATERIALIZED (
    SELECT r.id, r.order_id, r.status, r.user_id, r.store_id, r.product_id, r.qty, r.epoch,
           r.expires_at, r.unit_price_paise, x.pos, x.correlation, x.eid
    FROM unnest(p_reservations, p_orders, p_events, p_correlations)
      WITH ORDINALITY AS x(rid, oid, eid, correlation, pos)
    JOIN public.reservations r ON r.id = x.rid AND r.order_id = x.oid
    ORDER BY r.id FOR UPDATE OF r
  ), totals AS (
    SELECT store_id, product_id, epoch, sum(qty) AS units, count(*) AS steps,
           min(expires_at) AS deadline
    FROM locked WHERE status = 'PENDING_PAYMENT'
    GROUP BY store_id, product_id, epoch
  ), skus AS MATERIALIZED (
    SELECT t.*, i.held
    FROM totals t JOIN public.inventory i USING (store_id, product_id, epoch)
    ORDER BY t.store_id, t.product_id FOR NO KEY UPDATE OF i
  ), stock AS (
    UPDATE public.inventory i
    SET held = i.held - s.units, confirmed = i.confirmed + s.units,
        version = i.version + s.steps, updated_at = now()
    FROM skus s
    WHERE i.store_id = s.store_id AND i.product_id = s.product_id AND i.epoch = s.epoch
      AND (SELECT count(DISTINCT id) = n AND count(DISTINCT order_id) = n
                  AND count(DISTINCT eid) = n FROM locked)
      -- Check the entire batch, including time spent waiting for every SKU lock.
      AND (SELECT sum(steps) = n AND bool_and(held >= units)
                  AND min(deadline) > clock_timestamp() FROM skus)
    RETURNING i.*
  ), changed AS (
    UPDATE public.reservations r SET status = 'CONFIRMED', updated_at = now()
    FROM locked l WHERE r.id = l.id AND EXISTS (SELECT FROM stock)
    RETURNING l.*, coalesce(nullif(l.correlation, ''), uuidv7()::text) AS cid
  ), sales AS (
    SELECT store_id, product_id, min(pos) AS first_pos,
      json_agg(json_build_object(
        'reservation_id', id, 'order_id', order_id, 'user_id', user_id, 'qty', qty,
        'amount_paise', unit_price_paise * qty, 'correlation_id', cid, 'payment_event_id', eid
      ) ORDER BY pos) AS items
    FROM changed GROUP BY store_id, product_id
  ), published AS (
    INSERT INTO public.outbox (topic, key, event_type, payload, headers)
    SELECT 'inventory.events.v1', s.store_id || ':' || s.product_id, 'stock.sold',
      json_build_object(
        'id', uuidv7(), 'type', 'stock.sold', 'source', 'inventory', 'time', now(),
        'correlation_id', r.cid, 'causation_id', r.eid, 'schema_version', 1,
        'aggregate_id', s.store_id || ':' || s.product_id, 'aggregate_version', s.version,
        'data', json_build_object(
          'store_id', s.store_id, 'product_id', s.product_id, 'sales', g.items,
          'stock', json_build_object(
            'total', s.total, 'available', s.available, 'held', s.held,
            'confirmed', s.confirmed, 'version', s.version, 'epoch', s.epoch))),
      event_headers
    FROM sales g JOIN stock s USING (store_id, product_id)
    JOIN changed r ON r.pos = g.first_pos
    ORDER BY s.store_id, s.product_id
    RETURNING 1
  )
  SELECT (SELECT count(*) FROM changed), (SELECT count(*) FROM stock),
         (SELECT count(*) FROM skus), count(*)
  INTO captured, updated_groups, expected_groups, emitted FROM published;

  IF updated_groups = 0 THEN RETURN 0; END IF;
  IF captured <> n OR updated_groups <> expected_groups OR emitted <> expected_groups THEN
    RAISE EXCEPTION 'incomplete capture: %/% reservations, %/% SKU events',
                    captured, n, emitted, expected_groups;
  END IF;
  RETURN captured;
END
$$;

ALTER FUNCTION inventory.capture_batch(uuid[],uuid[],uuid[],text[],text) OWNER TO inventory;
REVOKE ALL ON FUNCTION inventory.capture_batch(uuid[],uuid[],uuid[],text[],text) FROM PUBLIC;
GRANT USAGE ON SCHEMA inventory TO checkout;
GRANT EXECUTE ON FUNCTION inventory.capture_batch(uuid[],uuid[],uuid[],text[],text) TO checkout;

-- migrate:down
DROP FUNCTION inventory.capture_batch(uuid[],uuid[],uuid[],text[],text);
REVOKE EXECUTE ON FUNCTION inventory.attach_reservation(uuid,uuid,uuid,interval) FROM checkout;
ALTER FUNCTION inventory.attach_reservation(uuid,uuid,uuid,interval) SECURITY INVOKER;
REVOKE USAGE ON SCHEMA inventory FROM checkout;
