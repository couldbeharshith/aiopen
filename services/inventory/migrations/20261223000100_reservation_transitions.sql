-- migrate:up
SET search_path = public;

-- Writes one inventory event to the outbox. The envelope matches `common.events.Envelope`; the
-- data gets the SKU ids and the stock snapshot of `p_sku`, whose version is the aggregate version.
CREATE FUNCTION inventory.write_event(
  p_event_type text,
  p_sku public.inventory,
  p_data jsonb,
  p_correlation_id text DEFAULT NULL,
  p_causation_id text DEFAULT NULL,
  p_traceparent text DEFAULT NULL)
RETURNS uuid
LANGUAGE plpgsql
SET search_path = public, pg_temp
AS $$
DECLARE
  event_id constant uuid := uuidv7();
  sku_key constant text := p_sku.store_id || ':' || p_sku.product_id;
  correlation constant text := coalesce(nullif(p_correlation_id, ''), uuidv7()::text);
  has_order constant boolean := (p_data ->> 'order_id') IS NOT NULL;
BEGIN
  INSERT INTO outbox (topic, key, event_type, payload, headers)
  VALUES (
    'inventory.events.v1',
    sku_key,
    p_event_type,
    jsonb_build_object(
      'id', event_id,
      'type', p_event_type,
      'source', 'inventory',
      'time', now(),
      'correlation_id', correlation,
      'causation_id', nullif(p_causation_id, ''),
      'aggregate_id', sku_key,
      'aggregate_version', p_sku.version,
      'schema_version', 1,
      'data', p_data || jsonb_build_object(
        'store_id', p_sku.store_id,
        'product_id', p_sku.product_id,
        'stock', jsonb_build_object(
          'total', p_sku.total, 'available', p_sku.available, 'held', p_sku.held,
          'confirmed', p_sku.confirmed, 'version', p_sku.version, 'epoch', p_sku.epoch))),
    jsonb_strip_nulls(jsonb_build_object(
      'event_type', p_event_type,
      'event_id', event_id::text,
      'correlation_id', correlation,
      'schema_version', '1',
      'has_order', CASE WHEN has_order THEN '1' ELSE '0' END,
      'traceparent', nullif(p_traceparent, ''))));
  RETURN event_id;
END
$$;

-- HELD, owned and unexpired → PENDING_PAYMENT with expiry now() + p_hold. No stock change, no SKU
-- lock, no event. Outcomes: ATTACHED, ALREADY_ATTACHED (same order), NOT_FOUND (missing or
-- another owner, no details), NOT_ACTIVE (current details).
CREATE FUNCTION inventory.attach_reservation(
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
LANGUAGE plpgsql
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

  UPDATE reservations r
  SET status = 'PENDING_PAYMENT', order_id = p_order_id, expires_at = now() + p_hold, updated_at = now()
  WHERE r.id = p_reservation_id AND r.user_id = p_user_id
    AND r.status = 'HELD' AND r.expires_at > now()
  RETURNING r.* INTO res;

  IF NOT FOUND THEN
    SELECT r.* INTO res FROM reservations r WHERE r.id = p_reservation_id;
    IF NOT FOUND OR res.user_id <> p_user_id THEN
      RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::uuid, NULL::text, NULL::text, NULL::uuid,
        NULL::integer, NULL::bigint, NULL::reservation_status, NULL::uuid, NULL::timestamptz;
      RETURN;
    END IF;
    IF res.order_id = p_order_id
       AND (res.status = 'CONFIRMED' OR (res.status = 'PENDING_PAYMENT' AND res.expires_at > now())) THEN
      result := 'ALREADY_ATTACHED';
    ELSE
      result := 'NOT_ACTIVE';
    END IF;
  END IF;

  RETURN QUERY SELECT result, res.id, res.store_id, res.product_id, res.user_id, res.qty,
    res.unit_price_paise, res.status, res.order_id, res.expires_at;
END
$$;

-- Confirm command. Locks the reservation, then the SKU. Outcomes: CONFIRMED (held → confirmed),
-- RERESERVED (EXPIRED or RELEASED with p_allow_rereserve: available → confirmed), CONFIRM_FAILED
-- (reason not_attached, order_mismatch, expired, released, purchase_limit or sold_out; no stock
-- change), ALREADY_CONFIRMED (ack, no event) and NOT_FOUND (no event). Stock columns are the
-- SKU snapshot carried by the event, NULL when no event was written.
CREATE FUNCTION inventory.confirm_reservation(
  p_reservation_id uuid,
  p_order_id uuid,
  p_allow_rereserve boolean DEFAULT false,
  p_correlation_id text DEFAULT NULL,
  p_causation_id text DEFAULT NULL,
  p_traceparent text DEFAULT NULL)
RETURNS TABLE (
  outcome text,
  reason text,
  status reservation_status,
  event_id uuid,
  total integer,
  available integer,
  held integer,
  confirmed integer,
  version bigint,
  epoch integer)
LANGUAGE plpgsql
SET search_path = public, pg_temp
AS $$
#variable_conflict use_column
DECLARE
  res reservations%ROWTYPE;
  sku public.inventory%ROWTYPE;
  result text;
  fail_reason text;
  used integer;
  new_event_id uuid;
BEGIN
  IF p_reservation_id IS NULL OR p_order_id IS NULL THEN
    RAISE EXCEPTION 'confirm_reservation: reservation and order ids are required' USING ERRCODE = '22023';
  END IF;

  SELECT r.* INTO res FROM reservations r WHERE r.id = p_reservation_id FOR UPDATE;
  IF NOT FOUND THEN
    RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::text, NULL::reservation_status, NULL::uuid,
      NULL::integer, NULL::integer, NULL::integer, NULL::integer, NULL::bigint, NULL::integer;
    RETURN;
  END IF;
  IF res.status = 'CONFIRMED' AND res.order_id = p_order_id THEN
    RETURN QUERY SELECT 'ALREADY_CONFIRMED'::text, NULL::text, res.status, NULL::uuid,
      NULL::integer, NULL::integer, NULL::integer, NULL::integer, NULL::bigint, NULL::integer;
    RETURN;
  END IF;

  SELECT i.* INTO sku FROM inventory i
  WHERE i.store_id = res.store_id AND i.product_id = res.product_id
  FOR UPDATE;

  IF res.order_id IS NOT NULL AND res.order_id <> p_order_id THEN
    fail_reason := 'order_mismatch';
  ELSIF res.status = 'PENDING_PAYMENT' THEN
    result := 'CONFIRMED';
  ELSIF res.status = 'HELD' THEN
    fail_reason := 'not_attached';
  ELSIF NOT coalesce(p_allow_rereserve, false) THEN
    fail_reason := lower(res.status::text);
  ELSE
    IF sku.per_user_limit IS NOT NULL THEN
      SELECT coalesce(sum(r.qty), 0)::integer INTO used FROM reservations r
      WHERE r.store_id = res.store_id AND r.product_id = res.product_id AND r.user_id = res.user_id
        AND r.status IN ('HELD', 'PENDING_PAYMENT', 'CONFIRMED') AND r.epoch = sku.epoch;
    END IF;
    IF sku.per_user_limit IS NOT NULL AND used + res.qty > sku.per_user_limit THEN
      fail_reason := 'purchase_limit';
    ELSIF sku.available < res.qty THEN
      fail_reason := 'sold_out';
    ELSE
      result := 'RERESERVED';
    END IF;
  END IF;

  IF fail_reason IS NOT NULL THEN
    new_event_id := inventory.write_event(
      'reservation.confirm_failed', sku,
      jsonb_build_object(
        'reservation_id', res.id, 'order_id', p_order_id, 'user_id', res.user_id,
        'reason', fail_reason),
      p_correlation_id, p_causation_id, p_traceparent);
    RETURN QUERY SELECT 'CONFIRM_FAILED'::text, fail_reason, res.status, new_event_id,
      sku.total, sku.available, sku.held, sku.confirmed, sku.version, sku.epoch;
    RETURN;
  END IF;

  IF result = 'CONFIRMED' THEN
    UPDATE inventory i
    SET held = i.held - res.qty, confirmed = i.confirmed + res.qty, version = i.version + 1, updated_at = now()
    WHERE i.store_id = res.store_id AND i.product_id = res.product_id
    RETURNING i.* INTO sku;
  ELSE
    UPDATE inventory i
    SET available = i.available - res.qty, confirmed = i.confirmed + res.qty, version = i.version + 1,
        updated_at = now()
    WHERE i.store_id = res.store_id AND i.product_id = res.product_id
    RETURNING i.* INTO sku;
  END IF;

  UPDATE reservations r
  SET status = 'CONFIRMED', order_id = p_order_id, epoch = sku.epoch, updated_at = now()
  WHERE r.id = res.id;

  new_event_id := inventory.write_event(
    'reservation.confirmed', sku,
    jsonb_build_object(
      'reservation_id', res.id, 'order_id', p_order_id, 'user_id', res.user_id, 'qty', res.qty,
      'rereserved', result = 'RERESERVED'),
    p_correlation_id, p_causation_id, p_traceparent);
  RETURN QUERY SELECT result, NULL::text, 'CONFIRMED'::reservation_status, new_event_id,
    sku.total, sku.available, sku.held, sku.confirmed, sku.version, sku.epoch;
END
$$;

-- Release command. Locks the reservation, then the SKU. HELD or PENDING_PAYMENT → RELEASED
-- (held → available, outcome RELEASED). Any other state, or a reservation attached to another
-- order, is acknowledged without change (IGNORED). NOT_FOUND for an unknown reservation.
CREATE FUNCTION inventory.release_reservation(
  p_reservation_id uuid,
  p_order_id uuid,
  p_reason text,
  p_correlation_id text DEFAULT NULL,
  p_causation_id text DEFAULT NULL,
  p_traceparent text DEFAULT NULL)
RETURNS TABLE (
  outcome text,
  status reservation_status,
  event_id uuid,
  total integer,
  available integer,
  held integer,
  confirmed integer,
  version bigint,
  epoch integer)
LANGUAGE plpgsql
SET search_path = public, pg_temp
AS $$
#variable_conflict use_column
DECLARE
  res reservations%ROWTYPE;
  sku public.inventory%ROWTYPE;
  new_event_id uuid;
BEGIN
  IF p_reservation_id IS NULL THEN
    RAISE EXCEPTION 'release_reservation: reservation id is required' USING ERRCODE = '22023';
  END IF;

  SELECT r.* INTO res FROM reservations r WHERE r.id = p_reservation_id FOR UPDATE;
  IF NOT FOUND THEN
    RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::reservation_status, NULL::uuid,
      NULL::integer, NULL::integer, NULL::integer, NULL::integer, NULL::bigint, NULL::integer;
    RETURN;
  END IF;
  IF res.status NOT IN ('HELD', 'PENDING_PAYMENT')
     OR (res.order_id IS NOT NULL AND res.order_id IS DISTINCT FROM p_order_id) THEN
    RETURN QUERY SELECT 'IGNORED'::text, res.status, NULL::uuid,
      NULL::integer, NULL::integer, NULL::integer, NULL::integer, NULL::bigint, NULL::integer;
    RETURN;
  END IF;

  UPDATE inventory i
  SET available = i.available + res.qty, held = i.held - res.qty, version = i.version + 1, updated_at = now()
  WHERE i.store_id = res.store_id AND i.product_id = res.product_id
  RETURNING i.* INTO sku;

  UPDATE reservations r SET status = 'RELEASED', updated_at = now() WHERE r.id = res.id;

  new_event_id := inventory.write_event(
    'reservation.released', sku,
    jsonb_build_object(
      'reservation_id', res.id, 'order_id', res.order_id, 'user_id', res.user_id, 'qty', res.qty,
      'reason', coalesce(nullif(p_reason, ''), 'released')),
    p_correlation_id, p_causation_id, p_traceparent);
  RETURN QUERY SELECT 'RELEASED'::text, 'RELEASED'::reservation_status, new_event_id,
    sku.total, sku.available, sku.held, sku.confirmed, sku.version, sku.epoch;
END
$$;

-- One sweep: locks up to p_limit due HELD or PENDING_PAYMENT reservations (SKIP LOCKED, so
-- concurrent sweepers expire disjoint sets), then updates their SKU rows in (store_id, product_id)
-- order with one version bump per SKU, marks them EXPIRED and writes one `reservation.expired`
-- event per reservation with the SKU's final snapshot. Returns one row per expired reservation.
CREATE FUNCTION inventory.expire_due(p_limit integer DEFAULT 500)
RETURNS TABLE (
  reservation_id uuid,
  store_id text,
  product_id text,
  user_id uuid,
  order_id uuid,
  qty integer,
  event_id uuid,
  version bigint)
LANGUAGE plpgsql
SET search_path = public, pg_temp
AS $$
#variable_conflict use_column
DECLARE
  due uuid[];
  sku_part record;
  res record;
  sku public.inventory%ROWTYPE;
BEGIN
  IF p_limit IS NULL OR p_limit < 1 THEN
    RAISE EXCEPTION 'expire_due: limit must be positive' USING ERRCODE = '22023';
  END IF;

  SELECT coalesce(array_agg(d.id), '{}') INTO due
  FROM (
    SELECT r.id FROM reservations r
    WHERE r.status IN ('HELD', 'PENDING_PAYMENT') AND r.expires_at <= now()
    ORDER BY r.expires_at
    LIMIT p_limit
    FOR UPDATE SKIP LOCKED) d;

  FOR sku_part IN
    SELECT r.store_id AS sku_store, r.product_id AS sku_product, sum(r.qty)::integer AS sku_qty
    FROM reservations r
    WHERE r.id = ANY (due)
    GROUP BY r.store_id, r.product_id
    ORDER BY r.store_id, r.product_id
  LOOP
    UPDATE inventory i
    SET available = i.available + sku_part.sku_qty, held = i.held - sku_part.sku_qty,
        version = i.version + 1, updated_at = now()
    WHERE i.store_id = sku_part.sku_store AND i.product_id = sku_part.sku_product
    RETURNING i.* INTO sku;

    UPDATE reservations r SET status = 'EXPIRED', updated_at = now()
    WHERE r.id = ANY (due) AND r.store_id = sku_part.sku_store AND r.product_id = sku_part.sku_product;

    FOR res IN
      SELECT r.id AS res_id, r.user_id AS res_user, r.order_id AS res_order, r.qty AS res_qty
      FROM reservations r
      WHERE r.id = ANY (due) AND r.store_id = sku_part.sku_store AND r.product_id = sku_part.sku_product
      ORDER BY r.expires_at, r.id
    LOOP
      RETURN QUERY SELECT res.res_id, sku.store_id, sku.product_id, res.res_user, res.res_order,
        res.res_qty,
        inventory.write_event(
          'reservation.expired', sku,
          jsonb_build_object(
            'reservation_id', res.res_id, 'order_id', res.res_order, 'user_id', res.res_user,
            'qty', res.res_qty)),
        sku.version;
    END LOOP;
  END LOOP;
END
$$;

-- migrate:down
SET search_path = public;
DROP FUNCTION inventory.expire_due(integer);
DROP FUNCTION inventory.release_reservation(uuid, uuid, text, text, text, text);
DROP FUNCTION inventory.confirm_reservation(uuid, uuid, boolean, text, text, text);
DROP FUNCTION inventory.attach_reservation(uuid, uuid, uuid, interval);
DROP FUNCTION inventory.write_event(text, public.inventory, jsonb, text, text, text);
