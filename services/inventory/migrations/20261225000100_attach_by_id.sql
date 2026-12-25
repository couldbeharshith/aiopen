-- migrate:up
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

  -- Lock by primary key before checking status. After a quiet period the planner
  -- can otherwise scan the entire expiry index for each incoming checkout.
  SELECT r.* INTO res FROM reservations r
  WHERE r.id = p_reservation_id AND r.user_id = p_user_id FOR UPDATE;

  IF NOT FOUND THEN
    RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::uuid, NULL::text, NULL::text, NULL::uuid,
      NULL::integer, NULL::bigint, NULL::reservation_status, NULL::uuid, NULL::timestamptz;
    RETURN;
  ELSIF res.status = 'HELD' AND res.expires_at > now() THEN
    UPDATE reservations r
    SET status = 'PENDING_PAYMENT', order_id = p_order_id,
        expires_at = now() + p_hold, updated_at = now()
    WHERE r.id = p_reservation_id RETURNING r.* INTO res;
  ELSIF res.order_id = p_order_id AND (res.status = 'CONFIRMED'
        OR (res.status = 'PENDING_PAYMENT' AND res.expires_at > now())) THEN
    result := 'ALREADY_ATTACHED';
  ELSE
    result := 'NOT_ACTIVE';
  END IF;

  RETURN QUERY SELECT result, res.id, res.store_id, res.product_id, res.user_id, res.qty,
    res.unit_price_paise, res.status, res.order_id, res.expires_at;
END
$$;

-- migrate:down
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
