-- migrate:up
-- One transaction covers key binding, hold extension and the order with its durable payment action.
CREATE FUNCTION checkout.place_order(
  buyer uuid, idem text, rid uuid, oid uuid, cid text, window_s integer, grace_s integer)
RETURNS TABLE (outcome text, order_status text, amount bigint)
LANGUAGE plpgsql
SET search_path = checkout, pg_temp
AS $$
DECLARE
  binding uuid;
  hold record;
BEGIN
  INSERT INTO checkout_keys VALUES (buyer, idem, rid) ON CONFLICT DO NOTHING;
  IF NOT FOUND THEN
    SELECT reservation_id INTO binding FROM checkout_keys WHERE user_id = buyer AND key = idem;
    IF binding IS DISTINCT FROM rid THEN
      RETURN QUERY SELECT 'KEY_REUSED'::text, '', 0::bigint;
      RETURN;
    END IF;
  END IF;

  -- The reservation row serializes two different keys for the same purchase.
  SELECT * INTO hold FROM inventory.attach_reservation(
    rid, oid, buyer, make_interval(secs => window_s + grace_s));
  IF hold.outcome <> 'ATTACHED' THEN
    RETURN QUERY SELECT 'REPLAY'::text, status, amount_paise FROM orders
      WHERE id = oid AND user_id = buyer AND reservation_id = rid;
    IF FOUND THEN RETURN; END IF;
    IF hold.outcome = 'ALREADY_ATTACHED' AND hold.status = 'CONFIRMED' THEN
      RAISE EXCEPTION 'confirmed reservation is missing its order' USING ERRCODE = 'P4009';
    END IF;
    IF hold.outcome <> 'ALREADY_ATTACHED' THEN
      RETURN QUERY SELECT hold.outcome, '', 0::bigint;
      RETURN;
    END IF;
  END IF;

  amount := hold.qty * hold.unit_price_paise;
  INSERT INTO orders (id,reservation_id,user_id,store_id,product_id,qty,amount_paise,correlation_id,deadline)
  VALUES (oid,rid,buyer,hold.store_id,hold.product_id,hold.qty,amount,cid,
          hold.expires_at - make_interval(secs => grace_s));
  RETURN QUERY SELECT 'CREATED'::text, 'PENDING_PAYMENT'::text, amount;
END
$$;

-- migrate:down
DROP FUNCTION checkout.place_order(uuid,text,uuid,uuid,text,integer,integer);
