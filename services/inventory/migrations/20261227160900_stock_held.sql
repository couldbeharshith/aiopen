-- migrate:up
ALTER FUNCTION inventory.reserve_batch(text,text,interval,uuid[],integer[],uuid[],text[],text[],text[])
  RENAME TO reserve_per_event;

CREATE FUNCTION inventory.reserve_batch(
  p_store_id text,
  p_product_id text,
  p_ttl interval,
  p_user_ids uuid[],
  p_qtys integer[],
  p_reservation_ids uuid[] DEFAULT NULL,
  p_idempotency_keys text[] DEFAULT NULL,
  p_correlation_ids text[] DEFAULT NULL,
  p_traceparents text[] DEFAULT NULL)
RETURNS TABLE (
  ord integer,
  outcome text,
  reservation_id uuid,
  qty integer,
  status reservation_status,
  expires_at timestamptz,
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
  n constant integer := coalesce(cardinality(p_user_ids), 0);
  sku_key constant text := p_store_id || ':' || p_product_id;
  expiry constant timestamptz := now() + p_ttl;
  sku inventory%ROWTYPE;
  requested bigint;
  snapshot jsonb;
BEGIN
  -- A single conditional write admits the whole batch or leaves it for ordered allocation.
  IF n > 1 AND p_idempotency_keys IS NULL AND p_traceparents IS NULL AND cardinality(p_qtys) = n
     AND coalesce(cardinality(p_reservation_ids), n) = n
     AND coalesce(cardinality(p_correlation_ids), n) = n
     AND array_position(p_user_ids, NULL) IS NULL THEN
    SELECT sum(q) INTO requested FROM unnest(p_qtys) q HAVING count(q) = n AND min(q) > 0;
    IF requested IS NOT NULL THEN
      UPDATE inventory
      SET available = available - requested, held = held + requested,
          version = version + 1, updated_at = now()
      WHERE store_id = p_store_id AND product_id = p_product_id
        AND per_user_limit IS NULL AND available >= requested
      RETURNING * INTO sku;
    END IF;
  END IF;

  IF sku.store_id IS NULL THEN
    RETURN QUERY SELECT * FROM inventory.reserve_per_event(
      p_store_id, p_product_id, p_ttl, p_user_ids, p_qtys, p_reservation_ids,
      p_idempotency_keys, p_correlation_ids, p_traceparents);
    RETURN;
  END IF;

  snapshot := jsonb_build_object(
    'total', sku.total, 'available', sku.available, 'held', sku.held,
    'confirmed', sku.confirmed, 'version', sku.version, 'epoch', sku.epoch);

  INSERT INTO outbox(topic,key,event_type,payload,headers)
  VALUES ('inventory.events.v1', sku_key, 'stock.held',
    json_build_object(
      'id', uuidv7(), 'type', 'stock.held', 'source', 'inventory', 'time', now(),
      'correlation_id', coalesce(nullif(p_correlation_ids[1], ''), uuidv7()::text),
      'aggregate_id', sku_key, 'aggregate_version', sku.version, 'schema_version', 1,
      'data', json_build_object(
        'store_id',p_store_id, 'product_id',p_product_id,
        'count',n, 'units',requested, 'stock',snapshot)), '{"has_order":"0"}');

  RETURN QUERY
  WITH grants AS MATERIALIZED (
    SELECT i, coalesce(p_reservation_ids[i], uuidv7()) AS rid FROM generate_series(1, n) i
  ), holds AS (
    INSERT INTO reservations (
      id, store_id, product_id, user_id, qty, unit_price_paise, status, epoch, expires_at)
    SELECT rid, p_store_id, p_product_id, p_user_ids[i], p_qtys[i], sku.unit_price_paise,
           'HELD', sku.epoch, expiry
    FROM grants
  )
  SELECT i, 'GRANTED'::text, rid, p_qtys[i], 'HELD'::reservation_status, expiry,
         sku.total, sku.available, sku.held, sku.confirmed, sku.version, sku.epoch
  FROM grants ORDER BY i;
END
$$;

-- migrate:down
DROP FUNCTION inventory.reserve_batch(text,text,interval,uuid[],integer[],uuid[],text[],text[],text[]);
ALTER FUNCTION inventory.reserve_per_event(text,text,interval,uuid[],integer[],uuid[],text[],text[],text[])
  RENAME TO reserve_batch;
