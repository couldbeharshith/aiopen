-- migrate:up
SET search_path = public;

-- Aggregate versions of `store.upserted` and `product.upserted`; bumped on every upsert.
ALTER TABLE stores ADD COLUMN version bigint NOT NULL DEFAULT 1;
ALTER TABLE products ADD COLUMN version bigint NOT NULL DEFAULT 1;

-- Writes one `inventory.catalog.v1` event (`store.upserted`, `product.upserted`) to the outbox.
-- The key (`store:<id>` or `product:<id>`) is also the aggregate id. No `has_order` header.
CREATE FUNCTION inventory.write_catalog_event(
  p_event_type text,
  p_key text,
  p_version bigint,
  p_data jsonb,
  p_correlation_id text DEFAULT NULL,
  p_traceparent text DEFAULT NULL)
RETURNS uuid
LANGUAGE plpgsql
SET search_path = public, pg_temp
AS $$
DECLARE
  event_id constant uuid := uuidv7();
  correlation constant text := coalesce(nullif(p_correlation_id, ''), uuidv7()::text);
BEGIN
  INSERT INTO outbox (topic, key, event_type, payload, headers)
  VALUES (
    'inventory.catalog.v1',
    p_key,
    p_event_type,
    jsonb_build_object(
      'id', event_id,
      'type', p_event_type,
      'source', 'inventory',
      'time', now(),
      'correlation_id', correlation,
      'causation_id', NULL::text,
      'aggregate_id', p_key,
      'aggregate_version', p_version,
      'schema_version', 1,
      'data', p_data),
    jsonb_strip_nulls(jsonb_build_object(
      'event_type', p_event_type,
      'event_id', event_id::text,
      'correlation_id', correlation,
      'schema_version', '1',
      'traceparent', nullif(p_traceparent, ''))));
  RETURN event_id;
END
$$;

-- Eval seed of one SKU in one transaction. Locks the SKU's active reservations, upserts the store
-- and product (new ones get default names and lat/lon 0; the price changes only when given),
-- then locks or creates the SKU row. Active reservations committed between the first lock and
-- the SKU lock are locked with NOWAIT, so a transaction that holds one and waits for the SKU
-- makes this call fail with SQLSTATE 55P03 instead of deadlocking; the caller retries.
-- All of them become RELEASED, the counters reset to total = available = p_stock, epoch and
-- version are bumped once, and is_flash, per_user_limit and the unit price are set.
-- Events: store.upserted, product.upserted, one reservation.released (reason `reseed`) per
-- released reservation, then stock.adjusted (reason `seed`), all with the final snapshot.
CREATE FUNCTION inventory.seed_sku(
  p_store_id text,
  p_product_id text,
  p_stock integer,
  p_is_flash boolean DEFAULT false,
  p_per_user_limit integer DEFAULT NULL,
  p_price_paise bigint DEFAULT NULL,
  p_correlation_id text DEFAULT NULL,
  p_traceparent text DEFAULT NULL)
RETURNS TABLE (
  released integer,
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
  default_price_paise constant bigint := 10000;
  correlation constant text := coalesce(nullif(p_correlation_id, ''), uuidv7()::text);
  flash constant boolean := coalesce(p_is_flash, false);
  first_ids uuid[];
  late_ids uuid[];
  released_ids uuid[] := '{}';
  created boolean := false;
  store_row stores%ROWTYPE;
  product_row products%ROWTYPE;
  sku public.inventory%ROWTYPE;
  res record;
BEGIN
  IF coalesce(p_store_id, '') = '' OR coalesce(p_product_id, '') = '' THEN
    RAISE EXCEPTION 'seed_sku: store and product ids are required' USING ERRCODE = '22023';
  END IF;
  IF p_stock IS NULL OR p_stock < 0 THEN
    RAISE EXCEPTION 'seed_sku: stock must be non-negative' USING ERRCODE = '22023';
  END IF;
  IF p_per_user_limit < 1 OR p_price_paise < 0 THEN
    RAISE EXCEPTION 'seed_sku: per_user_limit must be positive and price non-negative'
      USING ERRCODE = '22023';
  END IF;

  SELECT coalesce(array_agg(d.id), '{}') INTO first_ids
  FROM (
    SELECT r.id FROM reservations r
    WHERE r.store_id = p_store_id AND r.product_id = p_product_id
      AND r.status IN ('HELD', 'PENDING_PAYMENT')
    ORDER BY r.id
    FOR UPDATE) d;

  INSERT INTO stores AS s (store_id, name)
  VALUES (p_store_id, 'Store ' || p_store_id)
  ON CONFLICT (store_id) DO UPDATE SET version = s.version + 1, updated_at = now()
  RETURNING s.* INTO store_row;

  INSERT INTO products AS p (product_id, name, price_paise)
  VALUES (p_product_id, 'Product ' || p_product_id, coalesce(p_price_paise, default_price_paise))
  ON CONFLICT (product_id) DO UPDATE
  SET price_paise = coalesce(p_price_paise, p.price_paise), version = p.version + 1,
      updated_at = now()
  RETURNING p.* INTO product_row;

  SELECT i.* INTO sku FROM inventory i
  WHERE i.store_id = p_store_id AND i.product_id = p_product_id
  FOR UPDATE;
  IF NOT FOUND THEN
    INSERT INTO inventory AS i (
      store_id, product_id, total, available, unit_price_paise, is_flash, per_user_limit)
    VALUES (
      p_store_id, p_product_id, p_stock, p_stock, product_row.price_paise, flash,
      p_per_user_limit)
    ON CONFLICT (store_id, product_id) DO NOTHING
    RETURNING i.* INTO sku;
    created := FOUND;
    IF NOT created THEN
      SELECT i.* INTO sku FROM inventory i
      WHERE i.store_id = p_store_id AND i.product_id = p_product_id
      FOR UPDATE;
    END IF;
  END IF;

  IF NOT created THEN
    SELECT coalesce(array_agg(d.id), '{}') INTO late_ids
    FROM (
      SELECT r.id FROM reservations r
      WHERE r.store_id = p_store_id AND r.product_id = p_product_id
        AND r.status IN ('HELD', 'PENDING_PAYMENT') AND r.id <> ALL (first_ids)
      ORDER BY r.id
      FOR UPDATE NOWAIT) d;
    released_ids := first_ids || late_ids;

    UPDATE reservations r SET status = 'RELEASED', updated_at = now()
    WHERE r.id = ANY (released_ids);

    UPDATE inventory i
    SET total = p_stock, available = p_stock, held = 0, confirmed = 0,
        unit_price_paise = product_row.price_paise, is_flash = flash,
        per_user_limit = p_per_user_limit, epoch = i.epoch + 1, version = i.version + 1,
        updated_at = now()
    WHERE i.store_id = p_store_id AND i.product_id = p_product_id
    RETURNING i.* INTO sku;
  END IF;

  PERFORM inventory.write_catalog_event(
    'store.upserted', 'store:' || store_row.store_id, store_row.version,
    jsonb_build_object(
      'store_id', store_row.store_id, 'name', store_row.name,
      'lat', store_row.lat, 'lon', store_row.lon),
    correlation, p_traceparent);
  PERFORM inventory.write_catalog_event(
    'product.upserted', 'product:' || product_row.product_id, product_row.version,
    jsonb_build_object(
      'product_id', product_row.product_id, 'name', product_row.name,
      'price_paise', product_row.price_paise),
    correlation, p_traceparent);

  FOR res IN
    SELECT r.id AS res_id, r.order_id AS res_order, r.user_id AS res_user, r.qty AS res_qty
    FROM reservations r
    WHERE r.id = ANY (released_ids)
    ORDER BY r.id
  LOOP
    PERFORM inventory.write_event(
      'reservation.released', sku,
      jsonb_build_object(
        'reservation_id', res.res_id, 'order_id', res.res_order, 'user_id', res.res_user,
        'qty', res.res_qty, 'reason', 'reseed'),
      correlation, NULL, p_traceparent);
  END LOOP;

  PERFORM inventory.write_event(
    'stock.adjusted', sku,
    jsonb_build_object('reason', 'seed', 'is_flash', sku.is_flash),
    correlation, NULL, p_traceparent);

  RETURN QUERY SELECT cardinality(released_ids), sku.total, sku.available, sku.held,
    sku.confirmed, sku.version, sku.epoch;
END
$$;

-- migrate:down
SET search_path = public;
DROP FUNCTION inventory.seed_sku(text, text, integer, boolean, integer, bigint, text, text);
DROP FUNCTION inventory.write_catalog_event(text, text, bigint, jsonb, text, text);
ALTER TABLE products DROP COLUMN version;
ALTER TABLE stores DROP COLUMN version;
