-- migrate:up
-- Schema `inventory` holds functions only. The role is also named `inventory`, so the default
-- search_path ("$user", public) would put unqualified objects there; pin it to public instead.
SET search_path = public;
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I SET search_path = public', current_database());
END
$$;

CREATE TABLE stores (
  store_id text PRIMARY KEY,
  name text NOT NULL,
  lat double precision NOT NULL DEFAULT 0,
  lon double precision NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE products (
  product_id text PRIMARY KEY,
  name text NOT NULL,
  price_paise bigint NOT NULL CHECK (price_paise >= 0),
  updated_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE inventory (
  store_id text NOT NULL REFERENCES stores,
  product_id text NOT NULL REFERENCES products,
  total integer NOT NULL,
  available integer NOT NULL,
  held integer NOT NULL DEFAULT 0,
  confirmed integer NOT NULL DEFAULT 0,
  unit_price_paise bigint NOT NULL CHECK (unit_price_paise >= 0),
  is_flash boolean NOT NULL DEFAULT false,
  per_user_limit integer,
  epoch integer NOT NULL DEFAULT 1,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id),
  CONSTRAINT inventory_counters_non_negative CHECK (available >= 0 AND held >= 0 AND confirmed >= 0),
  CONSTRAINT inventory_counters_sum CHECK (available + held + confirmed = total))
WITH (fillfactor = 50);

CREATE TYPE reservation_status AS ENUM ('HELD', 'PENDING_PAYMENT', 'CONFIRMED', 'RELEASED', 'EXPIRED');

CREATE TABLE reservations (
  id uuid PRIMARY KEY,
  store_id text NOT NULL,
  product_id text NOT NULL,
  user_id uuid NOT NULL,
  qty integer NOT NULL CHECK (qty > 0),
  unit_price_paise bigint NOT NULL,
  status reservation_status NOT NULL,
  order_id uuid,
  epoch integer NOT NULL,
  idempotency_key text,
  expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (store_id, product_id) REFERENCES inventory);

CREATE INDEX reservations_due ON reservations (expires_at)
  WHERE status IN ('HELD', 'PENDING_PAYMENT');
CREATE UNIQUE INDEX reservations_idem ON reservations (user_id, store_id, product_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;
CREATE INDEX reservations_user_sku ON reservations (store_id, product_id, user_id)
  WHERE status IN ('HELD', 'PENDING_PAYMENT', 'CONFIRMED');

CREATE TABLE store_neighbors (
  store_id text NOT NULL,
  neighbor_id text NOT NULL,
  distance_km real NOT NULL,
  PRIMARY KEY (store_id, distance_km, neighbor_id));

CREATE TABLE outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic text NOT NULL,
  key text NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  headers jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now())
WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

CREATE TABLE inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id));

CREATE SCHEMA inventory;

-- One call per batch of reserve requests for one SKU. Entry i is (p_user_ids[i], p_qtys[i], ...);
-- optional arrays may be NULL. Returns one row per entry in order, or no rows for an unknown SKU.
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
  outcomes text[] := array_fill(NULL::text, ARRAY[n]);
  ids uuid[] := array_fill(NULL::uuid, ARRAY[n]);
  qtys integer[] := array_fill(NULL::integer, ARRAY[n]);
  statuses reservation_status[] := array_fill(NULL::reservation_status, ARRAY[n]);
  expiries timestamptz[] := array_fill(NULL::timestamptz, ARRAY[n]);
  event_ids uuid[] := array_fill(NULL::uuid, ARRAY[n]);
  correlation_ids text[] := array_fill(NULL::text, ARRAY[n]);
  granted integer[] := '{}';
  used jsonb := '{}';
  batch_keys jsonb := '{}';
  remaining integer;
  user_key text;
  idem_key text;
  prior integer;
  replay record;
  stock jsonb;
BEGIN
  IF cardinality(p_qtys) IS DISTINCT FROM n
     OR cardinality(p_reservation_ids) <> n
     OR cardinality(p_idempotency_keys) <> n
     OR cardinality(p_correlation_ids) <> n
     OR cardinality(p_traceparents) <> n THEN
    RAISE EXCEPTION 'reserve_batch: entry arrays must have the same length' USING ERRCODE = '22023';
  END IF;
  IF array_position(p_user_ids, NULL) IS NOT NULL
     OR EXISTS (SELECT 1 FROM unnest(p_qtys) AS q(v) WHERE v IS NULL OR v < 1) THEN
    RAISE EXCEPTION 'reserve_batch: user ids are required and qtys must be positive'
      USING ERRCODE = '22023';
  END IF;

  SELECT * INTO sku FROM inventory
  WHERE store_id = p_store_id AND product_id = p_product_id
  FOR UPDATE;
  IF NOT FOUND THEN
    RETURN;
  END IF;

  IF p_idempotency_keys IS NOT NULL THEN
    FOR replay IN
      SELECT e.idx::integer AS idx, r.id, r.qty, r.status, r.expires_at
      FROM unnest(p_user_ids, p_idempotency_keys) WITH ORDINALITY AS e(user_id, idempotency_key, idx)
      JOIN reservations r
        ON r.user_id = e.user_id AND r.store_id = p_store_id AND r.product_id = p_product_id
       AND r.idempotency_key = e.idempotency_key
    LOOP
      outcomes[replay.idx] := 'REPLAY';
      ids[replay.idx] := replay.id;
      qtys[replay.idx] := replay.qty;
      statuses[replay.idx] := replay.status;
      expiries[replay.idx] := replay.expires_at;
    END LOOP;
  END IF;

  IF sku.per_user_limit IS NOT NULL THEN
    SELECT coalesce(jsonb_object_agg(u.user_id::text, u.used_qty), '{}') INTO used
    FROM (
      SELECT r.user_id, sum(r.qty) AS used_qty
      FROM reservations r
      WHERE r.store_id = p_store_id AND r.product_id = p_product_id AND r.user_id = ANY (p_user_ids)
        AND r.status IN ('HELD', 'PENDING_PAYMENT', 'CONFIRMED') AND r.epoch = sku.epoch
      GROUP BY r.user_id) u;
  END IF;

  remaining := sku.available;
  FOR i IN 1 .. n LOOP
    CONTINUE WHEN outcomes[i] IS NOT NULL;

    idem_key := p_user_ids[i]::text || ':' || p_idempotency_keys[i];
    prior := (batch_keys ->> idem_key)::integer;
    IF prior IS NOT NULL THEN
      outcomes[i] := 'REPLAY';
      ids[i] := ids[prior];
      qtys[i] := qtys[prior];
      statuses[i] := statuses[prior];
      expiries[i] := expiries[prior];
      CONTINUE;
    END IF;

    user_key := p_user_ids[i]::text;
    IF sku.per_user_limit IS NOT NULL
       AND coalesce((used ->> user_key)::integer, 0) + p_qtys[i] > sku.per_user_limit THEN
      outcomes[i] := 'LIMIT';
      CONTINUE;
    END IF;
    IF p_qtys[i] > remaining THEN
      outcomes[i] := 'SOLD_OUT';
      CONTINUE;
    END IF;

    remaining := remaining - p_qtys[i];
    granted := granted || i;
    outcomes[i] := 'GRANTED';
    ids[i] := coalesce(p_reservation_ids[i], uuidv7());
    qtys[i] := p_qtys[i];
    statuses[i] := 'HELD';
    expiries[i] := expiry;
    event_ids[i] := uuidv7();
    correlation_ids[i] := coalesce(nullif(p_correlation_ids[i], ''), uuidv7()::text);
    IF sku.per_user_limit IS NOT NULL THEN
      used := used || jsonb_build_object(user_key, coalesce((used ->> user_key)::integer, 0) + p_qtys[i]);
    END IF;
    IF idem_key IS NOT NULL THEN
      batch_keys := batch_keys || jsonb_build_object(idem_key, i);
    END IF;
  END LOOP;

  IF cardinality(granted) > 0 THEN
    UPDATE inventory
    SET available = available - (sku.available - remaining),
        held = held + (sku.available - remaining),
        version = version + 1,
        updated_at = now()
    WHERE store_id = p_store_id AND product_id = p_product_id
    RETURNING * INTO sku;

    INSERT INTO reservations (
      id, store_id, product_id, user_id, qty, unit_price_paise, status, epoch, idempotency_key, expires_at)
    SELECT ids[g.idx], p_store_id, p_product_id, p_user_ids[g.idx], p_qtys[g.idx], sku.unit_price_paise,
           'HELD', sku.epoch, p_idempotency_keys[g.idx], expiry
    FROM unnest(granted) WITH ORDINALITY AS g(idx, pos)
    ORDER BY g.pos;

    stock := jsonb_build_object(
      'total', sku.total, 'available', sku.available, 'held', sku.held,
      'confirmed', sku.confirmed, 'version', sku.version, 'epoch', sku.epoch);

    INSERT INTO outbox (topic, key, event_type, payload, headers)
    SELECT 'inventory.events.v1', sku_key, 'reservation.created',
      jsonb_build_object(
        'id', event_ids[g.idx],
        'type', 'reservation.created',
        'source', 'inventory',
        'time', now(),
        'correlation_id', correlation_ids[g.idx],
        'causation_id', NULL::text,
        'aggregate_id', sku_key,
        'aggregate_version', sku.version,
        'schema_version', 1,
        'data', jsonb_build_object(
          'reservation_id', ids[g.idx],
          'store_id', p_store_id,
          'product_id', p_product_id,
          'user_id', p_user_ids[g.idx],
          'qty', p_qtys[g.idx],
          'expires_at', expiry,
          'stock', stock)),
      jsonb_strip_nulls(jsonb_build_object(
        'event_type', 'reservation.created',
        'event_id', event_ids[g.idx]::text,
        'correlation_id', correlation_ids[g.idx],
        'schema_version', '1',
        'has_order', '0',
        'traceparent', p_traceparents[g.idx]))
    FROM unnest(granted) WITH ORDINALITY AS g(idx, pos)
    ORDER BY g.pos;
  END IF;

  RETURN QUERY
  SELECT e.idx, outcomes[e.idx], ids[e.idx], qtys[e.idx], statuses[e.idx], expiries[e.idx],
         sku.total, sku.available, sku.held, sku.confirmed, sku.version, sku.epoch
  FROM generate_series(1, n) AS e(idx)
  ORDER BY e.idx;
END
$$;

-- migrate:down
SET search_path = public;
DROP SCHEMA inventory CASCADE;
DROP TABLE inbox, outbox, store_neighbors, reservations, inventory, products, stores;
DROP TYPE reservation_status;
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I RESET search_path', current_database());
END
$$;
