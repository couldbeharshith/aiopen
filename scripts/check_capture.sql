-- Run as postgres in the inventory database. All fixtures and events roll back.
\set ON_ERROR_STOP on
BEGIN;
DO $$
DECLARE
  shop text := uuidv7()::text;
  a text := shop || '-a';
  b text := shop || '-b';
  users uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  holds uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  orders uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  events uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  ids text[] := ARRAY['first', 'second', 'third'];
  trace text := '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
  floor_id bigint;
  pos integer := 0;
  msg record;
  sale jsonb[];
  capture regprocedure := 'inventory.capture_batch(uuid[],uuid[],uuid[],text[],text)';
  attach regprocedure := 'inventory.attach_reservation(uuid,uuid,uuid,interval)';
BEGIN
  IF NOT has_schema_privilege('checkout', 'inventory', 'USAGE')
     OR NOT has_function_privilege('checkout', capture, 'EXECUTE')
     OR NOT has_function_privilege('checkout', attach, 'EXECUTE')
     OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'inventory'::regnamespace AND
                CASE WHEN oid IN (capture, attach) THEN
                  proowner <> 'inventory'::regrole OR NOT prosecdef
                  OR has_function_privilege('public', oid, 'EXECUTE')
                ELSE has_function_privilege('checkout', oid, 'EXECUTE') END) THEN
    RAISE EXCEPTION 'unexpected checkout access or function owner';
  END IF;
  PERFORM inventory.seed_sku(shop, a, 10, p_price_paise => 120);
  PERFORM inventory.seed_sku(shop, b, 10, p_price_paise => 175);
  PERFORM inventory.reserve_batch(shop, b, '2 minutes', ARRAY[users[1], users[3]],
                                  ARRAY[2, 3], ARRAY[holds[1], holds[3]]);
  PERFORM inventory.reserve_batch(shop, a, '2 minutes', users[2:2], ARRAY[4], holds[2:2]);
  FOR j IN 1..3 LOOP
    PERFORM inventory.attach_reservation(holds[j], orders[j], users[j], '2 minutes');
    sale[j] := jsonb_build_object(
      'reservation_id', holds[j], 'order_id', orders[j], 'user_id', users[j],
      'qty', (ARRAY[2,4,3])[j], 'amount_paise', (ARRAY[350,480,525])[j],
      'correlation_id', ids[j], 'payment_event_id', events[j]);
  END LOOP;
  SELECT max(id) INTO floor_id FROM public.outbox;

  IF inventory.capture_batch(holds, orders, ARRAY[events[1], events[2], events[1]], ids, trace) <> 0
     OR inventory.capture_batch(holds, ARRAY[orders[1], uuidv7(), orders[3]], events, ids, trace) <> 0
     OR inventory.capture_batch(holds, orders, events[1:2], ids, trace) <> 0 THEN
    RAISE EXCEPTION 'invalid input accepted';
  END IF;
  UPDATE public.reservations SET expires_at = now() WHERE id = holds[2];
  IF inventory.capture_batch(holds, orders, events, ids, trace) <> 0 THEN
    RAISE EXCEPTION 'expired hold accepted';
  END IF;
  UPDATE public.reservations SET expires_at = now() + interval '2 minutes' WHERE id = holds[2];

  BEGIN
    IF inventory.capture_batch(holds[1:1], orders[1:1], events[1:1], ids[1:1], NULL) <> 1 THEN
      RAISE EXCEPTION 'single capture failed';
    END IF;
    IF NOT EXISTS (SELECT FROM public.outbox WHERE id > floor_id AND key = shop || ':' || b
                   AND event_type = 'stock.sold' AND headers = '{"has_order":"0"}'::jsonb
                   AND (payload #> '{data,sales}')::jsonb = jsonb_build_array(sale[1])) THEN
      RAISE EXCEPTION 'single event or compact headers failed';
    END IF;
    RAISE SQLSTATE 'PT001';
  EXCEPTION WHEN SQLSTATE 'PT001' THEN NULL;
  END;
  IF EXISTS (SELECT FROM public.inventory WHERE store_id = shop AND confirmed <> 0)
     OR EXISTS (SELECT FROM public.reservations WHERE id = ANY(holds) AND status <> 'PENDING_PAYMENT')
     OR EXISTS (SELECT FROM public.outbox WHERE id > floor_id AND key IN (shop || ':' || a, shop || ':' || b)) THEN
    RAISE EXCEPTION 'partial or rolled-back capture leaked writes';
  END IF;

  IF inventory.capture_batch(holds, orders, events, ids, trace) <> 3 THEN
    RAISE EXCEPTION 'mixed capture failed';
  END IF;
  IF inventory.capture_batch(holds, orders, events, ids, trace) <> 0
     OR (SELECT count(*) FROM public.reservations WHERE id = ANY(holds) AND status = 'CONFIRMED') <> 3
     OR EXISTS (SELECT FROM public.inventory WHERE store_id = shop AND
                (held <> 0 OR confirmed <> CASE WHEN product_id = a THEN 4 ELSE 5 END)) THEN
    RAISE EXCEPTION 'replay or final ledger failed';
  END IF;

  FOR msg IN
    SELECT topic, key, event_type, payload::jsonb AS body, headers
    FROM public.outbox WHERE id > floor_id AND key IN (shop || ':' || a, shop || ':' || b) ORDER BY id
  LOOP
    pos := pos + 1;
    IF msg.topic <> 'inventory.events.v1' OR msg.event_type <> 'stock.sold'
       OR msg.key <> shop || ':' || (ARRAY[a,b])[pos]
       OR msg.headers IS DISTINCT FROM jsonb_build_object('has_order', '0', 'traceparent', trace)
       OR msg.body #> '{data,sales}' IS DISTINCT FROM
          (CASE WHEN pos = 1 THEN jsonb_build_array(sale[2]) ELSE jsonb_build_array(sale[1], sale[3]) END)
       OR NOT msg.body @> jsonb_build_object(
         'type', 'stock.sold', 'correlation_id', ids[3-pos], 'causation_id', events[3-pos],
         'aggregate_id', msg.key, 'aggregate_version', (ARRAY[3,4])[pos],
         'data', jsonb_build_object(
           'store_id', shop, 'product_id', (ARRAY[a,b])[pos],
           'stock', jsonb_build_object('total', 10, 'available', (ARRAY[6,5])[pos], 'held', 0,
                                       'confirmed', (ARRAY[4,5])[pos], 'epoch', 1,
                                       'version', (ARRAY[3,4])[pos]))) THEN
      RAISE EXCEPTION 'wrong capture event at position %', pos;
    END IF;
  END LOOP;
  IF pos <> 2 THEN RAISE EXCEPTION 'expected two SKU events, got %', pos; END IF;
END
$$;

DO $$
DECLARE
  shop text := uuidv7()::text;
  buyers uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  holds uuid[] := ARRAY[uuidv7(), uuidv7(), uuidv7()];
  orders uuid[] := ARRAY[uuidv7(), uuidv7()];
  events uuid[] := ARRAY[uuidv7(), uuidv7()];
  placed record;
BEGIN
  PERFORM inventory.seed_sku(shop, 'sku', 5, p_price_paise => 100);
  PERFORM inventory.reserve_batch(shop, 'sku', '2 minutes', buyers, ARRAY[1,2,1], holds);
  IF (SELECT count(*) FROM public.outbox WHERE key=shop || ':sku' AND event_type='stock.held'
      AND payload #>> '{data,count}'='3' AND payload #>> '{data,units}'='4') <> 1 THEN
    RAISE EXCEPTION 'missing grouped hold';
  END IF;
  UPDATE public.reservations SET expires_at=clock_timestamp() WHERE id=holds[3];
  IF (SELECT outcome FROM inventory.attach_reservation(holds[3], uuidv7(), buyers[3], '3 minutes'))
     <> 'NOT_ACTIVE' THEN RAISE EXCEPTION 'transaction time revived an expired hold'; END IF;
  FOR j IN 1..2 LOOP
    SELECT * INTO placed FROM checkout.place_order(buyers[j], 'pay', holds[j], orders[j], shop, 60, 15);
    IF placed.outcome <> 'CREATED' OR placed.amount <> j * 100 THEN
      RAISE EXCEPTION 'order amount or acceptance failed';
    END IF;
  END LOOP;
  BEGIN
    PERFORM checkout.capture_payments(orders, events, ARRAY[100,201]::bigint[], NULL);
    RAISE EXCEPTION 'mixed-amount callback committed';
  EXCEPTION WHEN SQLSTATE 'P4009' THEN NULL;
  END;
  IF EXISTS (SELECT FROM checkout.inbox WHERE event_id=ANY(events))
     OR EXISTS (SELECT FROM checkout.orders o WHERE id=ANY(orders) AND status <> 'PENDING_PAYMENT')
     OR EXISTS (SELECT FROM public.inventory WHERE store_id=shop AND confirmed <> 0) THEN
    RAISE EXCEPTION 'failed capture changed the ledger or consumed the callback';
  END IF;
  PERFORM checkout.capture_payments(orders, events, ARRAY[100,200]::bigint[], NULL);
  IF (SELECT count(*) FROM checkout.orders o WHERE id=ANY(orders) AND status='CONFIRMED'
        AND action IS NULL AND run_at IS NULL) <> 2
     OR (SELECT confirmed FROM public.inventory WHERE store_id=shop) <> 3 THEN
    RAISE EXCEPTION 'corrected batch did not settle both orders';
  END IF;
  SELECT * INTO placed FROM checkout.place_order(buyers[1], 'again', holds[1], orders[1], shop, 60, 15);
  IF placed.outcome <> 'REPLAY' OR placed.order_status <> 'CONFIRMED' THEN
    RAISE EXCEPTION 'replay started another payment';
  END IF;
END
$$;
ROLLBACK;
