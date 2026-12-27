#!/usr/bin/env bash
# docker exec -i POSTGRES bash -s -- prepare < scripts/colocate.sh
# Run normal migrations, then sync online. Drain and stop old checkout before finish.
# On a failed finish use abort to reopen the source, or retry finish with writers stopped.
set -euo pipefail
exec 9>/tmp/blinkut-colocate.lock
flock -n 9 || { echo 'Another checkout migration is running' >&2; exit 1; }

sql() { psql -XqAtw -v ON_ERROR_STOP=1 -h /var/run/postgresql -U postgres "$@"; }
old() { sql -d checkout "$@"; }
new() { sql -d inventory "$@"; }
fail() { echo "$*" >&2; exit 1; }
tables=(orders checkout_keys inbox)

keys() {
  case "$1" in
    orders)        first=id;       second='' ;;
    checkout_keys) first=user_id;  second=key ;;
    inbox)         first=event_id; second=consumer ;;
  esac
  join="t.$first = d.k"
  if [[ -n $second ]]; then join+=" AND t.$second = d.label"; fi
}

prepare() {
  old <<'SQL'
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE SCHEMA IF NOT EXISTS checkout_move;
CREATE TABLE IF NOT EXISTS checkout_move.dirty (
  rel text, k uuid, label text, delta bigint NOT NULL, PRIMARY KEY(rel,k,label));
CREATE TABLE IF NOT EXISTS checkout_move.baseline (
  rel text PRIMARY KEY, rows_copied bigint NOT NULL, original_count bigint NOT NULL);
CREATE OR REPLACE FUNCTION checkout_move.track() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  k1 uuid; k2 uuid; l1 text := ''; l2 text := '';
BEGIN
  CASE TG_TABLE_NAME
    WHEN 'orders' THEN k1 := OLD.id; k2 := NEW.id;
    WHEN 'checkout_keys' THEN
      k1 := OLD.user_id; l1 := OLD.key; k2 := NEW.user_id; l2 := NEW.key;
    WHEN 'inbox' THEN
      k1 := OLD.event_id; l1 := OLD.consumer; k2 := NEW.event_id; l2 := NEW.consumer;
  END CASE;
  IF k1 IS NOT NULL AND (k1,l1) IS DISTINCT FROM (k2,l2) THEN
    INSERT INTO checkout_move.dirty AS d VALUES (TG_TABLE_NAME,k1,l1,-1)
    ON CONFLICT (rel,k,label) DO UPDATE SET delta=d.delta-1;
  END IF;
  IF k2 IS NOT NULL THEN
    INSERT INTO checkout_move.dirty AS d VALUES
      (TG_TABLE_NAME,k2,l2,((k1,l1) IS DISTINCT FROM (k2,l2))::int)
    ON CONFLICT (rel,k,label) DO UPDATE SET delta=d.delta+excluded.delta;
  END IF;
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION checkout_move.block() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'checkout source frozen for migration'; END $$;
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['orders','checkout_keys','inbox'] LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER track_checkout AFTER INSERT OR UPDATE OR DELETE
      ON public.%I FOR EACH ROW EXECUTE FUNCTION checkout_move.track()',t);
    EXECUTE format('CREATE OR REPLACE TRIGGER protect_checkout BEFORE TRUNCATE
      ON public.%I EXECUTE FUNCTION checkout_move.block()',t);
  END LOOP;
END $$;
COMMIT;
SQL
  new <<'SQL'
BEGIN;
GRANT CONNECT ON DATABASE inventory TO checkout;
CREATE SCHEMA IF NOT EXISTS checkout AUTHORIZATION checkout;
ALTER ROLE checkout IN DATABASE inventory SET search_path = checkout, pg_temp;
CREATE SCHEMA IF NOT EXISTS checkout_move;
CREATE TABLE IF NOT EXISTS checkout_move.progress (rel text PRIMARY KEY, n bigint NOT NULL);
COMMIT;
SQL
  echo 'Tracking checkout writes. Apply inventory and checkout migrations before sync.'
}

fence_target() {
  new <<'SQL'
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK checkout.orders, checkout.checkout_keys, checkout.inbox, checkout.outbox IN ACCESS EXCLUSIVE MODE;
CREATE OR REPLACE FUNCTION checkout_move.guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF session_user <> 'postgres' THEN RAISE EXCEPTION 'checkout target not ready'; END IF;
  RETURN NULL;
END $$;
DO $$
DECLARE t text;
BEGIN
  IF EXISTS (SELECT FROM checkout_move.progress WHERE rel='live') THEN
    RAISE EXCEPTION 'target already active';
  END IF;
  IF NOT EXISTS (SELECT FROM checkout_move.progress WHERE rel='fenced') THEN
    IF EXISTS (SELECT FROM checkout.orders) OR EXISTS (SELECT FROM checkout.checkout_keys)
       OR EXISTS (SELECT FROM checkout.inbox) OR EXISTS (SELECT FROM checkout.outbox) THEN
      RAISE EXCEPTION 'refusing to overwrite populated target';
    END IF;
    FOREACH t IN ARRAY ARRAY['orders','checkout_keys','inbox','outbox'] LOOP
      EXECUTE format('CREATE TRIGGER protect_checkout BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
        ON checkout.%I EXECUTE FUNCTION checkout_move.guard()',t);
    END LOOP;
    INSERT INTO checkout_move.progress VALUES ('fenced',0);
  END IF;
END $$;
COMMIT;
SQL
}

sync_tables() {
  fence_target
  for t in "${tables[@]}"; do
    done_copy=$(new -c "SELECT 1 FROM checkout_move.progress WHERE rel='$t'")
    if [[ $done_copy == 1 ]]; then continue; fi
    echo "Copying $t online"
    # Snapshot count minus net mutations gives the count at trigger installation.
    old -1 -c 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ' \
        -c "COPY public.$t TO STDOUT WITH (FORMAT binary)" \
        -c "INSERT INTO checkout_move.baseline
            SELECT '$t', n, n - (SELECT coalesce(sum(delta),0) FROM checkout_move.dirty WHERE rel='$t')
            FROM (SELECT count(*) n FROM public.$t) c
            ON CONFLICT (rel) DO UPDATE SET rows_copied=excluded.rows_copied,
              original_count=excluded.original_count" |
      new -1 -c "DO \$\$ BEGIN
        IF NOT EXISTS (SELECT FROM checkout_move.progress WHERE rel='fenced')
           OR NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='checkout.$t'::regclass
                          AND tgname='protect_checkout' AND tgenabled='O') THEN
          RAISE EXCEPTION 'missing target write fence';
        END IF;
      END \$\$; TRUNCATE checkout.$t" -c "COPY checkout.$t FROM STDIN WITH (FORMAT binary)"
    count=$(old -c "SELECT rows_copied FROM checkout_move.baseline WHERE rel='$t'")
    new -1 -c "ANALYZE checkout.$t" -c "
      DO \$\$ BEGIN
        IF (SELECT count(*) FROM checkout.$t) <> $count THEN RAISE EXCEPTION '$t count mismatch'; END IF;
        INSERT INTO checkout_move.progress VALUES ('$t',$count);
      END \$\$"
    echo "$t verified $count"
  done
}

freeze_source() {
  old <<'SQL'
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK public.orders, public.checkout_keys, public.inbox, public.outbox IN ACCESS EXCLUSIVE MODE;
DO $$
DECLARE t text;
BEGIN
  IF EXISTS (SELECT FROM public.outbox) OR EXISTS (SELECT FROM public.orders
      WHERE status IN ('PENDING_PAYMENT','CONFIRMING') OR action IS NOT NULL OR run_at IS NOT NULL) THEN
    RAISE EXCEPTION 'drain pending orders, actions and old outbox first';
  END IF;
  FOREACH t IN ARRAY ARRAY['orders','checkout_keys','inbox','outbox'] LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER freeze_checkout BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
      ON public.%I EXECUTE FUNCTION checkout_move.block()',t);
  END LOOP;
END $$;
COMMIT;
SQL
}

finish() {
  [[ $(new -c "SELECT count(*) FROM checkout_move.progress
               WHERE rel IN ('orders','checkout_keys','inbox','fenced')") == 4 ]] || fail 'Run sync first'
  freeze_source
  # Stage only dirty keys. A NULL source primary key marks a deletion.
  patch="BEGIN; SET LOCAL lock_timeout='5s';
    LOCK checkout_move.progress IN ACCESS EXCLUSIVE MODE;
    LOCK checkout.orders,checkout.checkout_keys,checkout.inbox,checkout.outbox IN ACCESS EXCLUSIVE MODE;"
  for t in "${tables[@]}"; do
    keys "$t"
    read -r expected dirty < <(old -F ' ' -c "
      SELECT original_count + coalesce(sum(d.delta),0), count(d.k)
      FROM checkout_move.baseline b LEFT JOIN checkout_move.dirty d USING(rel)
      WHERE b.rel='$t' GROUP BY original_count")
    echo "$t patching $dirty keys, expecting $expected rows"
    old -c "COPY (SELECT d.k,d.label,t.* FROM checkout_move.dirty d
                  LEFT JOIN public.$t t ON $join WHERE d.rel='$t') TO STDOUT WITH (FORMAT binary)" |
      new -1 -c "DROP TABLE IF EXISTS checkout_move.$t;
                 CREATE TABLE checkout_move.$t AS
                   SELECT NULL::uuid k,NULL::text label,t.* FROM checkout.$t t WITH NO DATA" \
          -c "COPY checkout_move.$t FROM STDIN WITH (FORMAT binary)" -c "ANALYZE checkout_move.$t"
    patch+="
      DO \$\$
      DECLARE removed bigint; added bigint;
      BEGIN
        IF (SELECT count(*) FROM checkout_move.$t) <> $dirty THEN RAISE EXCEPTION '$t incomplete delta'; END IF;
        DELETE FROM checkout.$t t USING checkout_move.$t d WHERE $join;
        GET DIAGNOSTICS removed = ROW_COUNT;
        ALTER TABLE checkout_move.$t DROP COLUMN k, DROP COLUMN label;
        INSERT INTO checkout.$t SELECT * FROM checkout_move.$t WHERE $first IS NOT NULL;
        GET DIAGNOSTICS added = ROW_COUNT;
        IF (SELECT n FROM checkout_move.progress WHERE rel='$t') - removed + added <> $expected THEN
          RAISE EXCEPTION '$t final count mismatch';
        END IF;
      END \$\$;
      DROP TABLE checkout_move.$t;"
  done
  new -c "$patch
    DROP TRIGGER protect_checkout ON checkout.orders;
    DROP TRIGGER protect_checkout ON checkout.checkout_keys;
    DROP TRIGGER protect_checkout ON checkout.inbox;
    DROP TRIGGER protect_checkout ON checkout.outbox;
    UPDATE checkout_move.progress SET rel='live' WHERE rel='fenced';
    COMMIT;"
  echo 'Target live. Old checkout is write-fenced. Start the new services.'
}

case "${1:-}" in
  prepare) prepare ;;
  sync) sync_tables ;;
  finish) finish ;;
  abort)
    [[ $(new -1 -c "LOCK checkout_move.progress IN ACCESS EXCLUSIVE MODE" \
                -c "SELECT 1 FROM checkout_move.progress WHERE rel='fenced'") == 1 ]] ||
      fail 'Refusing to reopen source without a fenced target'
    old -1 -c "DROP TRIGGER IF EXISTS freeze_checkout ON public.orders;
               DROP TRIGGER IF EXISTS freeze_checkout ON public.checkout_keys;
               DROP TRIGGER IF EXISTS freeze_checkout ON public.inbox;
               DROP TRIGGER IF EXISTS freeze_checkout ON public.outbox;"
    echo 'Old checkout reopened. Tracking continues for a later retry.' ;;
  *) fail 'Use prepare, sync, finish or abort' ;;
esac
