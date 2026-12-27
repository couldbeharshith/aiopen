#!/bin/sh
# Read-only, run inside an isolated PostgreSQL container after the order drain.
# Requires track_commit_timestamp=on in BOTH measured arms, before starting.
set -eu
run=${1:?Pass bench-ID}
start=${2:?Pass k6 start_epoch_s}
end=${3:?Pass k6 end_epoch_s}
expected=${4:-0}
case "$expected" in *[!0-9]*) exit 2;; esac
echo "$run" | grep -Eq '^bench-[0-9]{13}$'
for t in "$start" "$end"; do echo "$t" | grep -Eq '^[0-9]+(\.[0-9]+)?$'; done
awk -v s="$start" -v e="$end" 'BEGIN {exit !(e>s)}'
export PGOPTIONS="-c default_transaction_read_only=on"
psql -XqAt -v ON_ERROR_STOP=1 -U checkout -d "${CHECKOUT_DATABASE:-inventory}" \
  -v prefix="$run-%" -v start="$start" -v end="$end" -v expected="$expected" <<'SQL'
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT current_setting('track_commit_timestamp') AS tracking \gset
\if :tracking
WITH committed AS MATERIALIZED (
  SELECT extract(epoch FROM pg_xact_commit_timestamp(xmin))::double precision t
  FROM orders WHERE store_id LIKE :'prefix' AND status='CONFIRMED'
), buckets AS (
  SELECT floor(t) AS second, count(*) AS commits FROM committed GROUP BY 1
), histogram AS (
  SELECT string_agg(json_build_object('epoch_second',second,'commits',commits)::text,
                    E'\n' ORDER BY second) AS lines FROM buckets
)
SELECT json_build_object('confirmed',count(*),'known_commit_timestamps',count(t),
  'active_seconds',:'end'::double precision-:'start'::double precision,
  'active_confirmed',count(*) FILTER (WHERE t BETWEEN :'start'::double precision
    AND :'end'::double precision),
  'active_confirmed_rps',count(*) FILTER (WHERE t BETWEEN :'start'::double precision
    AND :'end'::double precision)/(:'end'::double precision-:'start'::double precision),
  'first_confirm_epoch_s',min(t),'last_confirm_epoch_s',max(t),
  'drain_s',greatest(0,max(t)-:'end'::double precision),
  'full_confirmed_rps',count(*)/(greatest(max(t),:'end'::double precision)-:'start'::double precision)
)::text || E'\n' || (SELECT lines FROM histogram)
FROM committed
HAVING count(*)>0 AND count(t)=count(*)
  AND min(t)>=:'start'::double precision
  AND (:'expected'::bigint=0 OR count(*)=:'expected'::bigint);
\if :ROW_COUNT
\else
DO $$ BEGIN RAISE EXCEPTION 'Check commit timestamps, start time, clock sync and expected count.'; END $$;
\endif
\else
DO $$ BEGIN RAISE EXCEPTION 'Enable track_commit_timestamp in both measurement arms.'; END $$;
\endif
COMMIT;
SQL
