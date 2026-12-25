#!/bin/sh
# Read-only, run inside an isolated PostgreSQL container after the order drain.
# Requires track_commit_timestamp=on in BOTH measured arms, before starting.
set -eu
run=${1:?Pass bench-ID}
start=${2:?Pass k6 start_epoch_s}
end=${3:?Pass k6 end_epoch_s}
echo "$run" | grep -Eq '^bench-[0-9]{13}$'
for t in "$start" "$end"; do echo "$t" | grep -Eq '^[0-9]+(\.[0-9]+)?$'; done
awk -v s="$start" -v e="$end" 'BEGIN {exit !(e>s)}'
export PGOPTIONS="-c default_transaction_read_only=on"
psql -XqAt -v ON_ERROR_STOP=1 -U checkout -d checkout \
  -v prefix="$run-%" -v start="$start" -v end="$end" <<'SQL'
SELECT current_setting('track_commit_timestamp') AS tracking \gset
\if :tracking
WITH committed AS (
  SELECT extract(epoch FROM pg_xact_commit_timestamp(xmin))::double precision t
  FROM orders WHERE store_id LIKE :'prefix' AND status='CONFIRMED'
)
SELECT json_build_object('confirmed',count(*),'known_commit_timestamps',count(t),
  'active_seconds',:'end'::double precision-:'start'::double precision,
  'active_confirmed',count(*) FILTER (WHERE t BETWEEN :'start'::double precision
    AND :'end'::double precision),
  'active_confirmed_rps',count(*) FILTER (WHERE t BETWEEN :'start'::double precision
    AND :'end'::double precision)/(:'end'::double precision-:'start'::double precision),
  'first_confirm_epoch_s',min(t),'last_confirm_epoch_s',max(t),
  'drain_s',greatest(0,max(t)-:'end'::double precision),
  'full_confirmed_rps',count(*)/nullif(max(t)-:'start'::double precision,0))
FROM committed;
SELECT json_build_object('epoch_second',floor(extract(epoch FROM pg_xact_commit_timestamp(xmin))),
                         'commits',count(*))
FROM orders WHERE store_id LIKE :'prefix' AND status='CONFIRMED'
GROUP BY floor(extract(epoch FROM pg_xact_commit_timestamp(xmin)))
ORDER BY floor(extract(epoch FROM pg_xact_commit_timestamp(xmin)));
\else
\echo 'Enable track_commit_timestamp identically in both isolated measurement arms.'
\quit
\endif
SQL
