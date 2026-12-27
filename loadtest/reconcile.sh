#!/bin/sh
# Run inside the PostgreSQL container after the last webhook and hold expiry.
set -eu
export LC_ALL=C PGOPTIONS="-c default_transaction_read_only=on"
run=${1:?Pass the bench-ID from the k6 log}
expected=${2:?Pass the accepted order count}
echo "$run" | grep -Eq '^bench-[0-9]{13}$'
case "$expected" in *[!0-9]*) exit 2;; esac
case "$run" in *[!a-z0-9-]*) exit 2;; esac
work=$(mktemp -d /dev/shm/blinkut.XXXXXX)
cd "$work"
trap 'rm -f inventory statuses orders ids captures callbacks claims intents paid selected sold projected buyers notified; rmdir "$work"' EXIT

query() {
    db=$1
    if [ "$1" = checkout ]; then db=${CHECKOUT_DATABASE:-inventory}; fi
    psql -XqAt -v ON_ERROR_STOP=1 -U "$1" -d "$db" -F ' ' -v prefix="$run-%"
}

ledger=$(query inventory <<'SQL'
WITH ledger AS (
  SELECT store_id, product_id,
         sum(qty) FILTER (WHERE status='CONFIRMED') paid,
         sum(qty) FILTER (WHERE status IN ('HELD','PENDING_PAYMENT')) pending
  FROM reservations WHERE store_id LIKE :'prefix'
    AND status IN ('HELD','PENDING_PAYMENT','CONFIRMED')
  GROUP BY 1,2
)
SELECT json_build_object('skus',count(*),'seeded',sum(total),'available',sum(available),
  'held',sum(held),'confirmed',sum(confirmed),
  'oversold',sum(greatest(coalesce(paid,0)+coalesce(pending,0)-total,0)),
  'mismatches',count(*) FILTER (WHERE confirmed<>coalesce(paid,0)
    OR held<>coalesce(pending,0) OR total<>available+held+confirmed))
FROM inventory LEFT JOIN ledger USING(store_id,product_id) WHERE store_id LIKE :'prefix'
HAVING count(*)>0 AND bool_and(confirmed=coalesce(paid,0) AND held=coalesce(pending,0)
  AND held=0 AND total=available+held+confirmed AND coalesce(paid,0)+coalesce(pending,0)<=total);
SQL
)
if [ -z "$ledger" ]; then echo "Missing SKU or inconsistent stock ledger" >&2; exit 1; fi
echo "$ledger"
query inventory >inventory <<'SQL'
SELECT order_id,id,qty*unit_price_paise FROM reservations
WHERE store_id LIKE :'prefix' AND status='CONFIRMED' ORDER BY order_id;
SQL
query checkout >statuses <<'SQL'
SELECT id,reservation_id,amount_paise,status,user_id FROM orders
WHERE store_id LIKE :'prefix' ORDER BY id;
SQL
touch buyers
awk '
  $4 == "CONFIRMED" {
    print $1,$2,$3
    print $1,$2,$5 > "buyers"
    confirmed++
  }
  $4 == "PENDING_PAYMENT" || $4 == "CONFIRMING" { pending++ }
  END {
    printf "Orders: %d total, %d confirmed, %d pending.\n", NR, confirmed, pending > "/dev/stderr"
    if (pending) exit 1
  }
' statuses >orders
cmp inventory orders
test "$(wc -l < orders)" -eq "$expected"
cut -d ' ' -f1 statuses >ids
cut -d ' ' -f1,3 orders >paid
# Include failed orders too, so a stray capture fails the comparison.
query payments >captures <<'SQL'
BEGIN READ WRITE;
CREATE TEMP TABLE run_orders (order_id uuid);
\copy run_orders FROM 'ids'
ANALYZE run_orders;
COMMIT;
BEGIN READ ONLY;
-- Probe the payment primary key instead of scanning historical captures.
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SELECT order_id,amount_paise,event_id,attempts,deliver_at IS NULL
FROM run_orders JOIN intents USING (order_id)
WHERE status='CAPTURED' ORDER BY order_id;
COMMIT;
SQL
awk '$4 < 1 || $5 != "t" {exit 1} {print $1,$2}' captures >intents
cmp paid intents
cut -d ' ' -f3 captures | sort >callbacks
if [ -s callbacks ]; then
    # The checkout role has no temporary-table privilege. UUIDv7 bounds keep this scan narrow.
    psql -XqAt -v ON_ERROR_STOP=1 -U checkout -d "${CHECKOUT_DATABASE:-inventory}" \
        -v first="$(head -n 1 callbacks)" -v last="$(tail -n 1 callbacks)" >claims <<'SQL'
SELECT event_id FROM inbox WHERE consumer='payments'
  AND event_id BETWEEN :'first' AND :'last' ORDER BY event_id;
SQL
    join callbacks claims >selected
    cmp callbacks selected
fi
rm inventory statuses orders ids intents paid captures callbacks
echo "Matched $expected confirmed orders to reservations, captured amounts and payment inbox claims."

if [ "${CHECK_PROJECTIONS:-0}" = 1 ]; then
    query inventory >sold <<'SQL'
SELECT id,store_id,product_id,qty FROM reservations
WHERE store_id LIKE :'prefix' AND status='CONFIRMED' ORDER BY id;
SQL
    query catalog >projected <<'SQL'
SELECT reservation_id,store_id,product_id,qty FROM sales
WHERE store_id LIKE :'prefix' ORDER BY reservation_id;
SQL
    cmp sold projected
    query inventory >sold <<'SQL'
SELECT store_id,product_id,available,version FROM inventory
WHERE store_id LIKE :'prefix' ORDER BY store_id,product_id;
SQL
    query catalog >projected <<'SQL'
SELECT store_id,product_id,available,version FROM stock
WHERE store_id LIKE :'prefix' ORDER BY store_id,product_id;
SQL
    cmp sold projected
    # A confirmation cannot predate its reservation.
    since=$(query inventory <<'SQL'
SELECT coalesce(min(created_at),'infinity') FROM reservations
WHERE store_id LIKE :'prefix' AND status='CONFIRMED';
SQL
)
    psql -XqAt -v ON_ERROR_STOP=1 -U notifier -F ' ' -v since="$since" >notified <<'SQL'
SELECT order_id,reservation_id,user_id FROM notifications
WHERE type='order.confirmed' AND occurred_at>=:'since' ORDER BY order_id;
SQL
    join -o 1.1,2.2,2.3 buyers notified >selected
    cmp buyers selected
    echo "Matched projected stock, sales quantities and notification recipients."
fi
