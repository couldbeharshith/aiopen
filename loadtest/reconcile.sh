#!/bin/sh
# Run inside the PostgreSQL container after the last webhook and hold expiry.
set -eu
export LC_ALL=C PGOPTIONS="-c default_transaction_read_only=on"
run=${1:?Pass the bench-ID from the k6 log}
expected=${2:?Pass the accepted order count}
echo "$run" | grep -Eq '^bench-[0-9]{13}$'
case "$run" in *[!a-z0-9-]*) exit 2;; esac
work=$(mktemp -d /dev/shm/blinkut.XXXXXX)
cd "$work"
trap 'rm -f inventory orders intents paid selected; rmdir "$work"' EXIT

query() {
    psql -XqAt -v ON_ERROR_STOP=1 -U "$1" -F ' ' -v prefix="$run-%"
}

query inventory <<'SQL'
WITH ledger AS (
  SELECT store_id, product_id,
         sum(qty) FILTER (WHERE status='CONFIRMED') paid,
         sum(qty) FILTER (WHERE status IN ('HELD','PENDING_PAYMENT')) pending
  FROM reservations WHERE store_id LIKE :'prefix' GROUP BY 1,2
)
SELECT json_build_object('skus',count(*),'seeded',sum(total),'available',sum(available),
  'held',sum(held),'confirmed',sum(confirmed),
  'oversold',sum(greatest(coalesce(paid,0)+coalesce(pending,0)-total,0)),
  'mismatches',count(*) FILTER (WHERE confirmed<>coalesce(paid,0)
    OR held<>coalesce(pending,0) OR total<>available+held+confirmed))
FROM inventory LEFT JOIN ledger USING(store_id,product_id) WHERE store_id LIKE :'prefix';
SQL
query inventory >inventory <<'SQL'
SELECT order_id,id,qty*unit_price_paise FROM reservations
WHERE store_id LIKE :'prefix' AND status='CONFIRMED' ORDER BY order_id;
SQL
query checkout >orders <<'SQL'
SELECT id,reservation_id,amount_paise FROM orders
WHERE store_id LIKE :'prefix' AND status='CONFIRMED' ORDER BY id;
SQL
query payments >intents <<'SQL'
SELECT order_id,amount_paise FROM intents WHERE status='CAPTURED' ORDER BY order_id;
SQL
cmp inventory orders
test "$(wc -l < orders)" -eq "$expected"
cut -d ' ' -f1,3 orders >paid
join -o 1.1,2.2 orders intents >selected
cmp paid selected
echo "Matched $expected confirmed orders to reservations and captured amounts."
