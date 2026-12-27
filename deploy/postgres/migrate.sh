#!/bin/sh
# Each service migrates only its own schema.
set -eu

migrate_database() {
  name=$1
  password=$2
  database=${3:-$name}
  dir="/migrations/$name"
  if ! ls "$dir"/*.sql >/dev/null 2>&1; then
    echo "migrate: $name has no migrations, skipped"
    return 0
  fi
  echo "migrate: $name"
  DATABASE_URL="postgres://$name:$password@$POSTGRES_HOST:$POSTGRES_PORT/$database?sslmode=disable${4:-}" \
    dbmate --migrations-dir "$dir" --no-dump-schema --wait migrate
}

migrate_database inventory "$INVENTORY_DB_PASSWORD"
migrate_database checkout "$CHECKOUT_DB_PASSWORD" inventory '&search_path=checkout'
migrate_database catalog "$CATALOG_DB_PASSWORD"
migrate_database payments "$PAYMENTS_DB_PASSWORD"
migrate_database notifier "$NOTIFIER_DB_PASSWORD"
