#!/bin/sh
# Applies dbmate migrations to every service database, each as its owning role.
set -eu

migrate_database() {
  name=$1
  password=$2
  dir="/migrations/$name"
  if ! ls "$dir"/*.sql >/dev/null 2>&1; then
    echo "migrate: $name has no migrations, skipped"
    return 0
  fi
  echo "migrate: $name"
  DATABASE_URL="postgres://$name:$password@$POSTGRES_HOST:$POSTGRES_PORT/$name?sslmode=disable" \
    dbmate --migrations-dir "$dir" --no-dump-schema --wait migrate
}

migrate_database inventory "$INVENTORY_DB_PASSWORD"
migrate_database checkout "$CHECKOUT_DB_PASSWORD"
migrate_database catalog "$CATALOG_DB_PASSWORD"
migrate_database payments "$PAYMENTS_DB_PASSWORD"
migrate_database notifier "$NOTIFIER_DB_PASSWORD"
