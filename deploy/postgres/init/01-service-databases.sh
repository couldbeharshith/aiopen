#!/usr/bin/env bash
# Runs once, on an empty data directory: one login role and one database per service.
set -euo pipefail

create_service_database() {
  local name=$1 password=$2
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v name="$name" -v password="$password" <<'SQL'
CREATE ROLE :"name" LOGIN PASSWORD :'password';
CREATE DATABASE :"name" OWNER :"name";
REVOKE ALL ON DATABASE :"name" FROM PUBLIC;
SQL
}

create_service_database inventory "${INVENTORY_DB_PASSWORD:?}"
create_service_database checkout "${CHECKOUT_DB_PASSWORD:?}"
create_service_database catalog "${CATALOG_DB_PASSWORD:?}"
create_service_database payments "${PAYMENTS_DB_PASSWORD:?}"
create_service_database notifier "${NOTIFIER_DB_PASSWORD:?}"
