#!/bin/sh
# Creates and upgrades the two databases of the Temporal server. Safe to run again.
set -eu

tool() {
  database="$1"
  shift
  temporal-sql-tool --plugin postgres12 --ep "$POSTGRES_SEEDS" -p "$DB_PORT" \
    -u "$POSTGRES_USER" --pw "$POSTGRES_PWD" --db "$database" "$@"
}

schema=/etc/temporal/schema/postgresql/v12
for pair in temporal:temporal temporal_visibility:visibility; do
  database="${pair%%:*}"
  tool "$database" create-database || echo "$database exists already"
  tool "$database" setup-schema -v 0.0 || echo "$database has its version table already"
  tool "$database" update-schema -d "$schema/${pair##*:}/versioned"
done
