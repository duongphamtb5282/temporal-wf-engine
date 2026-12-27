#!/usr/bin/env bash
# Runs every check: lint, missing migrations, changed actions, all tests. Starts the bundled
# test database if it is not reachable, and leaves it running. Every part runs even when an earlier
# one fails.
#
#   PYTHON=/path/to/python scripts/check.sh    # default: .venv/bin/python
set -uo pipefail

fail() {
  echo "Failed: $1" >&2
  exit 1
}

python="${PYTHON:-.venv/bin/python}"
case "${PYTHON:-}" in
  /*) ;;
  */*) python="$PWD/$PYTHON" ;; # relative to the caller's folder
esac
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1

if ! command -v "$python" >/dev/null; then
  echo "Python not found at $python. See Install in README.md, or set PYTHON." >&2
  exit 1
fi
export DJANGO_SETTINGS_MODULE=tests.settings

"$python" -c "import psycopg, tests.settings" || fail environment

probe_error=""
database_is_reachable() {
  probe_error=$("$python" - 2>&1 <<'PY'
import psycopg
from tests.settings import DATABASES

db = DATABASES["default"]
psycopg.connect(
    host=db["HOST"], port=db["PORT"], user=db["USER"], password=db["PASSWORD"], dbname=db["NAME"],
    connect_timeout=5,
).close()
PY
  )
}

# Only when the settings point at the address of the bundled database.
start_database() {
  case "${RULE_ENGINE_TEST_DB_HOST:-localhost}:${RULE_ENGINE_TEST_DB_PORT:-5433}" in
    localhost:5433 | 127.0.0.1:5433) docker compose up -d --wait && database_is_reachable ;;
    *) false ;;
  esac
}

if ! database_is_reachable && ! start_database; then
  echo "$probe_error" | tail -n 3 >&2
  echo "The test database cannot be reached. Check Docker and the RULE_ENGINE_TEST_DB_* variables." >&2
  fail database
fi

failed=""
run() {
  local name="$1"
  shift
  echo "== $name"
  "$@" || failed="$failed $name"
}

run lint "$python" -m ruff check .
run migrations "$python" -m django makemigrations --check --dry-run
run actions "$python" -m django rule_engine_actions_lock --check tests/actions.lock
run tests "$python" -m pytest

[ -z "$failed" ] || fail "${failed# }"
echo "All checks passed."
