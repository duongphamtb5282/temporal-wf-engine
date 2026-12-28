#!/bin/sh
# Creates the namespace once the server answers. Safe to run again.
set -eu

attempt=0
until temporal operator namespace describe -n "$NAMESPACE" >/dev/null 2>&1 ||
  temporal operator namespace create -n "$NAMESPACE" --retention 72h; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 30 ]; then
    echo "The namespace $NAMESPACE could not be created." >&2
    exit 1
  fi
  sleep 3
done
