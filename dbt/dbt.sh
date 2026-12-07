#!/usr/bin/env bash
# Runs dbt in its own container against the warehouse.
cd "$(dirname "$0")"
docker run --rm \
  --user "$(id -u):$(id -g)" \
  --network sovereign-net \
  --env-file .env \
  -e DBT_PROFILES_DIR=/usr/app \
  -v "$PWD/sovereign":/usr/app \
  sovereign-dbt "$@"