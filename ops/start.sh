#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
./ops/init.sh
docker compose build api
docker compose up -d api scheduler
docker compose exec -T scheduler orunara fixture
curl -fsS "http://127.0.0.1:${ORUNARA_API_PORT:-8080}/api/ready"
