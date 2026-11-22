#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
: "${COMPOSE_PROJECT_NAME:?Choose a fresh Compose project name for restoration}"
archive=${1:?Pass the private backup path}
test -s "$archive"
expected=$(cut -d' ' -f1 "$archive.sha256")
actual=$(sha256sum "$archive" | cut -d' ' -f1)
test "$expected" = "$actual"
# Only restore into unused project volumes. The backup was made with all writers stopped.
for v in catalog garage_meta garage_data; do
  if docker volume inspect "${COMPOSE_PROJECT_NAME}_$v" >/dev/null 2>&1; then
    echo "Restore requires fresh volumes. $v already exists." >&2; exit 1
  fi
done
umask 077
temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT
tar -xzf "$archive" -C "$temp" keys garage.toml
cmp "$temp/garage.toml" ops/garage.toml || { echo 'Restore the matching Garage configuration first.' >&2; exit 1; }
mkdir -p .secrets
chmod 700 .secrets
for key in reader writer rpc; do
  if [ -e ".secrets/$key" ]; then cmp -s "$temp/keys/$key" ".secrets/$key" || { echo 'Use a clean checkout for a different key set.' >&2; exit 1; }
  else cp -p "$temp/keys/$key" ".secrets/$key"; fi
done
docker compose -f docker-compose.yml -f ops/backup.yml run --rm -T --no-deps snapshot 'cd /snapshot && tar xzpf - catalog data meta' < "$archive"
docker compose up -d garage
for i in $(seq 1 40); do if docker compose exec -T garage /garage status >/dev/null 2>&1; then break; fi; sleep 1; done
docker compose run --rm -T --no-deps scheduler data validate
docker compose run --rm -T --no-deps scheduler scenarios verify
echo 'Restored stores verified. Start the API when its loopback port is available.'
