#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
umask 077
mkdir -p backups
archive="backups/orunara-$(date -u +%Y%m%dT%H%M%SZ).tar.gz"
test ! -e "$archive"
docker compose stop scheduler api garage
trap 'if [ -f "$archive.partial" ]; then rm -f "$archive.partial"; fi; docker compose start garage api scheduler >/dev/null' EXIT
docker compose -f docker-compose.yml -f ops/backup.yml run --rm -T --no-deps snapshot 'tar -czf - -C /snapshot catalog data meta garage.toml keys' > "$archive.partial"
mv "$archive.partial" "$archive"
sha256sum "$archive" > "$archive.sha256"
echo "$archive"
