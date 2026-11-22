#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
umask 077
mkdir -p .secrets
chmod 700 .secrets
if [ ! -s .secrets/rpc ]; then openssl rand -hex 32 > .secrets/rpc; fi
for role in reader writer; do
  if [ ! -s ".secrets/$role" ]; then
    printf 'GK%s %s\n' "$(openssl rand -hex 12)" "$(openssl rand -hex 32)" > ".secrets/$role"
  fi
done
# Parent directory is owner-only. Compose mounts individual secret files for the application UID.
chmod 600 .secrets/rpc
chmod 444 .secrets/reader .secrets/writer
docker compose up -d garage
garage(){ docker compose exec -T garage /garage "$@"; }
for i in $(seq 1 40); do if garage status >/dev/null 2>&1; then break; fi; sleep 1; done
garage bucket info candles >/dev/null 2>&1 || garage bucket create candles >/dev/null
for role in reader writer; do
  read -r id secret < ".secrets/$role"
  garage key info "$id" >/dev/null 2>&1 || garage key import --yes "$id" "$secret" -n "$role" >/dev/null
  if [ "$role" = writer ]; then garage bucket allow --read --write --key "$id" candles >/dev/null
  else garage bucket allow --read --key "$id" candles >/dev/null; fi
done
echo 'Garage layout, candle bucket and scoped keys ready.'
