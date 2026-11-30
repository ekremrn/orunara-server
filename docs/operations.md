# Operating the home installation

Run these commands from `orunara-server`. The [quick start](../README.md) creates the private keys and Garage bucket, builds the API and installs the fixture. Repeating it is safe. The native `orunara` CLI and the container entry point accept the same commands.

## Routine checks

```sh
curl -fsS http://127.0.0.1:8080/api/live
curl -fsS http://127.0.0.1:8080/api/ready
docker compose logs --tail=80 api scheduler garage
docker compose exec -T scheduler orunara jobs status
docker compose exec -T scheduler orunara data report --json
docker compose exec -T garage /garage status
```

Request and job logs use JSON. Job summaries survive restarts in SQLite. Docker rotates service logs at 5 MB, retaining three files per service. An explicit bootstrap enables the six-hour sync schedule. The scheduler preserves the most recently requested bootstrap scope, including a bounded sample. Jobs serialize via a file lock that the OS releases on exit. A new writer records interrupted prior runs. Read-only status and user chart requests remain available.

## Plan, ingest and repair

```sh
docker compose exec -T scheduler orunara data discover
docker compose exec -T scheduler orunara data bootstrap
docker compose exec -T scheduler orunara data sync
docker compose exec -T scheduler orunara data validate
docker compose exec -T scheduler orunara data repair
docker compose exec -T scheduler orunara scenarios build
docker compose exec -T scheduler orunara scenarios verify
```

Inspect the plan before the full bootstrap. The 15m byte estimate excludes selective minute downloads, decoded storage and backups. A partial sample uses `data bootstrap --sample`; use `--sample` also with manual sync, repair and build to keep that scope. Use `--json` for automation. Watch progress from another terminal with `jobs status`. Repeat the original bootstrap command to resume. The segment catalog commits each completed partition. Sync rechecks published checksums behind the contiguous cursor, and repair retries affected periods. A verified source correction can invalidate only dependent scenarios. Other ready markets remain playable. Never fill a hole with invented candles.

If readiness returns 503, inspect job results and run `fixture` or repair the relevant data. For a storage error, check Garage status, available space and its persistent mounts, restore the corresponding key set and run validation. Check a specific period's quality issue and last error in the catalog. An interrupted bootstrap does not require a database reset. Exit status is nonzero when a job has failures. If the browser cannot reach the service, check its configured API URL, HTTP origin and the Vite proxy.

## LAN and optional HTTPS

On the server host start the Compose stack with the normal loopback default. In `orunara-web`, use `npm run dev -- --host 192.168.1.40` with the host's actual reserved LAN address. Stop any existing Vite process occupying port 5173 first. Visit `http://192.168.1.40:5173` from the phone on the same LAN. The dev server proxies `/api` to loopback. Keep one address and port to retain browser storage. LAN HTTP is supported using IndexedDB and crypto.getRandomValues. No service worker or secure-context-only UUID API is required.

To inspect the future public configuration locally without starting it:

```sh
docker compose config
SITE_HOST=practice.example.invalid WEB_DIST=../orunara-web/dist \
  docker compose -f docker-compose.yml -f compose.edge.yml config
```

That configuration serves an independently built SPA with Caddy, forwards `/api/*` internally and binds only Caddy's ports. A public static frontend needs its own reachable HTTPS API. Set the web build's `VITE_API_BASE` to the API URL ending in `/api` and set `ALLOWED_ORIGINS` to exact comma-separated frontend origins on the API. Use the static host's SPA fallback. Keep real market data private and review dataset rights before any public use.

## Snapshot and restore

```sh
./ops/backup.sh
# Supply the path printed by backup.sh, with its .sha256 file alongside it.
COMPOSE_PROJECT_NAME=orunara-restored ./ops/restore.sh backups/orunara-YYYYMMDDTHHMMSSZ.tar.gz
```

The script stops API, scheduler and Garage together, copies the complete closed SQLite directory (including WAL files if present), and captures Garage data, metadata, configuration and keys. The original services restart on exit. Keep the owner-only archive and checksum on encrypted offline storage under the owner's control. The archive contains private credentials and any real market data. Restore only your own trusted snapshots. Use a fresh checkout for a different key set. Restore refuses existing project volumes and mismatched keys/config. It verifies all stored segments and candidate execution windows in the restored installation.

For a replacement host, build the local image with `docker compose build api` before restoring. After verification, start `COMPOSE_PROJECT_NAME=orunara-restored docker compose up -d api scheduler` when port 8080 is free. For a disposable rehearsal, stop its Garage with `COMPOSE_PROJECT_NAME=orunara-restored docker compose stop`. Routine stop/start and image recreation retain the three named volumes. The browser's export is separate from the market-data backup.

## Production on workers.dev

Build the sibling web checkout with `npm ci && npm run build`. The production
Compose project is `orunara-production`. Initialize its storage once and start
it from this directory:

```sh
COMPOSE_PROJECT_NAME=orunara-production ./ops/init.sh
docker compose -p orunara-production -f docker-compose.yml -f compose.tunnel.yml up -d --build
docker compose -p orunara-production exec -T scheduler orunara data spot --sample
```

The named Orunara tunnel reads its token from the rootless Docker owner's
0600 file at `~/.config/orunara/tunnel-token`. Its VPC HTTP service resolves
`caddy` using Docker DNS at 127.0.0.11 and connects to port 8080. Deploy
the Worker with `wrangler deploy -c cloudflare/wrangler.jsonc`. The Worker,
connector, volumes and networks belong to Orunara. The production catalog uses Binance Spot REST klines. Run `orunara data spot`
in the scheduler to import all complete months across the configured pairs.
The sample seeds BTC first. Repeating the command reuses verified partitions.
Use `orunara fixture remove` to remove synthetic catalog entries.
The separate legacy Vision ZIP importer is for private archives.
