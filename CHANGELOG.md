# Changelog

## Unreleased

- Keep cursor-based chart clients compatible and bound range reads to available candle buckets on the requested page.

- Serve chart reads as minute-aligned range queries with merged coverage ranges, add a protobuf session payload and an aftermath feed that continues past the scenario window.

- Return the manifest during selection on request and share partition loads by hash while serving cached reads independently.

- Remove trading venue from the public scenario contract and keep internal catalog errors in server logs.

- Limit API request frequency in the Worker and concurrent chart reads on the server.

- Import completed months directly from Binance Spot REST, retaining source identity and verified partitions. Remove synthetic scenarios with `fixture remove`.
- Added a dedicated workers.dev deployment with private Caddy and an Orunara tunnel.

- Select one random matching scenario in SQLite using the browser’s seen episode IDs.

- Requesting `sample=1` returns up to 32 randomly selected matching scenarios and sets `sample` to true. Ordinary cursor pagination remains available.

- Added a Linux Go CLI, read-only chart API, SQLite WAL catalog and private Garage storage for ZSTD-compressed typed Parquet candles.
- Added checksum-verified Binance Vision discovery, bounded bootstrap, incremental synchronization, candidate preparation, validation, repair, durable job reporting and a deterministic offline fixture.
- Added versioned Protobuf candle pages, UTC interval aggregation, content validators, local and optional HTTPS Compose configurations, scoped first-run credentials, snapshot backup and clean-volume restore.

Add observable changes under Unreleased. Describe compatibility, required migrations and operational impact when changing an endpoint, field, archive policy or operator command.
