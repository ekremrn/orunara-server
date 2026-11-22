# Local verification record

Verified on a Linux ARM64 Raspberry Pi host with Go 1.25.5, Docker Engine 29.10 and Compose 5.8. The service used its unprivileged runtime image and actual single-node Garage 2.5.0. The Linux AMD64 binary and container were cross-built locally using the same source and Dockerfile. Runtime verification used ARM64.

## Fixture, restart and restore

`./ops/start.sh` initialized private storage and served six synthetic scenarios. Repeating initialization preserved the scoped keys, layout, objects and IDs. `orunara data validate` verified 30 segments. `docker compose up -d --force-recreate api scheduler garage` followed by `orunara scenarios verify` still verified six scenarios. The browser exercised these through the same API as the real sample.

`./ops/backup.sh` produced a 4.1 MiB private fixture snapshot. `COMPOSE_PROJECT_NAME=orunara-restore-proof ./ops/restore.sh <archive>` installed it into three fresh volumes. Validation there passed for all 30 segments and all six scenarios. The restore project was stopped. The original stack resumed serving. A separate source-only checkout and fresh Compose project reproduced the six-scenario quick start on loopback port 8083.

Effective `docker compose config --format json` showed a single loopback API port. With `-f docker-compose.yml -f compose.edge.yml`, only Caddy published 80 and 443. Caddy joined edge, Garage joined data, API joined data and edge, and scheduler joined data and egress. The HTTPS profile was checked without publishing a service.

## Official private data

On November 22, 2026, `orunara data discover --json` succeeded for **20/20 pairs**. The index advertised **1,707 monthly** and **420 additional daily** 15m ZIPs, totaling **227,486,608 planned compressed bytes**. BTC started in August 2017 and the daily listings extended through November 21, 2026. These are advertised periods. The verified subset is smaller.

`data bootstrap --sample` installed BTCUSDT 15m from January 2024 through January 2025 inclusive (13 complete months) and January 2025 1m (44,640 execution minutes). A 12-hour scalp scenario at 2025-01-12 01:30 UTC passed the readiness and chart checks. The real browser run opened its normalized chart, placed a market setup, stepped, settled and revealed BTCUSDT. The objects and real candles remain private.

After recreating the API and scheduler with the final ARM64 image, `data validate` verified all 44 segments and `scenarios verify` passed all seven scenarios. The local readiness endpoint returned `{"ready":7}`.

Interrupting the containerized bootstrap after 20 seconds recorded an incomplete job with a checkpoint at July 2024. The resumed command read the remaining 3,202,540 archive bytes and completed with zero failures. Together the runs downloaded 4,331,512 archive bytes. A subsequent identical bootstrap downloaded **zero** archive bytes. The original fixture remained available throughout. `data report` distinguishes planned from verified periods, and `jobs status` retains the interrupted run. To continue broader hydration, use the full bootstrap in [operations](operations.md).

## Contract and engine boundary

`go test ./... -v` exercises epoch units, corrupt ZIP/checksum, ordering, retry, locking, changed sources, stored-byte validation, daily/monthly consolidation, selection thresholds, UTC partial bars, wire tags and stable representative overlap. The sibling browser test decodes the Go payload with volume E8 equal to 2^53 + 1.

`go test ./internal/platform -run TestTransportMeasurement -v -count=1` compares the same typed fields encoded in Protobuf and standard Go JSON. Both streams use gzip level 6. Decode timings exclude decompression and average 50 iterations on ARM64. The synthetic weekly sample aggregates 156 complete UTC weeks.

| Window | Format | Raw bytes | Gzip bytes | Mean decode |
|---|---|---:|---:|---:|
| 2,880 execution minutes | Protobuf | 109,512 | 59,917 | 2,209 µs |
| 2,880 execution minutes | JSON | 411,956 | 74,002 | 23,025 µs |
| 156 weekly candles | Protobuf | 6,312 | 3,791 | 131 µs |
| 156 weekly candles | JSON | 23,048 | 4,511 | 1,129 µs |

Archive availability, device speed, compression and candle distributions affect the measurements. The [test code](../internal/platform/platform_test.go) regenerates both inputs locally.
