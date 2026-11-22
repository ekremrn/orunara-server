# Contributing

Work in this checkout. Use `go test ./...`, `go vet ./...` and `./ops/start.sh` before changing ingestion defaults. Synthetic data is deterministic and freely reproducible. Keep personal keys, object stores and real archive samples outside version control.

## Worked change — a provider adapter

Implement `Provider` beside `Vision`. Add a distinctive provider namespace to instrument and object IDs. Supply synthetic ZIP or equivalent local test bytes and fixture checks for ordering, precision, checksum changes, retry classification and interrupted installation. Feed verified bars through `install` and the existing catalog publisher. Exercise a bounded authorized download to disposable state, record bytes and validate the resulting scenario. Document terms, attribution, eligibility and deployment impact in [data policy](docs/data.md) and [Unreleased](CHANGELOG.md).

For an HTTP change, edit the [canonical schema](proto/candles.proto) here first. Generate Go and TypeScript into their respective repositories, compare the [wire vector](internal/platform/platform_test.go) with the browser test, run both independent builds and record compatibility in both changelogs. [Contract commands](docs/api.md)
