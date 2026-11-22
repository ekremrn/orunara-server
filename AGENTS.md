# Server contributor map

- `cmd/orunara` dispatches manual jobs, HTTP and the six-hour scheduler. Run `go test ./...`, `go vet ./...` and `go build ./cmd/orunara` from this checkout. Use `./ops/start.sh` for the real storage stack.
- `config/policy.json` owns the 20-symbol spot allowlist, fixed seed, thresholds and quotas. Change the generator revision when changing labels or sampling. Keep XAUT disabled unless the owner chooses it. Never infer eligibility from listing age alone. [Selection and quality](docs/data.md)
- `internal/platform/provider.go` owns upstream bytes, limits and decimal/UTC normalization. `store.go` owns Parquet and private object installation. Publish a reference only after successful upload. `catalog.go` and `build.go` gate readiness on contiguous context and minute coverage. Preserve assigned episode representatives.
- Migrate SQLite transactionally and test existing data. Keep one writer connection and the cross-process job lock. [Storage and network](docs/architecture.md)
- `proto/candles.proto` is canonical. Preserve tag meanings, reserve removed tags and regenerate both clients using the [contract procedure](docs/api.md). Never hand-edit generated code.
- Ingress changes require effective Compose checks for local and edge. Garage stays private. The API receives reader credentials and the scheduler receives writer credentials. [Operations](docs/operations.md)
- Update the owning guide and [changelog](CHANGELOG.md) for behavior changes. Link a regression case in [platform tests](internal/platform/platform_test.go). For changes to time or prices, also run the sibling web engine and browser wire tests. Keep restricted real data out of commits.
