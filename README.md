# Orunara server

Orunara serves anonymous historical charts for the sibling `orunara-web` application. One Go executable owns the private candle archive, catalog, scheduler and read-only HTTP API. Player decisions stay on the device.

## Run locally

In this repository, use Linux ARM64 or AMD64, Docker Engine with Compose v2.24.4 or later, OpenSSL, curl and a POSIX shell. The first image build needs dependency and image downloads. Preparing the synthetic market requires no exchange access.

```sh
cd orunara-server
./ops/start.sh
```

Expect `{"ready":6}` on a fresh catalog. The API listens at `http://127.0.0.1:8080/api/ready`. Open the client from its own terminal.

```sh
cd orunara-web
npm ci
npm run dev
```

Open **http://127.0.0.1:5173** and choose **Play Random**. Six synthetic scenarios share persistent historical episodes. A previously initialized catalog may contain additional real scenarios.

```sh
# From orunara-server
docker compose stop
docker compose start
docker compose logs --tail=50 api scheduler garage
```

The named volumes retain SQLite and Garage. To develop without containers, Go 1.25.5 builds a native Linux binary. Its default local object directory uses the same checksummed Parquet format and catalog as the Garage-backed stack.

```sh
go test ./...
go build -o bin/orunara ./cmd/orunara
./bin/orunara fixture
LISTEN=127.0.0.1:8082 ./bin/orunara serve
```

Select that instance with `ORUNARA_API=http://127.0.0.1:8082 npm run dev` in the client repository. Its data lives in `state/`.

## Operate the archive

```sh
docker compose exec -T scheduler orunara data discover
docker compose exec -T scheduler orunara data bootstrap --sample
docker compose exec -T scheduler orunara jobs status
docker compose exec -T scheduler orunara data report
```

The sample discovers all 20 pairs and bounds hydration to BTC history. For the full first bootstrap, omit `--sample`. Repeat the same bootstrap command after interruption. Each installed segment is a checkpoint. See the [operator runbook](docs/operations.md), [release evidence](docs/verification.md), [documentation index](docs/README.md) and [contributor guide](CONTRIBUTING.md). Original code uses [Apache-2.0](LICENSE). The [data policy](docs/data.md) covers the separate dataset terms.
