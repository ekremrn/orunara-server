# API and wire compatibility

Requesting `sample=1` returns up to 32 randomly selected matching scenarios and sets `sample` to true. Ordinary cursor pagination remains available.

Catalog listing and candle endpoints use GET under `/api`. `live` checks process liveness. `ready` returns the ready scenario count or 503. `scenarios` lists up to 32 records using an opaque `after` cursor and returns `items`, `next`, `pending` and `eligible`. Filter with `market=crypto-spot`, `style`, `volatility`, `regime` or `origin`. The user's initial display interval is independent of the style's suggested interval.

POST `/api/scenarios/select` accepts the same market filters and a JSON array of seen episode IDs. SQLite returns one random matching unseen scenario, or a 404 with the reason. Pass `include=manifest` to get the selected scenario and its complete manifest in the same response. The default response remains the scenario alone. The service does not store the submitted IDs.

Under `scenarios/{id}/`, `manifest` supplies anchor, price, boundaries, origin and rule identifier. `source` supplies end-of-attempt symbol, anchor and dataset origin. `history?interval=1h&from=…&to=…&limit=2048` returns ascending chart bars whose open times fall inside `[from, to)`; `from` and `to` are minute-aligned UTC seconds with `from < to ≤ verifiedEnd`, and a partial interval bar ends at `to`. Pages truncate to `limit` bars from the start of the window and carry a forward cursor: `nextCursor` is the open time of the first bar beyond the page, or zero when the window is exhausted. Each page also carries `ranges`, the merged verified minute or coarse coverage intersecting the window, so the client can distinguish an exhausted window from a coverage gap without an error status. `minutes?from=…&to=…&limit=1024` returns execution minutes in the same shape; its default window starts at the anchor and stops at the first coverage gap or page bound. `session` returns a single protobuf `Session` holding the manifest, a history page that ends at the anchor in the scenario's suggested interval, and the first minute page. `aftermath?cursor=…&limit=…` serves verified minutes after the scenario window for episodes that left the catalog; it requires `cursor ≥ end` and never returns bars before the scenario end. Request limits are 1–2048. UTC seconds are aligned to the minute. Weekly buckets begin on Monday. Partial intervals use only elapsed data. Error JSON contains a code and English message; invalid ranges return 400 and unavailable scenarios return 404. ETags identify the actual encoded response.

Range history skips a bucket if its opening time precedes the requested start or if an internal coverage gap interrupts that bucket. The forward cursor skips to the next available opening. A limited page reads candle objects only for the returned bars. Clients that send `cursor` or `before` without `from` and `to` keep the previous backward history and forward minute cursor behavior, including the terminal minute boundary.

[The canonical proto3 file](../proto/candles.proto) defines candle field numbers and units. Int64 fixed-scale fields decode to BigInt in TypeScript. The UI converts prices only at the application boundary. For the shared test vector the first decoded row has open UTC 1711929600, OHLC E8 values 10000000000 / 10200000000 / 9900000000 / 10100000000 and volume E8 9007199254740993. Next cursor is 1711929660.

## Regeneration

Install Buf 1.55.1 or use the binary installed by `npm ci` in the sibling checkout. From this repository with Go 1.25.5:

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
PATH="$(go env GOPATH)/bin:$PATH" ../orunara-web/node_modules/.bin/buf generate proto --template proto/buf.gen.yaml
cd ../orunara-web
npm run generate
npm run check:contract
```

Both repositories commit generated bindings. A normal build uses only its own checkout. Reserve removed numbers and names, preserve units and meanings, and introduce a new field for changed semantics. [Protobuf compatibility guidance](https://protobuf.dev/programming-guides/proto3/) · [Measured transport comparison](verification.md)

The production Worker counts requests per client IP and Cloudflare location.
Scenario selection allows 20 POSTs per minute and other API requests share
120 per minute. Static files bypass both counters. A 429 suggests waiting
60 seconds. The Go API admits four concurrent history or minute reads per
process. A full pool returns 503 with a two-second Retry-After header.
