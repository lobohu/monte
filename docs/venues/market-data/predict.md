# Predict.fun

Predict.fun CLOB (`PREDICT`) public WebSocket market-data feed for binary prediction markets on BNB Smart Chain, streaming full aggregated order books over `permessage-deflate` WebSockets.

## At a Glance

| Property | Value |
| --- | --- |
| Exchange prefix | `PREDICT` |
| Native ID | `{"market_id": <u64>}` |
| Instrument ID | `PREDICT.<SLUG>_<OUTCOME>_<HASH8>` |
| Endpoint | `wss://ws.predict.fun/ws` (RFC 7692 `permessage-deflate`) |
| REST metadata | `GET /v1/markets/{market_id}`, `GET /v1/categories/{slug}` |
| Book granularity | Aggregated levels (full depth, primary outcome `indexSet == 1`) |
| Trade stream | None on public WebSocket (`lastOrderSettled` metadata archived without synthetic prints) |
| Replay clock | `receivedTimestampNs` (`ReadStamped<TcpStream>`) |
| Venue clock | `timestampNs` (`updateTimestampMs * 1_000_000`, `None` on minute images) |
| `supports_venue_time` | `false` (deferred until multi-hour clock-stability measurements) |
| `feed_waits_for_a_snapshot` | `true` (initial snapshot + periodic minute book images) |
| `caps_book_depth` | `false` |
| `trades_lead_the_book` | `false` |
| Quantity units | Outcome shares (base units; `BASE_UNIT_VENUES`) |

::: warning Watch out
- **Protocol enforcement:** Predict.fun is migrating markets from `LEGACY` (CTF exchange) to `PREDICT` (Predict Protocol). Startup resolution fetches `GET /v1/categories/{slug}` for every market's `categorySlug` and strictly accepts only `protocol == "PREDICT"`, failing with an explicit error on `LEGACY` or missing/unknown protocols.
- **Required `permessage-deflate`:** Without RFC 7692 `permessage-deflate`, Predict.fun returns a `compression_required` notice and will refuse uncompressed connections from `2027-12-14T14:00:00Z`. With context takeover enabled, repeated orderbook snapshots compress from ~1,852 B to ~112 B (~16.6× / 94.0% reduction; see benchmark below).
- **Single-topic `subscribe` quirk:** Sending multiple topics in one `params` array silently drops topics after `params[0]` for both `subscribe` and `unsubscribe`. `predict_recorder` sends one `subscribe`/`unsubscribe` request per market topic.
- **No public trade size stream:** `predictOrderbook/{marketId}` carries `lastOrderSettled` (`id`, `price`, `side`, `outcome`, `kind`) with no quantity and on-chain settlement lag. The recorder archives these metadata fields on book rows without fabricating trade prints.
:::

## How the Feed Works

### Instruments

Each host lists native market IDs (`{"market_id": 5329869}`) in `MARKET_DATA_RECORDED_INSTRUMENTS`. At startup, `monte_venues::predict::fetch_definitions` queries `GET /v1/markets/{market_id}` and `GET /v1/categories/{categorySlug}` (sending `x-api-key` when `PREDICT_API_KEY` is set), enforces `protocol == "PREDICT"`, and names the primary outcome (`indexSet == 1`, e.g., `Up` or `Yes`) as `PREDICT.<SLUG>_<OUTCOME>_<HASH8>`, where `<HASH8>` is the first 8 uppercase hex characters of `SHA-256(token_id)` (required `positionId` on `PREDICT` protocol markets).

### Book

Every `predictOrderbook/{marketId}` frame contains the complete aggregated order book priced in USDT per share `(0, 1)` for the primary outcome (`indexSet == 1`). `predict_recorder` keeps a `LocalBook` per market:

- First book message: archives and publishes a `Snapshot` event.
- Subsequent book messages: drops strictly older `updateTimestampMs`, diffs against `LocalBook` (emitting level removals before additions so price shifts across a shared tick never transiently lock or cross), and archives/publishes an `L2Update` event when levels changed.
- Every minute (`IMAGE_TICK`): writes a synthetic full-book `Snapshot` (`timestampNs == receivedTimestampNs`) so historical replay (`seeds_from_snapshot: true`) seeds within one minute of any `start_ts`.

### Trades and Book Alignment

Predict.fun's public WebSocket has no standalone public trade stream with sizes. `SourceExchange::trades_lead_the_book` is `false`.

### Clock and Latency

`predict_recorder` connects through `deflate_websocket::connect_deflate_websocket`, which wraps `ReadStamped<TcpStream>` beneath `tokio-rustls` TLS and RFC 7692 DEFLATE inflation. Every frame decoded from one TCP read shares that read's `receivedTimestampNs` and batches through `ReadyFrames` and `LiveBatcher`.

Live probe from Tokyo (`monte-tokyo`, 2026-12-19, 348 messages on BTC 5m): `received_ms - updateTimestampMs` was min 11 ms, p50 46 ms, p95 84 ms, max 205 ms.

## Gaps and Validity

The server sends `{"type":"M","topic":"heartbeat","data":<ts_ms>}` every 15 seconds; `predict_recorder` echoes `{"method":"heartbeat","data":<ts_ms>}` immediately. Any WebSocket close, Close frame, failed subscribe ack, or silence timeout (`DEFAULT_SILENCE_LIMIT`) exits with an error and finalizes all open segments.

## Recording and Development

Environment variables:

- `MARKET_DATA_SEGMENT_SPOOL` (required; use `none` for local/test runs)
- `MARKET_DATA_RECORDED_INSTRUMENTS` (required; JSON with `{"instruments": [{"market_id": ...}]}`)
- `PREDICT_REST_URL` (default `https://api.predict.fun`)
- `PREDICT_WS_URL` (default `wss://ws.predict.fun/ws`)
- `PREDICT_API_KEY` (optional; sent as `x-api-key` on REST and WS requests)
- `MARKET_DATA_ROOT`, `SEGMENT_SECONDS` (`900` in production), `RUN_SECONDS`, `AVRO_CODEC`

Output layout:

```text
$MARKET_DATA_ROOT/predict/events/<market_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

```json
{
  "name": "predict",
  "binary": "predict_recorder",
  "instruments": [
    { "market_id": 5418966, "comment": "ETH Up or Down 1h" }
  ]
}
```

::: details Profiling and live WebSocket benchmark (2026-12-19)
Measured from Tokyo (`monte-tokyo`, Linux x86_64) on live Predict.fun BTC 5m markets:

**Live WebSocket compression and latency** (`btc-updown-5m-1797702000`, market `5332665`, 30 s, 599 orderbook frames, `19.97 msg/s`, avg `98.9` levels/frame):

| Metric | Value |
| --- | --- |
| Wire bytes (with `permessage-deflate` context takeover) | `111.6 B` avg (`66,822 B` total) |
| Inflated JSON bytes | `1,852.4 B` avg (`1,109,610 B` total) |
| Compression ratio | `16.61×` (`94.0%` reduction) |
| `rx_ms - updateTimestampMs` min / p50 / p90 / p95 / p99 / max | `18.9` / `55.6` / `82.3` / `90.9` / `119.1` / `244.3 ms` |

**Live frame parser spot-check** (302 consecutive captured frames × 50 iterations = 15,100 frames, release build, reusable 16 KiB `inflate_scratch` + single-pass `Vec<Level>` deserialization):

| Stage | Cost per frame |
| --- | ---: |
| `DeflateWebSocket::inflate_payload` | `~10.7 µs` |
| `predict::parse::parse_frame` | `~29.0 µs` |
| Full pipeline (`inflate` + UTF-8 + `parse_frame` + `LocalBook::diff_and_reset`) | `~55.2 µs` |

**5-minute `signal_sampling` replay profile** (`PREDICT.BTC-UPDOWN-5M-1797702300_UP_E77171BD`, `2026-12-19T17:45:00Z–17:50:00Z`, `4,913` packets, `4,942` updates, `299` 1-second `ClockSampler` rows, invoking `Midpoint`, `Microprice(exclude_own_orders=True)`, `TopOfBookImbalanceFitSignal`, `PriceForNotionalFitSignal(notional=100, max_depth_bps=25)`, `PassiveOFIImpulse`, `TradeFlowImbalanceFitSignal(half_life=100)`, and `EventWeightedEMATradePriceFitSignal(length=10)`):

| Measurement | Result |
| --- | --- |
| Plain release wall-clock (10 warmed runs) | `52.83 ms` median (`50.43–55.41 ms`) |
| Callgrind instruction count (`CARGO_PROFILE_RELEASE_DEBUG=true`, no `--features profiling`) | `89,200,908 Ir` (`~18.1k Ir/packet`) |
| Callgrind inclusive breakdown | `Segments::rows_with` / `avro_decode` `23.45M Ir` (`26.3%`: `zstd` `11.14M` / `12.5%`, fast `LevelArchivePlan::decode` `8.99M` / `10.1%`); `collect_packets` `6.26M Ir` (`7.0%`); `Feed::apply_multi_level_book_update_uncrossed` `10.46M Ir` (`11.7%`); signal graph + CSV remainder (`~27.8%`) |
| `MONTE_PROFILE=1` (`--features profiling`) | `avro_read=15.937 ms`, `packet_normalize=9.196 ms`, `replay_load_total=18.539 ms`, `feed_apply=5.521 ms` (`1.12 µs/upd`), `feed_mutate=4.998 ms` (`1.01 µs/upd`), `signal_graph_book=20.308 ms` (`4.11 µs/upd`), `csv_total=0.494 ms` |
:::
