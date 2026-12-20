# Predict.fun Order Entry

Live trading on Predict.fun (`PREDICT` protocol V2) binary prediction-market outcome tokens on BNB Smart Chain using native EIP-712 order signing (EOA or ZeroDev Kernel v0.3.1 smart wallet) over REST V2 with real-time order and settlement updates over the RFC 7692 `permessage-deflate` Private WebSocket, and no gas on order placement or cancellation. Each instrument is a binary outcome share priced in `(0, 1)` USDT (`10^18` wei precision), with 0 bps maker fees and per-market taker fees.

| | |
| --- | --- |
| **Products & IDs** | Binary prediction-market outcome tokens (`PREDICT.<SLUG>_<OUTCOME>_<HASH8>`, `market_id: <u64>`) |
| **Transport** | REST V2 (`POST /v2/orders`, `POST /v2/orders/remove`, `POST /v2/orders/remove-by-hash`) + Private WS (`wss://ws.predict.fun/ws`, RFC 7692 `permessage-deflate`, single topic `predictWalletEvents/<JWT>`; `predict-oe` worker) |
| **Auth & gas** | EVM private key (`private_key_env`, EIP-712 + `/v1/auth` JWT with proactive ~20 h renewal & reactive 401 refresh) + Mainnet `x-api-key` (`api_key_env`; omitted on Testnet) · no gas for CLOB orders |
| **Order types** | Limit `Gtc` (`GTD`), post-only (`isPostOnly: true`, GTD only), `Ioc` (`IOC`) (`post_only` not required) |
| **Client order IDs** | No (`POST /v2/orders` returns venue-assigned `orderId` alongside deterministic EIP-712 `orderHash`) |
| **Native modify** | No (`price_change_mode: modify` refused; repricing uses cancel + submit) |
| **Fills** | Private WS two-step settlement (`orderTransactionSubmitted` -> `orderTransactionSuccess` / `orderTransactionFailed`) with exact 1e18-wei `fill.*` and `fee.amountWei`, deduplicated against REST `GET /v2/account/activity?eventTypes=MATCH_SUCCESS` |
| **Fees** | Reported per fill via `fee.amountWei` (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot outcome shares: starting position is outcome share balance (`GET /v1/positions`) minus `target_base_quantity`; optional BSC JSON-RPC `ERC20.balanceOf` for USDT collateral telemetry |
| **Startup** | Verifies `protocol == "PREDICT"`, instrument ID, and `tick_size` via `/v1/markets/{market_id}` and `/v1/categories/{slug}`; cancels own-market open orders via `/v2/orders/remove`; resting orders in another market stop startup |
| **Shutdown** | Queries `GET /v2/orders?status=OPEN&marketId=...` and cancels all resting orders via batched `POST /v2/orders/remove` (`<= 100`/call) + `/remove-by-hash`; waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | None (server sends 15 s WS `heartbeat` frames which the worker echoes; silent WS triggers disconnect recovery + cancel) |
| **Reconnect & recovery** | Rejects submits while recovering; cancels own-market open orders, reconciles tracked open orders and ambiguous submits via `GET /v2/orders/{hash}`, reconciles `MATCH_SUCCESS` fills, verifies `GET /v1/positions` share balance, then reconnects Private WS |
| **Market data** | [Predict.fun Market Data](../market-data/predict.md) |

::: warning Watch out
- **Strict `PREDICT` protocol V2 only (`LEGACY` refused):** Predict.fun migrated from `LEGACY` CTF contracts to `PREDICT` protocol V2 (`POST /v2/orders`). Startup fetches `GET /v1/categories/{slug}` and refuses any market whose `protocol != "PREDICT"`. Under `PREDICT`, a single `Exchange` verifying contract handles standard, `isNegRisk`, and `isYieldBearing` markets per chain (`0x00000000009b45227835cf7dFfe6385d4EE937CC` on BNB Mainnet 56; `0x888888aE7C528E2Cff3118c9035AF526829Ddb5D` on Testnet 97).
- **No native modify or server cancel-all:** Predict has no native modify endpoint (`modify: Unsupported`) and no single server-side cancel-all endpoint (`cancel_all: false`). Use `price_change_mode: "cancel_then_submit"` on Quoters; shutdown and recovery cancel open orders via `POST /v2/orders/remove` in chunks of up to 100 IDs.
- **Strict 1e18-wei order rules:** Prices must lie in `(0, 1)` on the `10^-decimalPrecision` tick grid; quantities size on the `0.01`-share lot grid; Bids require `notional >= 1.0 USDT` and exact `(price_wei * shares_wei) % 10^18 == 0` for GTD; GTD Asks require `>= 1.0` share (IOC/FOK Asks `>= 0.01` share); expiration must lie in `[now + 120 s, now + 30 d]`.
- **Two-step on-chain settlement:** `orderTransactionSubmitted` is provisional and can revert (`orderTransactionFailed`). Fills are only accounted when `orderTransactionSuccess` (or REST `MATCH_SUCCESS`) confirms exact 1e18-wei `fill.*` and `fee.amountWei` amounts.
- **Testnet `x-api-key` rule:** Mainnet (`https://api.predict.fun`) requires `x-api-key` on REST and WS; Testnet (`https://api-testnet.predict.fun`) is public and must omit `x-api-key` (the adapter handles this automatically from `network`).
- **RFC 7692 `permessage-deflate` & single-topic WS:** Predict's WebSocket requires `permessage-deflate` compression (`crates/venues/src/deflate_websocket/`), accepts one topic per `subscribe` (`predictWalletEvents/<JWT>`), and sends 15 s `heartbeat` frames that must be echoed immediately.
:::

## Orders

- **Submission (`POST /v2/orders`):** Every order is locally validated against tick alignment, `0.01`-share grid, exact `10^18` divisibility, and minimum notional/size before signing (local failures return `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, or `InvalidOrder` with default timing). Signed orders use the 8-field `PREDICT` V2 EIP-712 `Order` struct (`salt, maker, positionId, makerAmount, takerAmount, side, expiration, builder`). When `builder_code` is zero (`0x00..00`), `builder` is omitted from the JSON wire payload per Predict's `order-signing` spec while still signed into EIP-712. For `GTD`, `isPostOnly` is included and `slippageBps` / `isMinAmountOut` / `reservedBalancePolicy` are omitted; for `IOC` / `FOK`, `isPostOnly` is omitted and `slippageBps: 0` / `isMinAmountOut: false` are sent.
- **Wallet signing modes:**
  - `eoa` (default): 65-byte ECDSA `r || s || v` (`v ∈ {27, 28}`) signed directly over the EIP-712 order digest (and EIP-191 `personal_sign` for `/v1/auth`).
  - `predict_account`: 86-byte ZeroDev Kernel v0.3.1 EIP-1271 signature `0x01 || ECDSA_VALIDATOR(20B) || sig65` over `personal_sign(keccak256(0x1901 || kernel_domain_sep || keccak256(KERNEL_TYPEHASH || hash)))`.
- **Cancellation (`POST /v2/orders/remove` and `/remove-by-hash`):** Cancels address the venue `orderId` (or `orderHash` if not yet acked) in batches of up to 100. `removed` emits `CancelAccepted`; `pending` waits for WS `orderCancelled`; `noop` emits `OrderAlreadyFilled` or `OrderNotLive`; `rejected` emits `OrderNotLive` so the strategy can retry after any removal-lock window.
- **Size rules (live and simulation):** `size_units = 100.0` (`0.01`-share lots), `min_quantity = 1.0`, `min_notional = 1.0` USDT in both `crates/runtime/src/order_rules.rs` and `crates/market_data/src/replay/size_rules.rs`.

## Fills and Fees

- **Fills:** Confirmed fills arrive via `predictWalletEvents/<JWT>` `orderTransactionSuccess` events and are reconciled on reconnect from `GET /v2/account/activity?eventTypes=MATCH_SUCCESS`. WS events parse exact 1e18-wei `fill.executedSizeWei`, `fill.executedPriceWei` (falling back to `executedValueWei / executedSizeWei`), top-level `isMaker`, and `fee.amountWei`; REST `MATCH_SUCCESS` activity parses exact wei `amount`, `price`, and `fee` (USDT wei) — approximate `details.*` display strings are never used. Fills are deduplicated per order across WS (`settlementId`) and REST (`transactionHash`).
- **Fees:** Maker orders pay 0 bps; taker orders pay market-specific fees reported per fill in `fee.amountWei` (`COLLATERAL` USDT or `SHARES` converted at fill price). Because `fills_report_fees: true`, `maker_fee_bps` and `taker_fee_bps` are forbidden in live `runtime.json` (while offline simulations specify `fees_bps` explicitly because `default_fee_bps` returns `None`).

## Position and Margin

- Predict outcome tokens trade as spot shares against USDT collateral on BNB Smart Chain.
- Startup reads outcome share holdings from `GET /v1/positions` (always index `0` of `read_predict_wallet_balances`) and sets the strategy's starting position to `shares - target_base_quantity`.
- When `rpc_url` is configured, wallet telemetry also queries ERC-20 `USDT.balanceOf(maker)` via BSC JSON-RPC (index `1`).

## Startup and Shutdown

- **Startup:**
  1. Claims wallet locks on the EOA signing address, Predict Account address (if distinct), and Mainnet API key fingerprint.
  2. Fetches `GET /v1/markets/{market_id}` and `GET /v1/categories/{slug}`, strictly enforcing `protocol == "PREDICT"`, matching `instrument`, and matching `tick_size`.
  3. Authenticates via `GET /v1/auth/message` -> sign -> `POST /v1/auth` (JWT stored in `Zeroizing<String>`).
  4. Runs `cancel_resting_at_startup`: cancels all own-market open orders via `POST /v2/orders/remove`, confirms empty, and refuses startup if any order rests in another market.
  5. Seeds existing `MATCH_SUCCESS` activity IDs so historical fills are never misread on reconnect, reads starting share balance from `GET /v1/positions`, and opens the `permessage-deflate` Private WS.
- **Shutdown:** Cancels all remaining open orders on the market (`GET /v2/orders?status=OPEN&marketId=...` + batched `/v2/orders/remove` and `/remove-by-hash`) and drains all untimed request timestamps before exiting.

## Failures and Recovery

| Failure | Adapter behavior |
| --- | --- |
| Local tick / size / notional / expiration violation | Refused locally as `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, or `InvalidOrder`; timed with default `UntimedRequests::not_sent` |
| HTTP 400 / 422 / 429 on `POST /v2/orders` | Definitive reject classified into `PostOnlyWouldCross`, `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, `RateLimited`, `InvalidOrder`, or `VenueError` |
| HTTP 401 (JWT expired) | Transparently re-authenticates once via `/v1/auth/message` -> `/v1/auth` and retries |
| Proactive JWT expiry (~20 h) | Worker timer refreshes JWT without blocking the strategy thread and reconnects Private WS on the fresh topic |
| HTTP 5xx or transport timeout on `POST /v2/orders` | Triggers disconnect recovery; resolves exact outcome via `GET /v2/orders/{hash}` (404 -> `NotSent`, open -> cancel, filled -> reconcile via `MATCH_SUCCESS`) |
| `system` reconnect notice, WS close, or 45 s silence | Cancels own-market open orders, reconciles every open order (`GET /v2/orders/{hash}`) and fill (`GET /v2/account/activity`), waits for pending settlements, checks `GET /v1/positions` balance, then opens a fresh Private WS |
| Fill for unknown order or unexplained position balance drift | **Fatal** — latches venue unhealthy, cancels all open orders on the market, and stops the strategy |

## Timestamps

- `send_start_ts` and `send_done_ts` bracket the HTTP request (`POST /v2/orders`, `POST /v2/orders/remove`, `POST /v2/orders/remove-by-hash`) strictly after local validation and EIP-712 signing. Requests that are not sent (local checks, unsupported modify, drops during recovery/fatal) receive default timing via `UntimedRequests::not_sent`.
- `answer_observed_ts` is stamped when the `predict-oe` worker receives each REST reply or Private WS frame.
- `venue_ts` maps `timestampMs` / `timestamp` / `createdAt` from Private WS wallet events and REST `MATCH_SUCCESS` activity (never populated from local clocks).

## Configuration

```json
{
  "venue": {
    "type": "Predict",
    "instrument": "PREDICT.BTC-UPDOWN-5M-1797694200_UP_F5EC945B",
    "market_id": 5330286,
    "tick_size": 0.01,
    "network": "mainnet",
    "wallet_type": "eoa",
    "target_base_quantity": 0.0,
    "rpc_url": "https://bsc-dataseed.bnbchain.org/",
    "shutdown_grace_secs": 10
  }
}
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `instrument` | yes | — | `PREDICT.<SLUG>_<OUTCOME>_<HASH8>` instrument ID |
| `market_id` | yes | — | Positive numeric Predict.fun market ID |
| `tick_size` | yes | — | Price tick (`10^-decimalPrecision`), verified against live market at startup |
| `target_base_quantity` | yes (live) | — | Neutral outcome-share balance held when flat |
| `network` | no | `"mainnet"` | `"mainnet"` (BNB Chain 56) or `"testnet"` (97, omits `x-api-key`) |
| `wallet_type` | no | `"eoa"` | `"eoa"` (65-byte ECDSA) or `"predict_account"` (86-byte Kernel v0.3.1 EIP-1271) |
| `predict_account_address` | when `predict_account` | `null` | `0x` + 40-hex Predict Account smart-wallet address |
| `builder_code` | no | `0x00..00` | Optional `0x` + 64-hex `bytes32` builder attribution code |
| `rpc_url` | no | `null` | Optional BSC JSON-RPC URL (`http://` or `https://`) for USDT balance telemetry |
| `api_key_env` | no | `"PREDICT_API_KEY"` | Env var holding Mainnet `x-api-key` (unused on Testnet) |
| `private_key_env` | no | `"STRATEGY_PRIVATE_KEY"` | Env var holding the EVM signing private key |
| `shutdown_grace_secs` | no | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` / `max_order_quote_notional` | no | `null` | Optional pre-trade order size / notional guards |

| Secret / Env | Required | Notes |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` (or `private_key_env`) | yes | 32-byte EVM private key for EIP-712 order signing and `/v1/auth` JWT login |
| `PREDICT_API_KEY` (or `api_key_env`) | Mainnet only | Sent in `x-api-key` on Mainnet REST and WS; omitted on Testnet |

## Implementation Notes

::: details EIP-712 & Kernel v0.3.1 signing verification
- Static domain separators (`predict.fun Exchange` v1 and `Kernel` v0.3.1) and the EIP-55 checksummed maker address are computed once in `PredictSigner::new` and cached.
- Golden vectors generated from official `predict-sdk == 0.1.8` (`crates/venues/tests/vectors/gen_predict_signing_vectors.py` -> `predict_signing_vectors.json`) verify byte-for-byte identity across Mainnet (56), Testnet (97), EOA, Predict Account (Kernel v0.3.1), Buy/Sell, standard/`isNegRisk`/`isYieldBearing` markets, 256-bit `positionId`, zero/non-zero `builder`, and `/v1/auth` signatures (`crates/venues/tests/predict_signing_vectors.rs`).
:::

::: details Local hot-path microbenchmark (Phase 1B-1)
Measured on `monte-tokyo` (2 vCPU x86_64 Linux, `--release`, `crates/venues/tests/predict_hotpath_bench.rs`):
- **EOA submit** (quantize + EIP-712 hash + secp256k1 sign + typed JSON serialize): **`47.29 us/op`** (10,000 iterations)
- **Predict Account (Kernel v0.3.1) submit**: **`48.45 us/op`** (10,000 iterations; `+1.16 us` over EOA with cached domain separators)
- **Cancel (`POST /v2/orders/remove`) typed JSON encode**: **`0.081 us/op`** (100,000 iterations)
- **Callgrind (`Ir`, 1,000 each):** `798,863,772 Ir` total (~`399 kIr` per signed submit): ~86% `libsecp256k1`, 8.5% `keccak::keccak_p`, 1.6% `serde_json::ser::format_escaped_str`, 0.64% `encode_hex_prefixed`, 0.36% `malloc`/`free`. Zero `serde_json::Value` allocations and zero domain-separator recomputation on the hot path.
:::

::: details Verification status (Phase 1B-1 & 1B-2 completed)
- **Phase 1B-1 (completed):** Byte-for-byte SDK golden signing vectors, full Fake HTTP + RFC 7692 `permessage-deflate` WS lifecycle test suite (`crates/venues/src/predict/order_entry_tests/`), `every_request_is_timed_sent_or_not`, hot-path wall-clock & callgrind profiling, and offline Quoter simulation regression fixture (`tests/fixtures/simulations/predict_btcupdown5m_up_2026-12-19/`).
- **Phase 1B-2 (completed 2026-12-20, BNB Testnet Chain ID 97):** Live end-to-end verification on `monte-tokyo` against `https://api-testnet.predict.fun` + `wss://ws-testnet.predict.fun/ws` (`permessage-deflate`) + BSC Testnet JSON-RPC (`https://bsc-testnet-dataseed.bnbchain.org`) using EOA wallet `0xA028A7cB4df7270A5EA1e10725049934bCC75558` on active `PREDICT` market `5196972` (`PREDICT.QA-V2BE-NR-6CD8A3_YES_0DE30D27`, `isNegRisk: true`, `decimalPrecision: 2`, `feeRateBps: 150`, `feeExponent: 2`; market `5423854` had already settled `RESOLVED`/`CLOSED`).
  - **Approvals & live bugs fixed from Testnet:** Confirmed V2 `PREDICT` orders require ERC-20 `USDT.approve(V2_EXCHANGE 0x888888aE7C528E2Cff3118c9035AF526829Ddb5D, MAX)` (tx `0x60db5c58...`) and `Position(0x888888679f1b49EfB69977d4B8a10a488F006086).setApprovalForAll(V2_EXCHANGE, true)` (tx `0x1d61f237...`). Live testing caught and fixed two production bugs: (1) `GET /v2/account/activity?occurredAfter=...` requires a Unix timestamp in milliseconds (`integer_int64 >= 1_000_000_000_000`) rather than RFC3339 (`rest/mod.rs`); (2) live `create_order_insufficient_collateral_allowance` and `create_order_insufficient_shares_balance` errors must map to `RejectReason::VenueError` rather than `RejectReason::InvalidOrder` (`rest/wire.rs`).
  - **Lifecycle verified:** `resting_at_startup` auto-cancel (1 pre-existing order `17038032188763220` cancelled before session start); far-from-touch limit place -> `GET /v2/orders?status=OPEN` & `GET /v2/orders/{hash}` query -> cancel (10 debug + 15 release cycles); live rejects (`create_order_insufficient_collateral_allowance` & `create_order_insufficient_shares_balance` -> `RejectReason::VenueError`, post-only cross -> HTTP 201 `Accepted` + async WS `orderNotAccepted` -> `Expired` in `34.18 ms`, local `BelowMinimumValue` & `InvalidPrice`); small crossing buy fill (`2.0` YES @ `0.50`, `orderId: 17038032188763232`, `txHash: 0xca48346d...`, exact taker fee `0.001875 USDT` = `1875000000000000 wei`) reconciled to the last `1e-6` across Private WS `orderTransactionSuccess`, `GET /v2/account/activity?eventTypes=MATCH_SUCCESS`, `GET /v1/positions` (`2.000000` YES), BSC RPC `Position.balanceOf` (`2.000000` YES, confirming single V2 `Position` contract works on `isNegRisk: true`), and `USDT.balanceOf` (`300.000000 -> 298.998125 USDT`); post-fill simulated WS disconnect/reconnect recovery (`6s` WS silence -> cancel resting bid + reconcile non-zero position + reconnect WS + resume submit/cancel); graceful shutdown cancel-all (2 resting bids cancelled on exit, final `GET /v2/orders?status=OPEN` across all markets = `0`).

| Operation (`--release`, `monte-tokyo` -> BNB Testnet) | Hop | N | Min | p50 | p99 | Max |
| --- | --- | --- | --- | --- | --- | --- |
| **Submit (`POST /v2/orders`)** | `action_enqueue_ts -> send_start_ts` | 17 | `164.3 us` | `231.7 us` | `1.94 ms` | `2.25 ms` |
| **Submit (`POST /v2/orders`)** | `send_start_ts -> send_done_ts` | 17 | `130.59 ms` | `199.19 ms` | `286.09 ms` | `290.43 ms` |
| **Submit (`POST /v2/orders`)** | `send_done_ts -> answer_observed_ts` | 17 | `15.6 us` | `17.5 us` | `42.1 us` | `45.5 us` |
| **Submit (end-to-end ack)** | `action_enqueue_ts -> answer_observed_ts` | 17 | `130.92 ms` | `199.55 ms` | `286.36 ms` | `290.70 ms` |
| **Cancel (`POST /v2/orders/remove`)** | `action_enqueue_ts -> send_start_ts` | 15 | `94.7 us` | `167.3 us` | `274.8 us` | `282.7 us` |
| **Cancel (`POST /v2/orders/remove`)** | `send_start_ts -> send_done_ts` | 15 | `120.43 ms` | `136.87 ms` | `276.74 ms` | `290.23 ms` |
| **Cancel (`POST /v2/orders/remove`)** | `send_done_ts -> answer_observed_ts` | 15 | `12.6 us` | `15.5 us` | `31.4 us` | `33.3 us` |
| **Cancel (end-to-end ack)** | `action_enqueue_ts -> answer_observed_ts` | 15 | `120.55 ms` | `136.98 ms` | `276.96 ms` | `290.46 ms` |
| **Local reject (not sent)** | `action_enqueue_ts -> answer_observed_ts` | 1 | `102.9 us` | `102.9 us` | `102.9 us` | `102.9 us` |
| **Async WS Post-Only cross** | `send_done_ts -> Expired answer_observed_ts` | 1 | `34.18 ms` | `34.18 ms` | `34.18 ms` | `34.18 ms` |
| **Async WS on-chain fill settlement** | `send_done_ts -> Filled answer_observed_ts` | 1 | `2,237.30 ms` | `2,237.30 ms` | `2,237.30 ms` | `2,237.30 ms` |
:::
