---
trigger: model_decision
description: Engineering constraints and protocol rules for integrating predict.fun BTC/ETH 5m/15m markets into monad-xyz/monte and its Extension Repo.
---

# monad-xyz/monte × predict.fun Engineering Rules

## Repository Boundaries
- Keep upstream `AGENTS.md` unmodified to preserve clean rebases against `upstream` (`monad-xyz/monte`).
- Put built-in Predict.fun venue, recorder, replay, config, simulator, and runtime wiring in `~/work/monte`.
- Put private Signals, Python strategy configs, fitting scripts, and 5m/15m Rollover orchestration in `~/work/monte-predict-ext` (Extension Repo).
- Follow `docs/checklists/new-market-data-source.md` and `docs/checklists/new-trading-venue.md` before adding market data or order-entry code.

## Predict.fun Protocol & Adapter Hard Rules
- Networks: BNB Chain Mainnet (`chain_id = 56`, REST `https://api.predict.fun`, WS `wss://ws.predict.fun/ws`, requires `x-api-key`) and Testnet (`chain_id = 97`, REST `https://api-testnet.predict.fun`, WS `wss://ws-testnet.predict.fun/ws`).
- Auth: REST `/v1` handles market/account metadata and `/v1/auth/message` -> `/v1/auth` JWT flow; `/v2/orders` handles PREDICT protocol order entry and queries. Never block the order hot path on JWT refresh.
- Dual protocol guard: Always inspect `protocol` from `GET /v1/categories/{slug}`. Phase 1 supports `PREDICT` (`positionId`, `price`, `POST /v2/orders`) exclusively and MUST explicitly fail/reject `LEGACY` markets rather than silently falling back.
- Signing & dependencies: Reuse `crates/venues/src/evm/` (`secp256k1` + `sha3` + `zeroize`) with precomputed EIP-712 domain separators (handling normal, `isNegRisk`, and `isYieldBearing` contracts). Do NOT add `predict-fun-sdk` or `alloy` as runtime dependencies; use official Python/TS SDKs only to generate byte-for-byte golden signing vectors under `crates/venues/tests/vectors/`.
- Fixed-point units: Predict.fun prices and amounts are integer wei strings scaled by `10^18` (decimals rejected). Use integer/fixed-point arithmetic in `units.rs`; never format floats directly into signed payloads.
- WebSocket & `receive time`: Preserve `ReadStamped<TcpStream>` (`receivedTimestampNs` captured beneath TLS/WS framing, with `ReadyFrames` coalescing and `quick_ack`). Negotiate `permessage-deflate` (enabling server context takeover for ~16.6× wire reduction while honoring `server_no_context_takeover` when returned by the server) and handle 15s application-level `heartbeat` echoes.
- Recorder semantics: Write 15-minute UTC-aligned Avro segments, announce every finalized segment to `MARKET_DATA_SEGMENT_SPOOL`, and fail-fast on required WS disconnect rather than silently reconnecting inside the recorder.

## 5m/15m Rollover & Strategy Rules
- Strictly enforce one immutable `InstrumentId` per market (`PREDICT.<SLUG>_<OUTCOME>_<HASH8>`). NEVER swap `token_id`/`positionId` in-place inside `crates/venues` or `crates/execution`.
- Handle 5m/15m market rollover via pre-registered `MARKET_DATA_RECORDED_INSTRUMENTS` in the recorder and an external Rollover Orchestrator that stops/starts `monte_bot` cleanly across windows (verifying cancel-all and `wallet_lock` release).
- Near-expiry protection: Gate quotes with built-in `TimeToExpiry` + `Cond(..., Invalid())` before expiry, paired with hard execution-layer caps (`max_order_quantity`, `max_order_quote_notional`).
- Strategy progression: Start with built-in `SignalGraph` + `Quoter`/`Aggressor`; prototype complex models via Python NATS `ExternalScalar` + `envelope_archiver`; promote validated signals to Extension Repo Rust Signals. All markouts MUST use `Microprice(exclude_own_orders=true)`.

## LiveViewer i18n Rules (Phase 4)
- Cover both `crates/live_viewer/src/ui/` (strategy panel) and `apps/live-viewer/` (standalone ladder) using zero-dependency dictionary lookup without altering DOM `id`/`dataset` or backend JSON protocols.
- Never translate `VENUE.SYMBOL` identifiers, `positionId`/`token_id`, `PREDICT`/`LEGACY`, or raw schema field names.

## Verification & Security Discipline
- Never commit API keys, JWTs, private keys, or mnemonics into code, logs, configs, or test fixtures.
- Before finishing any code change, run sequentially (never concurrently):
  1. `cargo deny check advisories bans sources`
  2. `cargo test --workspace`
  3. `PYTHONPATH=src .venv/bin/python -m unittest discover -s tests`
