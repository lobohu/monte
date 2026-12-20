//! Predict.fun (`PREDICT`) market definitions: binary prediction markets traded
//! on Predict.fun's Central Limit Order Book, looked up from the Predict REST
//! API (`GET /v1/markets/{market_id}` and `GET /v1/categories/{slug}`), and the
//! instrument ID every installation gives each market.
//!
//! A host names the markets it wants by Predict.fun's native numeric market ID:
//! `{"market_id": 5329869}` (optionally alongside a human-readable `"comment"`
//! string, which recorders ignore).
//!
//! Protocol enforcement: Predict.fun is migrating from `LEGACY` (CTF exchange)
//! to `PREDICT` (Predict Protocol). Startup resolution fetches
//! `GET /v1/categories/{slug}` for every market's `categorySlug` and strictly
//! requires `protocol == "PREDICT"`; encountering `LEGACY` or any other
//! protocol value returns an explicit error.
//!
//! Naming rule:
//! `PREDICT.<SLUG>_<OUTCOME>_<HASH8>`, where:
//! - `<SLUG>` is the category/market `categorySlug` uppercased, keeping ASCII
//!   alphanumerics and dashes (collapsing repeated/edge dashes), truncated to
//!   at most 32 characters;
//! - `<OUTCOME>` is the primary outcome (`indexSet == 1`, e.g. `"Up"` or
//!   `"Yes"`) sanitized the same way and truncated to at most 12 characters;
//! - `<HASH8>` is the first 8 uppercase hex characters of `SHA-256(token_id)`
//!   where `token_id` is the primary outcome's required `positionId`.
//!
//! The uppercase hex hash suffix guarantees collision-freedom across truncated
//! slugs and guarantees no Predict symbol ends in `'P'` (so `is_perp_symbol` is
//! always `false`). Every Predict.fun order book sizes directly in outcome
//! shares (base units), so `PREDICT` is in `BASE_UNIT_VENUES`.

pub mod live;
pub mod orders;
pub mod rest;
pub mod signing;
pub mod units;

pub use live::{
    PredictBalanceClient, PredictBalanceParams, PredictLiveConfig, connect_predict_live_venue,
    read_predict_wallet_balances,
};
pub use rest::{PredictApiKey, PredictMarketInfo};
pub use signing::{PredictNetwork, PredictSigner, PredictWalletType};

#[cfg(test)]
mod order_entry_tests;
#[cfg(test)]
mod tests;

use crate::market_rest::{DistinctNames, decimal_step};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// The instrument ID prefix.
pub const VENUE: &str = "PREDICT";
/// Production Predict.fun REST API root (requires `x-api-key`).
pub const DEFAULT_REST_URL: &str = "https://api.predict.fun";
/// Predict.fun Testnet REST API root (public, no API key required).
pub const TESTNET_REST_URL: &str = "https://api-testnet.predict.fun";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

const SLUG_MAX_LEN: usize = 32;
const OUTCOME_MAX_LEN: usize = 12;
const TOKEN_HASH_HEX_LEN: usize = 8;
/// A 256-bit unsigned integer has at most 78 decimal digits.
const MAX_TOKEN_ID_LEN: usize = 80;
/// Maximum supported price decimal precision on Predict.fun.
const MAX_DECIMAL_PRECISION: u32 = 6;
/// Maximum allowed raw `categorySlug` length.
const MAX_CATEGORY_SLUG_LEN: usize = 256;
/// Maximum error response body bytes echoed into REST error strings.
const MAX_ERROR_BODY_BYTES: usize = 512;

/// Build a Predict.fun REST HTTP client with automatic redirects disabled so
/// `x-api-key` is never forwarded cross-origin on 3xx responses.
pub fn rest_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|err| format!("failed to build Predict REST client: {err}"))
}

/// Category smart-contract protocol reported by `GET /v1/categories/{slug}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PredictProtocol {
    #[serde(rename = "PREDICT")]
    Predict,
    #[serde(rename = "LEGACY")]
    Legacy,
}

impl PredictProtocol {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "PREDICT" => Ok(Self::Predict),
            "LEGACY" => Ok(Self::Legacy),
            other => Err(format!(
                "unsupported Predict category protocol {other:?} (only PREDICT is supported)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Predict => "PREDICT",
            Self::Legacy => "LEGACY",
        }
    }
}

/// A Predict.fun market as a host lists it: one entry of a Predict recorder's
/// recorded instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    /// Predict.fun native numeric market ID (used in `predictOrderbook/{market_id}`).
    pub market_id: u64,
}

/// Everything needed to read one Predict.fun market's recording, as the Predict
/// REST API described it when the market was resolved. Recorders write it into
/// each segment's header (`market_definition`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PREDICT.<SLUG>_<OUTCOME>_<HASH8>`.
    pub instrument: String,
    /// Predict.fun native numeric market ID.
    pub market_id: u64,
    /// Primary outcome (`indexSet == 1`) ERC-1155 token ID (`positionId`).
    pub token_id: String,
    /// On-chain CTF condition ID (`0x...`).
    pub condition_id: String,
    /// Category URL slug (`categorySlug`), used to look up `GET /v1/categories/{slug}`.
    pub category_slug: String,
    /// Verified category protocol (`"PREDICT"`).
    pub protocol: String,
    /// Always `"prediction"`.
    pub kind: String,
    /// Primary outcome label (`indexSet == 1`), e.g. `"Up"` or `"Yes"`.
    pub outcome: String,
    /// Quote/settlement currency (`"USDT"`).
    pub quote: String,
    /// Price decimal precision reported by the market (e.g. `2` -> `"0.01"`).
    pub decimal_precision: u32,
    /// Minimum price increment derived from `decimal_precision`.
    pub tick_size: String,
    /// Base taker fee rate in bps reported on the market.
    pub fee_rate_bps: u32,
    /// Maker fee rate in bps reported on the market.
    pub maker_fee_bps: u32,
    /// Whether the market uses a NegRisk adapter.
    pub neg_risk: bool,
    /// Whether collateral in the market is yield-bearing.
    pub yield_bearing: bool,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// Whether `token_id` is a valid Predict outcome token ID: non-empty ASCII
/// digits within 256-bit width.
pub fn is_valid_token_id(token_id: &str) -> bool {
    !token_id.is_empty()
        && token_id.len() <= MAX_TOKEN_ID_LEN
        && token_id.bytes().all(|byte| byte.is_ascii_digit())
}

/// Short uppercase hex prefix of `SHA-256(token_id)`.
pub fn token_id_hash8(token_id: &str) -> String {
    let digest = Sha256::digest(token_id.as_bytes());
    let mut out = String::with_capacity(TOKEN_HASH_HEX_LEN);
    for byte in &digest[..TOKEN_HASH_HEX_LEN / 2] {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02X}");
    }
    out
}

fn sanitize_part(raw: &str, max_len: usize, field: &str) -> Result<String, String> {
    let mut out = String::with_capacity(raw.len().min(max_len));
    let mut pending_dash = false;
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() {
            if pending_dash && !out.is_empty() {
                if out.len() + 1 >= max_len {
                    break;
                }
                out.push('-');
            }
            pending_dash = false;
            if out.len() >= max_len {
                break;
            }
            out.push((byte as char).to_ascii_uppercase());
        } else if byte == b'-' || byte == b' ' || byte == b'_' {
            pending_dash = true;
        }
    }
    if out.is_empty() {
        return Err(format!(
            "Predict {field} {raw:?} has no ASCII letters or digits"
        ));
    }
    Ok(out)
}

/// The deterministic instrument ID the naming rule gives a Predict market:
/// `PREDICT.<SLUG>_<OUTCOME>_<HASH8>`.
pub fn instrument_id(category_slug: &str, outcome: &str, token_id: &str) -> Result<String, String> {
    if !is_valid_token_id(token_id) {
        return Err(format!(
            "Predict token_id {token_id:?} must be 1..={MAX_TOKEN_ID_LEN} ASCII digits"
        ));
    }
    let slug = sanitize_part(category_slug, SLUG_MAX_LEN, "category_slug")?;
    let outcome = sanitize_part(outcome, OUTCOME_MAX_LEN, "outcome")?;
    let hash = token_id_hash8(token_id);
    Ok(format!("{VENUE}.{slug}_{outcome}_{hash}"))
}

/// Standard Predict.fun REST response wrapper `{ "success": true, "data": ... }`.
#[derive(Clone, Debug, Deserialize)]
struct ApiEnvelope<T> {
    #[serde(default)]
    success: bool,
    data: Option<T>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

/// One outcome entry in `GET /v1/markets/{market_id}`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiOutcome {
    pub index_set: u32,
    pub name: String,
    #[serde(default)]
    pub on_chain_id: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
}

fn deserialize_null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Subset of `GET /v1/markets/{market_id}` needed for market resolution.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMarket {
    pub id: u64,
    pub category_slug: String,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub condition_id: String,
    pub decimal_precision: u32,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub fee_rate_bps: u32,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub maker_fee_bps: u32,
    #[serde(default)]
    pub is_neg_risk: Option<bool>,
    #[serde(default)]
    pub is_yield_bearing: Option<bool>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub trading_status: Option<String>,
    #[serde(default)]
    pub resolved_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub outcomes: Vec<ApiOutcome>,
}

/// Subset of `GET /v1/categories/{slug}` needed for protocol enforcement and
/// market resolution.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiCategory {
    pub slug: String,
    /// Protocol identifier: `"PREDICT"` or `"LEGACY"`.
    #[serde(default)]
    pub protocol: Option<String>,
    #[serde(default)]
    pub is_neg_risk: Option<bool>,
    #[serde(default)]
    pub is_yield_bearing: Option<bool>,
}

/// Strict allowlist for `categorySlug` interpolated into `/v1/categories/{slug}`.
pub(crate) fn is_valid_category_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug.len() <= MAX_CATEGORY_SLUG_LEN
        && slug
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Validate a Predict market ID fits Avro `long` (`1..=i64::MAX`).
pub fn validate_market_id(market_id: u64) -> Result<(), String> {
    if market_id == 0 {
        return Err("Predict market_id must be a positive integer".to_string());
    }
    if market_id > i64::MAX as u64 {
        return Err(format!(
            "Predict market_id {market_id} exceeds i64::MAX ({})",
            i64::MAX
        ));
    }
    Ok(())
}

fn validate_protocol(category: &ApiCategory, market_id: u64) -> Result<PredictProtocol, String> {
    let raw = category.protocol.as_deref().ok_or_else(|| {
        format!(
            "Predict category {:?} (market {market_id}) is missing required protocol field; only PREDICT protocol is supported",
            category.slug
        )
    })?;
    let protocol = PredictProtocol::parse(raw).map_err(|err| {
        format!(
            "Predict category {:?} (market {market_id}): {err}",
            category.slug
        )
    })?;
    match protocol {
        PredictProtocol::Predict => Ok(protocol),
        PredictProtocol::Legacy => Err(format!(
            "Predict category {:?} (market {market_id}) uses unsupported protocol LEGACY; only PREDICT protocol is supported",
            category.slug
        )),
    }
}

fn resolve_consistent_flag(
    field: &str,
    market_id: u64,
    category_slug: &str,
    category_val: Option<bool>,
    market_val: Option<bool>,
) -> Result<bool, String> {
    match (category_val, market_val) {
        (Some(c), Some(m)) if c != m => Err(format!(
            "Predict market {market_id} ({category_slug}) has conflicting {field}: category={c} vs market={m}"
        )),
        (Some(v), _) | (None, Some(v)) => Ok(v),
        (None, None) => Ok(false),
    }
}

async fn read_body_bounded(
    mut response: reqwest::Response,
    max_bytes: usize,
    strict: bool,
) -> Result<String, String> {
    let mut buf = Vec::with_capacity(max_bytes.min(4096));
    while let Some(chunk) = response.chunk().await.map_err(|e| e.to_string())? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            if strict {
                return Err(format!("response body exceeded {max_bytes}-byte safety limit"));
            }
            let remaining = max_bytes.saturating_sub(buf.len());
            buf.extend_from_slice(&chunk[..remaining]);
            break;
        }
        buf.extend_from_slice(&chunk);
    }
    if strict {
        String::from_utf8(buf).map_err(|e| format!("non-UTF-8 response body: {e}"))
    } else {
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }
}

fn truncate_error_body(body: &str) -> String {
    if body.len() <= MAX_ERROR_BODY_BYTES {
        return body.to_string();
    }
    let mut end = MAX_ERROR_BODY_BYTES;
    while end > 0 && !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... (truncated)", &body[..end])
}

/// Resolve Predict.fun market definitions from pre-fetched market and category
/// responses. Pure function shared between live startup and unit tests.
pub fn resolve_markets(
    requested: &[MarketId],
    markets_by_id: &BTreeMap<u64, ApiMarket>,
    categories_by_slug: &BTreeMap<String, ApiCategory>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Predict");
    let mut definitions = Vec::with_capacity(requested.len());

    for entry in requested {
        validate_market_id(entry.market_id)?;
        let market = markets_by_id.get(&entry.market_id).ok_or_else(|| {
            format!(
                "Predict REST API has no market metadata for market_id {}",
                entry.market_id
            )
        })?;
        if market.id != entry.market_id {
            return Err(format!(
                "Predict /v1/markets/{} returned mismatched market id {}",
                entry.market_id, market.id
            ));
        }
        let category_slug = market.category_slug.trim();
        if !is_valid_category_slug(category_slug) {
            return Err(format!(
                "Predict market {} has invalid categorySlug {:?}",
                entry.market_id, market.category_slug
            ));
        }
        if market
            .resolved_at
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || market
                .status
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case("RESOLVED"))
        {
            return Err(format!(
                "Predict market {} ({category_slug}) is already resolved",
                entry.market_id
            ));
        }
        if market
            .trading_status
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("CLOSED") || s.eq_ignore_ascii_case("RESOLVED"))
        {
            return Err(format!(
                "Predict market {} ({category_slug}) is closed for trading (tradingStatus={:?})",
                entry.market_id, market.trading_status
            ));
        }
        if market.decimal_precision == 0 || market.decimal_precision > MAX_DECIMAL_PRECISION {
            return Err(format!(
                "Predict market {} ({category_slug}) has unsupported decimalPrecision {} (expected 1..={MAX_DECIMAL_PRECISION})",
                entry.market_id, market.decimal_precision
            ));
        }
        let category = categories_by_slug.get(category_slug).ok_or_else(|| {
            format!(
                "Predict REST API has no category metadata for slug {:?} (market {})",
                category_slug, entry.market_id
            )
        })?;
        if category.slug != category_slug {
            return Err(format!(
                "Predict /v1/categories/{category_slug} returned mismatched slug {:?}",
                category.slug
            ));
        }
        // Strictly enforce PREDICT protocol; explicitly reject LEGACY.
        let protocol = validate_protocol(category, entry.market_id)?;

        let mut primary_iter = market.outcomes.iter().filter(|outcome| outcome.index_set == 1);
        let primary = primary_iter.next().ok_or_else(|| {
            format!(
                "Predict market {} ({category_slug}) has no primary outcome (indexSet == 1)",
                entry.market_id
            )
        })?;
        if primary_iter.next().is_some() {
            return Err(format!(
                "Predict market {} ({category_slug}) has duplicate primary outcomes (indexSet == 1)",
                entry.market_id
            ));
        }
        // PREDICT protocol markets always populate `positionId`; do not silently
        // fall back to `onChainId`.
        let token_id = primary
            .position_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!(
                    "Predict market {} ({category_slug}) primary outcome {:?} is missing required positionId",
                    entry.market_id, primary.name
                )
            })?;
        let condition_id = market.condition_id.trim();
        if condition_id.is_empty() {
            return Err(format!(
                "Predict market {} ({category_slug}) has empty conditionId",
                entry.market_id
            ));
        }
        let neg_risk = resolve_consistent_flag(
            "isNegRisk",
            entry.market_id,
            category_slug,
            category.is_neg_risk,
            market.is_neg_risk,
        )?;
        let yield_bearing = resolve_consistent_flag(
            "isYieldBearing",
            entry.market_id,
            category_slug,
            category.is_yield_bearing,
            market.is_yield_bearing,
        )?;
        let tick_size = decimal_step("Predict", market.decimal_precision)?;
        let instrument = instrument_id(category_slug, &primary.name, token_id)?;
        names.insert(&instrument, entry.market_id.to_string())?;

        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            market_id: entry.market_id,
            token_id: token_id.to_string(),
            condition_id: condition_id.to_string(),
            category_slug: category_slug.to_string(),
            protocol: protocol.as_str().to_string(),
            kind: "prediction".to_string(),
            outcome: primary.name.trim().to_string(),
            quote: "USDT".to_string(),
            decimal_precision: market.decimal_precision,
            tick_size,
            fee_rate_bps: market.fee_rate_bps,
            maker_fee_bps: market.maker_fee_bps,
            neg_risk,
            yield_bearing,
        });
    }

    Ok(definitions)
}

async fn get_predict_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    api_key: Option<&str>,
) -> Result<T, String> {
    let mut req = http
        .get(url)
        .header(reqwest::header::USER_AGENT, "monte-market-data");
    if let Some(key) = api_key.map(str::trim).filter(|k| !k.is_empty()) {
        req = req.header("x-api-key", key);
    }
    let response = req
        .send()
        .await
        .map_err(|error| format!("Predict request {url} failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        let preview = read_body_bounded(response, 4 * 1024, false)
            .await
            .map_err(|error| format!("Predict request {url} failed: {error}"))?;
        let preview = truncate_error_body(&preview);
        return Err(format!("Predict request {url} failed: {status}: {preview}"));
    }
    let body = read_body_bounded(response, 4 * 1024 * 1024, true)
        .await
        .map_err(|error| format!("Predict request {url} failed: {error}"))?;
    let envelope: ApiEnvelope<T> = serde_json::from_str(&body)
        .map_err(|error| format!("bad Predict response from {url}: {error}"))?;
    if !envelope.success {
        let detail = envelope
            .message
            .or(envelope.error)
            .unwrap_or_else(|| "success=false".to_string());
        return Err(format!(
            "Predict request {url} rejected: {}",
            truncate_error_body(&detail)
        ));
    }
    envelope
        .data
        .ok_or_else(|| format!("Predict response from {url} missing data field"))
}

/// Fetch Predict.fun market definitions from the REST API, validating every
/// market's parent category protocol via `GET /v1/categories/{slug}`.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    api_key: Option<&str>,
    requested: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    if requested.is_empty() {
        return Ok(Vec::new());
    }
    for entry in requested {
        validate_market_id(entry.market_id)?;
    }
    let base = rest_url.trim_end_matches('/');
    let mut markets_by_id = BTreeMap::new();
    let mut category_slugs = BTreeSet::new();

    for entry in requested {
        if markets_by_id.contains_key(&entry.market_id) {
            continue;
        }
        let url = format!("{base}/v1/markets/{}", entry.market_id);
        let market: ApiMarket = get_predict_json(http, &url, api_key).await?;
        let slug = market.category_slug.trim().to_string();
        if !is_valid_category_slug(&slug) {
            return Err(format!(
                "Predict market {} has invalid categorySlug {:?}",
                entry.market_id, market.category_slug
            ));
        }
        category_slugs.insert(slug);
        markets_by_id.insert(entry.market_id, market);
    }

    let mut categories_by_slug = BTreeMap::new();
    for slug in category_slugs {
        let url = format!("{base}/v1/categories/{slug}");
        let category: ApiCategory = get_predict_json(http, &url, api_key).await?;
        categories_by_slug.insert(slug, category);
    }

    resolve_markets(requested, &markets_by_id, &categories_by_slug)
}
