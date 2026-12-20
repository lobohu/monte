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
//!   where `token_id` is the primary outcome's `positionId` (falling back to `onChainId`).
//!
//! The uppercase hex hash suffix guarantees collision-freedom across truncated
//! slugs and guarantees no Predict symbol ends in `'P'` (so `is_perp_symbol` is
//! always `false`). Every Predict.fun order book sizes directly in outcome
//! shares (base units), so `PREDICT` is in `BASE_UNIT_VENUES`.

use crate::market_rest::{DistinctNames, decimal_step};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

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
    /// Primary outcome (`indexSet == 1`) ERC-1155 token ID (`positionId`, falling back to `onChainId`).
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
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub is_neg_risk: bool,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub is_yield_bearing: bool,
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

fn is_valid_category_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug != "."
        && slug != ".."
        && !slug
            .bytes()
            .any(|b| b == b'/' || b == b'\\' || b == b'?' || b == b'#' || b.is_ascii_whitespace())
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
        if entry.market_id == 0 {
            return Err("Predict market_id must be a positive integer".to_string());
        }
        let market = markets_by_id.get(&entry.market_id).ok_or_else(|| {
            format!("Predict REST API has no market metadata for market_id {}", entry.market_id)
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
        if market.resolved_at.is_some()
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

        let primary = market
            .outcomes
            .iter()
            .find(|outcome| outcome.index_set == 1)
            .ok_or_else(|| {
                format!(
                    "Predict market {} ({category_slug}) has no primary outcome (indexSet == 1)",
                    entry.market_id
                )
            })?;
        // Prefer PREDICT-protocol `positionId` when present, falling back to `onChainId`.
        let token_id = primary
            .position_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                primary
                    .on_chain_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .ok_or_else(|| {
                format!(
                    "Predict market {} ({category_slug}) primary outcome {:?} is missing positionId/onChainId",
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
            neg_risk: category.is_neg_risk.unwrap_or(market.is_neg_risk),
            yield_bearing: category.is_yield_bearing.unwrap_or(market.is_yield_bearing),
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
    let body = response
        .text()
        .await
        .map_err(|error| format!("Predict request {url} failed: {error}"))?;
    if !status.is_success() {
        return Err(format!("Predict request {url} failed: {status}: {body}"));
    }
    let envelope: ApiEnvelope<T> = serde_json::from_str(&body)
        .map_err(|error| format!("bad Predict response from {url}: {error}"))?;
    if !envelope.success {
        let detail = envelope
            .message
            .or(envelope.error)
            .unwrap_or_else(|| "success=false".to_string());
        return Err(format!("Predict request {url} rejected: {detail}"));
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
        if entry.market_id == 0 {
            return Err("Predict market_id must be a positive integer".to_string());
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const SAMPLE_TOKEN_UP: &str =
        "1812439457323149536895055853825982279216706053729150459362176992161558429696";
    const SAMPLE_TOKEN_DOWN: &str =
        "1812439457323149536895055853825982279216706053729150459362176992161558429697";
    const SAMPLE_CONDITION: &str =
        "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000";

    const SAMPLE_MARKET_JSON: &str = r#"{
        "id": 5418966,
        "categorySlug": "eth-updown-1h-1797692400",
        "conditionId": "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000",
        "decimalPrecision": 2,
        "feeRateBps": 200,
        "makerFeeBps": 0,
        "isNegRisk": false,
        "isYieldBearing": false,
        "status": "REGISTERED",
        "tradingStatus": "OPEN",
        "resolvedAt": null,
        "outcomes": [
            {
                "indexSet": 1,
                "name": "Up",
                "onChainId": "1812439457323149536895055853825982279216706053729150459362176992161558429696",
                "positionId": "1812439457323149536895055853825982279216706053729150459362176992161558429696"
            },
            {
                "indexSet": 2,
                "name": "Down",
                "onChainId": "1812439457323149536895055853825982279216706053729150459362176992161558429697",
                "positionId": "1812439457323149536895055853825982279216706053729150459362176992161558429697"
            }
        ]
    }"#;

    const SAMPLE_PREDICT_CATEGORY_JSON: &str = r#"{
        "slug": "eth-updown-1h-1797692400",
        "protocol": "PREDICT",
        "isNegRisk": false,
        "isYieldBearing": false
    }"#;

    const SAMPLE_LEGACY_CATEGORY_JSON: &str = r#"{
        "slug": "eth-updown-1h-1797692400",
        "protocol": "LEGACY",
        "isNegRisk": false,
        "isYieldBearing": false
    }"#;

    #[test]
    fn instrument_id_pins_naming_rule_and_never_ends_in_p() {
        let id = instrument_id("eth-updown-1h-1797692400", "Up", SAMPLE_TOKEN_UP).unwrap();
        let hash = token_id_hash8(SAMPLE_TOKEN_UP);
        assert_eq!(hash.len(), 8);
        assert!(hash.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase()));
        assert_eq!(id, format!("PREDICT.ETH-UPDOWN-1H-1797692400_UP_{hash}"));
        assert!(!monte_core::is_perp_instrument(&id));
        assert!(!monte_core::is_perp_symbol(id.strip_prefix("PREDICT.").unwrap()));

        // Long slug truncates cleanly to <= 32 chars and collapses separators.
        let long = instrument_id(
            "---will-btc-reach-250k-before-end-of-december-2026---",
            "Yes / Win",
            SAMPLE_TOKEN_DOWN,
        )
        .unwrap();
        let symbol = long.strip_prefix("PREDICT.").unwrap();
        let parts: Vec<&str> = symbol.split('_').collect();
        assert_eq!(parts.len(), 3);
        assert!(parts[0].len() <= SLUG_MAX_LEN);
        assert!(parts[1].len() <= OUTCOME_MAX_LEN);
        assert_eq!(parts[2].len(), 8);
        assert!(!parts[0].starts_with('-'));
        assert!(!parts[0].ends_with('-'));
    }

    #[test]
    fn resolves_predict_protocol_market_definition() {
        let market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
        let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
        let defs = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, market)]),
            &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]),
        )
        .unwrap();
        assert_eq!(defs.len(), 1);
        let def = &defs[0];
        assert_eq!(def.schema_version, DEFINITION_SCHEMA_VERSION);
        assert_eq!(def.market_id, 5418966);
        assert_eq!(def.token_id, SAMPLE_TOKEN_UP);
        assert_eq!(def.condition_id, SAMPLE_CONDITION);
        assert_eq!(def.category_slug, "eth-updown-1h-1797692400");
        assert_eq!(def.protocol, "PREDICT");
        assert_eq!(def.kind, "prediction");
        assert_eq!(def.outcome, "Up");
        assert_eq!(def.quote, "USDT");
        assert_eq!(def.decimal_precision, 2);
        assert_eq!(def.tick_size, "0.01");
        assert_eq!(def.fee_rate_bps, 200);
        assert_eq!(def.maker_fee_bps, 0);
        assert!(!def.neg_risk);
        assert!(!def.yield_bearing);
        assert!(def.instrument.starts_with("PREDICT.ETH-UPDOWN-1H-1797692400_UP_"));
    }

    #[test]
    fn rejects_legacy_missing_and_unknown_protocols() {
        let market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
        let markets = BTreeMap::from([(5418966, market)]);

        // LEGACY must fail explicitly.
        let legacy: ApiCategory = serde_json::from_str(SAMPLE_LEGACY_CATEGORY_JSON).unwrap();
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &markets,
            &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), legacy)]),
        )
        .unwrap_err();
        assert!(err.contains("LEGACY"), "expected LEGACY in error: {err}");
        assert!(err.contains("PREDICT"), "expected PREDICT in error: {err}");

        // Missing protocol field must fail explicitly.
        let missing = ApiCategory {
            slug: "eth-updown-1h-1797692400".to_string(),
            protocol: None,
            is_neg_risk: Some(false),
            is_yield_bearing: Some(false),
        };
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &markets,
            &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), missing)]),
        )
        .unwrap_err();
        assert!(err.contains("missing required protocol"), "{err}");

        // Unknown protocol must fail explicitly.
        let unknown = ApiCategory {
            slug: "eth-updown-1h-1797692400".to_string(),
            protocol: Some("V3_EXPERIMENTAL".to_string()),
            is_neg_risk: Some(false),
            is_yield_bearing: Some(false),
        };
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &markets,
            &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), unknown)]),
        )
        .unwrap_err();
        assert!(err.contains("V3_EXPERIMENTAL"), "{err}");
    }

    #[test]
    fn rejects_invalid_markets_and_duplicates() {
        let base_market: ApiMarket = serde_json::from_str(SAMPLE_MARKET_JSON).unwrap();
        let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
        let cats = BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]);

        // Zero market_id.
        let err = resolve_markets(&[MarketId { market_id: 0 }], &BTreeMap::new(), &cats)
            .unwrap_err();
        assert!(err.contains("positive integer"), "{err}");

        // Resolved market.
        let mut resolved = base_market.clone();
        resolved.resolved_at = Some("2026-12-19T16:00:00Z".to_string());
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, resolved)]),
            &cats,
        )
        .unwrap_err();
        assert!(err.contains("resolved"), "{err}");

        // Closed tradingStatus.
        let mut closed = base_market.clone();
        closed.trading_status = Some("CLOSED".to_string());
        let err = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, closed)]),
            &cats,
        )
        .unwrap_err();
        assert!(err.contains("closed"), "{err}");

        // Duplicate market_id.
        let err = resolve_markets(
            &[
                MarketId { market_id: 5418966 },
                MarketId { market_id: 5418966 },
            ],
            &BTreeMap::from([(5418966, base_market)]),
            &cats,
        )
        .unwrap_err();
        assert!(err.contains("would both be"), "{err}");
    }

    #[tokio::test]
    async fn fetch_definitions_queries_market_and_category_with_api_key() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req.to_ascii_lowercase().contains("x-api-key: test-secret-key"),
                    "missing x-api-key header in:\n{req}"
                );
                let body = if req.starts_with("GET /v1/markets/5418966 ") {
                    format!(r#"{{"success":true,"data":{SAMPLE_MARKET_JSON}}}"#)
                } else if req.starts_with("GET /v1/categories/eth-updown-1h-1797692400 ") {
                    format!(r#"{{"success":true,"data":{SAMPLE_PREDICT_CATEGORY_JSON}}}"#)
                } else {
                    panic!("unexpected request:\n{req}");
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = reqwest::Client::new();
        let defs = fetch_definitions(
            &client,
            &format!("http://{addr}"),
            Some("test-secret-key"),
            &[MarketId { market_id: 5418966 }],
        )
        .await
        .unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].protocol, "PREDICT");
        assert_eq!(defs[0].market_id, 5418966);
        server.await.unwrap();
    }

    #[test]
    fn handles_nullable_rest_fields_and_prefers_position_id() {
        let json = r#"{
            "id": 5418966,
            "categorySlug": "eth-updown-1h-1797692400",
            "conditionId": "0x000401cdebd4199fa15647eb4cd6bf650bba0116c3d3a9000000000000000000",
            "decimalPrecision": 2,
            "feeRateBps": null,
            "makerFeeBps": null,
            "isNegRisk": null,
            "isYieldBearing": null,
            "outcomes": [
                {
                    "indexSet": 1,
                    "name": "Up",
                    "onChainId": "11111111111111111111111111111111111111111111111111",
                    "positionId": "22222222222222222222222222222222222222222222222222"
                }
            ]
        }"#;
        let market: ApiMarket = serde_json::from_str(json).unwrap();
        let category: ApiCategory = serde_json::from_str(SAMPLE_PREDICT_CATEGORY_JSON).unwrap();
        let defs = resolve_markets(
            &[MarketId { market_id: 5418966 }],
            &BTreeMap::from([(5418966, market)]),
            &BTreeMap::from([("eth-updown-1h-1797692400".to_string(), category)]),
        )
        .unwrap();
        assert_eq!(defs[0].fee_rate_bps, 0);
        assert_eq!(defs[0].maker_fee_bps, 0);
        assert_eq!(
            defs[0].token_id,
            "22222222222222222222222222222222222222222222222222"
        );
    }
}
