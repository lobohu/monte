//! Typed REST wire models and `RejectReason` classifiers for Predict.fun
//! (`PREDICT` protocol V2). Zero `serde_json::Value` / `json!()`.

use monte_execution::RejectReason;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;

pub(crate) const MAX_ERROR_BODY_BYTES: usize = 512;

/// REST error preserving optional HTTP status for `RejectReason` mapping.
#[derive(Clone, Debug)]
pub struct PredictRestError {
    pub status: Option<u16>,
    pub message: String,
}

impl PredictRestError {
    pub fn transport(message: impl Into<String>) -> Self {
        Self {
            status: None,
            message: message.into(),
        }
    }

    pub fn http(status: u16, message: impl Into<String>) -> Self {
        Self {
            status: Some(status),
            message: message.into(),
        }
    }
}

impl fmt::Display for PredictRestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.status {
            Some(code) => write!(f, "HTTP {code}: {}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

/// Deserialize a Predict `orderId` that may appear as JSON string or integer.
pub(crate) fn deserialize_string_or_u64<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = String;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a string or unsigned integer")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(v.to_owned())
        }
        fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(v)
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            if v < 0 {
                return Err(E::custom("negative orderId"));
            }
            Ok(v.to_string())
        }
    }
    deserializer.deserialize_any(Visitor)
}

pub(crate) fn deserialize_opt_string_or_u64<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("null, a string, or unsigned integer")
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            deserialize_string_or_u64(d).map(Some)
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(v.to_owned()))
        }
        fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            if v < 0 {
                return Err(E::custom("negative id"));
            }
            Ok(Some(v.to_string()))
        }
    }
    deserializer.deserialize_any(Visitor)
}

#[derive(Deserialize)]
pub(super) struct Envelope<T> {
    #[serde(default)]
    #[allow(dead_code)]
    pub(super) success: bool,
    pub(super) data: Option<T>,
    #[serde(default)]
    pub(super) cursor: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct AuthMessageData {
    pub(super) message: String,
}

#[derive(Serialize)]
pub(super) struct AuthRequestBody<'a> {
    pub(super) signer: &'a str,
    pub(super) message: &'a str,
    pub(super) signature: &'a str,
}

#[derive(Deserialize)]
pub(super) struct AuthTokenData {
    pub(super) token: String,
}

/// Top-level JSON response from `POST /v2/orders` (no `data` wrapper).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOrderResponse {
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default)]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Serialize)]
pub(super) struct RemoveByIdBody<'a> {
    pub(super) ids: &'a [String],
}

#[derive(Serialize)]
pub(super) struct RemoveByHashBody<'a> {
    pub(super) hashes: &'a [String],
}

/// Response from `POST /v2/orders/remove` or `POST /v2/orders/remove-by-hash`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoveOrdersResponse {
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub removed: Vec<String>,
    #[serde(default)]
    pub noop: Vec<String>,
    #[serde(default)]
    pub rejected: Vec<String>,
    #[serde(default)]
    pub pending: Vec<String>,
}

impl RemoveOrdersResponse {
    pub(super) fn extend(&mut self, other: Self) {
        self.removed.extend(other.removed);
        self.noop.extend(other.noop);
        self.rejected.extend(other.rejected);
        self.pending.extend(other.pending);
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrderInner {
    #[serde(default)]
    pub hash: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default)]
    pub maker_amount: Option<String>,
    #[serde(default)]
    pub taker_amount: Option<String>,
    #[serde(default)]
    pub side: Option<u8>,
}

/// Order record returned by `GET /v2/orders` or `GET /v2/orders/{hash}`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    #[serde(deserialize_with = "deserialize_string_or_u64")]
    pub id: String,
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default)]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub amount: Option<String>,
    #[serde(default)]
    pub amount_filled: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub order: Option<RestOrderInner>,
}

impl RestOrder {
    pub fn resolved_hash(&self) -> Option<&str> {
        self.order_hash
            .as_deref()
            .or_else(|| self.order.as_ref().and_then(|o| o.hash.as_deref()))
    }

    pub fn is_open(&self) -> bool {
        matches!(
            self.status.as_deref().map(str::to_ascii_uppercase).as_deref(),
            Some("OPEN" | "PARTIALLY_FILLED" | "LIVE" | "PENDING") | None
        )
    }

    pub fn is_filled(&self) -> bool {
        matches!(
            self.status.as_deref().map(str::to_ascii_uppercase).as_deref(),
            Some("FILLED")
        )
    }

    pub fn is_expired(&self) -> bool {
        matches!(
            self.status.as_deref().map(str::to_ascii_uppercase).as_deref(),
            Some("EXPIRED")
        )
    }
}

/// One settled trade activity item from `GET /v2/account/activity?eventTypes=MATCH_SUCCESS`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestActivity {
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub id: Option<String>,
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default)]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub settlement_id: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub shares_wei: Option<String>,
    #[serde(default)]
    pub amount_wei: Option<String>,
    #[serde(default)]
    pub price_wei: Option<String>,
    #[serde(default)]
    pub fee_wei: Option<String>,
    #[serde(default)]
    pub fill: Option<RestFillAmounts>,
    #[serde(default)]
    pub fee: Option<RestFeeAmount>,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(default)]
    pub created_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestFillAmounts {
    #[serde(default)]
    pub shares_wei: Option<String>,
    #[serde(default)]
    pub collateral_wei: Option<String>,
    #[serde(default)]
    pub price_wei: Option<String>,
    #[serde(default)]
    pub is_maker: Option<bool>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestFeeAmount {
    #[serde(default)]
    pub amount_wei: Option<String>,
    #[serde(default, rename = "type")]
    pub fee_type: Option<String>,
}

/// Position entry from `GET /v1/positions`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestPosition {
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default)]
    pub amount: Option<String>,
    #[serde(default)]
    pub amount_wei: Option<String>,
    #[serde(default)]
    pub market: Option<RestPositionMarket>,
    #[serde(default)]
    pub outcome: Option<RestPositionOutcome>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestPositionMarket {
    pub id: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestPositionOutcome {
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default)]
    pub on_chain_id: Option<String>,
}

impl RestPosition {
    pub fn resolved_market_id(&self) -> Option<u64> {
        self.market_id.or_else(|| self.market.as_ref().map(|m| m.id))
    }

    pub fn resolved_position_id(&self) -> Option<&str> {
        self.position_id.as_deref().or_else(|| {
            self.outcome
                .as_ref()
                .and_then(|o| o.position_id.as_deref().or(o.on_chain_id.as_deref()))
        })
    }

    pub fn resolved_amount_wei(&self) -> Option<&str> {
        self.amount_wei.as_deref().or(self.amount.as_deref())
    }
}

#[derive(Deserialize)]
struct ErrorBody {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    code: Option<String>,
}

#[derive(Serialize)]
pub(super) struct JsonRpcEthCall<'a> {
    pub(super) jsonrpc: &'static str,
    pub(super) id: u64,
    pub(super) method: &'static str,
    pub(super) params: (EthCallObject<'a>, &'static str),
}

#[derive(Serialize)]
pub(super) struct EthCallObject<'a> {
    pub(super) to: &'a str,
    pub(super) data: &'a str,
}

#[derive(Deserialize)]
pub(super) struct JsonRpcResult {
    #[serde(default)]
    pub(super) result: Option<String>,
    #[serde(default)]
    pub(super) error: Option<JsonRpcErrorObj>,
}

#[derive(Deserialize)]
pub(super) struct JsonRpcErrorObj {
    #[serde(default)]
    pub(super) message: String,
}

/// Whether an HTTP status on `POST /v2/orders` proves the order did NOT land.
pub fn is_definitive_submit_reject(status: Option<u16>) -> bool {
    matches!(status, Some(400 | 401 | 403 | 404 | 409 | 422 | 429))
}

/// Classify a `POST /v2/orders` refusal into a specific [`RejectReason`].
pub fn classify_submit_reject(status: Option<u16>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(429)
        || lower.contains("rate limit")
        || lower.contains("too many requests")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    if lower.contains("post only")
        || lower.contains("post_only")
        || lower.contains("postonly")
        || lower.contains("would cross")
        || lower.contains("crosses")
        || lower.contains("immediate match")
        || lower.contains("self trade")
    {
        return RejectReason::PostOnlyWouldCross(message.to_owned());
    }
    if lower.contains("tick")
        || lower.contains("invalid price")
        || lower.contains("price precision")
        || lower.contains("decimalprecision")
        || lower.contains("price out of")
    {
        return RejectReason::InvalidPrice(message.to_owned());
    }
    if lower.contains("minimum value")
        || lower.contains("min value")
        || lower.contains("min notional")
        || lower.contains("minimum notional")
        || lower.contains("1 usdt")
        || (lower.contains("below minimum") && !lower.contains("size") && !lower.contains("quantity"))
    {
        return RejectReason::BelowMinimumValue(message.to_owned());
    }
    if lower.contains("invalid size")
        || lower.contains("invalid quantity")
        || lower.contains("minimum size")
        || lower.contains("min size")
        || lower.contains("lot size")
        || lower.contains("quantity")
    {
        return RejectReason::InvalidSize(message.to_owned());
    }
    if matches!(status, Some(400 | 422))
        || lower.contains("invalid order")
        || lower.contains("invalid signature")
        || lower.contains("expiration")
        || lower.contains("insufficient")
        || lower.contains("allowance")
        || lower.contains("balance")
        || lower.contains("collateral")
    {
        return RejectReason::InvalidOrder(message.to_owned());
    }
    RejectReason::VenueError(message.to_owned())
}

/// Classify a cancel refusal into a specific [`RejectReason`].
pub fn classify_cancel_reject(status: Option<u16>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(429)
        || lower.contains("rate limit")
        || lower.contains("too many requests")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    if lower.contains("already filled") || lower.contains("fully filled") {
        return RejectReason::OrderAlreadyFilled;
    }
    if status == Some(404)
        || lower.contains("not found")
        || lower.contains("not live")
        || lower.contains("not open")
        || lower.contains("already cancelled")
        || lower.contains("already canceled")
        || lower.contains("expired")
        || lower.contains("noop")
    {
        return RejectReason::OrderNotLive(message.to_owned());
    }
    RejectReason::VenueError(message.to_owned())
}

pub(super) fn extract_error_detail(body: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<ErrorBody>(body) {
        if let Some(detail) = parsed.message.or(parsed.error).or(parsed.code)
            && !detail.trim().is_empty()
        {
            return truncate_error_body(&detail);
        }
    }
    truncate_error_body(body)
}

pub(super) fn truncate_error_body(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.len() <= MAX_ERROR_BODY_BYTES {
        return trimmed.to_owned();
    }
    let mut end = MAX_ERROR_BODY_BYTES;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...(truncated)", &trimmed[..end])
}
