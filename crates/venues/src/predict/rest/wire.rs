//! Typed REST wire models and `RejectReason` classifiers for Predict.fun
//! (`PREDICT` protocol V2). Zero `serde_json::Value` / `json!()`.

use super::super::units::parse_wei_u128;
use chrono::DateTime;
use monte_execution::RejectReason;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;

pub(crate) const MAX_ERROR_BODY_BYTES: usize = 512;

/// REST error preserving optional HTTP status and definitive-reject marker for
/// `RejectReason` mapping.
#[derive(Clone, Debug)]
pub struct PredictRestError {
    pub status: Option<u16>,
    pub message: String,
    pub definitive_reject: bool,
}

impl PredictRestError {
    pub fn transport(message: impl Into<String>) -> Self {
        Self {
            status: None,
            message: message.into(),
            definitive_reject: false,
        }
    }

    pub fn http(status: u16, message: impl Into<String>) -> Self {
        Self {
            status: Some(status),
            message: message.into(),
            definitive_reject: false,
        }
    }

    pub fn definitive_reject(status: u16, message: impl Into<String>) -> Self {
        Self {
            status: Some(status),
            message: message.into(),
            definitive_reject: true,
        }
    }

    pub fn is_definitive_submit_reject(&self) -> bool {
        self.definitive_reject || is_definitive_submit_reject(self.status)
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
struct StringOrU64Item(#[serde(deserialize_with = "deserialize_string_or_u64")] String);

fn deserialize_vec_string_or_u64<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let items: Vec<StringOrU64Item> = Vec::deserialize(deserializer)?;
    Ok(items.into_iter().map(|i| i.0).collect())
}

#[derive(Deserialize)]
pub(super) struct Envelope<T> {
    #[serde(default)]
    pub(super) success: bool,
    pub(super) data: Option<T>,
    #[serde(default)]
    pub(super) cursor: Option<String>,
    #[serde(default)]
    pub(super) error: Option<String>,
    #[serde(default)]
    pub(super) message: Option<String>,
}

impl<T> Envelope<T> {
    pub(super) fn into_data(
        self,
        status: u16,
        endpoint: &str,
    ) -> Result<(T, Option<String>), PredictRestError> {
        if !self.success {
            let detail = format_api_error(
                self.error.as_deref(),
                self.message.as_deref(),
                &format!("{endpoint} returned success=false"),
            );
            return Err(PredictRestError::http(status, detail));
        }
        let data = self.data.ok_or_else(|| {
            PredictRestError::http(status, format!("{endpoint} returned missing data"))
        })?;
        Ok((data, self.cursor))
    }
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

/// Official `data` payload inside `POST /v2/orders` `201 Created` responses:
/// `{ "success": true, "data": { "orderId": "...", "orderHash": "...", "removalLockedUntil": "..." } }`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOrderResponseData {
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default, alias = "hash")]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub removal_locked_until: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
}

/// Response from `POST /v2/orders` (official `{ success, data: { orderId, orderHash } }`
/// envelope, with defensive fallback to top-level fields).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOrderResponse {
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub data: Option<CreateOrderResponseData>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default, alias = "hash")]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub code: Option<u16>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

impl CreateOrderResponse {
    pub fn resolved_order_id(&self) -> Option<&str> {
        self.data
            .as_ref()
            .and_then(|d| d.order_id.as_deref())
            .or(self.order_id.as_deref())
    }

    pub fn resolved_order_hash(&self) -> Option<&str> {
        self.data
            .as_ref()
            .and_then(|d| d.order_hash.as_deref())
            .or(self.order_hash.as_deref())
    }

    pub fn resolved_status(&self) -> Option<&str> {
        self.data
            .as_ref()
            .and_then(|d| d.status.as_deref())
            .or(self.status.as_deref())
    }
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
    pub error: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default, deserialize_with = "deserialize_vec_string_or_u64")]
    pub removed: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_vec_string_or_u64")]
    pub noop: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_vec_string_or_u64")]
    pub rejected: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_vec_string_or_u64")]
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

/// Official `OrderState` record returned by `GET /v2/orders` or `GET /v2/orders/{hash}`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    #[serde(deserialize_with = "deserialize_string_or_u64")]
    pub id: String,
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default, alias = "hash")]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub status_reason: Option<String>,
    #[serde(default)]
    pub amount: Option<String>,
    #[serde(default)]
    pub amount_filled: Option<String>,
    #[serde(default)]
    pub amount_remaining: Option<String>,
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

    pub fn is_invalidated(&self) -> bool {
        matches!(
            self.status.as_deref().map(str::to_ascii_uppercase).as_deref(),
            Some("INVALIDATED")
        )
    }

    pub fn amount_filled_wei(&self) -> Option<u128> {
        self.amount_filled
            .as_deref()
            .and_then(|raw| parse_wei_u128(raw).ok())
    }
}

/// Official `GET /v2/account/activity` `fee` is a wei string (USDT wei), while
/// defensive compatibility also supports `{ amountWei, type }`.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum RestActivityFee {
    Wei(String),
    Object(RestFeeAmount),
}

impl RestActivityFee {
    pub fn amount_wei(&self) -> Option<&str> {
        match self {
            Self::Wei(s) => Some(s.as_str()),
            Self::Object(obj) => obj.amount_wei.as_deref(),
        }
    }

    pub fn fee_type(&self) -> Option<&str> {
        match self {
            Self::Wei(_) => None,
            Self::Object(obj) => obj.fee_type.as_deref(),
        }
    }
}

/// One settled trade activity item from `GET /v2/account/activity?eventTypes=MATCH_SUCCESS`.
///
/// Official V2 `ActivityEvent` fields: `name`, `createdAt`, `transactionHash`,
/// `marketId`, `positionId`, `orderId`, `orderHash`, `amount`, `price`,
/// `collateralAmount`, `fee` (wei string).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestActivity {
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default)]
    pub position_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default)]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub settlement_id: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub amount: Option<String>,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub collateral_amount: Option<String>,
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
    pub fee: Option<RestActivityFee>,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(default)]
    pub created_at: Option<String>,
}

impl RestActivity {
    pub fn is_match_success(&self) -> bool {
        match self.name.as_deref().or(self.event_type.as_deref()) {
            Some(ev) => ev.eq_ignore_ascii_case("MATCH_SUCCESS"),
            None => true,
        }
    }

    pub fn resolved_shares_wei(&self) -> Option<&str> {
        self.fill
            .as_ref()
            .and_then(|f| f.shares_wei.as_deref())
            .or(self.amount.as_deref())
            .or(self.shares_wei.as_deref())
            .or(self.amount_wei.as_deref())
    }

    pub fn resolved_price_wei(&self) -> Option<&str> {
        self.fill
            .as_ref()
            .and_then(|f| f.price_wei.as_deref())
            .or(self.price.as_deref())
            .or(self.price_wei.as_deref())
    }

    pub fn resolved_collateral_wei(&self) -> Option<&str> {
        self.fill
            .as_ref()
            .and_then(|f| f.collateral_wei.as_deref())
            .or(self.collateral_amount.as_deref())
    }

    pub fn resolved_fee_wei(&self) -> Option<&str> {
        self.fee
            .as_ref()
            .and_then(RestActivityFee::amount_wei)
            .or(self.fee_wei.as_deref())
    }

    pub fn resolved_fee_type(&self) -> Option<&str> {
        self.fee.as_ref().and_then(RestActivityFee::fee_type)
    }

    pub fn event_ts_ns(&self) -> Option<u64> {
        self.timestamp_ms
            .and_then(normalize_epoch_to_ns)
            .or_else(|| self.created_at.as_deref().and_then(parse_rfc3339_to_ns))
    }
}

pub(crate) fn activity_dedup_keys(act: &RestActivity) -> Vec<String> {
    let scope = act
        .order_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .or_else(|| {
            act.order_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .unwrap_or_default();
    let mut keys = Vec::new();
    if let Some(sid) = act.settlement_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        keys.push(format!("sid:{scope}:{sid}"));
    }
    if let Some(tx) = act
        .transaction_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
    {
        keys.push(format!("tx:{scope}:{tx}"));
    }
    if let Some(id) = act.id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        keys.push(format!("id:{scope}:{id}"));
    }
    keys
}

pub(crate) fn normalize_epoch_to_ns(raw: i64) -> Option<u64> {
    let v = u64::try_from(raw).ok()?;
    if v == 0 {
        return None;
    }
    if v >= 1_000_000_000_000_000_000 {
        Some(v)
    } else if v >= 1_000_000_000_000_000 {
        v.checked_mul(1_000)
    } else if v >= 1_000_000_000_000 {
        v.checked_mul(1_000_000)
    } else {
        v.checked_mul(1_000_000_000)
    }
}

pub(crate) fn parse_rfc3339_to_ns(raw: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .and_then(|dt| dt.timestamp_nanos_opt())
        .and_then(|ns| u64::try_from(ns).ok())
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestFillAmounts {
    #[serde(default, alias = "executedSizeWei")]
    pub shares_wei: Option<String>,
    #[serde(default, alias = "executedValueWei")]
    pub collateral_wei: Option<String>,
    #[serde(default, alias = "executedPriceWei")]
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

/// Official `PositionData` entry from `GET /v1/positions`.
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

/// Official Predict `ErrorResponse`: `code` is `uint16` HTTP status, `error` is
/// the machine-readable `ErrorCode`, and `message` is human-readable detail.
#[derive(Deserialize)]
struct ErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    message: Option<String>,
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
    matches!(status, Some(400 | 401 | 403 | 404 | 409 | 410 | 422 | 429))
}

/// Classify a `POST /v2/orders` or `orderNotAccepted` refusal into a specific
/// [`RejectReason`], matching Predict's official `ErrorCode` enum and WS reasons.
pub fn classify_submit_reject(status: Option<u16>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(429)
        || lower.contains("too_many_requests")
        || lower.contains("rate limit")
        || lower.contains("too many requests")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    if lower.contains("rejectedpostonly")
        || lower.contains("rejected_post_only")
        || lower.contains("post only")
        || lower.contains("post_only")
        || lower.contains("postonly")
        || lower.contains("would cross")
        || lower.contains("crosses")
        || lower.contains("immediate match")
        || lower.contains("self trade")
        || lower.contains("self_trade")
        || lower.contains("selftrade")
    {
        return RejectReason::PostOnlyWouldCross(message.to_owned());
    }
    if lower.contains("create_order_price_precision_too_high")
        || lower.contains("create_order_price_out_of_range")
        || lower.contains("create_order_price_field_zero")
        || lower.contains("create_order_price_field_precision_invalid")
        || lower.contains("tick")
        || lower.contains("invalid price")
        || lower.contains("price precision")
        || lower.contains("decimalprecision")
        || lower.contains("price out of")
    {
        return RejectReason::InvalidPrice(message.to_owned());
    }
    if lower.contains("create_order_min_order_value_not_met")
        || lower.contains("minimum value")
        || lower.contains("min value")
        || lower.contains("min notional")
        || lower.contains("minimum notional")
        || lower.contains("1 usdt")
        || (lower.contains("below minimum") && !lower.contains("size") && !lower.contains("quantity"))
    {
        return RejectReason::BelowMinimumValue(message.to_owned());
    }
    if lower.contains("create_order_min_order_size_not_met")
        || lower.contains("create_order_amount_field_zero")
        || lower.contains("invalid size")
        || lower.contains("invalid quantity")
        || lower.contains("minimum size")
        || lower.contains("min size")
        || lower.contains("lot size")
        || lower.contains("quantity")
    {
        return RejectReason::InvalidSize(message.to_owned());
    }
    if lower.contains("insufficient")
        || lower.contains("allowance")
        || lower.contains("balance")
        || lower.contains("collateral")
        || lower.contains("market_paused")
        || lower.contains("market paused")
        || lower.contains("market_halted")
        || lower.contains("market halted")
        || lower.contains("market_closed")
        || lower.contains("market closed")
        || lower.contains("not open for trading")
        || lower.contains("suspended")
        || lower.contains("max_open_orders")
        || lower.contains("max open orders")
        || lower.contains("maximum open orders")
        || lower.contains("too many open orders")
    {
        return RejectReason::VenueError(message.to_owned());
    }
    if matches!(status, Some(400 | 422))
        || lower.contains("create_order_")
        || lower.contains("nomarketmatch")
        || lower.contains("rejectedduplicate")
        || lower.contains("invalid order")
        || lower.contains("invalid signature")
        || lower.contains("expiration")
    {
        return RejectReason::InvalidOrder(message.to_owned());
    }
    RejectReason::VenueError(message.to_owned())
}

/// Classify a cancel refusal into a specific [`RejectReason`].
pub fn classify_cancel_reject(status: Option<u16>, message: &str) -> RejectReason {
    let lower = message.to_ascii_lowercase();
    if status == Some(429)
        || lower.contains("too_many_requests")
        || lower.contains("rate limit")
        || lower.contains("too many requests")
    {
        return RejectReason::RateLimited(message.to_owned());
    }
    if lower.contains("removallocked")
        || lower.contains("removal_locked")
        || lower.contains("removal locked")
        || lower.contains("speed bump")
        || lower.contains("speedbump")
    {
        return RejectReason::VenueError(message.to_owned());
    }
    if lower.contains("already filled") || lower.contains("fully filled") {
        return RejectReason::OrderAlreadyFilled;
    }
    if status == Some(404)
        || lower.contains("not_found")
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

pub(crate) fn format_api_error(
    code: Option<&str>,
    msg: Option<&str>,
    fallback: &str,
) -> String {
    let code = code.map(str::trim).filter(|s| !s.is_empty());
    let msg = msg.map(str::trim).filter(|s| !s.is_empty());
    match (code, msg) {
        (Some(c), Some(m)) if !m.eq_ignore_ascii_case(c) => {
            truncate_error_body(&format!("{c}: {m}"))
        }
        (Some(c), _) => truncate_error_body(c),
        (None, Some(m)) => truncate_error_body(m),
        (None, None) => truncate_error_body(fallback),
    }
}

pub(super) fn extract_error_detail(body: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<ErrorBody>(body) {
        let code = parsed.error.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let msg = parsed.message.as_deref().map(str::trim).filter(|s| !s.is_empty());
        if code.is_some() || msg.is_some() {
            return format_api_error(code, msg, body);
        }
    }
    truncate_error_body(body)
}

pub(crate) fn truncate_error_body(body: &str) -> String {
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
