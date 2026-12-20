//! Typed Private WebSocket wire models and parser for Predict.fun
//! (`predictWalletEvents/<JWT>`, `heartbeat`, `system` reconnect notice).
//! Zero `serde_json::Value` / `json!()`.

use super::super::rest::{
    deserialize_opt_string_or_u64, normalize_epoch_to_ns, parse_rfc3339_to_ns, truncate_error_body,
};
use monte_core::Timestamp;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use std::fmt;
use zeroize::Zeroizing;

/// Typed outbound WS subscribe request (single topic per Predict WS spec).
/// Holds the JWT-bearing topic string in zeroizing memory.
pub struct WsSubscribeRequest {
    pub method: &'static str,
    pub request_id: u64,
    topic: Zeroizing<String>,
}

impl WsSubscribeRequest {
    pub fn wallet_events(request_id: u64, jwt: &str) -> Self {
        Self {
            method: "subscribe",
            request_id,
            topic: Zeroizing::new(format!("predictWalletEvents/{jwt}")),
        }
    }
}

impl Serialize for WsSubscribeRequest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut st = serializer.serialize_struct("WsSubscribeRequest", 3)?;
        st.serialize_field("method", self.method)?;
        st.serialize_field("requestId", &self.request_id)?;
        st.serialize_field("params", &[self.topic.as_str()])?;
        st.end()
    }
}

/// Typed outbound WS heartbeat echo (`{"method":"heartbeat","data":<ts>}`).
#[derive(Serialize)]
pub struct WsHeartbeatReply {
    pub method: &'static str,
    pub data: i64,
}

impl WsHeartbeatReply {
    pub fn new(data: i64) -> Self {
        Self {
            method: "heartbeat",
            data,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawWsEnvelope<'a> {
    #[serde(default, rename = "type")]
    msg_type: Option<&'a str>,
    #[serde(default)]
    topic: Option<&'a str>,
    /// Server echoes `-1` when it cannot parse a client frame.
    #[serde(default)]
    request_id: Option<i64>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawWsError {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    code: Option<String>,
}

#[derive(Deserialize)]
struct SystemEventData<'a> {
    #[serde(default)]
    event: Option<&'a str>,
}

/// Deserialize a WS `timestamp` field that may be an integer epoch (s/ms/us/ns),
/// an RFC3339 string, a numeric string, or null.
fn deserialize_opt_timestamp_ns<'de, D>(deserializer: D) -> Result<Option<Timestamp>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<Timestamp>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("null, an epoch integer, or an RFC3339/numeric timestamp string")
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            deserialize_opt_timestamp_ns(d)
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(normalize_epoch_to_ns(v))
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(i64::try_from(v).ok().and_then(normalize_epoch_to_ns))
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            let trimmed = v.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if let Some(ns) = parse_rfc3339_to_ns(trimmed) {
                return Ok(Some(ns));
            }
            if let Ok(raw) = trimmed.parse::<i64>() {
                return Ok(normalize_epoch_to_ns(raw));
            }
            Err(E::custom(format!("invalid Predict WS timestamp {v:?}")))
        }
    }
    deserializer.deserialize_any(Visitor)
}

/// Exact 1e18-wei `Fill` fields from `predictWalletEvents` (`fill.*`).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsFillData {
    #[serde(default, alias = "sharesWei")]
    pub executed_size_wei: Option<String>,
    #[serde(default, alias = "collateralWei")]
    pub executed_value_wei: Option<String>,
    #[serde(default, alias = "priceWei")]
    pub executed_price_wei: Option<String>,
    #[serde(default)]
    pub is_maker: Option<bool>,
    #[serde(default)]
    pub role: Option<String>,
}

/// Exact 1e18-wei fee fields from `predictWalletEvents` (`fee.*`).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsFeeData {
    #[serde(default)]
    pub amount_wei: Option<String>,
    #[serde(default, rename = "type")]
    pub fee_type: Option<String>,
}

/// Minimal typed `details` metadata inside `predictWalletEvents`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsOrderDetails {
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default)]
    pub outcome_index: Option<u32>,
    #[serde(default)]
    pub quote_type: Option<String>,
}

/// Typed `data` payload for `predictWalletEvents/<JWT>`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletEventPayload {
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_u64")]
    pub order_id: Option<String>,
    #[serde(default)]
    pub order_hash: Option<String>,
    #[serde(default)]
    pub market_id: Option<u64>,
    #[serde(default)]
    pub details: Option<WsOrderDetails>,
    #[serde(default)]
    pub settlement_id: Option<String>,
    #[serde(default, alias = "txHash")]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub is_maker: Option<bool>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_timestamp_ns")]
    pub timestamp: Option<Timestamp>,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub fill: Option<WsFillData>,
    #[serde(default)]
    pub fee: Option<WsFeeData>,
}

impl WalletEventPayload {
    pub fn resolved_market_id(&self) -> Option<u64> {
        self.market_id
            .or_else(|| self.details.as_ref().and_then(|d| d.market_id))
    }

    pub fn venue_ts_ns(&self) -> Option<Timestamp> {
        self.timestamp_ms
            .and_then(normalize_epoch_to_ns)
            .or(self.timestamp)
            .or_else(|| self.created_at.as_deref().and_then(parse_rfc3339_to_ns))
    }

    pub fn reject_detail(&self) -> String {
        self.message
            .clone()
            .or_else(|| self.reason.clone())
            .or_else(|| self.code.clone())
            .unwrap_or_else(|| "order not accepted".to_owned())
    }
}

/// Decoded inbound Predict private WebSocket frame.
#[derive(Clone, Debug)]
pub enum PredictWsFrame {
    Heartbeat(i64),
    SystemReconnect,
    SubscribeResponse {
        request_id: Option<i64>,
        success: bool,
        error: Option<String>,
    },
    WalletEvent(WalletEventPayload),
    Ignored,
}

/// Redact any echoed JWT / Bearer tokens in WS error strings and truncate.
fn sanitize_ws_error(raw: &str) -> String {
    let mut out = raw.to_owned();
    for prefix in ["predictWalletEvents/", "Bearer ", "bearer "] {
        let mut cursor = 0;
        while let Some(rel) = out[cursor..].find(prefix) {
            let start = cursor + rel + prefix.len();
            if out[start..].starts_with("[REDACTED]") {
                cursor = start + "[REDACTED]".len();
                continue;
            }
            let end = out[start..]
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '"' | '\'' | ',' | '}' | ']' | ')')
                })
                .map(|off| start + off)
                .unwrap_or(out.len());
            out.replace_range(start..end, "[REDACTED]");
            cursor = start + "[REDACTED]".len();
        }
    }
    truncate_error_body(&out)
}

/// Parse a raw Predict private WS text frame with zero `serde_json::Value`.
pub fn parse_ws_frame(text: &str) -> Result<PredictWsFrame, String> {
    let env: RawWsEnvelope<'_> =
        serde_json::from_str(text).map_err(|e| format!("malformed Predict WS JSON: {e}"))?;
    match env.msg_type {
        Some("R") => {
            let error = env
                .error
                .and_then(|raw| {
                    if let Ok(s) = serde_json::from_str::<String>(raw.get()) {
                        Some(s)
                    } else if let Ok(obj) = serde_json::from_str::<RawWsError>(raw.get()) {
                        obj.message.or(obj.code)
                    } else {
                        Some(raw.get().to_owned())
                    }
                })
                .map(|msg| sanitize_ws_error(&msg));
            Ok(PredictWsFrame::SubscribeResponse {
                request_id: env.request_id,
                success: env.success.unwrap_or(false),
                error,
            })
        }
        Some("M") => match env.topic {
            Some("heartbeat") => {
                let raw = env
                    .data
                    .ok_or_else(|| "Predict WS heartbeat missing data".to_owned())?;
                let ts: i64 = serde_json::from_str(raw.get())
                    .map_err(|e| format!("invalid Predict WS heartbeat data: {e}"))?;
                Ok(PredictWsFrame::Heartbeat(ts))
            }
            // Official Predict reconnect notice uses topic `"system"` with
            // `data: { "event": "reconnect", ... }`.
            Some("system") => {
                let Some(raw) = env.data else {
                    return Ok(PredictWsFrame::Ignored);
                };
                let parsed: SystemEventData<'_> = serde_json::from_str(raw.get())
                    .map_err(|e| format!("invalid Predict system event data: {e}"))?;
                if parsed.event == Some("reconnect") {
                    Ok(PredictWsFrame::SystemReconnect)
                } else {
                    Ok(PredictWsFrame::Ignored)
                }
            }
            Some("system.reconnect") => Ok(PredictWsFrame::SystemReconnect),
            Some(topic) if topic.starts_with("predictWalletEvents/") => {
                let raw = env
                    .data
                    .ok_or_else(|| "Predict walletEvent missing data".to_owned())?;
                let payload: WalletEventPayload = serde_json::from_str(raw.get())
                    .map_err(|e| format!("invalid Predict walletEvent payload: {e}"))?;
                Ok(PredictWsFrame::WalletEvent(payload))
            }
            _ => Ok(PredictWsFrame::Ignored),
        },
        _ => Ok(PredictWsFrame::Ignored),
    }
}
