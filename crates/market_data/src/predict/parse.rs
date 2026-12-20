//! Allocation-lean wire-format parsing for Predict.fun CLOB WebSocket frames
//! (`predictOrderbook/{marketId}`, `heartbeat`, and `type: "R"` acks).

use crate::level_events::{Level, LevelPayload};
use crate::recorder_common::timestamp_ms_to_ns;
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::predict::validate_market_id;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::borrow::Cow;

pub(crate) type PredictPayload = LevelPayload<()>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LastOrderSettledMeta {
    pub(crate) id: String,
    pub(crate) price: String,
    pub(crate) side: String,
    pub(crate) outcome: String,
    pub(crate) kind: String,
}

#[derive(Debug, PartialEq)]
pub(crate) struct OrderbookMsg {
    pub(crate) market_id: u64,
    pub(crate) update_timestamp_ms: i64,
    pub(crate) timestamp_ns: i64,
    pub(crate) order_count: Option<i64>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
    pub(crate) last_order_settled: Option<LastOrderSettledMeta>,
}

#[derive(Debug, PartialEq)]
pub(crate) enum ParsedFrame {
    Heartbeat(i64),
    Response {
        request_id: Option<u64>,
        success: bool,
        error: Option<String>,
        notice_code: Option<String>,
        notice_message: Option<String>,
    },
    Orderbook(OrderbookMsg),
    Ignored,
}

fn deserialize_levels<'de, const IS_BID: bool, D>(
    deserializer: D,
) -> std::result::Result<Vec<Level>, D::Error>
where
    D: Deserializer<'de>,
{
    struct LevelsVisitor<const IS_BID: bool>;

    impl<'de, const IS_BID: bool> serde::de::Visitor<'de> for LevelsVisitor<IS_BID> {
        type Value = Vec<Level>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON array of [price, size] pairs or null")
        }

        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_some<D2: Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_seq(self)
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let side = if IS_BID { "bid" } else { "ask" };
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(64));
            while let Some([price, size]) = seq.next_element::<[f64; 2]>()? {
                if !price.is_finite() || price <= 0.0 || price >= 1.0 {
                    return Err(serde::de::Error::custom(format!(
                        "Predict {side} level has out-of-range price {price}"
                    )));
                }
                if !size.is_finite() || size < 0.0 {
                    return Err(serde::de::Error::custom(format!(
                        "Predict {side} level has invalid size {size}"
                    )));
                }
                if size > 0.0 {
                    out.push(Level { price, size });
                } else {
                    // Drop any earlier positive entry at the same price in this
                    // frame so a trailing `[price, 0.0]` never leaves a ghost level.
                    let bits = price.to_bits();
                    out.retain(|level| level.price.to_bits() != bits);
                }
            }
            Ok(out)
        }
    }

    deserializer.deserialize_option(LevelsVisitor::<IS_BID>)
}

fn deserialize_bids<'de, D>(deserializer: D) -> std::result::Result<Vec<Level>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_levels::<true, D>(deserializer)
}

fn deserialize_asks<'de, D>(deserializer: D) -> std::result::Result<Vec<Level>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_levels::<false, D>(deserializer)
}

fn raw_scalar_to_string(raw: &RawValue) -> Option<String> {
    let s = raw.get().trim();
    if s.is_empty() || s == "null" {
        return None;
    }
    if s.starts_with('"') {
        let parsed: Cow<'_, str> = serde_json::from_str(s).ok()?;
        let trimmed = parsed.trim();
        return (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    Some(s.to_string())
}

#[derive(Deserialize)]
struct WsNotice<'a> {
    #[serde(borrow, default)]
    code: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    message: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WsErrorField<'a> {
    Text(#[serde(borrow)] Cow<'a, str>),
    Body {
        #[serde(borrow, default)]
        code: Option<Cow<'a, str>>,
        #[serde(borrow, default)]
        message: Option<Cow<'a, str>>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsEnvelope<'a> {
    #[serde(rename = "type", borrow)]
    msg_type: Cow<'a, str>,
    #[serde(borrow, default)]
    topic: Option<Cow<'a, str>>,
    #[serde(default)]
    request_id: Option<u64>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(borrow, default)]
    error: Option<WsErrorField<'a>>,
    #[serde(borrow, default)]
    notice: Option<WsNotice<'a>>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsLastOrderSettled<'a> {
    #[serde(borrow, default)]
    id: Option<&'a RawValue>,
    #[serde(borrow, default)]
    price: Option<&'a RawValue>,
    #[serde(borrow, default)]
    side: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    outcome: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    kind: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsOrderbookData<'a> {
    market_id: u64,
    update_timestamp_ms: i64,
    #[serde(default)]
    order_count: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_bids")]
    bids: Vec<Level>,
    #[serde(default, deserialize_with = "deserialize_asks")]
    asks: Vec<Level>,
    #[serde(borrow, default)]
    last_order_settled: Option<WsLastOrderSettled<'a>>,
}

/// Parse one Predict.fun WebSocket JSON text frame in a single pass.
pub(crate) fn parse_frame(text: &str) -> Result<ParsedFrame> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(ParsedFrame::Ignored);
    }
    let env: WsEnvelope<'_> =
        serde_json::from_str(trimmed).context("failed to parse Predict websocket envelope")?;

    match env.msg_type.as_ref() {
        "R" => {
            let success = env.success.unwrap_or(false);
            let error = env.error.map(|e| match e {
                WsErrorField::Text(text) => text.into_owned(),
                WsErrorField::Body { code, message } => match (code, message) {
                    (Some(c), Some(m)) => format!("{c}: {m}"),
                    (Some(c), None) => c.into_owned(),
                    (None, Some(m)) => m.into_owned(),
                    (None, None) => "unknown websocket error".to_string(),
                },
            });
            let (notice_code, notice_message) = match env.notice {
                Some(n) => (
                    n.code.map(Cow::into_owned),
                    n.message.map(Cow::into_owned),
                ),
                None => (None, None),
            };
            Ok(ParsedFrame::Response {
                request_id: env.request_id,
                success,
                error,
                notice_code,
                notice_message,
            })
        }
        "M" => {
            let Some(topic) = env.topic.as_deref() else {
                return Ok(ParsedFrame::Ignored);
            };
            if topic == "heartbeat" {
                let raw_data = env
                    .data
                    .ok_or_else(|| anyhow!("Predict heartbeat missing data timestamp"))?;
                let ts_ms: i64 = serde_json::from_str(raw_data.get())
                    .context("failed to parse Predict heartbeat timestamp")?;
                return Ok(ParsedFrame::Heartbeat(ts_ms));
            }
            if let Some(id_str) = topic.strip_prefix("predictOrderbook/") {
                let topic_market_id: u64 = id_str.parse().with_context(|| {
                    format!("invalid Predict orderbook topic market id in {topic:?}")
                })?;
                validate_market_id(topic_market_id).map_err(|err| anyhow!("{err}"))?;
                let raw_data = env
                    .data
                    .ok_or_else(|| anyhow!("Predict orderbook message missing data"))?;
                let data: WsOrderbookData<'_> = serde_json::from_str(raw_data.get())
                    .context("failed to parse Predict orderbook data")?;
                if data.market_id != topic_market_id {
                    bail!(
                        "Predict orderbook topic market_id {topic_market_id} != payload marketId {}",
                        data.market_id
                    );
                }
                if data.update_timestamp_ms < 0
                    || (data.update_timestamp_ms == 0
                        && (!data.bids.is_empty() || !data.asks.is_empty()))
                {
                    bail!(
                        "Predict orderbook updateTimestampMs must be positive (0 is only valid for empty pre-open books), got {}",
                        data.update_timestamp_ms
                    );
                }
                let timestamp_ns = timestamp_ms_to_ns("Predict", data.update_timestamp_ms)?;

                let last_order_settled = data.last_order_settled.and_then(|los| {
                    let id = raw_scalar_to_string(los.id?)?;
                    Some(LastOrderSettledMeta {
                        id,
                        price: los.price.and_then(raw_scalar_to_string).unwrap_or_default(),
                        side: los.side.as_deref().unwrap_or_default().trim().to_string(),
                        outcome: los
                            .outcome
                            .as_deref()
                            .unwrap_or_default()
                            .trim()
                            .to_string(),
                        kind: los.kind.as_deref().unwrap_or_default().trim().to_string(),
                    })
                });
                return Ok(ParsedFrame::Orderbook(OrderbookMsg {
                    market_id: data.market_id,
                    update_timestamp_ms: data.update_timestamp_ms,
                    timestamp_ns,
                    order_count: data.order_count,
                    bids: data.bids,
                    asks: data.asks,
                    last_order_settled,
                }));
            }
            Ok(ParsedFrame::Ignored)
        }
        _ => Ok(ParsedFrame::Ignored),
    }
}
