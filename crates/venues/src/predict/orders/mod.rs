//! Order, fill, and two-step settlement state machine for Predict.fun
//! (`PREDICT` protocol V2).

mod ws;

pub use ws::{
    PredictWsFrame, WalletEventPayload, WsFeeData, WsFillData, WsHeartbeatReply,
    WsSubscribeRequest, parse_ws_frame,
};

use super::rest::{
    CreateOrderResponse, RemoveOrdersResponse, RestActivity, RestOrder, classify_submit_reject,
};
use super::units::{parse_wei_u128, wei_to_f64};
use crate::worker::{VenueEvent, now_timestamp_ns};
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};
use std::collections::{HashMap, HashSet};
use ws::{normalize_epoch_to_ns, parse_rfc3339_to_ns};

const FILL_EPSILON: f64 = 1e-9;

#[derive(Clone, Debug)]
struct TrackedOrder {
    internal_id: InternalOrderId,
    order_hash_lower: String,
    venue_order_id: Option<String>,
    side: Side,
    limit_price: f64,
    quantity: f64,
    filled_qty: f64,
    accepted: bool,
    cancel_requested: bool,
    closed: bool,
    pending_settlements: HashSet<String>,
}

/// Stateful order, fill, and two-step settlement tracker for one Predict market.
#[derive(Debug)]
pub struct PredictOrderTracker {
    market_id: u64,
    orders: HashMap<InternalOrderId, TrackedOrder>,
    by_hash: HashMap<String, InternalOrderId>,
    by_venue_id: HashMap<String, InternalOrderId>,
    seen_fills: HashSet<String>,
    session_net_fill_qty: f64,
}

impl PredictOrderTracker {
    pub fn new(market_id: u64) -> Self {
        Self {
            market_id,
            orders: HashMap::new(),
            by_hash: HashMap::new(),
            by_venue_id: HashMap::new(),
            seen_fills: HashSet::new(),
            session_net_fill_qty: 0.0,
        }
    }

    pub fn session_net_fill_qty(&self) -> f64 {
        self.session_net_fill_qty
    }

    pub fn has_open_orders(&self) -> bool {
        self.orders.values().any(|o| !o.closed)
    }

    pub fn has_pending_settlements(&self) -> bool {
        self.orders
            .values()
            .any(|o| !o.pending_settlements.is_empty())
    }

    pub fn open_order_hashes(&self) -> Vec<(InternalOrderId, String)> {
        self.orders
            .values()
            .filter(|o| !o.closed)
            .map(|o| (o.internal_id.clone(), o.order_hash_lower.clone()))
            .collect()
    }

    pub fn order_hash_for(&self, internal_id: &InternalOrderId) -> Option<String> {
        self.orders
            .get(internal_id)
            .map(|o| o.order_hash_lower.clone())
    }

    pub fn venue_id_for(&self, internal_id: &InternalOrderId) -> Option<String> {
        self.orders
            .get(internal_id)
            .and_then(|o| o.venue_order_id.clone())
    }

    pub fn register_pending(
        &mut self,
        internal_id: InternalOrderId,
        order_hash_hex: &str,
        side: Side,
        limit_price: f64,
        quantity: f64,
    ) {
        let lower = order_hash_hex.to_ascii_lowercase();
        self.by_hash.insert(lower.clone(), internal_id.clone());
        self.orders.insert(
            internal_id.clone(),
            TrackedOrder {
                internal_id,
                order_hash_lower: lower,
                venue_order_id: None,
                side,
                limit_price,
                quantity,
                filled_qty: 0.0,
                accepted: false,
                cancel_requested: false,
                closed: false,
                pending_settlements: HashSet::new(),
            },
        );
    }

    pub fn on_create_order_response(
        &mut self,
        internal_id: &InternalOrderId,
        resp: &CreateOrderResponse,
        observed_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_id) else {
            return Vec::new();
        };
        let venue_id = resp
            .order_id
            .clone()
            .unwrap_or_else(|| order.order_hash_lower.clone());
        order.venue_order_id = Some(venue_id.clone());
        self.by_venue_id.insert(venue_id.clone(), internal_id.clone());

        if order.accepted || order.closed {
            return Vec::new();
        }
        order.accepted = true;
        vec![VenueEvent::local(OrderEvent::Accepted {
            timestamp: observed_ts,
            internal_order_id: internal_id.clone(),
            venue_order_id: VenueOrderId::from(venue_id),
            transaction_hash: None,
        })]
    }

    pub fn on_create_order_rejected(
        &mut self,
        internal_id: &InternalOrderId,
        reason: RejectReason,
        observed_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_id) else {
            return Vec::new();
        };
        if order.accepted || order.closed {
            return Vec::new();
        }
        order.closed = true;
        vec![VenueEvent::local(OrderEvent::Rejected {
            timestamp: observed_ts,
            internal_order_id: internal_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    pub fn mark_cancel_requested(
        &mut self,
        internal_id: &InternalOrderId,
    ) -> Option<(Option<String>, String)> {
        let order = self.orders.get_mut(internal_id)?;
        if order.closed {
            return None;
        }
        order.cancel_requested = true;
        Some((order.venue_order_id.clone(), order.order_hash_lower.clone()))
    }

    pub fn clear_cancel_requested(&mut self, internal_id: &InternalOrderId) {
        if let Some(order) = self.orders.get_mut(internal_id) {
            order.cancel_requested = false;
        }
    }

    pub fn mark_cancel_all_requested(&mut self, ids: &[InternalOrderId]) {
        for id in ids {
            if let Some(order) = self.orders.get_mut(id)
                && !order.closed
            {
                order.cancel_requested = true;
            }
        }
    }

    pub fn on_cancel_response(
        &mut self,
        internal_id: &InternalOrderId,
        key: &str,
        resp: &RemoveOrdersResponse,
        observed_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let key_lower = key.to_ascii_lowercase();
        let in_list = |items: &[String]| {
            items
                .iter()
                .any(|item| item == key || item.eq_ignore_ascii_case(&key_lower))
        };

        let Some(order) = self.orders.get_mut(internal_id) else {
            return Vec::new();
        };
        if order.closed {
            return Vec::new();
        }
        if in_list(&resp.removed) {
            order.closed = true;
            return vec![VenueEvent::local(OrderEvent::CancelAccepted {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            })];
        }
        if in_list(&resp.pending) {
            return Vec::new();
        }
        if in_list(&resp.noop) {
            order.cancel_requested = false;
            let reason = if order.filled_qty + FILL_EPSILON >= order.quantity {
                RejectReason::OrderAlreadyFilled
            } else {
                RejectReason::OrderNotLive("order already inactive (noop)".to_owned())
            };
            return vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            })];
        }
        order.cancel_requested = false;
        let reason = if in_list(&resp.rejected) {
            RejectReason::OrderNotLive("order removal temporarily rejected".to_owned())
        } else {
            RejectReason::VenueError("order omitted from remove response".to_owned())
        };
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: observed_ts,
            internal_order_id: internal_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    pub fn seed_historical_activity(&mut self, activities: &[RestActivity]) {
        for act in activities {
            if let Some(key) = activity_fill_key(act) {
                self.seen_fills.insert(key);
            }
        }
    }

    pub fn on_wallet_event(
        &mut self,
        ev: &WalletEventPayload,
        observed_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let is_fill_event = matches!(
            ev.event_type.as_str(),
            "orderTransactionSuccess" | "orderTransactionSubmitted" | "orderTransactionFailed"
        );
        if let Some(mid) = ev.market_id
            && mid != self.market_id
            && !is_fill_event
        {
            return Ok(Vec::new());
        }

        let venue_ts = ev.venue_ts_ns();
        let resolved_id =
            self.resolve_internal_id(ev.order_hash.as_deref(), ev.order_id.as_deref());

        match ev.event_type.as_str() {
            "orderAccepted" => {
                let Some(internal_id) = resolved_id else {
                    return Ok(Vec::new());
                };
                let order = self.orders.get_mut(&internal_id).unwrap();
                if let Some(ref vid) = ev.order_id {
                    order.venue_order_id = Some(vid.clone());
                    self.by_venue_id.insert(vid.clone(), internal_id.clone());
                }
                if order.accepted || order.closed {
                    return Ok(Vec::new());
                }
                order.accepted = true;
                let vid = order
                    .venue_order_id
                    .clone()
                    .unwrap_or_else(|| order.order_hash_lower.clone());
                Ok(vec![wrap_event(
                    OrderEvent::Accepted {
                        timestamp: venue_ts.unwrap_or(observed_ts),
                        internal_order_id: internal_id,
                        venue_order_id: VenueOrderId::from(vid),
                        transaction_hash: None,
                    },
                    venue_ts,
                )])
            }
            "orderNotAccepted" => {
                let Some(internal_id) = resolved_id else {
                    return Ok(Vec::new());
                };
                let order = self.orders.get_mut(&internal_id).unwrap();
                if order.closed {
                    return Ok(Vec::new());
                }
                order.closed = true;
                let reason = classify_submit_reject(None, &ev.reject_detail());
                Ok(vec![wrap_event(
                    OrderEvent::Rejected {
                        timestamp: venue_ts.unwrap_or(observed_ts),
                        internal_order_id: internal_id,
                        reason,
                        transaction_hash: None,
                    },
                    venue_ts,
                )])
            }
            "orderCancelled" | "orderExpired" => {
                let Some(internal_id) = resolved_id else {
                    return Ok(Vec::new());
                };
                let order = self.orders.get_mut(&internal_id).unwrap();
                if order.closed {
                    return Ok(Vec::new());
                }
                order.closed = true;
                let ts = venue_ts.unwrap_or(observed_ts);
                let event = if order.cancel_requested {
                    OrderEvent::CancelAccepted {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: ev.transaction_hash.clone(),
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: ev.transaction_hash.clone(),
                    }
                };
                Ok(vec![wrap_event(event, venue_ts)])
            }
            "orderTransactionSubmitted" => {
                let Some(internal_id) = resolved_id else {
                    return Err(ExecutionError::new(format!(
                        "Predict WS orderTransactionSubmitted for unknown order (hash={:?}, id={:?})",
                        ev.order_hash, ev.order_id
                    )));
                };
                let key =
                    settlement_key(ev.settlement_id.as_deref(), ev.transaction_hash.as_deref());
                if let Some(order) = self.orders.get_mut(&internal_id) {
                    order.pending_settlements.insert(key);
                }
                Ok(Vec::new())
            }
            "orderTransactionFailed" => {
                if let Some(internal_id) = resolved_id
                    && let Some(order) = self.orders.get_mut(&internal_id)
                {
                    let key =
                        settlement_key(ev.settlement_id.as_deref(), ev.transaction_hash.as_deref());
                    order.pending_settlements.remove(&key);
                }
                Ok(Vec::new())
            }
            "orderTransactionSuccess" => {
                let Some(internal_id) = resolved_id else {
                    return Err(ExecutionError::new(format!(
                        "Predict WS orderTransactionSuccess for unknown order (hash={:?}, id={:?})",
                        ev.order_hash, ev.order_id
                    )));
                };
                let key =
                    settlement_key(ev.settlement_id.as_deref(), ev.transaction_hash.as_deref());
                if let Some(order) = self.orders.get_mut(&internal_id) {
                    order.pending_settlements.remove(&key);
                }
                if !self.seen_fills.insert(key.clone()) {
                    return Ok(Vec::new());
                }
                let fill = ev.fill.as_ref().ok_or_else(|| {
                    ExecutionError::new(format!(
                        "Predict orderTransactionSuccess {key} missing exact wei fill payload"
                    ))
                })?;
                self.apply_confirmed_fill(
                    &internal_id,
                    key,
                    fill.shares_wei.as_deref(),
                    fill.price_wei.as_deref(),
                    fill.collateral_wei.as_deref(),
                    fill.is_maker,
                    fill.role.as_deref(),
                    ev.fee.as_ref().and_then(|f| f.amount_wei.as_deref()),
                    ev.fee.as_ref().and_then(|f| f.fee_type.as_deref()),
                    ev.transaction_hash.clone(),
                    venue_ts,
                    observed_ts,
                )
            }
            _ => Ok(Vec::new()),
        }
    }

    pub fn reconcile_activity(
        &mut self,
        act: &RestActivity,
        observed_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(key) = activity_fill_key(act) else {
            return Ok(Vec::new());
        };
        if self.seen_fills.contains(&key) {
            return Ok(Vec::new());
        }
        let resolved_id =
            self.resolve_internal_id(act.order_hash.as_deref(), act.order_id.as_deref());
        let Some(internal_id) = resolved_id else {
            if act.market_id.is_none() || act.market_id == Some(self.market_id) {
                return Err(ExecutionError::new(format!(
                    "Predict recovery found unknown MATCH_SUCCESS fill {key} (orderHash={:?}, orderId={:?})",
                    act.order_hash, act.order_id
                )));
            }
            return Ok(Vec::new());
        };
        self.seen_fills.insert(key.clone());
        if let Some(order) = self.orders.get_mut(&internal_id) {
            order.pending_settlements.remove(&key);
        }

        let shares_wei = act
            .fill
            .as_ref()
            .and_then(|f| f.shares_wei.as_deref())
            .or(act.shares_wei.as_deref())
            .or(act.amount_wei.as_deref());
        let price_wei = act
            .fill
            .as_ref()
            .and_then(|f| f.price_wei.as_deref())
            .or(act.price_wei.as_deref());
        let collateral_wei = act.fill.as_ref().and_then(|f| f.collateral_wei.as_deref());
        let is_maker = act.fill.as_ref().and_then(|f| f.is_maker);
        let fee_wei = act
            .fee
            .as_ref()
            .and_then(|f| f.amount_wei.as_deref())
            .or(act.fee_wei.as_deref());
        let fee_type = act.fee.as_ref().and_then(|f| f.fee_type.as_deref());
        let venue_ts = act
            .timestamp_ms
            .and_then(normalize_epoch_to_ns)
            .or_else(|| act.created_at.as_deref().and_then(parse_rfc3339_to_ns));

        self.apply_confirmed_fill(
            &internal_id,
            key,
            shares_wei,
            price_wei,
            collateral_wei,
            is_maker,
            act.role.as_deref(),
            fee_wei,
            fee_type,
            act.transaction_hash.clone(),
            venue_ts,
            observed_ts,
        )
    }

    pub fn reconcile_order_snapshot(
        &mut self,
        internal_id: &InternalOrderId,
        snapshot: Option<&RestOrder>,
        observed_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_id) else {
            return Vec::new();
        };
        if order.closed {
            return Vec::new();
        }
        let Some(snap) = snapshot else {
            order.closed = true;
            let event = if !order.accepted {
                OrderEvent::Rejected {
                    timestamp: observed_ts,
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::NotSent(
                        "order not found on Predict during recovery".to_owned(),
                    ),
                    transaction_hash: None,
                }
            } else if order.cancel_requested {
                OrderEvent::CancelAccepted {
                    timestamp: observed_ts,
                    internal_order_id: internal_id.clone(),
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: observed_ts,
                    internal_order_id: internal_id.clone(),
                    transaction_hash: None,
                }
            };
            return vec![VenueEvent::local(event)];
        };

        let mut out = Vec::new();
        if order.venue_order_id.is_none() {
            order.venue_order_id = Some(snap.id.clone());
            self.by_venue_id.insert(snap.id.clone(), internal_id.clone());
        }
        if !order.accepted {
            order.accepted = true;
            out.push(VenueEvent::local(OrderEvent::Accepted {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(snap.id.clone()),
                transaction_hash: None,
            }));
        }
        if snap.is_open() {
            return out;
        }
        order.closed = true;
        if snap.is_filled() {
            return out;
        }
        let event = if snap.is_expired() && !order.cancel_requested {
            OrderEvent::Expired {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        } else if order.cancel_requested {
            OrderEvent::CancelAccepted {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        };
        out.push(VenueEvent::local(event));
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_confirmed_fill(
        &mut self,
        internal_id: &InternalOrderId,
        fill_id: String,
        shares_wei_opt: Option<&str>,
        price_wei_opt: Option<&str>,
        collateral_wei_opt: Option<&str>,
        is_maker_opt: Option<bool>,
        role_opt: Option<&str>,
        fee_wei_opt: Option<&str>,
        fee_type_opt: Option<&str>,
        transaction_hash: Option<String>,
        venue_ts: Option<Timestamp>,
        observed_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let shares_wei = shares_wei_opt
            .ok_or_else(|| {
                ExecutionError::new(format!("Predict fill {fill_id} missing exact sharesWei"))
            })
            .and_then(|s| parse_wei_u128(s).map_err(ExecutionError::new))?;
        let quantity = wei_to_f64(shares_wei);
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(ExecutionError::new(format!(
                "Predict fill {fill_id} has non-positive quantity {quantity}"
            )));
        }

        let order = self.orders.get_mut(internal_id).ok_or_else(|| {
            ExecutionError::new(format!("Predict fill {fill_id} lost tracked order"))
        })?;
        let mut out = Vec::new();
        if !order.accepted {
            order.accepted = true;
            let vid = order
                .venue_order_id
                .clone()
                .unwrap_or_else(|| order.order_hash_lower.clone());
            out.push(wrap_event(
                OrderEvent::Accepted {
                    timestamp: venue_ts.unwrap_or(observed_ts),
                    internal_order_id: internal_id.clone(),
                    venue_order_id: VenueOrderId::from(vid),
                    transaction_hash: None,
                },
                venue_ts,
            ));
        }

        let price = if let Some(raw) = price_wei_opt {
            wei_to_f64(parse_wei_u128(raw).map_err(ExecutionError::new)?)
        } else if let Some(col_raw) = collateral_wei_opt {
            let col = wei_to_f64(parse_wei_u128(col_raw).map_err(ExecutionError::new)?);
            col / quantity
        } else {
            order.limit_price
        };

        let fee_raw = match fee_wei_opt {
            Some(raw) => wei_to_f64(parse_wei_u128(raw).map_err(ExecutionError::new)?),
            None => 0.0,
        };
        let fee_in_shares = fee_type_opt
            .map(|t| t.eq_ignore_ascii_case("SHARES"))
            .unwrap_or(false);
        let (fee_quote, fee_shares) = if fee_in_shares {
            (fee_raw * price, fee_raw)
        } else {
            (fee_raw, 0.0)
        };

        let liquidity = match (is_maker_opt, role_opt) {
            (Some(true), _) => FillLiquidity::Passive,
            (Some(false), _) => FillLiquidity::Aggressive,
            (None, Some(r)) if r.eq_ignore_ascii_case("MAKER") => FillLiquidity::Passive,
            (None, Some(r)) if r.eq_ignore_ascii_case("TAKER") => FillLiquidity::Aggressive,
            _ => FillLiquidity::Passive,
        };

        order.filled_qty += quantity;
        let full_fill = order.filled_qty + FILL_EPSILON >= order.quantity;
        if full_fill {
            order.closed = true;
        }
        match order.side {
            Side::Buy => self.session_net_fill_qty += quantity - fee_shares,
            Side::Sell => self.session_net_fill_qty -= quantity + fee_shares,
        }

        out.push(wrap_event(
            OrderEvent::Filled {
                timestamp: venue_ts.unwrap_or(observed_ts),
                internal_order_id: internal_id.clone(),
                fill_id,
                liquidity,
                side: order.side,
                price,
                quantity,
                fee_quote,
                transaction_hash,
                left_book: full_fill,
            },
            venue_ts,
        ));
        Ok(out)
    }

    fn resolve_internal_id(
        &self,
        order_hash: Option<&str>,
        order_id: Option<&str>,
    ) -> Option<InternalOrderId> {
        if let Some(h) = order_hash
            && let Some(id) = self.by_hash.get(&h.to_ascii_lowercase())
        {
            return Some(id.clone());
        }
        if let Some(vid) = order_id
            && let Some(id) = self.by_venue_id.get(vid)
        {
            return Some(id.clone());
        }
        None
    }
}

fn wrap_event(event: OrderEvent, venue_ts: Option<Timestamp>) -> VenueEvent {
    match venue_ts {
        Some(_) => VenueEvent::venue(event),
        None => VenueEvent::local(event),
    }
}

fn settlement_key(settlement_id: Option<&str>, tx_hash: Option<&str>) -> String {
    if let Some(sid) = settlement_id.map(str::trim).filter(|s| !s.is_empty()) {
        return sid.to_owned();
    }
    if let Some(tx) = tx_hash.map(str::trim).filter(|s| !s.is_empty()) {
        return tx.to_ascii_lowercase();
    }
    format!("fill-{}", now_timestamp_ns())
}

fn activity_fill_key(act: &RestActivity) -> Option<String> {
    if let Some(sid) = act
        .settlement_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(sid.to_owned());
    }
    if let Some(tx) = act
        .transaction_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(tx.to_ascii_lowercase());
    }
    act.id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ws_heartbeat_reconnect_subscribe_and_wallet_events() {
        let hb = parse_ws_frame(r#"{"type":"M","topic":"heartbeat","data":1734567890123}"#).unwrap();
        assert!(matches!(hb, PredictWsFrame::Heartbeat(1734567890123)));

        let rc = parse_ws_frame(r#"{"type":"M","topic":"system.reconnect","data":{}}"#).unwrap();
        assert!(matches!(rc, PredictWsFrame::SystemReconnect));

        let ack = parse_ws_frame(r#"{"type":"R","requestId":1,"success":true}"#).unwrap();
        assert!(matches!(
            ack,
            PredictWsFrame::SubscribeResponse {
                request_id: Some(1),
                success: true,
                error: None
            }
        ));

        let ev = parse_ws_frame(
            r#"{"type":"M","topic":"predictWalletEvents/jwt","data":{"type":"orderTransactionSuccess","orderId":42,"orderHash":"0xabc","settlementId":"settle-1","timestampMs":1734567890000,"fill":{"sharesWei":"5000000000000000000","priceWei":"400000000000000000","isMaker":true},"fee":{"amountWei":"10000000000000000","type":"COLLATERAL"}}}"#,
        )
        .unwrap();
        match ev {
            PredictWsFrame::WalletEvent(payload) => {
                assert_eq!(payload.event_type, "orderTransactionSuccess");
                assert_eq!(payload.order_id.as_deref(), Some("42"));
                assert_eq!(payload.venue_ts_ns(), Some(1_734_567_890_000_000_000));
            }
            other => panic!("expected WalletEvent, got {other:?}"),
        }
    }

    #[test]
    fn two_step_settlement_and_dedup_work_cleanly() {
        let mut tracker = PredictOrderTracker::new(5330286);
        let id = InternalOrderId::from("ord-1");
        tracker.register_pending(id.clone(), "0xaaaa", Side::Buy, 0.40, 10.0);

        let sub_ev: WalletEventPayload = serde_json::from_str(
            r#"{"type":"orderTransactionSubmitted","orderHash":"0xAAAA","settlementId":"s1"}"#,
        )
        .unwrap();
        assert!(tracker.on_wallet_event(&sub_ev, 100).unwrap().is_empty());
        assert!(tracker.has_pending_settlements());

        let fail_ev: WalletEventPayload = serde_json::from_str(
            r#"{"type":"orderTransactionFailed","orderHash":"0xaaaa","settlementId":"s1"}"#,
        )
        .unwrap();
        assert!(tracker.on_wallet_event(&fail_ev, 200).unwrap().is_empty());
        assert!(!tracker.has_pending_settlements());
        assert_eq!(tracker.session_net_fill_qty(), 0.0);

        let ok_ev: WalletEventPayload = serde_json::from_str(
            r#"{"type":"orderTransactionSuccess","orderId":"99","orderHash":"0xaaaa","settlementId":"s2","timestampMs":1734567890000,"fill":{"sharesWei":"10000000000000000000","priceWei":"400000000000000000","isMaker":false},"fee":{"amountWei":"50000000000000000","type":"COLLATERAL"}}"#,
        )
        .unwrap();
        let events = tracker.on_wallet_event(&ok_ev, 300).unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        match &events[1].event {
            OrderEvent::Filled {
                quantity,
                price,
                fee_quote,
                liquidity,
                left_book,
                ..
            } => {
                assert!((*quantity - 10.0).abs() < 1e-9);
                assert!((*price - 0.40).abs() < 1e-9);
                assert!((*fee_quote - 0.05).abs() < 1e-9);
                assert_eq!(*liquidity, FillLiquidity::Aggressive);
                assert!(*left_book);
            }
            other => panic!("expected Filled, got {other:?}"),
        }
        assert!((tracker.session_net_fill_qty() - 10.0).abs() < 1e-9);
        assert!(tracker.on_wallet_event(&ok_ev, 400).unwrap().is_empty());
    }

    #[test]
    fn unknown_fill_triggers_fatal_error() {
        let mut tracker = PredictOrderTracker::new(5330286);
        let ev: WalletEventPayload = serde_json::from_str(
            r#"{"type":"orderTransactionSuccess","orderHash":"0xdeadbeef","settlementId":"s9","fill":{"sharesWei":"1000000000000000000","priceWei":"500000000000000000"}}"#,
        )
        .unwrap();
        assert!(tracker.on_wallet_event(&ev, 500).is_err());
    }
}
