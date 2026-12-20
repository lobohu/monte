//! Order, fill, and two-step settlement state machine for Predict.fun
//! (`PREDICT` protocol V2).

mod ws;

pub use ws::{
    PredictWsFrame, WalletEventPayload, WsFeeData, WsFillData, WsHeartbeatReply, WsOrderDetails,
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
    /// WS fills received via `settlementId` without a `transactionHash` (official
    /// Predict WS omits `transactionHash`, whereas REST `GET /v2/account/activity`
    /// omits `settlementId` and sends `transactionHash`). Stored as
    /// `(shares_wei, price_wei)` so reconnect reconciliation links and deduplicates
    /// cross-channel fills cleanly even for repeated identical partial fills.
    unlinked_ws_fills: Vec<(u128, u128)>,
}

/// Stateful order, fill, and two-step settlement tracker for one Predict market.
#[derive(Debug)]
pub struct PredictOrderTracker {
    market_id: u64,
    orders: HashMap<InternalOrderId, TrackedOrder>,
    by_hash: HashMap<String, InternalOrderId>,
    by_venue_id: HashMap<String, InternalOrderId>,
    seen_settlement_fills: HashSet<String>,
    seen_tx_fills: HashSet<String>,
    historical_activity_keys: HashSet<String>,
    session_net_fill_qty: f64,
}

impl PredictOrderTracker {
    pub fn new(market_id: u64) -> Self {
        Self {
            market_id,
            orders: HashMap::new(),
            by_hash: HashMap::new(),
            by_venue_id: HashMap::new(),
            seen_settlement_fills: HashSet::new(),
            seen_tx_fills: HashSet::new(),
            historical_activity_keys: HashSet::new(),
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

    pub fn clear_pending_settlements(&mut self) {
        for order in self.orders.values_mut() {
            order.pending_settlements.clear();
        }
    }

    pub fn open_order_hashes(&self) -> Vec<(InternalOrderId, String)> {
        self.orders
            .values()
            .filter(|o| !o.closed)
            .map(|o| (o.internal_id.clone(), o.order_hash_lower.clone()))
            .collect()
    }

    pub fn open_order_hash_for(&self, internal_id: &InternalOrderId) -> Option<String> {
        self.orders
            .get(internal_id)
            .filter(|o| !o.closed)
            .map(|o| o.order_hash_lower.clone())
    }

    pub fn open_venue_id_for(&self, internal_id: &InternalOrderId) -> Option<String> {
        self.orders
            .get(internal_id)
            .filter(|o| !o.closed)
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
                unlinked_ws_fills: Vec::new(),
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
            .resolved_order_id()
            .map(str::to_owned)
            .unwrap_or_else(|| order.order_hash_lower.clone());
        order.venue_order_id = Some(venue_id.clone());
        self.by_venue_id.insert(venue_id.clone(), internal_id.clone());

        let mut out = Vec::new();
        if !order.accepted && !order.closed {
            order.accepted = true;
            out.push(VenueEvent::local(OrderEvent::Accepted {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(venue_id),
                transaction_hash: None,
            }));
        }
        if !order.closed
            && matches!(
                resp.resolved_status()
                    .map(str::to_ascii_uppercase)
                    .as_deref(),
                Some("EXPIRED" | "CANCELLED" | "CANCELED" | "INVALIDATED")
            )
        {
            order.closed = true;
            out.push(VenueEvent::local(OrderEvent::Expired {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }));
        }
        out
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
            let reason = if order.filled_qty + FILL_EPSILON >= order.quantity
                || !order.pending_settlements.is_empty()
            {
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
            for key in activity_dedup_keys(act) {
                self.historical_activity_keys.insert(key);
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
        if let Some(mid) = ev.resolved_market_id()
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
                self.record_venue_id(&internal_id, ev.order_id.as_deref());
                let order = self.orders.get_mut(&internal_id).unwrap();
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
                let ts = venue_ts.unwrap_or(observed_ts);
                let event = if order.accepted {
                    OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }
                } else {
                    let reason = classify_submit_reject(None, &ev.reject_detail());
                    OrderEvent::Rejected {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        reason,
                        transaction_hash: None,
                    }
                };
                Ok(vec![wrap_event(event, venue_ts)])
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
                self.record_venue_id(&internal_id, ev.order_id.as_deref());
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
                self.record_venue_id(&internal_id, ev.order_id.as_deref());
                let order_hash = self.orders[&internal_id].order_hash_lower.clone();
                let raw_sid = normalized_opt(ev.settlement_id.as_deref());
                let raw_tx = normalized_lower_opt(ev.transaction_hash.as_deref());
                let settle_key =
                    settlement_key(ev.settlement_id.as_deref(), ev.transaction_hash.as_deref());
                if let Some(order) = self.orders.get_mut(&internal_id) {
                    order.pending_settlements.remove(&settle_key);
                }

                let scoped_sid = raw_sid.as_deref().map(|s| scoped_key(&order_hash, s));
                let scoped_tx = raw_tx.as_deref().map(|t| scoped_key(&order_hash, t));
                if scoped_sid
                    .as_ref()
                    .is_some_and(|k| self.seen_settlement_fills.contains(k))
                    || scoped_tx
                        .as_ref()
                        .is_some_and(|k| self.seen_tx_fills.contains(k))
                {
                    if let Some(k) = scoped_sid {
                        self.seen_settlement_fills.insert(k);
                    }
                    if let Some(k) = scoped_tx {
                        self.seen_tx_fills.insert(k);
                    }
                    return Ok(Vec::new());
                }

                let fill = ev.fill.as_ref().ok_or_else(|| {
                    ExecutionError::new(format!(
                        "Predict orderTransactionSuccess {settle_key} missing exact wei fill payload"
                    ))
                })?;
                let (events, shares_wei, price_wei) = self.apply_confirmed_fill(
                    &internal_id,
                    settle_key,
                    fill.executed_size_wei.as_deref(),
                    fill.executed_price_wei.as_deref(),
                    fill.executed_value_wei.as_deref(),
                    ev.is_maker.or(fill.is_maker),
                    fill.role.as_deref(),
                    ev.fee.as_ref().and_then(|f| f.amount_wei.as_deref()),
                    ev.fee.as_ref().and_then(|f| f.fee_type.as_deref()),
                    ev.transaction_hash.clone(),
                    venue_ts,
                    observed_ts,
                )?;
                if let Some(k) = scoped_sid {
                    self.seen_settlement_fills.insert(k);
                }
                if let Some(k) = scoped_tx {
                    self.seen_tx_fills.insert(k);
                } else if let Some(order) = self.orders.get_mut(&internal_id) {
                    order.unlinked_ws_fills.push((shares_wei, price_wei));
                }
                Ok(events)
            }
            _ => Ok(Vec::new()),
        }
    }

    pub fn reconcile_activity(
        &mut self,
        act: &RestActivity,
        observed_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !act.is_match_success() {
            return Ok(Vec::new());
        }
        let hist_keys = activity_dedup_keys(act);
        if hist_keys.is_empty() {
            return Ok(Vec::new());
        }
        if hist_keys
            .iter()
            .any(|k| self.historical_activity_keys.contains(k))
        {
            return Ok(Vec::new());
        }

        let resolved_id =
            self.resolve_internal_id(act.order_hash.as_deref(), act.order_id.as_deref());
        let Some(internal_id) = resolved_id else {
            if act.market_id.is_none() || act.market_id == Some(self.market_id) {
                return Err(ExecutionError::new(format!(
                    "Predict recovery found unknown MATCH_SUCCESS fill (tx={:?}, orderHash={:?}, orderId={:?})",
                    act.transaction_hash, act.order_hash, act.order_id
                )));
            }
            return Ok(Vec::new());
        };

        let order_hash = self.orders[&internal_id].order_hash_lower.clone();
        let raw_sid = normalized_opt(act.settlement_id.as_deref());
        let raw_tx = normalized_lower_opt(act.transaction_hash.as_deref());
        let fallback_id = normalized_opt(act.id.as_deref());

        let scoped_sid = raw_sid.as_deref().map(|s| scoped_key(&order_hash, s));
        let scoped_tx = raw_tx
            .as_deref()
            .or(fallback_id.as_deref())
            .map(|t| scoped_key(&order_hash, t));

        if scoped_sid
            .as_ref()
            .is_some_and(|k| self.seen_settlement_fills.contains(k))
            || scoped_tx
                .as_ref()
                .is_some_and(|k| self.seen_tx_fills.contains(k))
        {
            if let Some(k) = scoped_sid {
                self.seen_settlement_fills.insert(k);
            }
            if let Some(k) = scoped_tx {
                self.seen_tx_fills.insert(k);
            }
            return Ok(Vec::new());
        }

        let shares_opt = act.resolved_shares_wei();
        let price_opt = act.resolved_price_wei();
        if scoped_sid.is_none()
            && let Some(ref tx_key) = scoped_tx
            && let Some(shares_raw) = shares_opt
            && let Ok(shares_wei) = parse_wei_u128(shares_raw)
        {
            let price_wei_opt = price_opt.and_then(|p| parse_wei_u128(p).ok());
            if let Some(order) = self.orders.get_mut(&internal_id)
                && let Some(idx) = order.unlinked_ws_fills.iter().position(|&(sw, pw)| {
                    sw == shares_wei && price_wei_opt.is_none_or(|p| p == pw)
                })
            {
                order.unlinked_ws_fills.remove(idx);
                self.seen_tx_fills.insert(tx_key.clone());
                return Ok(Vec::new());
            }
        }

        let fill_id = raw_sid
            .clone()
            .or_else(|| raw_tx.clone())
            .or(fallback_id)
            .unwrap_or_else(|| format!("fill-{}", now_timestamp_ns()));
        if let Some(order) = self.orders.get_mut(&internal_id) {
            order.pending_settlements.remove(&fill_id);
        }

        let is_maker = act.fill.as_ref().and_then(|f| f.is_maker);
        let venue_ts = act
            .timestamp_ms
            .and_then(normalize_epoch_to_ns)
            .or_else(|| act.created_at.as_deref().and_then(parse_rfc3339_to_ns));

        let (events, _, _) = self.apply_confirmed_fill(
            &internal_id,
            fill_id,
            shares_opt,
            price_opt,
            act.resolved_collateral_wei(),
            is_maker,
            act.role.as_deref(),
            act.resolved_fee_wei(),
            act.resolved_fee_type(),
            act.transaction_hash.clone(),
            venue_ts,
            observed_ts,
        )?;
        if let Some(k) = scoped_sid {
            self.seen_settlement_fills.insert(k);
        }
        if let Some(k) = scoped_tx {
            self.seen_tx_fills.insert(k);
        }
        Ok(events)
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

        // Wait for missing `MATCH_SUCCESS` activity before closing an order
        // whose venue `amountFilled` / `FILLED` status exceeds our accounted fills.
        let missing_reported_fill = snap
            .amount_filled_wei()
            .is_some_and(|w| wei_to_f64(w) > order.filled_qty + FILL_EPSILON);
        let missing_full_fill =
            snap.is_filled() && order.filled_qty + FILL_EPSILON < order.quantity;
        if missing_reported_fill || missing_full_fill {
            return out;
        }

        order.closed = true;
        if snap.is_filled() {
            return out;
        }
        let event = if (snap.is_expired() || snap.is_invalidated()) && !order.cancel_requested {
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

    fn record_venue_id(&mut self, internal_id: &InternalOrderId, vid: Option<&str>) {
        if let Some(vid) = vid.map(str::trim).filter(|s| !s.is_empty())
            && let Some(order) = self.orders.get_mut(internal_id)
        {
            order.venue_order_id = Some(vid.to_owned());
            self.by_venue_id.insert(vid.to_owned(), internal_id.clone());
        }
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
    ) -> Result<(Vec<VenueEvent>, u128, u128), ExecutionError> {
        let shares_wei = shares_wei_opt
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Predict fill {fill_id} missing exact executedSizeWei"
                ))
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

        let (price, price_wei) = if let Some(raw) = price_wei_opt {
            let pw = parse_wei_u128(raw).map_err(ExecutionError::new)?;
            (wei_to_f64(pw), pw)
        } else if let Some(col_raw) = collateral_wei_opt {
            let col = wei_to_f64(parse_wei_u128(col_raw).map_err(ExecutionError::new)?);
            let p = col / quantity;
            (p, (p * 1e18).round() as u128)
        } else {
            (order.limit_price, (order.limit_price * 1e18).round() as u128)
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
        Ok((out, shares_wei, price_wei))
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

fn normalized_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn normalized_lower_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
}

fn scoped_key(order_hash_lower: &str, fill_key: &str) -> String {
    format!("{order_hash_lower}:{fill_key}")
}

fn settlement_key(settlement_id: Option<&str>, tx_hash: Option<&str>) -> String {
    if let Some(sid) = normalized_opt(settlement_id) {
        return sid;
    }
    if let Some(tx) = normalized_lower_opt(tx_hash) {
        return tx;
    }
    format!("fill-{}", now_timestamp_ns())
}

fn activity_dedup_keys(act: &RestActivity) -> Vec<String> {
    let scope = act
        .order_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .or_else(|| normalized_opt(act.order_id.as_deref()))
        .unwrap_or_default();
    let mut keys = Vec::new();
    if let Some(sid) = normalized_opt(act.settlement_id.as_deref()) {
        keys.push(format!("sid:{scope}:{sid}"));
    }
    if let Some(tx) = normalized_lower_opt(act.transaction_hash.as_deref()) {
        keys.push(format!("tx:{scope}:{tx}"));
    }
    if let Some(id) = normalized_opt(act.id.as_deref()) {
        keys.push(format!("id:{scope}:{id}"));
    }
    keys
}

#[cfg(test)]
mod tests;
