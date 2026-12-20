//! Order, fill, and two-step settlement state machine for Predict.fun
//! (`PREDICT` protocol V2).

mod reconcile;
mod ws;

pub use ws::{
    PredictWsFrame, WalletEventPayload, WsFeeData, WsFillData, WsHeartbeatReply, WsOrderDetails,
    WsSubscribeRequest, parse_ws_frame,
};

use super::rest::{
    CreateOrderResponse, RemoveOrdersResponse, RestActivity, RestOrder, activity_dedup_keys,
    classify_submit_reject,
};
use super::units::{WEI_SCALE, mul_div_round_u128, parse_wei_u128};
use crate::worker::{VenueEvent, now_timestamp_ns};
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use std::collections::{HashMap, HashSet};

pub(super) const FILL_EPSILON: f64 = 1e-9;
/// Tolerance for cross-channel price_wei matching (1e-9 USDT, absorbing
/// integer division rounding while distinguishing all 1e-6 Predict price ticks).
pub(super) const PRICE_WEI_MATCH_TOLERANCE: u128 = 1_000_000_000;

#[derive(Clone, Debug)]
pub(super) struct TrackedOrder {
    pub(super) internal_id: InternalOrderId,
    pub(super) order_hash_lower: String,
    pub(super) venue_order_id: Option<String>,
    pub(super) side: Side,
    pub(super) limit_price: f64,
    pub(super) quantity: f64,
    pub(super) filled_qty: f64,
    pub(super) accepted: bool,
    pub(super) rejected: bool,
    pub(super) cancel_requested: bool,
    pub(super) closed: bool,
    pub(super) pending_settlements: HashSet<String>,
    /// WS fills received via `settlementId` without a `transactionHash`.
    pub(super) unlinked_ws_fills: Vec<(u128, u128)>,
    /// REST `MATCH_SUCCESS` fills received without a `settlementId`
    /// `(shares_wei, price_wei, has_tx_hash)`, enabling reverse REST→WS
    /// cross-channel deduplication.
    pub(super) unlinked_rest_fills: Vec<(u128, u128, bool)>,
}

/// Stateful order, fill, and two-step settlement tracker for one Predict market.
#[derive(Debug)]
pub struct PredictOrderTracker {
    pub(super) market_id: u64,
    pub(super) orders: HashMap<InternalOrderId, TrackedOrder>,
    pub(super) by_hash: HashMap<String, InternalOrderId>,
    pub(super) by_venue_id: HashMap<String, InternalOrderId>,
    pub(super) seen_settlement_fills: HashSet<String>,
    pub(super) seen_tx_fills: HashSet<String>,
    pub(super) historical_activity_keys: HashSet<String>,
    pub(super) session_net_fill_qty: f64,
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

    pub fn historical_activity_keys(&self) -> &HashSet<String> {
        &self.historical_activity_keys
    }

    pub fn has_open_orders(&self) -> bool {
        self.orders.values().any(|o| !o.closed)
    }

    pub fn is_accepted(&self, internal_id: &InternalOrderId) -> bool {
        self.orders.get(internal_id).is_some_and(|o| o.accepted)
    }

    pub fn is_confirmed_fully_filled(&self, internal_id: &InternalOrderId) -> bool {
        self.orders
            .get(internal_id)
            .is_some_and(|o| o.filled_qty + FILL_EPSILON >= o.quantity)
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
                rejected: false,
                cancel_requested: false,
                closed: false,
                pending_settlements: HashSet::new(),
                unlinked_ws_fills: Vec::new(),
                unlinked_rest_fills: Vec::new(),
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
        // Only record a real venue orderId in `venue_order_id` / `by_venue_id`;
        // never pollute `venue_order_id` with `order_hash` so cancels fall back
        // to `POST /v2/orders/remove-by-hash` when `orderId` was omitted.
        let display_venue_id = if let Some(vid) = resp
            .resolved_order_id()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            order.venue_order_id = Some(vid.to_owned());
            self.by_venue_id.insert(vid.to_owned(), internal_id.clone());
            vid.to_owned()
        } else {
            order.order_hash_lower.clone()
        };

        let mut out = Vec::new();
        if !order.accepted && !order.closed {
            order.accepted = true;
            out.push(VenueEvent::local(OrderEvent::Accepted {
                timestamp: observed_ts,
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(display_venue_id),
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
        order.rejected = true;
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
        self.on_cancel_response_with_snapshot(internal_id, key, resp, None, observed_ts)
    }

    pub fn on_cancel_response_with_snapshot(
        &mut self,
        internal_id: &InternalOrderId,
        key: &str,
        resp: &RemoveOrdersResponse,
        noop_snapshot: Option<&RestOrder>,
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
            // Only emit OrderAlreadyFilled when full fill is confirmed (never
            // merely because an unconfirmed pending_settlement exists).
            let confirmed_filled = order.filled_qty + FILL_EPSILON >= order.quantity
                || noop_snapshot.is_some_and(RestOrder::is_filled);
            let reason = if confirmed_filled {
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
            // `rejected` indicates a live order temporarily locked by Predict's
            // speed bump (`removalLockedUntil`), NOT an inactive order.
            RejectReason::VenueError(
                "order removal temporarily rejected (removalLocked)".to_owned(),
            )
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
                    order.rejected = true;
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

                // Symmetric REST→WS reverse dedup: if REST `MATCH_SUCCESS`
                // already applied this fill without a `settlementId`, link and
                // drop the late WS duplicate.
                if let Some(shares_raw) = fill.executed_size_wei.as_deref()
                    && let Ok(shares_wei) = parse_wei_u128(shares_raw)
                {
                    let price_wei_opt = derive_price_wei_opt(
                        fill.executed_price_wei.as_deref(),
                        fill.executed_value_wei.as_deref(),
                        shares_wei,
                    );
                    let ws_has_tx = scoped_tx.is_some();
                    if let Some(order) = self.orders.get_mut(&internal_id)
                        && let Some(idx) = order.unlinked_rest_fills.iter().position(
                            |&(rec_shares, rec_price, rest_has_tx)| {
                                (!ws_has_tx || !rest_has_tx)
                                    && fills_match(
                                        (rec_shares, rec_price),
                                        shares_wei,
                                        price_wei_opt,
                                    )
                            },
                        )
                    {
                        order.unlinked_rest_fills.remove(idx);
                        if let Some(k) = scoped_sid {
                            self.seen_settlement_fills.insert(k);
                        }
                        if let Some(k) = scoped_tx {
                            self.seen_tx_fills.insert(k);
                        }
                        return Ok(Vec::new());
                    }
                }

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

    pub(super) fn record_venue_id(&mut self, internal_id: &InternalOrderId, vid: Option<&str>) {
        if let Some(vid) = vid.map(str::trim).filter(|s| !s.is_empty())
            && let Some(order) = self.orders.get_mut(internal_id)
        {
            order.venue_order_id = Some(vid.to_owned());
            self.by_venue_id.insert(vid.to_owned(), internal_id.clone());
        }
    }

    pub(super) fn resolve_internal_id(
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

pub(super) fn derive_price_wei_opt(
    price_wei_opt: Option<&str>,
    collateral_wei_opt: Option<&str>,
    shares_wei: u128,
) -> Option<u128> {
    if let Some(pw) = price_wei_opt.and_then(|p| parse_wei_u128(p).ok()) {
        return Some(pw);
    }
    if shares_wei > 0
        && let Some(col) = collateral_wei_opt.and_then(|c| parse_wei_u128(c).ok())
    {
        return mul_div_round_u128(col, WEI_SCALE, shares_wei);
    }
    None
}

pub(super) fn fills_match(
    recorded: (u128, u128),
    candidate_shares: u128,
    candidate_price_opt: Option<u128>,
) -> bool {
    recorded.0 == candidate_shares
        && candidate_price_opt
            .is_none_or(|p| recorded.1.abs_diff(p) <= PRICE_WEI_MATCH_TOLERANCE)
}

pub(super) fn wrap_event(event: OrderEvent, venue_ts: Option<Timestamp>) -> VenueEvent {
    match venue_ts {
        Some(_) => VenueEvent::venue(event),
        None => VenueEvent::local(event),
    }
}

pub(super) fn normalized_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub(super) fn normalized_lower_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
}

pub(super) fn scoped_key(order_hash_lower: &str, fill_key: &str) -> String {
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

#[cfg(test)]
mod tests;
