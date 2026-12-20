//! REST activity reconciliation, order snapshot reconciliation, fee-asset
//! inference, and confirmed-fill accounting for [`PredictOrderTracker`].

use super::super::rest::{RestActivity, RestOrder, activity_dedup_keys, parse_rfc3339_to_ns};
use super::super::units::{WEI_SCALE, mul_div_round_u128, parse_wei_u128, wei_to_f64};
use super::{
    FILL_EPSILON, PredictOrderTracker, derive_price_wei_opt, fills_match, normalized_lower_opt,
    normalized_opt, scoped_key, wrap_event,
};
use crate::worker::{VenueEvent, now_timestamp_ns};
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};

impl PredictOrderTracker {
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
            return Err(ExecutionError::new(format!(
                "Predict MATCH_SUCCESS activity missing dedup identifiers (marketId={:?}, orderHash={:?}, orderId={:?})",
                act.market_id, act.order_hash, act.order_id
            )));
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
        let collateral_opt = act.resolved_collateral_wei();
        if scoped_sid.is_none()
            && let Some(ref tx_key) = scoped_tx
            && let Some(shares_raw) = shares_opt
            && let Ok(shares_wei) = parse_wei_u128(shares_raw)
        {
            let price_wei_opt = derive_price_wei_opt(price_opt, collateral_opt, shares_wei);
            if let Some(order) = self.orders.get_mut(&internal_id)
                && let Some(idx) = order
                    .unlinked_ws_fills
                    .iter()
                    .position(|&entry| fills_match(entry, shares_wei, price_wei_opt))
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
        let venue_ts = act.event_ts_ns();

        let (events, shares_wei, price_wei) = self.apply_confirmed_fill(
            &internal_id,
            fill_id,
            shares_opt,
            price_opt,
            collateral_opt,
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
        } else if let Some(order) = self.orders.get_mut(&internal_id) {
            order
                .unlinked_rest_fills
                .push((shares_wei, price_wei, raw_tx.is_some()));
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
                order.rejected = true;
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

        let venue_ts = snap.updated_at.as_deref().and_then(parse_rfc3339_to_ns);
        let ts = venue_ts.unwrap_or(observed_ts);

        let mut out = Vec::new();
        if order.venue_order_id.is_none() {
            order.venue_order_id = Some(snap.id.clone());
            self.by_venue_id
                .insert(snap.id.clone(), internal_id.clone());
        }
        if !order.accepted {
            order.accepted = true;
            out.push(wrap_event(
                OrderEvent::Accepted {
                    timestamp: ts,
                    internal_order_id: internal_id.clone(),
                    venue_order_id: VenueOrderId::from(snap.id.clone()),
                    transaction_hash: None,
                },
                venue_ts,
            ));
        }
        if snap.is_open() {
            return out;
        }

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
                timestamp: ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        } else if order.cancel_requested {
            OrderEvent::CancelAccepted {
                timestamp: ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp: ts,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            }
        };
        out.push(wrap_event(event, venue_ts));
        out
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_confirmed_fill(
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
        if order.rejected {
            return Err(ExecutionError::new(format!(
                "Predict received fill {fill_id} for already-rejected order {}",
                internal_id.as_str()
            )));
        }
        if !order.accepted && order.closed {
            return Err(ExecutionError::new(format!(
                "Predict received fill {fill_id} for closed unaccepted order {}",
                internal_id.as_str()
            )));
        }
        if order.filled_qty + quantity > order.quantity + FILL_EPSILON {
            return Err(ExecutionError::new(format!(
                "Predict overfill on order {}: filled {:.9} + {:.9} exceeds quantity {:.9} (fill_id={fill_id})",
                internal_id.as_str(),
                order.filled_qty,
                quantity,
                order.quantity
            )));
        }

        let collateral_wei_parsed = match collateral_wei_opt {
            Some(raw) => Some(parse_wei_u128(raw).map_err(ExecutionError::new)?),
            None => None,
        };
        let fee_wei = match fee_wei_opt {
            Some(raw) => parse_wei_u128(raw).map_err(ExecutionError::new)?,
            None => 0,
        };
        let fee_raw = wei_to_f64(fee_wei);
        let explicit_price_wei = match price_wei_opt {
            Some(raw) => Some(parse_wei_u128(raw).map_err(ExecutionError::new)?),
            None => None,
        };
        let limit_price_wei = (order.limit_price * (WEI_SCALE as f64)).round() as u128;
        let fee_in_shares = infer_fee_in_shares(
            order.side,
            fee_type_opt,
            fee_wei,
            shares_wei,
            explicit_price_wei,
            limit_price_wei,
            collateral_wei_parsed,
        );
        let (price, price_wei) = if let Some(pw) = explicit_price_wei {
            (wei_to_f64(pw), pw)
        } else if let Some(col_wei) = collateral_wei_parsed {
            let effective_col = if order.side == Side::Buy && !fee_in_shares && col_wei > fee_wei {
                col_wei - fee_wei
            } else {
                col_wei
            };
            let pw = mul_div_round_u128(effective_col, WEI_SCALE, shares_wei).ok_or_else(|| {
                ExecutionError::new(format!(
                    "Predict fill {fill_id} collateral/shares price overflow"
                ))
            })?;
            (wei_to_f64(pw), pw)
        } else {
            (order.limit_price, limit_price_wei)
        };
        if !price.is_finite() || price <= 0.0 {
            return Err(ExecutionError::new(format!(
                "Predict fill {fill_id} has non-positive price {price}"
            )));
        }
        let (fee_quote, fee_shares) = if fee_in_shares {
            (fee_raw * price, fee_raw)
        } else {
            (fee_raw, 0.0)
        };

        let mut out = Vec::new();
        if !order.accepted && !order.closed {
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
        // On Predict / CTF Exchange: Buy receives `quantity - fee_shares` shares;
        // Sell always transfers out `quantity` shares (fees come out of USDT proceeds).
        match order.side {
            Side::Buy => self.session_net_fill_qty += quantity - fee_shares,
            Side::Sell => self.session_net_fill_qty -= quantity,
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
}

/// Infer whether an untyped REST `fee` wei string was deducted in `SHARES`
/// (returning `true`) or `COLLATERAL` USDT (returning `false`).
fn infer_fee_in_shares(
    side: Side,
    fee_type_opt: Option<&str>,
    fee_wei: u128,
    shares_wei: u128,
    explicit_price_wei: Option<u128>,
    limit_price_wei: u128,
    collateral_wei_opt: Option<u128>,
) -> bool {
    if fee_wei == 0 {
        return false;
    }
    if let Some(t) = fee_type_opt {
        if t.eq_ignore_ascii_case("SHARES") {
            return true;
        }
        if t.eq_ignore_ascii_case("COLLATERAL") {
            return false;
        }
    }
    match side {
        // Sell proceeds are USDT collateral; fees are deducted in COLLATERAL.
        Side::Sell => false,
        // Buy proceeds are outcome shares: compare collateralAmount against
        // amount * reference_price (using explicit price when available, else
        // the order's limit price to avoid a tautology from col/shares).
        // If collateralAmount ≈ gross + fee, fee was paid in COLLATERAL;
        // otherwise fee was deducted in SHARES.
        Side::Buy => {
            let ref_price_wei = explicit_price_wei.unwrap_or(limit_price_wei);
            if let Some(col_wei) = collateral_wei_opt
                && let Some(gross_wei) = mul_div_round_u128(shares_wei, ref_price_wei, WEI_SCALE)
            {
                let diff_with_fee = col_wei.abs_diff(gross_wei.saturating_add(fee_wei));
                let diff_gross = col_wei.abs_diff(gross_wei);
                if col_wei > gross_wei && diff_with_fee < diff_gross {
                    return false;
                }
                return true;
            }
            true
        }
    }
}
