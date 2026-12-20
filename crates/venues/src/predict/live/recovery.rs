//! Reconnect recovery, order/fill/position reconciliation, and exit cleanup
//! for [`PredictWorker`].

use super::{
    BALANCE_TOLERANCE, PredictSocket, PredictWorker, VENUE_NAME, connect_and_subscribe_private_ws,
};
use crate::live_session::{
    self, drain_commands_during_recovery, retry_until_or_shutdown,
};
use crate::worker::{WorkerCommand, WorkerOutput, now_timestamp_ns};
use monte_core::InternalOrderId;
use monte_execution::ExecutionError;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep};

const EXIT_CANCEL_MAX_ATTEMPTS: usize = 5;
const EXIT_CANCEL_BUDGET: Duration = Duration::from_secs(6);
const EXIT_CANCEL_BACKOFFS_MS: [u64; 4] = [150, 300, 600, 1000];

impl PredictWorker {
    pub(super) async fn recover(
        &mut self,
        commands: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
    ) -> Result<Option<PredictSocket>, ExecutionError> {
        let settle_deadline = Instant::now() + self.limits.settle;
        let ambiguous_grace = if self.limits.settle >= Duration::from_secs(10) {
            Duration::from_secs(2)
        } else {
            self.limits
                .poll
                .saturating_mul(2)
                .max(Duration::from_millis(40))
        };
        let mut cancel_sent = false;
        let mut not_found_state: HashMap<InternalOrderId, (u32, Instant)> = HashMap::new();

        loop {
            if drain_commands_during_recovery(commands, output, VENUE_NAME) {
                return Ok(None);
            }
            let Some(reason) = self
                .poll_settlement(output, &mut cancel_sent, &mut not_found_state, ambiguous_grace)
                .await?
            else {
                break;
            };
            if Instant::now() >= settle_deadline {
                return Err(ExecutionError::new(reason));
            }
            if live_session::wait_poll_commands(self.limits.poll, commands, output, VENUE_NAME)
                .await
                .is_err()
            {
                return Ok(None);
            }
        }

        // Resolve/refresh JWT inside the reconnect retry loop so if a token is
        // revoked between settlement and WS subscribe, subsequent retries mint a
        // fresh JWT instead of re-sending the stale token until deadline expiry.
        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let ws_url = self.ws_url.clone();
        let rest = self.rest.clone();
        let attempt_counter = Arc::new(AtomicUsize::new(0));
        let ws_jwt_gen = Arc::new(AtomicU64::new(rest.jwt_generation()));

        let socket = match retry_until_or_shutdown(
            reconnect_deadline,
            "Predict private WS reconnect",
            commands,
            output,
            VENUE_NAME,
            || {
                let ws_url = ws_url.clone();
                let rest = rest.clone();
                let attempt_counter = Arc::clone(&attempt_counter);
                let ws_jwt_gen = Arc::clone(&ws_jwt_gen);
                async move {
                    let attempt = attempt_counter.fetch_add(1, Ordering::Relaxed);
                    let jwt = if attempt > 0 || rest.needs_jwt_renewal().await {
                        rest.authenticate()
                            .await
                            .map_err(|e| format!("Predict reconnect auth failed: {e}"))?
                    } else {
                        match rest.current_jwt().await {
                            Some(tok) => tok,
                            None => rest
                                .authenticate()
                                .await
                                .map_err(|e| format!("Predict reconnect auth failed: {e}"))?,
                        }
                    };
                    ws_jwt_gen.store(rest.jwt_generation(), Ordering::Release);
                    connect_and_subscribe_private_ws(
                        &ws_url,
                        rest.api_key_header(),
                        jwt.as_str(),
                    )
                    .await
                }
            },
        )
        .await
        {
            Some(Ok(s)) => s,
            None => return Ok(None),
            Some(Err(err)) => return Err(ExecutionError::new(err)),
        };

        self.ws_jwt_generation = ws_jwt_gen.load(Ordering::Acquire);

        if drain_commands_during_recovery(commands, output, VENUE_NAME) {
            return Ok(None);
        }

        Ok(Some(socket))
    }

    async fn poll_settlement(
        &mut self,
        output: &WorkerOutput,
        cancel_sent: &mut bool,
        not_found_state: &mut HashMap<InternalOrderId, (u32, Instant)>,
        ambiguous_grace: Duration,
    ) -> Result<Option<String>, ExecutionError> {
        let market_id = self.info.definition.market_id;

        // 1a. Explicitly intercept any pending ambiguous submits via
        //     `POST /v2/orders/remove-by-hash` so a late-arriving order cannot
        //     rest unmanaged or double-submit.
        let amb_hashes: Vec<String> = self
            .pending_ambiguous_submits
            .values()
            .filter(|a| !a.remove_by_hash_sent)
            .map(|a| a.order_hash.clone())
            .collect();
        if !amb_hashes.is_empty() {
            match self.rest.remove_orders_by_hash(&amb_hashes).await {
                Ok(resp) => {
                    let mut still_locked = false;
                    for amb in self.pending_ambiguous_submits.values_mut() {
                        if amb.remove_by_hash_sent {
                            continue;
                        }
                        let locked = resp
                            .rejected
                            .iter()
                            .chain(resp.pending.iter())
                            .any(|h| h.eq_ignore_ascii_case(&amb.order_hash));
                        if locked {
                            still_locked = true;
                        } else {
                            amb.remove_by_hash_sent = true;
                        }
                    }
                    if still_locked {
                        return Ok(Some(
                            "Predict reconnect remove-by-hash for ambiguous submit still locked/pending"
                                .to_owned(),
                        ));
                    }
                }
                Err(err) => {
                    return Ok(Some(format!(
                        "Predict reconnect remove-by-hash for ambiguous submit failed: {err}"
                    )));
                }
            }
        }

        // 1b. Cancel any open orders on this market so nothing rests unmanaged.
        if !*cancel_sent {
            match self.rest.get_open_orders(Some(market_id)).await {
                Ok(open) => {
                    let ids: Vec<String> = open
                        .into_iter()
                        .filter(|o| o.is_open() && o.market_id.is_none_or(|m| m == market_id))
                        .map(|o| o.id)
                        .collect();
                    if !ids.is_empty() {
                        if let Err(err) = self.rest.remove_orders_by_id(&ids).await {
                            return Ok(Some(format!(
                                "Predict reconnect cancel open orders failed: {err}"
                            )));
                        }
                    }
                    *cancel_sent = true;
                }
                Err(err) => {
                    return Ok(Some(format!("Predict reconnect GET /v2/orders: {err}")));
                }
            }
        }

        // 2. Reconcile MATCH_SUCCESS fills since the session watermark, stopping
        //    pagination early upon crossing cutoff or hitting seeded history.
        let mut activity = match self
            .rest
            .get_match_activity_since(
                Some(market_id),
                Some(self.activity_cutoff_ns),
                Some(self.tracker.historical_activity_keys()),
            )
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                return Ok(Some(format!(
                    "Predict reconnect GET /v2/account/activity: {err}"
                )));
            }
        };
        // Predict returns activity newest-first; reconcile oldest-first so
        // multi-fill orders emit Accepted/Filled in ascending venue-ts order.
        if activity.len() >= 2
            && let (Some(first_ts), Some(last_ts)) = (
                activity.first().and_then(|a| a.event_ts_ns()),
                activity.last().and_then(|a| a.event_ts_ns()),
            )
            && first_ts > last_ts
        {
            activity.reverse();
        }
        let observed_ts = now_timestamp_ns();
        for act in &activity {
            let events = self.tracker.reconcile_activity(act, observed_ts)?;
            output.emit_all(events);
        }

        // 3. Reconcile every tracked open order (and any ambiguous submit) via
        //    GET /v2/orders/{hash}. Unaccepted 404s wait for a grace window and
        //    at least two consecutive 404s + empty open orders + balanced shares
        //    before settling as `NotSent`.
        let tracked_open = self.tracker.open_order_hashes();
        let mut waiting_for_404_grace = false;
        let mut ready_not_sent: Vec<InternalOrderId> = Vec::new();
        for (internal_id, hash) in tracked_open {
            let snap = match self.rest.get_order_by_hash(&hash).await {
                Ok(s) => s,
                Err(err) => {
                    return Ok(Some(format!(
                        "Predict reconnect GET /v2/orders/{hash}: {err}"
                    )));
                }
            };
            if let Some(ref order) = snap
                && order.is_open()
            {
                let _ = self
                    .rest
                    .remove_orders_by_id(std::slice::from_ref(&order.id))
                    .await;
                not_found_state.remove(&internal_id);
                *cancel_sent = false;
                return Ok(Some(format!(
                    "Predict order {hash} is still open during recovery"
                )));
            }
            if snap.is_none() && !self.tracker.is_accepted(&internal_id) {
                let default_start = self
                    .pending_ambiguous_submits
                    .get(&internal_id)
                    .map(|a| a.started_at)
                    .unwrap_or_else(Instant::now);
                let entry = not_found_state
                    .entry(internal_id.clone())
                    .or_insert((0, default_start));
                entry.0 = entry.0.saturating_add(1);
                if entry.0 < 2 || entry.1.elapsed() < ambiguous_grace {
                    waiting_for_404_grace = true;
                } else {
                    ready_not_sent.push(internal_id);
                }
                continue;
            }
            not_found_state.remove(&internal_id);
            let events =
                self.tracker
                    .reconcile_order_snapshot(&internal_id, snap.as_ref(), now_timestamp_ns());
            output.emit_all(events);
        }

        if waiting_for_404_grace {
            return Ok(Some(
                "Predict reconnect confirming ambiguous submit 404 grace window".to_owned(),
            ));
        }

        let ready_set: HashSet<&InternalOrderId> = ready_not_sent.iter().collect();
        let remaining_unsettled = self
            .tracker
            .open_order_hashes()
            .into_iter()
            .any(|(id, _)| !ready_set.contains(&id));
        if remaining_unsettled {
            return Ok(Some(
                "Predict reconnect still has tracked open order(s)".to_owned(),
            ));
        }

        // 4. Verify no live orders remain on this market.
        match self.rest.get_open_orders(Some(market_id)).await {
            Ok(open) => {
                let remaining: Vec<String> = open
                    .into_iter()
                    .filter(|o| o.is_open() && o.market_id.is_none_or(|m| m == market_id))
                    .map(|o| o.id)
                    .collect();
                if !remaining.is_empty() {
                    *cancel_sent = false;
                    return Ok(Some(format!(
                        "Predict reconnect still sees {} live venue order(s)",
                        remaining.len()
                    )));
                }
            }
            Err(err) => {
                return Ok(Some(format!(
                    "Predict reconnect open-orders confirmation: {err}"
                )));
            }
        }

        // 5. Reconcile outcome share balance against starting_balance + session fills.
        let actual_balance = match self
            .rest
            .get_position_shares(market_id, &self.info.definition.token_id)
            .await
        {
            Ok(bal) => bal,
            Err(err) => {
                return Ok(Some(format!("Predict reconnect GET /v1/positions: {err}")));
            }
        };
        let expected_balance = self.starting_balance + self.tracker.session_net_fill_qty();
        if (actual_balance - expected_balance).abs() > BALANCE_TOLERANCE {
            return Ok(Some(format!(
                "Predict balance mismatch after reconnect: expected {expected_balance:.6} shares, account holds {actual_balance:.6}"
            )));
        }

        // 6. All four conditions (remove-by-hash, >=2x 404 + grace, empty open
        //    orders, matching share balance) hold: finalize deferred NotSent.
        let finalize_ts = now_timestamp_ns();
        for internal_id in ready_not_sent {
            let events = self
                .tracker
                .reconcile_order_snapshot(&internal_id, None, finalize_ts);
            output.emit_all(events);
        }

        if self.tracker.has_open_orders() {
            return Ok(Some(
                "Predict reconnect still has tracked open order(s)".to_owned(),
            ));
        }

        self.pending_ambiguous_submits.clear();
        self.tracker.clear_pending_settlements();
        Ok(None)
    }

    pub(super) async fn cancel_all_on_exit(&self, force: bool) {
        if !force
            && !self.tracker.has_open_orders()
            && self.pending_ambiguous_submits.is_empty()
        {
            return;
        }
        let market_id = self.info.definition.market_id;
        let deadline = Instant::now() + EXIT_CANCEL_BUDGET;
        let mut residual_ids: Vec<String> = Vec::new();
        let mut last_error: Option<String> = None;

        for attempt in 0..EXIT_CANCEL_MAX_ATTEMPTS {
            let mut need_retry = false;
            residual_ids.clear();

            match self.rest.get_open_orders(Some(market_id)).await {
                Ok(open) => {
                    let ids: Vec<String> = open
                        .into_iter()
                        .filter(|o| o.is_open() && o.market_id.is_none_or(|m| m == market_id))
                        .map(|o| o.id)
                        .collect();
                    if !ids.is_empty() {
                        match self.rest.remove_orders_by_id(&ids).await {
                            Ok(resp) => {
                                if !resp.rejected.is_empty() || !resp.pending.is_empty() {
                                    need_retry = true;
                                    residual_ids = ids;
                                    last_error = Some(format!(
                                        "remove_orders_by_id left rejected={:?} pending={:?}",
                                        resp.rejected, resp.pending
                                    ));
                                }
                            }
                            Err(err) => {
                                need_retry = true;
                                residual_ids = ids;
                                last_error = Some(format!("remove_orders_by_id failed: {err}"));
                            }
                        }
                    }
                }
                Err(err) => {
                    need_retry = true;
                    last_error = Some(format!("GET /v2/orders failed: {err}"));
                }
            }

            let mut hashes: Vec<String> = self
                .tracker
                .open_order_hashes()
                .into_iter()
                .map(|(_, h)| h)
                .collect();
            for amb in self.pending_ambiguous_submits.values() {
                if !hashes.iter().any(|h| h.eq_ignore_ascii_case(&amb.order_hash)) {
                    hashes.push(amb.order_hash.clone());
                }
            }
            if !hashes.is_empty() {
                match self.rest.remove_orders_by_hash(&hashes).await {
                    Ok(resp) => {
                        if !resp.rejected.is_empty() || !resp.pending.is_empty() {
                            need_retry = true;
                            last_error = Some(format!(
                                "remove_orders_by_hash left rejected={:?} pending={:?}",
                                resp.rejected, resp.pending
                            ));
                        }
                    }
                    Err(err) => {
                        need_retry = true;
                        last_error = Some(format!("remove_orders_by_hash failed: {err}"));
                    }
                }
            }

            if !need_retry {
                match self.rest.get_open_orders(Some(market_id)).await {
                    Ok(open) => {
                        let remaining: Vec<String> = open
                            .into_iter()
                            .filter(|o| o.is_open() && o.market_id.is_none_or(|m| m == market_id))
                            .map(|o| o.id)
                            .collect();
                        if remaining.is_empty() {
                            return;
                        }
                        residual_ids = remaining;
                        last_error = Some("open orders remained after cancel".to_owned());
                    }
                    Err(err) => {
                        last_error = Some(format!("post-cancel GET /v2/orders failed: {err}"));
                    }
                }
            }

            if attempt + 1 >= EXIT_CANCEL_MAX_ATTEMPTS || Instant::now() >= deadline {
                break;
            }
            let backoff = Duration::from_millis(
                EXIT_CANCEL_BACKOFFS_MS[attempt.min(EXIT_CANCEL_BACKOFFS_MS.len() - 1)],
            );
            let remaining_budget = deadline.saturating_duration_since(Instant::now());
            sleep(backoff.min(remaining_budget)).await;
        }

        if !residual_ids.is_empty() || last_error.is_some() {
            eprintln!(
                "WARN {VENUE_NAME}: cancel_all_on_exit finished with residual open orders on market {market_id} (ids={residual_ids:?}, last_error={last_error:?})"
            );
        }
    }
}
