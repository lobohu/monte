//! Reconnect recovery, order/fill/position reconciliation, and exit cleanup
//! for [`PredictWorker`].

use super::{
    BALANCE_TOLERANCE, PredictSocket, PredictWorker, VENUE_NAME, connect_and_subscribe_private_ws,
};
use crate::live_session::{
    self, drain_commands_during_recovery, retry_until_or_shutdown,
};
use crate::worker::{WorkerCommand, WorkerOutput, now_timestamp_ns};
use monte_execution::ExecutionError;
use tokio::sync::mpsc;
use tokio::time::Instant;

impl PredictWorker {
    pub(super) async fn recover(
        &mut self,
        commands: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
    ) -> Result<Option<PredictSocket>, ExecutionError> {
        let settle_deadline = Instant::now() + self.limits.settle;
        let mut cancel_sent = false;

        loop {
            if drain_commands_during_recovery(commands, output, VENUE_NAME) {
                return Ok(None);
            }
            let Some(reason) = self.poll_settlement(output, &mut cancel_sent).await? else {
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

        // Refresh JWT if expired or due for renewal before opening fresh WS.
        let jwt = if self.rest.needs_jwt_renewal().await {
            self.rest
                .authenticate()
                .await
                .map_err(|e| ExecutionError::new(format!("Predict reconnect auth failed: {e}")))?
        } else {
            match self.rest.current_jwt().await {
                Some(tok) => tok,
                None => self.rest.authenticate().await.map_err(|e| {
                    ExecutionError::new(format!("Predict reconnect auth failed: {e}"))
                })?,
            }
        };

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let ws_url = self.ws_url.clone();
        let api_key = self.rest.api_key_header();
        let jwt_ref = jwt.as_str();

        let socket = match retry_until_or_shutdown(
            reconnect_deadline,
            "Predict private WS reconnect",
            commands,
            output,
            VENUE_NAME,
            || connect_and_subscribe_private_ws(&ws_url, api_key, jwt_ref),
        )
        .await
        {
            Some(Ok(s)) => s,
            None => return Ok(None),
            Some(Err(err)) => return Err(ExecutionError::new(err)),
        };

        if drain_commands_during_recovery(commands, output, VENUE_NAME) {
            return Ok(None);
        }

        Ok(Some(socket))
    }

    async fn poll_settlement(
        &mut self,
        output: &WorkerOutput,
        cancel_sent: &mut bool,
    ) -> Result<Option<String>, ExecutionError> {
        let market_id = self.info.definition.market_id;

        // 1. Cancel any open orders on this market so nothing rests unmanaged.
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

        // 2. Reconcile MATCH_SUCCESS fills first (fatal on any unknown fill).
        let activity = match self.rest.get_match_activity(Some(market_id)).await {
            Ok(rows) => rows,
            Err(err) => {
                return Ok(Some(format!(
                    "Predict reconnect GET /v2/account/activity: {err}"
                )));
            }
        };
        let observed_ts = now_timestamp_ns();
        for act in &activity {
            let events = self.tracker.reconcile_activity(act, observed_ts)?;
            output.emit_all(events);
        }

        // 3. Reconcile every tracked open order (and any ambiguous submit) via
        //    GET /v2/orders/{hash}.
        let tracked_open = self.tracker.open_order_hashes();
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
                *cancel_sent = false;
                return Ok(Some(format!(
                    "Predict order {hash} is still open during recovery"
                )));
            }
            let events = self
                .tracker
                .reconcile_order_snapshot(&internal_id, snap.as_ref(), now_timestamp_ns());
            output.emit_all(events);
            if self
                .pending_ambiguous_submit
                .as_ref()
                .is_some_and(|(pid, _, _)| pid == &internal_id)
            {
                self.pending_ambiguous_submit = None;
            }
        }

        if self.tracker.has_open_orders() {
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
        if (actual_balance - expected_balance).abs() <= BALANCE_TOLERANCE {
            // All tracked orders are closed, zero orders remain open on this
            // market, and on-chain share balance matches accounted fills, so
            // any pre-disconnect `orderTransactionSubmitted` either settled
            // (reconciled above) or reverted while disconnected.
            self.tracker.clear_pending_settlements();
            return Ok(None);
        }
        Ok(Some(format!(
            "Predict balance mismatch after reconnect: expected {expected_balance:.6} shares, account holds {actual_balance:.6}"
        )))
    }

    pub(super) async fn cancel_all_on_exit(&self, force: bool) {
        if !force
            && !self.tracker.has_open_orders()
            && self.pending_ambiguous_submit.is_none()
        {
            return;
        }
        let market_id = self.info.definition.market_id;
        if let Ok(open) = self.rest.get_open_orders(Some(market_id)).await {
            let ids: Vec<String> = open
                .into_iter()
                .filter(|o| o.is_open() && o.market_id.is_none_or(|m| m == market_id))
                .map(|o| o.id)
                .collect();
            if !ids.is_empty() {
                let _ = self.rest.remove_orders_by_id(&ids).await;
            }
        }
        let tracked_hashes: Vec<String> = self
            .tracker
            .open_order_hashes()
            .into_iter()
            .map(|(_, h)| h)
            .collect();
        if !tracked_hashes.is_empty() {
            let _ = self.rest.remove_orders_by_hash(&tracked_hashes).await;
        }
    }
}
