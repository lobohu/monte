//! Decoupled order submit / cancel / cancel-all task preparation and response
//! handling for [`PredictWorker`].

use super::super::rest::{
    RemoveOrdersResponse, TimedRestErr, TimedRestOk, classify_cancel_reject, classify_submit_reject,
};
use super::super::signing::{
    PredictSigner, PredictTimeInForce, SelfTradePrevention, UnsignedPredictOrder,
};
use super::super::units::{
    DEFAULT_GTD_EXPIRATION_SECS, DEFAULT_MARKET_EXPIRATION_SECS, quantize_order,
    validate_expiration,
};
use super::{
    ActiveCmdTask, AmbiguousSubmit, CmdRestOutcome, InFlightCommands, MAX_PREDICT_SALT,
    PredictWorker, VENUE_NAME,
};
use crate::live_session::SessionEnd;
use crate::worker::{VenueEvent, WorkerCommand, WorkerOutput, now_timestamp_ns};
use monte_core::{InternalOrderId, OrderType, TimeInForce};
use monte_execution::{CancelOrderRequest, OrderEvent, RejectReason, SubmitOrderRequest};
use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

impl PredictWorker {
    pub(super) fn abort_session_tasks(
        &mut self,
        in_flight: &mut InFlightCommands,
        queued_cmds: &mut VecDeque<WorkerCommand>,
        output: &WorkerOutput,
        disconnecting: bool,
    ) {
        in_flight.futs.clear();
        in_flight.cancel_busy = false;
        for (internal_id, order_hash) in in_flight.submits.drain() {
            self.pending_ambiguous_submits.insert(
                internal_id,
                AmbiguousSubmit {
                    order_hash,
                    started_at: Instant::now(),
                    remove_by_hash_sent: false,
                },
            );
        }
        while let Some(cmd) = queued_cmds.pop_front() {
            if disconnecting {
                reject_queued_during_disconnect(cmd, output);
            } else {
                output.answered_locally(&cmd);
            }
        }
    }

    pub(super) fn pump_queued_commands(
        &mut self,
        in_flight: &mut InFlightCommands,
        queued_cmds: &mut VecDeque<WorkerCommand>,
        output: &WorkerOutput,
    ) {
        // Two independent FIFO lanes run concurrently in `FuturesUnordered`:
        // submits never block urgent cancels on independent resting orders (and
        // vice versa), while same-lane commands preserve submission order.
        let mut deferred = VecDeque::new();
        while let Some(cmd) = queued_cmds.pop_front() {
            match cmd {
                WorkerCommand::Submit(_) | WorkerCommand::Replace(_) => {
                    if in_flight.submit_busy() {
                        deferred.push_back(cmd);
                    } else if let Some(task) = self.start_command(cmd, output) {
                        in_flight.push(task);
                    }
                }
                WorkerCommand::Cancel(req) => {
                    if in_flight.cancel_busy
                        || in_flight.submits.contains_key(&req.internal_order_id)
                    {
                        deferred.push_back(WorkerCommand::Cancel(req));
                    } else if let Some(task) = self.start_command(WorkerCommand::Cancel(req), output)
                    {
                        in_flight.push(task);
                    }
                }
                WorkerCommand::CancelAll(reqs) => {
                    if in_flight.cancel_busy {
                        deferred.push_back(WorkerCommand::CancelAll(reqs));
                    } else if reqs
                        .iter()
                        .any(|r| in_flight.submits.contains_key(&r.internal_order_id))
                    {
                        let (still_submitting, ready): (Vec<_>, Vec<_>) = reqs
                            .into_iter()
                            .partition(|r| in_flight.submits.contains_key(&r.internal_order_id));
                        if !ready.is_empty()
                            && let Some(task) =
                                self.start_command(WorkerCommand::CancelAll(ready), output)
                        {
                            in_flight.push(task);
                        }
                        if !still_submitting.is_empty() {
                            deferred.push_back(WorkerCommand::CancelAll(still_submitting));
                        }
                    } else if let Some(task) =
                        self.start_command(WorkerCommand::CancelAll(reqs), output)
                    {
                        in_flight.push(task);
                    }
                }
            }
        }
        *queued_cmds = deferred;
    }

    fn start_command(&mut self, cmd: WorkerCommand, output: &WorkerOutput) -> Option<ActiveCmdTask> {
        self.untimed.take(&cmd);
        match cmd {
            WorkerCommand::Submit(req) => self.prepare_submit(req, output),
            WorkerCommand::Replace(req) => {
                let id = req.submit.internal_order_id.clone();
                let events: Vec<OrderEvent> = req
                    .replacement()
                    .rejected(
                        now_timestamp_ns(),
                        RejectReason::InvalidOrder(
                            "Predict does not support native modify".to_owned(),
                        ),
                        None,
                    )
                    .into();
                for event in events {
                    output.emit(VenueEvent::local(event));
                }
                self.untimed.not_sent(output, &id);
                None
            }
            WorkerCommand::Cancel(req) => self.prepare_cancel(req, output),
            WorkerCommand::CancelAll(reqs) => self.prepare_cancel_all(reqs, output),
        }
    }

    fn prepare_submit(
        &mut self,
        req: SubmitOrderRequest,
        output: &WorkerOutput,
    ) -> Option<ActiveCmdTask> {
        let internal_id = req.internal_order_id.clone();
        if req.instrument.as_str() != self.info.definition.instrument {
            output.emit(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason: RejectReason::InvalidOrder(format!(
                    "Predict worker is bound to {}, refusing order for {}",
                    self.info.definition.instrument, req.instrument
                )),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return None;
        }

        let (tif, is_post_only) = match (req.order_type, req.time_in_force, req.post_only) {
            (OrderType::Limit, TimeInForce::Gtc, post_only) => (PredictTimeInForce::Gtd, post_only),
            (OrderType::Ioc, _, false) | (OrderType::Limit, TimeInForce::Ioc, false) => {
                (PredictTimeInForce::Ioc, false)
            }
            (OrderType::Ioc, _, true) | (OrderType::Limit, TimeInForce::Ioc, true) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::InvalidOrder(
                        "isPostOnly is only supported on GTD orders on Predict".to_owned(),
                    ),
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return None;
            }
        };

        let quantized = match quantize_order(
            req.side,
            req.price,
            req.quantity,
            tif,
            self.info.precision,
        ) {
            Ok(q) => q,
            Err(reason) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason,
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return None;
            }
        };

        let now_secs = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) if d.as_secs() > 0 => d.as_secs(),
            Ok(_) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::VenueError("system clock returned UNIX_EPOCH".to_owned()),
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return None;
            }
            Err(err) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::VenueError(format!(
                        "system clock before UNIX_EPOCH: {err}"
                    )),
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return None;
            }
        };
        let expiration = match tif {
            PredictTimeInForce::Gtd => now_secs.saturating_add(DEFAULT_GTD_EXPIRATION_SECS),
            PredictTimeInForce::Ioc | PredictTimeInForce::Fok => {
                now_secs.saturating_add(DEFAULT_MARKET_EXPIRATION_SECS)
            }
        };
        if let Err(reason) = validate_expiration(now_secs, expiration) {
            output.emit(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return None;
        }

        let salt = self.next_salt;
        self.next_salt = if self.next_salt >= MAX_PREDICT_SALT {
            1
        } else {
            self.next_salt + 1
        };
        let unsigned = UnsignedPredictOrder {
            salt,
            maker: self.signer.maker_address(),
            position_id: self.info.position_id_word,
            maker_amount: quantized.maker_amount,
            taker_amount: quantized.taker_amount,
            side: quantized.side,
            expiration,
            builder: self.builder,
        };
        let signed = match self.signer.sign_order(
            &unsigned,
            &self.info.definition.token_id,
            &self.builder_hex,
        ) {
            Ok(s) => s,
            Err(err) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::InvalidOrder(format!("Predict sign failed: {err}")),
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return None;
            }
        };

        let order_hash = signed.order_hash_hex.clone();
        let body = PredictSigner::build_create_order_body(
            signed.wire,
            quantized.price_wei,
            tif,
            is_post_only,
            SelfTradePrevention::CancelMaker,
        );
        self.tracker.register_pending(
            internal_id.clone(),
            &order_hash,
            req.side,
            req.price,
            req.quantity,
        );

        let rest = self.rest.clone();
        let submit_id = internal_id.clone();
        let submit_hash = order_hash.clone();
        Some(ActiveCmdTask {
            in_flight_submit: Some((internal_id, order_hash)),
            fut: Box::pin(async move {
                if let Err(err) = rest.ensure_valid_jwt().await {
                    return CmdRestOutcome::SubmitPreAuthFailed {
                        internal_id: submit_id,
                        error: err.to_string(),
                    };
                }
                let result = rest.create_order_timed(&body).await;
                CmdRestOutcome::Submit {
                    internal_id: submit_id,
                    order_hash: submit_hash,
                    result,
                }
            }),
        })
    }

    fn prepare_cancel(
        &mut self,
        req: CancelOrderRequest,
        output: &WorkerOutput,
    ) -> Option<ActiveCmdTask> {
        let internal_id = req.internal_order_id.clone();
        let Some((tracked_vid, hash)) = self.tracker.mark_cancel_requested(&internal_id) else {
            output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason: RejectReason::OrderNotLive("order not tracked or already closed".to_owned()),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return None;
        };

        // Never treat an echoed order_hash (emitted as Accepted.venue_order_id when
        // POST /v2/orders omitted orderId) as a numeric venue_order_id for `/remove`.
        let vid_opt = tracked_vid.or_else(|| {
            req.venue_order_id
                .as_ref()
                .map(|v| v.as_str().to_owned())
                .filter(|v| !v.eq_ignore_ascii_case(&hash))
        });
        let already_filled = self.tracker.is_confirmed_fully_filled(&internal_id);
        let rest = self.rest.clone();
        Some(ActiveCmdTask {
            in_flight_submit: None,
            fut: Box::pin(async move {
                let (key, result) = if let Some(vid) = vid_opt {
                    let res = rest
                        .remove_orders_by_id_timed(std::slice::from_ref(&vid))
                        .await;
                    (vid, res)
                } else {
                    let res = rest
                        .remove_orders_by_hash_timed(std::slice::from_ref(&hash))
                        .await;
                    (hash.clone(), res)
                };
                let mut noop_snapshot = None;
                if let Ok(ref ok) = result {
                    let key_lower = key.to_ascii_lowercase();
                    let is_noop = ok
                        .value
                        .noop
                        .iter()
                        .any(|item| item == &key || item.eq_ignore_ascii_case(&key_lower));
                    if is_noop
                        && !already_filled
                        && let Ok(Some(snap)) = rest.get_order_by_hash(&hash).await
                    {
                        noop_snapshot = Some(snap);
                    }
                }
                CmdRestOutcome::Cancel {
                    internal_id,
                    key,
                    result,
                    noop_snapshot,
                }
            }),
        })
    }

    fn prepare_cancel_all(
        &mut self,
        reqs: Vec<CancelOrderRequest>,
        output: &WorkerOutput,
    ) -> Option<ActiveCmdTask> {
        let ids: Vec<InternalOrderId> = reqs.iter().map(|r| r.internal_order_id.clone()).collect();
        self.tracker.mark_cancel_all_requested(&ids);

        let mut venue_ids: Vec<(InternalOrderId, String)> = Vec::new();
        let mut hashes: Vec<(InternalOrderId, String)> = Vec::new();
        let mut untrackable: Vec<InternalOrderId> = Vec::new();

        for req in &reqs {
            let id = &req.internal_order_id;
            if let Some(vid) = self.tracker.open_venue_id_for(id) {
                venue_ids.push((id.clone(), vid));
            } else if let Some(hash) = self.tracker.open_order_hash_for(id) {
                if let Some(vid) = req
                    .venue_order_id
                    .as_ref()
                    .map(|v| v.as_str())
                    .filter(|v| !v.eq_ignore_ascii_case(&hash))
                {
                    venue_ids.push((id.clone(), vid.to_owned()));
                } else {
                    hashes.push((id.clone(), hash));
                }
            } else {
                untrackable.push(id.clone());
            }
        }

        for id in untrackable {
            output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: id.clone(),
                reason: RejectReason::OrderNotLive("order not tracked for CancelAll".to_owned()),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &id);
        }

        if venue_ids.is_empty() && hashes.is_empty() {
            return None;
        }
        let rest = self.rest.clone();
        Some(ActiveCmdTask {
            in_flight_submit: None,
            fut: Box::pin(async move {
                let id_batch = if !venue_ids.is_empty() {
                    let raw_ids: Vec<String> = venue_ids.iter().map(|(_, v)| v.clone()).collect();
                    let res = rest.remove_orders_by_id_timed(&raw_ids).await;
                    Some((venue_ids, res))
                } else {
                    None
                };
                let hash_batch = if !hashes.is_empty() {
                    let raw_hashes: Vec<String> = hashes.iter().map(|(_, h)| h.clone()).collect();
                    let res = rest.remove_orders_by_hash_timed(&raw_hashes).await;
                    Some((hashes, res))
                } else {
                    None
                };
                CmdRestOutcome::CancelAll {
                    id_batch,
                    hash_batch,
                }
            }),
        })
    }

    pub(super) fn finish_cmd_outcome(
        &mut self,
        outcome: CmdRestOutcome,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        match outcome {
            CmdRestOutcome::SubmitPreAuthFailed { internal_id, error } => {
                self.untimed.not_sent(output, &internal_id);
                let events = self.tracker.on_create_order_rejected(
                    &internal_id,
                    RejectReason::NotSent(format!("Predict auth failed before submit: {error}")),
                    now_timestamp_ns(),
                );
                output.emit_all(events);
                None
            }
            CmdRestOutcome::Submit {
                internal_id,
                order_hash,
                result,
            } => match result {
                Ok(ok) => {
                    self.untimed.sent(
                        output,
                        [&internal_id],
                        ok.send_start_ns,
                        Some(ok.send_done_ns),
                    );
                    let events = self.tracker.on_create_order_response(
                        &internal_id,
                        &ok.value,
                        ok.send_done_ns,
                    );
                    output.emit_all(events);
                    None
                }
                Err(err) if err.error.is_definitive_submit_reject() => {
                    if let Some(start) = err.send_start_ns {
                        self.untimed
                            .sent(output, [&internal_id], start, err.send_done_ns);
                    } else {
                        self.untimed.not_sent(output, &internal_id);
                    }
                    let reason = classify_submit_reject(err.error.status, &err.error.message);
                    let ts = err.send_done_ns.unwrap_or_else(now_timestamp_ns);
                    let events = self
                        .tracker
                        .on_create_order_rejected(&internal_id, reason, ts);
                    output.emit_all(events);
                    None
                }
                Err(err) => {
                    if let Some(start) = err.send_start_ns {
                        self.untimed
                            .sent(output, [&internal_id], start, err.send_done_ns);
                    } else {
                        self.untimed.not_sent(output, &internal_id);
                    }
                    self.pending_ambiguous_submits.insert(
                        internal_id,
                        AmbiguousSubmit {
                            order_hash,
                            started_at: Instant::now(),
                            remove_by_hash_sent: false,
                        },
                    );
                    Some(SessionEnd::Disconnected(format!(
                        "ambiguous POST /v2/orders outcome: {}",
                        err.error
                    )))
                }
            },
            CmdRestOutcome::Cancel {
                internal_id,
                key,
                result,
                noop_snapshot,
            } => {
                match result {
                    Ok(ok) => {
                        self.untimed.sent(
                            output,
                            [&internal_id],
                            ok.send_start_ns,
                            Some(ok.send_done_ns),
                        );
                        let events = self.tracker.on_cancel_response_with_snapshot(
                            &internal_id,
                            &key,
                            &ok.value,
                            noop_snapshot.as_ref(),
                            ok.send_done_ns,
                        );
                        output.emit_all(events);
                    }
                    Err(err) => {
                        if let Some(start) = err.send_start_ns {
                            self.untimed
                                .sent(output, [&internal_id], start, err.send_done_ns);
                        } else {
                            self.untimed.not_sent(output, &internal_id);
                        }
                        self.tracker.clear_cancel_requested(&internal_id);
                        let reason = match err.error.status {
                            Some(status) => classify_cancel_reject(Some(status), &err.error.message),
                            None => RejectReason::NotSent(err.error.message),
                        };
                        output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: err.send_done_ns.unwrap_or_else(now_timestamp_ns),
                            internal_order_id: internal_id,
                            reason,
                            transaction_hash: None,
                        }));
                    }
                }
                None
            }
            CmdRestOutcome::CancelAll {
                id_batch,
                hash_batch,
            } => {
                if let Some((entries, res)) = id_batch {
                    self.apply_cancel_batch(&entries, res, output);
                }
                if let Some((entries, res)) = hash_batch {
                    self.apply_cancel_batch(&entries, res, output);
                }
                None
            }
        }
    }

    fn apply_cancel_batch(
        &mut self,
        entries: &[(InternalOrderId, String)],
        result: Result<TimedRestOk<RemoveOrdersResponse>, TimedRestErr>,
        output: &WorkerOutput,
    ) {
        match result {
            Ok(ok) => {
                self.untimed.sent(
                    output,
                    entries.iter().map(|(id, _)| id),
                    ok.send_start_ns,
                    Some(ok.send_done_ns),
                );
                for (id, key) in entries {
                    let events = self
                        .tracker
                        .on_cancel_response(id, key, &ok.value, ok.send_done_ns);
                    output.emit_all(events);
                }
            }
            Err(err) => {
                if let Some(start) = err.send_start_ns {
                    self.untimed.sent(
                        output,
                        entries.iter().map(|(id, _)| id),
                        start,
                        err.send_done_ns,
                    );
                } else {
                    for (id, _) in entries {
                        self.untimed.not_sent(output, id);
                    }
                }
                let reason = match err.error.status {
                    Some(status) => classify_cancel_reject(Some(status), &err.error.message),
                    None => RejectReason::NotSent(err.error.message),
                };
                let ts = err.send_done_ns.unwrap_or_else(now_timestamp_ns);
                for (id, _) in entries {
                    self.tracker.clear_cancel_requested(id);
                    output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: ts,
                        internal_order_id: id.clone(),
                        reason: reason.clone(),
                        transaction_hash: None,
                    }));
                }
            }
        }
    }
}

fn reject_queued_during_disconnect(command: WorkerCommand, output: &WorkerOutput) {
    let reason = RejectReason::NotSent(format!("{VENUE_NAME} disconnected; recovering"));
    let ts = now_timestamp_ns();
    output.answered_locally(&command);
    match command {
        WorkerCommand::Submit(req) => {
            output.emit(VenueEvent::local(OrderEvent::Rejected {
                timestamp: ts,
                internal_order_id: req.internal_order_id,
                reason,
                transaction_hash: None,
            }));
        }
        WorkerCommand::Replace(req) => {
            let events: Vec<OrderEvent> = req.replacement().rejected(ts, reason, None).into();
            for event in events {
                output.emit(VenueEvent::local(event));
            }
        }
        WorkerCommand::Cancel(req) => {
            output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: ts,
                internal_order_id: req.internal_order_id,
                reason,
                transaction_hash: None,
            }));
        }
        WorkerCommand::CancelAll(reqs) => {
            for req in reqs {
                output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: ts,
                    internal_order_id: req.internal_order_id,
                    reason: reason.clone(),
                    transaction_hash: None,
                }));
            }
        }
    }
}
