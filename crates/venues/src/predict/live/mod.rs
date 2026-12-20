//! Live Predict.fun (`PREDICT` protocol V2) order entry running on a dedicated
//! `predict-oe` worker thread (`WorkerVenue`).

mod balance;
mod commands;
mod recovery;

pub use balance::{PredictBalanceClient, PredictBalanceParams, read_predict_wallet_balances};

use super::orders::{
    PredictOrderTracker, PredictWsFrame, WsHeartbeatReply, WsSubscribeRequest, parse_ws_frame,
};
use super::rest::{
    CreateOrderResponse, DEFAULT_JWT_RENEW_AFTER, DEFAULT_JWT_TTL, PredictApiKey,
    PredictMarketInfo, PredictRestClient, RemoveOrdersResponse, RestOrder, TimedRestErr,
    TimedRestOk,
};
use super::signing::{
    PredictNetwork, PredictSigner, PredictWalletType, encode_hex_prefixed, parse_builder_code,
};
use crate::deflate_websocket::{DeflateWebSocket, connect_deflate_websocket};
use crate::live_session::{
    RecoveryLimits, SessionEnd, drain_commands_after_fatal, spawn_session_with,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId, Timestamp};
use monte_execution::ExecutionError;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval, timeout};
use tokio_tungstenite::tungstenite::Message;
use zeroize::Zeroizing;

pub(super) const VENUE_NAME: &str = "Predict";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const WS_SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(15);
const WS_SILENCE_TIMEOUT: Duration = Duration::from_secs(45);
const JWT_CHECK_INTERVAL: Duration = Duration::from_secs(60);
const ACTIVITY_LOOKBACK_NS: u64 = 300 * 1_000_000_000;
const MAX_CONSECUTIVE_MALFORMED_WS_FRAMES: u32 = 3;
pub(super) const BALANCE_TOLERANCE: f64 = 1e-4;

pub(super) type PredictSocket = DeflateWebSocket<TcpStream>;

/// Configuration for connecting a live Predict.fun order-entry worker.
#[derive(Clone)]
pub struct PredictLiveConfig {
    pub instrument: InstrumentId,
    pub market_id: u64,
    pub tick_size: f64,
    pub network: PredictNetwork,
    pub wallet_type: PredictWalletType,
    pub predict_account_address: Option<String>,
    pub private_key_hex: Zeroizing<String>,
    pub api_key: Option<PredictApiKey>,
    pub builder_code: Option<String>,
    pub rpc_url: Option<String>,
    pub rest_url_override: Option<String>,
    pub ws_url_override: Option<String>,
    pub jwt_ttl_override: Option<Duration>,
    pub jwt_renew_after_override: Option<Duration>,
    pub ws_silence_timeout_override: Option<Duration>,
}

impl fmt::Debug for PredictLiveConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredictLiveConfig")
            .field("instrument", &self.instrument)
            .field("market_id", &self.market_id)
            .field("tick_size", &self.tick_size)
            .field("network", &self.network)
            .field("wallet_type", &self.wallet_type)
            .field("predict_account_address", &self.predict_account_address)
            .field("private_key_hex", &"[REDACTED]")
            .field("api_key", &self.api_key)
            .field("builder_code", &self.builder_code)
            .field("rpc_url", &self.rpc_url)
            .finish()
    }
}

/// Connect and start the live Predict.fun order-entry worker.
pub fn connect_predict_live_venue(
    config: PredictLiveConfig,
) -> Result<(WorkerVenue, PredictMarketInfo), ExecutionError> {
    connect_predict_live_venue_with_limits(config, RecoveryLimits::default())
}

pub(crate) fn connect_predict_live_venue_with_limits(
    config: PredictLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, PredictMarketInfo), ExecutionError> {
    let (tx, rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE_NAME,
        "predict-oe",
        tx,
        STARTUP_TIMEOUT,
        move |rt, output| {
            let signer = PredictSigner::new(
                config.private_key_hex.as_str(),
                config.network,
                config.wallet_type,
                config.predict_account_address.as_deref(),
            )?;
            let builder = parse_builder_code(config.builder_code.as_deref())?;
            let builder_hex = encode_hex_prefixed(&builder);
            let rest_url = config
                .rest_url_override
                .clone()
                .unwrap_or_else(|| config.network.default_rest_url().to_owned());
            let ws_url = config
                .ws_url_override
                .clone()
                .unwrap_or_else(|| config.network.default_ws_url().to_owned());

            let jwt_ttl = config.jwt_ttl_override.unwrap_or(DEFAULT_JWT_TTL);
            let jwt_renew_after = config
                .jwt_renew_after_override
                .unwrap_or(DEFAULT_JWT_RENEW_AFTER);
            let ws_silence_timeout = config
                .ws_silence_timeout_override
                .unwrap_or(WS_SILENCE_TIMEOUT);
            let rest = PredictRestClient::new(
                rest_url,
                config.network,
                config.api_key.clone(),
                signer.clone(),
            )?
            .with_jwt_schedule(jwt_ttl, jwt_renew_after);

            let info = rt.block_on(rest.fetch_market_info(
                config.market_id,
                &config.instrument,
                config.tick_size,
            ))?;

            let initial_jwt = rt
                .block_on(rest.authenticate())
                .map_err(|e| format!("Predict startup auth failed: {e}"))?;
            let ws_jwt_generation = rest.jwt_generation();

            let mut cleaner = PredictStartupCleaner {
                rt,
                rest: &rest,
                market_id: config.market_id,
            };
            cancel_resting_at_startup(&mut cleaner, VENUE_NAME).map_err(|e| e.to_string())?;

            let session_start_ns = now_timestamp_ns();
            let activity_cutoff_ns = session_start_ns.saturating_sub(ACTIVITY_LOOKBACK_NS);
            let history = rt
                .block_on(rest.get_match_activity_since(
                    Some(config.market_id),
                    Some(activity_cutoff_ns),
                    None,
                ))
                .map_err(|e| format!("Predict startup activity read failed: {e}"))?;
            let mut tracker = PredictOrderTracker::new(config.market_id);
            tracker.seed_historical_activity(&history);

            let starting_balance = rt
                .block_on(rest.get_position_shares(config.market_id, &info.definition.token_id))
                .map_err(|e| format!("Predict startup positions read failed: {e}"))?;

            let socket = rt.block_on(connect_and_subscribe_private_ws(
                &ws_url,
                rest.api_key_header(),
                initial_jwt.as_str(),
            ))?;

            let jwt_check_period = jwt_renew_after
                .checked_div(4)
                .unwrap_or(JWT_CHECK_INTERVAL)
                .clamp(Duration::from_millis(50), JWT_CHECK_INTERVAL);

            let worker = PredictWorker {
                ws_url,
                rest,
                signer,
                info: info.clone(),
                builder,
                builder_hex,
                starting_balance,
                activity_cutoff_ns,
                ws_jwt_generation,
                consecutive_malformed_ws_frames: 0,
                tracker,
                untimed: UntimedRequests::default(),
                next_salt: initial_salt(),
                pending_ambiguous_submits: HashMap::new(),
                jwt_check_period,
                ws_silence_timeout,
                limits,
            };

            Ok((info, worker.run(socket, rx, output)))
        },
    )
}

pub(super) const MAX_PREDICT_SALT: u128 = (1u128 << 63) - 1;

fn initial_salt() -> u128 {
    let mut buf = [0u8; 8];
    if getrandom::fill(&mut buf).is_ok() {
        let rand63 = u64::from_be_bytes(buf) & ((1u64 << 63) - 1);
        return u128::from(rand63).max(1);
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(1);
    (now_ms & MAX_PREDICT_SALT).max(1)
}

struct PredictStartupCleaner<'a> {
    rt: &'a tokio::runtime::Runtime,
    rest: &'a PredictRestClient,
    market_id: u64,
}

impl RestingAtStartup for PredictStartupCleaner<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let all = self
            .rt
            .block_on(self.rest.get_open_orders(None))
            .map_err(|e| ExecutionError::new(format!("Predict GET /v2/orders: {e}")))?;
        let mut own = Vec::new();
        let mut foreign = Vec::new();
        for order in all {
            if !order.is_open() {
                continue;
            }
            if order.market_id == Some(self.market_id) {
                own.push(order.id);
            } else {
                foreign.push(format!("{} (market {:?})", order.id, order.market_id));
            }
        }
        let other_market = if foreign.is_empty() {
            None
        } else {
            Some(ExecutionError::new(format!(
                "Predict account has {} resting order(s) in another market: {}",
                foreign.len(),
                foreign.join(", ")
            )))
        };
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        if orders.is_empty() {
            return Ok(());
        }
        self.rt
            .block_on(self.rest.remove_orders_by_id(orders))
            .map_err(|e| ExecutionError::new(format!("Predict startup cancel failed: {e}")))?;
        Ok(())
    }
}

pub(super) async fn send_typed_ws<T: serde::Serialize>(
    socket: &mut PredictSocket,
    payload: &T,
) -> Result<(), String> {
    let text = serde_json::to_string(payload).map_err(|e| format!("WS serialize failed: {e}"))?;
    socket
        .send(Message::Text(text.into()))
        .await
        .map_err(|e| format!("WS send failed: {e}"))
}

async fn send_secret_ws<T: serde::Serialize>(
    socket: &mut PredictSocket,
    payload: &T,
) -> Result<(), String> {
    let text = Zeroizing::new(
        serde_json::to_string(payload).map_err(|e| format!("WS serialize failed: {e}"))?,
    );
    socket
        .send(Message::Text(text.as_str().into()))
        .await
        .map_err(|e| format!("WS send failed: {e}"))
}

pub(super) async fn connect_and_subscribe_private_ws(
    ws_url: &str,
    api_key: Option<&str>,
    jwt: &str,
) -> Result<PredictSocket, String> {
    let mut headers = Vec::new();
    if let Some(key) = api_key {
        headers.push(("x-api-key", key));
    }
    let mut socket = connect_deflate_websocket(ws_url, &headers)
        .await
        .map_err(|e| format!("Predict private WS connect failed: {e}"))?;

    let sub = WsSubscribeRequest::wallet_events(1, jwt);
    send_secret_ws(&mut socket, &sub).await?;

    timeout(WS_SUBSCRIBE_TIMEOUT, async {
        while let Some(frame) = socket.next().await {
            let msg = frame.map_err(|e| format!("Predict private WS read during subscribe: {e}"))?;
            match msg {
                Message::Text(text) => match parse_ws_frame(&text)? {
                    PredictWsFrame::Heartbeat(ts) => {
                        send_typed_ws(&mut socket, &WsHeartbeatReply::new(ts)).await?;
                    }
                    PredictWsFrame::SubscribeResponse {
                        request_id: Some(1) | None,
                        success: true,
                        ..
                    } => return Ok(()),
                    PredictWsFrame::SubscribeResponse {
                        success: false,
                        error,
                        ..
                    } => {
                        return Err(format!(
                            "Predict private WS subscribe rejected: {}",
                            error.unwrap_or_else(|| "unknown error".to_owned())
                        ));
                    }
                    _ => {}
                },
                Message::Ping(payload) => {
                    socket
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|e| format!("Predict WS pong failed: {e}"))?;
                }
                Message::Close(_) => {
                    return Err("Predict private WS closed before subscribe ack".to_owned());
                }
                _ => {}
            }
        }
        Err("Predict private WS ended before subscribe ack".to_owned())
    })
    .await
    .map_err(|_| "Predict private WS subscribe timed out".to_owned())??;

    Ok(socket)
}

pub(super) struct AmbiguousSubmit {
    pub(super) order_hash: String,
    pub(super) started_at: Instant,
    pub(super) remove_by_hash_sent: bool,
}

pub(super) type CancelBatchOutcome = (
    Vec<(InternalOrderId, String)>,
    Result<TimedRestOk<RemoveOrdersResponse>, TimedRestErr>,
);

pub(super) enum CmdRestOutcome {
    SubmitPreAuthFailed {
        internal_id: InternalOrderId,
        error: String,
    },
    Submit {
        internal_id: InternalOrderId,
        order_hash: String,
        result: Result<TimedRestOk<CreateOrderResponse>, TimedRestErr>,
    },
    Cancel {
        internal_id: InternalOrderId,
        key: String,
        result: Result<TimedRestOk<RemoveOrdersResponse>, TimedRestErr>,
        noop_snapshot: Option<RestOrder>,
    },
    CancelAll {
        id_batch: Option<CancelBatchOutcome>,
        hash_batch: Option<CancelBatchOutcome>,
    },
}

pub(super) type CmdRestFuture = Pin<Box<dyn Future<Output = CmdRestOutcome> + Send>>;

pub(super) struct ActiveCmdTask {
    pub(super) in_flight_submit: Option<(InternalOrderId, String)>,
    pub(super) fut: CmdRestFuture,
}

#[derive(Default)]
pub(super) struct InFlightCommands {
    pub(super) futs: FuturesUnordered<CmdRestFuture>,
    pub(super) submits: HashMap<InternalOrderId, String>,
    pub(super) cancel_busy: bool,
}

impl InFlightCommands {
    pub(super) fn is_empty(&self) -> bool {
        self.futs.is_empty()
    }

    pub(super) fn submit_busy(&self) -> bool {
        !self.submits.is_empty()
    }

    pub(super) fn push(&mut self, task: ActiveCmdTask) {
        if let Some((id, hash)) = task.in_flight_submit {
            self.submits.insert(id, hash);
        } else {
            self.cancel_busy = true;
        }
        self.futs.push(task.fut);
    }

    pub(super) fn on_outcome_completed(&mut self, outcome: &CmdRestOutcome) {
        match outcome {
            CmdRestOutcome::SubmitPreAuthFailed { internal_id, .. }
            | CmdRestOutcome::Submit { internal_id, .. } => {
                self.submits.remove(internal_id);
            }
            CmdRestOutcome::Cancel { .. } | CmdRestOutcome::CancelAll { .. } => {
                self.cancel_busy = false;
            }
        }
    }
}

pub(super) struct PredictWorker {
    pub(super) ws_url: String,
    pub(super) rest: PredictRestClient,
    pub(super) signer: PredictSigner,
    pub(super) info: PredictMarketInfo,
    pub(super) builder: [u8; 32],
    pub(super) builder_hex: String,
    pub(super) starting_balance: f64,
    pub(super) activity_cutoff_ns: Timestamp,
    pub(super) ws_jwt_generation: u64,
    pub(super) consecutive_malformed_ws_frames: u32,
    pub(super) tracker: PredictOrderTracker,
    pub(super) untimed: UntimedRequests,
    pub(super) next_salt: u128,
    pub(super) pending_ambiguous_submits: HashMap<InternalOrderId, AmbiguousSubmit>,
    pub(super) jwt_check_period: Duration,
    pub(super) ws_silence_timeout: Duration,
    pub(super) limits: RecoveryLimits,
}

impl PredictWorker {
    async fn run(
        mut self,
        mut socket: PredictSocket,
        mut commands: mpsc::Receiver<WorkerCommand>,
        mut output: WorkerOutput,
    ) {
        loop {
            match self.run_session(&mut socket, &mut commands, &output).await {
                SessionEnd::Shutdown => {
                    self.cancel_all_on_exit(false).await;
                    self.untimed.drain(&output);
                    return;
                }
                SessionEnd::Fatal { error, .. } => {
                    self.cancel_all_on_exit(true).await;
                    self.untimed.drain(&output);
                    output.stop(error);
                    drain_commands_after_fatal(&mut commands, &output).await;
                    return;
                }
                SessionEnd::Disconnected(reason) => {
                    eprintln!("{VENUE_NAME}: Private WS disconnected ({reason}); recovering");
                    self.untimed.drain(&output);
                    match self.recover(&mut commands, &output).await {
                        Ok(Some(new_socket)) => {
                            socket = new_socket;
                        }
                        Ok(None) => {
                            self.cancel_all_on_exit(false).await;
                            return;
                        }
                        Err(error) => {
                            self.cancel_all_on_exit(true).await;
                            output.stop(error);
                            drain_commands_after_fatal(&mut commands, &output).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run_session(
        &mut self,
        socket: &mut PredictSocket,
        commands: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
    ) -> SessionEnd {
        let mut last_ws_rx = Instant::now();
        let silence_check_period = self
            .ws_silence_timeout
            .checked_div(4)
            .unwrap_or(Duration::from_secs(5))
            .clamp(Duration::from_millis(25), Duration::from_secs(5));
        let mut silence_tick = interval(silence_check_period);
        silence_tick.tick().await;
        let mut jwt_tick = interval(self.jwt_check_period);
        jwt_tick.tick().await;

        let mut queued_cmds: VecDeque<WorkerCommand> = VecDeque::new();
        let mut in_flight = InFlightCommands::default();
        let mut jwt_refresh_fut: Option<Pin<Box<dyn Future<Output = Result<(), String>> + Send>>> =
            None;
        let mut pending_jwt_reconnect = false;

        loop {
            let poll_cmd_fut = !in_flight.is_empty();
            let poll_jwt_fut = jwt_refresh_fut.is_some();

            tokio::select! {
                cmd = commands.recv() => {
                    let Some(cmd) = cmd else {
                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, false);
                        return SessionEnd::Shutdown;
                    };
                    queued_cmds.push_back(cmd);
                    if !pending_jwt_reconnect {
                        self.pump_queued_commands(&mut in_flight, &mut queued_cmds, output);
                    }
                }
                Some(outcome) = in_flight.futs.next(), if poll_cmd_fut => {
                    in_flight.on_outcome_completed(&outcome);
                    if let Some(end) = self.finish_cmd_outcome(outcome, output) {
                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                        return end;
                    }
                    if self.rest.jwt_generation() != self.ws_jwt_generation {
                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                        return SessionEnd::Disconnected(
                            "REST refreshed JWT; re-subscribing private WS".to_owned(),
                        );
                    }
                    if pending_jwt_reconnect {
                        if in_flight.is_empty() {
                            self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                            return SessionEnd::Disconnected(
                                "proactive JWT renewal; re-subscribing private WS".to_owned(),
                            );
                        }
                    } else {
                        self.pump_queued_commands(&mut in_flight, &mut queued_cmds, output);
                    }
                }
                jwt_res = async { jwt_refresh_fut.as_mut().unwrap().as_mut().await }, if poll_jwt_fut => {
                    jwt_refresh_fut = None;
                    match jwt_res {
                        Ok(()) => {
                            if in_flight.is_empty() {
                                self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                                return SessionEnd::Disconnected(
                                    "proactive JWT renewal; re-subscribing private WS".to_owned(),
                                );
                            }
                            pending_jwt_reconnect = true;
                        }
                        Err(err) => {
                            eprintln!("{VENUE_NAME}: proactive JWT renewal attempt failed: {err}");
                        }
                    }
                }
                frame = socket.next() => {
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            last_ws_rx = Instant::now();
                            let observed_ts = now_timestamp_ns();
                            match parse_ws_frame(&text) {
                                Ok(PredictWsFrame::Heartbeat(ts)) => {
                                    if let Err(err) = send_typed_ws(socket, &WsHeartbeatReply::new(ts)).await {
                                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                                        return SessionEnd::Disconnected(err);
                                    }
                                }
                                Ok(PredictWsFrame::SystemReconnect) => {
                                    self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                                    return SessionEnd::Disconnected("server requested system.reconnect".to_owned());
                                }
                                Ok(PredictWsFrame::WalletEvent(ev)) => {
                                    self.consecutive_malformed_ws_frames = 0;
                                    match self.tracker.on_wallet_event(&ev, observed_ts) {
                                        Ok(events) => output.emit_all(events),
                                        Err(error) => {
                                            self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, false);
                                            return SessionEnd::Fatal { error, connected: true };
                                        }
                                    }
                                }
                                Ok(PredictWsFrame::SubscribeResponse { .. } | PredictWsFrame::Ignored) => {}
                                Err(err) => {
                                    self.consecutive_malformed_ws_frames += 1;
                                    if self.consecutive_malformed_ws_frames >= MAX_CONSECUTIVE_MALFORMED_WS_FRAMES {
                                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, false);
                                        return SessionEnd::Fatal {
                                            error: ExecutionError::new(format!(
                                                "Predict private WS received {} consecutive malformed frames (last: {err})",
                                                self.consecutive_malformed_ws_frames
                                            )),
                                            connected: true,
                                        };
                                    }
                                    self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                                    return SessionEnd::Disconnected(format!(
                                        "malformed Predict private WS frame: {err}"
                                    ));
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_ws_rx = Instant::now();
                            if let Err(err) = socket.send(Message::Pong(payload)).await {
                                self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                                return SessionEnd::Disconnected(format!("WS pong failed: {err}"));
                            }
                        }
                        Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
                            last_ws_rx = Instant::now();
                        }
                        Some(Ok(Message::Close(_))) => {
                            self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                            return SessionEnd::Disconnected("server closed Private WS".to_owned());
                        }
                        Some(Err(err)) => {
                            self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                            return SessionEnd::Disconnected(format!("Private WS read error: {err}"));
                        }
                        None => {
                            self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                            return SessionEnd::Disconnected("Private WS stream ended".to_owned());
                        }
                    }
                }
                _ = jwt_tick.tick() => {
                    if jwt_refresh_fut.is_none() && !pending_jwt_reconnect && self.rest.needs_jwt_renewal().await {
                        let rest = self.rest.clone();
                        jwt_refresh_fut = Some(Box::pin(async move {
                            rest.authenticate().await.map(|_| ()).map_err(|e| e.to_string())
                        }));
                    }
                }
                _ = silence_tick.tick() => {
                    if last_ws_rx.elapsed() >= self.ws_silence_timeout {
                        self.abort_session_tasks(&mut in_flight, &mut queued_cmds, output, true);
                        return SessionEnd::Disconnected(format!(
                            "Private WS silent for {}ms",
                            self.ws_silence_timeout.as_millis()
                        ));
                    }
                }
            }
        }
    }
}
