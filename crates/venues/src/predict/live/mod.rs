//! Live Predict.fun (`PREDICT` protocol V2) order entry running on a dedicated
//! `predict-oe` worker thread (`WorkerVenue`).

mod recovery;

use super::orders::{
    PredictOrderTracker, PredictWsFrame, WsHeartbeatReply, WsSubscribeRequest, parse_ws_frame,
};
use super::rest::{
    DEFAULT_JWT_RENEW_AFTER, DEFAULT_JWT_TTL, PredictApiKey, PredictMarketInfo, PredictRestClient,
    classify_cancel_reject, classify_submit_reject, is_definitive_submit_reject,
};
use super::signing::{
    PredictNetwork, PredictSigner, PredictTimeInForce, PredictWalletType, SelfTradePrevention,
    UnsignedPredictOrder, encode_hex_prefixed, parse_builder_code,
};
use super::units::{
    DEFAULT_GTD_EXPIRATION_SECS, DEFAULT_MARKET_EXPIRATION_SECS, quantize_order,
    validate_expiration,
};
use crate::deflate_websocket::{DeflateWebSocket, connect_deflate_websocket};
use crate::live_session::{
    RecoveryLimits, SessionEnd, drain_commands_after_fatal, spawn_session_with,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::wallet_balances::WalletBalance;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, VenueEvent, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId, OrderType, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, OrderEvent, RejectReason, SubmitOrderRequest,
};
use std::fmt;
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

/// Parameters for reading Predict.fun wallet balances (outcome shares + optional USDT).
#[derive(Clone)]
pub struct PredictBalanceParams {
    pub market_id: u64,
    pub position_id: Option<String>,
    pub outcome_label: String,
    pub network: PredictNetwork,
    pub wallet_type: PredictWalletType,
    pub predict_account_address: Option<String>,
    pub private_key_hex: Zeroizing<String>,
    pub api_key: Option<PredictApiKey>,
    pub rpc_url: Option<String>,
    pub rest_url_override: Option<String>,
}

impl fmt::Debug for PredictBalanceParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredictBalanceParams")
            .field("market_id", &self.market_id)
            .field("position_id", &self.position_id)
            .field("network", &self.network)
            .field("wallet_type", &self.wallet_type)
            .field("private_key_hex", &"[REDACTED]")
            .finish()
    }
}

/// Read Predict wallet balances: outcome shares at index 0 (required by
/// `AccountRead::BaseBalance` in `venue_position.rs`) and optional USDT at index 1.
pub fn read_predict_wallet_balances(
    params: &PredictBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("Predict balance runtime: {e}"))?;
    rt.block_on(async {
        let signer = PredictSigner::new(
            params.private_key_hex.as_str(),
            params.network,
            params.wallet_type,
            params.predict_account_address.as_deref(),
        )?;
        let base_url = params
            .rest_url_override
            .clone()
            .unwrap_or_else(|| params.network.default_rest_url().to_owned());
        let rest = PredictRestClient::new(base_url.clone(), params.network, params.api_key.clone(), signer)?;
        rest.authenticate()
            .await
            .map_err(|e| format!("Predict auth for balances: {e}"))?;

        let position_id = match params.position_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(pid) => pid.to_owned(),
            None => {
                let defs = crate::predict::fetch_definitions(
                    rest.http(),
                    &base_url,
                    rest.api_key_header(),
                    &[crate::predict::MarketId { market_id: params.market_id }],
                )
                .await?;
                defs.into_iter()
                    .next()
                    .map(|d| d.token_id)
                    .ok_or_else(|| format!("Predict market {} returned no definition", params.market_id))?
            }
        };
        let shares = rest
            .get_position_shares(params.market_id, &position_id)
            .await
            .map_err(|e| format!("Predict GET /v1/positions: {e}"))?;
        let share_asset = if params.outcome_label.trim().is_empty() {
            "SHARES".to_owned()
        } else {
            params.outcome_label.trim().to_ascii_uppercase()
        };
        let mut out = vec![WalletBalance {
            asset: share_asset,
            amount: format!("{shares:.6}"),
            kind: "conditional".to_owned(),
        }];

        if let Some(ref rpc_url) = params.rpc_url {
            let usdt = rest
                .get_usdt_balance_rpc(rpc_url, rest.signer().maker_address())
                .await?;
            out.push(WalletBalance {
                asset: "USDT".to_owned(),
                amount: format!("{usdt:.6}"),
                kind: "collateral".to_owned(),
            });
        }
        Ok(out)
    })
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

            let mut cleaner = PredictStartupCleaner {
                rt,
                rest: &rest,
                market_id: config.market_id,
            };
            cancel_resting_at_startup(&mut cleaner, VENUE_NAME).map_err(|e| e.to_string())?;

            let history = rt
                .block_on(rest.get_match_activity(Some(config.market_id)))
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
                tracker,
                untimed: UntimedRequests::default(),
                next_salt: initial_salt(),
                pending_ambiguous_submit: None,
                jwt_check_period,
                limits,
            };

            Ok((info, worker.run(socket, rx, output)))
        },
    )
}

const MAX_PREDICT_SALT: u128 = (1u128 << 63) - 1;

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
    send_typed_ws(&mut socket, &sub).await?;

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

pub(super) struct PredictWorker {
    pub(super) ws_url: String,
    pub(super) rest: PredictRestClient,
    pub(super) signer: PredictSigner,
    pub(super) info: PredictMarketInfo,
    pub(super) builder: [u8; 32],
    pub(super) builder_hex: String,
    pub(super) starting_balance: f64,
    pub(super) tracker: PredictOrderTracker,
    pub(super) untimed: UntimedRequests,
    pub(super) next_salt: u128,
    pub(super) pending_ambiguous_submit: Option<(InternalOrderId, String, String)>,
    pub(super) jwt_check_period: Duration,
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
        let mut silence_tick = interval(Duration::from_secs(5));
        silence_tick.tick().await;
        let mut jwt_tick = interval(self.jwt_check_period);
        jwt_tick.tick().await;

        loop {
            tokio::select! {
                cmd = commands.recv() => {
                    let Some(cmd) = cmd else {
                        return SessionEnd::Shutdown;
                    };
                    if let Some(end) = self.handle_command(cmd, output).await {
                        return end;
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
                                        return SessionEnd::Disconnected(err);
                                    }
                                }
                                Ok(PredictWsFrame::SystemReconnect) => {
                                    return SessionEnd::Disconnected("server requested system.reconnect".to_owned());
                                }
                                Ok(PredictWsFrame::WalletEvent(ev)) => {
                                    match self.tracker.on_wallet_event(&ev, observed_ts) {
                                        Ok(events) => output.emit_all(events),
                                        Err(error) => return SessionEnd::Fatal { error, connected: true },
                                    }
                                }
                                Ok(PredictWsFrame::SubscribeResponse { .. } | PredictWsFrame::Ignored) => {}
                                Err(err) => {
                                    eprintln!("{VENUE_NAME}: ignoring malformed WS frame: {err}");
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_ws_rx = Instant::now();
                            if let Err(err) = socket.send(Message::Pong(payload)).await {
                                return SessionEnd::Disconnected(format!("WS pong failed: {err}"));
                            }
                        }
                        Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
                            last_ws_rx = Instant::now();
                        }
                        Some(Ok(Message::Close(_))) => {
                            return SessionEnd::Disconnected("server closed Private WS".to_owned());
                        }
                        Some(Err(err)) => {
                            return SessionEnd::Disconnected(format!("Private WS read error: {err}"));
                        }
                        None => {
                            return SessionEnd::Disconnected("Private WS stream ended".to_owned());
                        }
                    }
                }
                _ = jwt_tick.tick() => {
                    if self.rest.needs_jwt_renewal().await {
                        match self.rest.authenticate().await {
                            Ok(_) => {
                                return SessionEnd::Disconnected(
                                    "proactive JWT renewal; re-subscribing private WS".to_owned(),
                                );
                            }
                            Err(err) => {
                                eprintln!("{VENUE_NAME}: proactive JWT renewal attempt failed: {err}");
                            }
                        }
                    }
                }
                _ = silence_tick.tick() => {
                    if last_ws_rx.elapsed() >= WS_SILENCE_TIMEOUT {
                        return SessionEnd::Disconnected(format!(
                            "Private WS silent for {}s",
                            WS_SILENCE_TIMEOUT.as_secs()
                        ));
                    }
                }
            }
        }
    }

    async fn handle_command(
        &mut self,
        cmd: WorkerCommand,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        self.untimed.take(&cmd);
        match cmd {
            WorkerCommand::Submit(req) => self.handle_submit(req, output).await,
            WorkerCommand::Replace(req) => {
                let id = req.submit.internal_order_id.clone();
                let events: Vec<OrderEvent> = req
                    .replacement()
                    .rejected(
                        now_timestamp_ns(),
                        RejectReason::InvalidOrder("Predict does not support native modify".to_owned()),
                        None,
                    )
                    .into();
                for event in events {
                    output.emit(VenueEvent::local(event));
                }
                self.untimed.not_sent(output, &id);
                None
            }
            WorkerCommand::Cancel(req) => {
                self.handle_cancel(req, output).await;
                None
            }
            WorkerCommand::CancelAll(reqs) => {
                self.handle_cancel_all(reqs, output).await;
                None
            }
        }
    }

    async fn handle_submit(
        &mut self,
        req: SubmitOrderRequest,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        let internal_id = req.internal_order_id.clone();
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

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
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

        let send_start = now_timestamp_ns();
        let result = self.rest.create_order(&body).await;
        let send_done = now_timestamp_ns();

        match result {
            Ok(resp) => {
                self.untimed
                    .sent(output, [&internal_id], send_start, Some(send_done));
                let events = self
                    .tracker
                    .on_create_order_response(&internal_id, &resp, send_done);
                output.emit_all(events);
                None
            }
            Err(err) if is_definitive_submit_reject(err.status) => {
                self.untimed
                    .sent(output, [&internal_id], send_start, Some(send_done));
                let reason = classify_submit_reject(err.status, &err.message);
                let events = self
                    .tracker
                    .on_create_order_rejected(&internal_id, reason, send_done);
                output.emit_all(events);
                None
            }
            Err(err) => {
                let done = err.status.map(|_| send_done);
                self.untimed.sent(output, [&internal_id], send_start, done);
                self.pending_ambiguous_submit =
                    Some((internal_id, order_hash, err.message.clone()));
                Some(SessionEnd::Disconnected(format!(
                    "ambiguous POST /v2/orders outcome: {err}"
                )))
            }
        }
    }

    async fn handle_cancel(&mut self, req: CancelOrderRequest, output: &WorkerOutput) {
        let internal_id = req.internal_order_id.clone();
        let Some((tracked_vid, hash)) = self.tracker.mark_cancel_requested(&internal_id) else {
            output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason: RejectReason::OrderNotLive("order not tracked or already closed".to_owned()),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return;
        };

        let vid_opt = tracked_vid
            .or_else(|| req.venue_order_id.as_ref().map(|v| v.as_str().to_owned()));
        let send_start = now_timestamp_ns();
        let (key, result) = if let Some(vid) = vid_opt {
            let res = self.rest.remove_orders_by_id(std::slice::from_ref(&vid)).await;
            (vid, res)
        } else {
            let res = self
                .rest
                .remove_orders_by_hash(std::slice::from_ref(&hash))
                .await;
            (hash, res)
        };
        let send_done = now_timestamp_ns();

        match result {
            Ok(resp) => {
                self.untimed
                    .sent(output, [&internal_id], send_start, Some(send_done));
                let events = self
                    .tracker
                    .on_cancel_response(&internal_id, &key, &resp, send_done);
                output.emit_all(events);
            }
            Err(err) => {
                let done = err.status.map(|_| send_done);
                self.untimed.sent(output, [&internal_id], send_start, done);
                self.tracker.clear_cancel_requested(&internal_id);
                let reason = match err.status {
                    Some(status) => classify_cancel_reject(Some(status), &err.message),
                    None => RejectReason::NotSent(err.message),
                };
                output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: send_done,
                    internal_order_id: internal_id,
                    reason,
                    transaction_hash: None,
                }));
            }
        }
    }

    async fn handle_cancel_all(&mut self, reqs: Vec<CancelOrderRequest>, output: &WorkerOutput) {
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
                if let Some(vid) = req.venue_order_id.as_ref() {
                    venue_ids.push((id.clone(), vid.as_str().to_owned()));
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

        if !venue_ids.is_empty() {
            let raw_ids: Vec<String> = venue_ids.iter().map(|(_, v)| v.clone()).collect();
            let send_start = now_timestamp_ns();
            let result = self.rest.remove_orders_by_id(&raw_ids).await;
            let send_done = now_timestamp_ns();
            match result {
                Ok(resp) => {
                    self.untimed.sent(
                        output,
                        venue_ids.iter().map(|(id, _)| id),
                        send_start,
                        Some(send_done),
                    );
                    for (id, vid) in &venue_ids {
                        let events = self.tracker.on_cancel_response(id, vid, &resp, send_done);
                        output.emit_all(events);
                    }
                }
                Err(err) => {
                    let done = err.status.map(|_| send_done);
                    self.untimed
                        .sent(output, venue_ids.iter().map(|(id, _)| id), send_start, done);
                    let reason = match err.status {
                        Some(status) => classify_cancel_reject(Some(status), &err.message),
                        None => RejectReason::NotSent(err.message),
                    };
                    for (id, _) in &venue_ids {
                        self.tracker.clear_cancel_requested(id);
                        output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: send_done,
                            internal_order_id: id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
            }
        }

        if !hashes.is_empty() {
            let raw_hashes: Vec<String> = hashes.iter().map(|(_, h)| h.clone()).collect();
            let send_start = now_timestamp_ns();
            let result = self.rest.remove_orders_by_hash(&raw_hashes).await;
            let send_done = now_timestamp_ns();
            match result {
                Ok(resp) => {
                    self.untimed.sent(
                        output,
                        hashes.iter().map(|(id, _)| id),
                        send_start,
                        Some(send_done),
                    );
                    for (id, hash) in &hashes {
                        let events = self.tracker.on_cancel_response(id, hash, &resp, send_done);
                        output.emit_all(events);
                    }
                }
                Err(err) => {
                    let done = err.status.map(|_| send_done);
                    self.untimed
                        .sent(output, hashes.iter().map(|(id, _)| id), send_start, done);
                    let reason = match err.status {
                        Some(status) => classify_cancel_reject(Some(status), &err.message),
                        None => RejectReason::NotSent(err.message),
                    };
                    for (id, _) in &hashes {
                        self.tracker.clear_cancel_requested(id);
                        output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: send_done,
                            internal_order_id: id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
            }
        }
    }
}
