//! Predict.fun CLOB (`PREDICT`) public market-data recorder.
//!
//! Connects to `wss://ws.predict.fun/ws` using [`crate::deflate_websocket`]
//! (RFC 7692 `permessage-deflate` over [`crate::recorder_websocket::ReadStamped<TcpStream>`]),
//! subscribing/unsubscribing to `predictOrderbook/{marketId}` with one request
//! per market (Predict.fun silently drops topics after `params[0]` on both
//! `subscribe` and `unsubscribe`) and echoing every server `heartbeat` frame.
//!
//! Each `predictOrderbook/{marketId}` message delivers a full aggregated book
//! snapshot denominated in the market's primary outcome (`indexSet == 1`, e.g.
//! `Up`/`Yes`). A [`LocalBook`] per market emits an initial `Snapshot` on the
//! first book message, incremental `L2Update` level diffs on subsequent book
//! changes (with removals ordered before additions so intermediate states stay
//! uncrossed), and a periodic synthetic minute book `Snapshot` so replay can
//! seed close to any start time.

mod config;
mod parse;
#[cfg(test)]
mod tests;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::deflate_websocket::connect_deflate_websocket;
use crate::level_events::ArchivedTradeSide;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::LocalBook;
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, optional_long_value,
    optional_string_value, periodic_images_enabled,
};
use crate::recorder_websocket::{DEFAULT_SILENCE_LIMIT, drain_ready_frames, skip_interval};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{Config, ConfigRefresh, MarketConfig};
use futures_util::{Sink, SinkExt, StreamExt};
use monte_venues::predict;
use parse::{LastOrderSettledMeta, OrderbookMsg, ParsedFrame, PredictPayload, parse_frame};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const PREDICT_SCHEMA_JSON: &str = include_str!("../../schemas/predict_market_event.avsc");
const SILENCE_LIMIT: Duration = DEFAULT_SILENCE_LIMIT;
const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_ROTATE_TICK: Duration = Duration::from_secs(1);

fn predict_schema() -> &'static Schema {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Schema::parse_str(PREDICT_SCHEMA_JSON)
            .expect("bundled predict_market_event.avsc must be valid Avro schema")
    })
}

pub async fn run_from_env() -> Result<()> {
    dotenvy::dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let mut recorder = Recorder::new(config)?;
    let run_result = recorder.run().await;
    let finish_result = recorder.finish();
    run_result.and(finish_result)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingKind {
    Subscribe,
    Unsubscribe,
}

#[derive(Clone, Copy, Debug)]
struct PendingRequest {
    market_id: u64,
    kind: PendingKind,
    sent_at: Instant,
}

struct Recorder {
    data_dir: PathBuf,
    ws_url: String,
    api_key: Option<String>,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    silence_limit: Duration,
    ack_timeout: Duration,
    rotate_tick_interval: Duration,
    avro_codec: Codec,
    schema: &'static Schema,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    markets: HashMap<u64, MarketRuntime>,
    tracked_market_ids: Arc<Mutex<HashSet<u64>>>,
    next_request_id: u64,
    pending_requests: BTreeMap<u64, PendingRequest>,
    pending_heartbeats: Vec<i64>,
}

impl Recorder {
    fn new(config: Config) -> Result<Self> {
        Self::new_at(config, now_timestamp_ns()?)
    }

    fn new_at(config: Config, recording_start_ns: i64) -> Result<Self> {
        if config.markets.is_empty() {
            bail!("the recorded instruments list no Predict market");
        }
        let schema = predict_schema();
        let avro_codec = config.avro_codec.codec();
        let publisher = BestEffortNatsPublisher::from_env("predict_recorder");
        let publisher_session_id = new_publisher_session_id("predict_recorder");

        let mut markets = HashMap::with_capacity(config.markets.len());
        let mut tracked_ids = HashSet::with_capacity(config.markets.len());
        for market in config.markets {
            let market_id = market.market_id;
            let runtime = MarketRuntime::new(
                market,
                schema,
                avro_codec,
                config.data_dir.clone(),
                recording_start_ns,
                config.segment_duration,
                publisher.clone(),
                &publisher_session_id,
            )?;
            markets.insert(market_id, runtime);
            tracked_ids.insert(market_id);
        }

        Ok(Self {
            data_dir: config.data_dir,
            ws_url: config.ws_url,
            api_key: config.api_key,
            run_seconds: config.run_seconds,
            segment_duration: config.segment_duration,
            silence_limit: SILENCE_LIMIT,
            ack_timeout: SUBSCRIBE_ACK_TIMEOUT,
            rotate_tick_interval: DEFAULT_ROTATE_TICK,
            avro_codec,
            schema,
            publisher,
            publisher_session_id,
            markets,
            tracked_market_ids: Arc::new(Mutex::new(tracked_ids)),
            next_request_id: 1,
            pending_requests: BTreeMap::new(),
            pending_heartbeats: Vec::new(),
        })
    }

    async fn run(&mut self) -> Result<()> {
        let mut headers = Vec::new();
        if let Some(ref key) = self.api_key {
            headers.push(("x-api-key", key.as_str()));
        }
        let (mut ws, receive_clock) = connect_deflate_websocket(&self.ws_url, &headers)
            .await
            .with_context(|| format!("failed to connect to Predict websocket {}", self.ws_url))?;

        let market_ids: Vec<u64> = {
            let mut ids: Vec<u64> = self.markets.keys().copied().collect();
            ids.sort_unstable();
            ids
        };
        eprintln!(
            "connected to Predict websocket {} (permessage-deflate={}) for {} market(s)",
            self.ws_url,
            ws.deflate_enabled(),
            market_ids.len()
        );
        self.subscribe_markets(&mut ws, &market_ids).await?;

        let mut shutdown = ShutdownSignal::new()?;
        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut last_message = Instant::now();
        let mut image_tick = skip_interval(IMAGE_TICK);
        let mut rotate_tick = skip_interval(self.rotate_tick_interval);
        let tracked_for_watcher = Arc::clone(&self.tracked_market_ids);
        let mut config_refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], move || {
            let tracked_snapshot = tracked_for_watcher
                .lock()
                .expect("tracked_market_ids lock poisoned")
                .clone();
            async move { Config::load_refresh_from_env(&tracked_snapshot).await }
        })?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    let now = Instant::now();
                    if last_message.elapsed() > self.silence_limit {
                        bail!(
                            "Predict websocket silent for {:?}",
                            last_message.elapsed()
                        );
                    }
                    self.check_pending_acks(now)?;
                    let now_ns = now_timestamp_ns()?;
                    self.close_expired_writers(now_ns)?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?);
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                message = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(&mut ws, &receive_clock, message, "Predict", |text, ts| {
                        self.handle_text(text, ts)
                    })
                    .await?;
                }
            }
            // Flush live NATS batches and release held Avro rows BEFORE
            // awaiting any outbound heartbeat echo on the WebSocket.
            self.flush_live()?;
            self.send_pending_heartbeats(&mut ws).await?;
        }

        Ok(())
    }

    fn check_pending_acks(&self, now: Instant) -> Result<()> {
        for (&request_id, req) in &self.pending_requests {
            let elapsed = now.saturating_duration_since(req.sent_at);
            if elapsed > self.ack_timeout {
                bail!(
                    "Predict {:?} request {request_id} (market {}) timed out waiting for ACK after {:?}",
                    req.kind,
                    req.market_id,
                    elapsed
                );
            }
        }
        Ok(())
    }

    async fn send_topic_requests<S>(
        &mut self,
        ws: &mut S,
        method: &str,
        kind: PendingKind,
        market_ids: &[u64],
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        // Predict.fun silently drops topics after params[0] on both subscribe
        // and unsubscribe, so send one request per market topic.
        let now = Instant::now();
        for &market_id in market_ids {
            let request_id = self.next_request_id;
            self.next_request_id += 1;
            self.pending_requests.insert(
                request_id,
                PendingRequest {
                    market_id,
                    kind,
                    sent_at: now,
                },
            );
            let body = json!({
                "method": method,
                "requestId": request_id,
                "params": [format!("predictOrderbook/{market_id}")],
            });
            ws.send(Message::Text(body.to_string().into()))
                .await
                .with_context(|| {
                    format!("failed to send Predict {method} for market {market_id}")
                })?;
        }
        Ok(())
    }

    async fn subscribe_markets<S>(&mut self, ws: &mut S, market_ids: &[u64]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.send_topic_requests(ws, "subscribe", PendingKind::Subscribe, market_ids)
            .await
    }

    async fn unsubscribe_markets<S>(&mut self, ws: &mut S, market_ids: &[u64]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.send_topic_requests(ws, "unsubscribe", PendingKind::Unsubscribe, market_ids)
            .await
    }

    async fn send_pending_heartbeats<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.pending_heartbeats.is_empty() {
            return Ok(());
        }
        let timestamps = std::mem::take(&mut self.pending_heartbeats);
        for ts_ms in timestamps {
            let body = json!({
                "method": "heartbeat",
                "data": ts_ms,
            });
            ws.send(Message::Text(body.to_string().into()))
                .await
                .context("failed to send Predict heartbeat echo")?;
        }
        Ok(())
    }

    fn sync_tracked_ids(&self) {
        let mut guard = self
            .tracked_market_ids
            .lock()
            .expect("tracked_market_ids lock poisoned");
        guard.clear();
        guard.extend(self.markets.keys().copied());
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, refresh: ConfigRefresh) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if refresh.ws_url != self.ws_url {
            eprintln!("Predict websocket URL changed; restart required to apply");
            return Ok(());
        }
        if refresh.desired_ids.is_empty() {
            bail!("the recorded instruments list no Predict market");
        }

        // 1. Set-difference removals: unsubscribe, flush, close writer (reclaiming
        //    its OS thread & finalizing its Avro segment), and drop from `markets`
        //    so no zombie minute snapshots are written.
        let mut removed_ids: Vec<u64> = self
            .markets
            .keys()
            .copied()
            .filter(|id| !refresh.desired_ids.contains(id))
            .collect();
        removed_ids.sort_unstable();

        let mut close_error = None;
        if !removed_ids.is_empty() {
            self.unsubscribe_markets(ws, &removed_ids).await?;
            let mut removed_labels = Vec::with_capacity(removed_ids.len());
            for market_id in &removed_ids {
                if let Some(mut runtime) = self.markets.remove(market_id) {
                    removed_labels.push(runtime.config.instrument.clone());
                    runtime.live.flush();
                    if let Err(err) = runtime.writer.release()
                        && close_error.is_none()
                    {
                        close_error = Some(err);
                    }
                    if let Err(err) = runtime.writer.close()
                        && close_error.is_none()
                    {
                        close_error = Some(err);
                    }
                }
            }
            self.sync_tracked_ids();
            eprintln!("hot-removed Predict markets: {}", removed_labels.join(", "));
            if let Some(err) = close_error {
                return Err(err);
            }
        }

        // 2. Set-difference additions: spawn writers and subscribe individually.
        let mut new_markets: Vec<MarketConfig> = refresh
            .added_markets
            .into_iter()
            .filter(|m| {
                refresh.desired_ids.contains(&m.market_id)
                    && !self.markets.contains_key(&m.market_id)
            })
            .collect();
        new_markets.sort_unstable_by_key(|m| m.market_id);

        if !new_markets.is_empty() {
            let recording_start_ns = now_timestamp_ns()?;
            let mut added = Vec::with_capacity(new_markets.len());
            let mut labels = Vec::with_capacity(new_markets.len());
            for market in new_markets {
                let market_id = market.market_id;
                labels.push(market.instrument.clone());
                let runtime = MarketRuntime::new(
                    market,
                    self.schema,
                    self.avro_codec,
                    self.data_dir.clone(),
                    recording_start_ns,
                    self.segment_duration,
                    self.publisher.clone(),
                    &self.publisher_session_id,
                )?;
                self.markets.insert(market_id, runtime);
                added.push(market_id);
            }
            self.sync_tracked_ids();
            self.subscribe_markets(ws, &added).await?;
            eprintln!("hot-added Predict markets: {}", labels.join(", "));
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        match parse_frame(text)? {
            ParsedFrame::Heartbeat(ts_ms) => {
                self.pending_heartbeats.push(ts_ms);
            }
            ParsedFrame::Response {
                request_id,
                success,
                error,
                notice_code,
                notice_message,
            } => {
                let pending = request_id.and_then(|id| self.pending_requests.remove(&id));
                if let Some(code) = notice_code {
                    eprintln!(
                        "Predict websocket notice ({code}): {}",
                        notice_message.as_deref().unwrap_or("")
                    );
                }
                if !success {
                    bail!(
                        "Predict websocket request {:?} ({:?}) failed: {}",
                        request_id,
                        pending.map(|p| (p.kind, p.market_id)),
                        error.as_deref().unwrap_or("success=false")
                    );
                }
            }
            ParsedFrame::Orderbook(msg) => {
                self.handle_orderbook(msg, received_timestamp_ns);
            }
            ParsedFrame::Ignored => {}
        }
        Ok(())
    }

    fn handle_orderbook(&mut self, msg: OrderbookMsg, received_timestamp_ns: i64) {
        let Some(market) = self.markets.get_mut(&msg.market_id) else {
            return;
        };
        if let Some(last_ts_ms) = market.last_update_timestamp_ms
            && msg.update_timestamp_ms < last_ts_ms
        {
            eprintln!(
                "Predict market {} ({}) dropped stale orderbook frame: updateTimestampMs {} < last {}",
                msg.market_id, market.config.instrument, msg.update_timestamp_ms, last_ts_ms
            );
            return;
        }
        market.last_update_timestamp_ms = Some(msg.update_timestamp_ms);

        if !market.synced {
            market.book.reset(&msg.bids, &msg.asks);
            // Do not emit an empty initial Snapshot: Feed::from_levels treats
            // an empty snapshot as invalid/unseeded, and with
            // feed_waits_for_a_snapshot=true subsequent L2Updates would not
            // seed the book until the next minute image.
            if market.book.is_empty() {
                return;
            }
            market.synced = true;
            market.last_book_received_ns = Some(received_timestamp_ns);
            market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
            let (bids, asks) = market.book.image();
            market.append_event(
                msg.timestamp_ns,
                received_timestamp_ns,
                msg.order_count,
                msg.last_order_settled,
                PredictPayload::Snapshot { bids, asks },
            );
            return;
        }

        let changes = market.book.diff_and_reset(&msg.bids, &msg.asks);
        if market.book.is_empty() {
            // Avoid emitting an empty minute Snapshot (which unseeds Feed) and
            // emit a fresh Snapshot immediately when liquidity returns.
            market.synced = false;
            market.next_image_ns = None;
        }
        if changes.is_empty() {
            return;
        }
        market.last_book_received_ns = Some(received_timestamp_ns);
        market.append_event(
            msg.timestamp_ns,
            received_timestamp_ns,
            msg.order_count,
            msg.last_order_settled,
            PredictPayload::L2Update { changes },
        );
    }

    fn write_due_images(&mut self, now_ns: i64) {
        for market in self.markets.values_mut() {
            if !market.synced || market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            let (bids, asks) = market.book.image();
            if bids.is_empty() && asks.is_empty() {
                continue;
            }
            market.next_image_ns = Some(next_image_ns(now_ns));
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and live envelope keeps the last
            // real book update's receive time so a frozen book never re-freshens.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                PredictPayload::Snapshot { bids, asks },
            );
        }
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
        }
        for market in self.markets.values_mut() {
            market.writer.release()?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        // Flush any live events and release held Avro rows queued before a
        // mid-batch error or Close frame so finalized segments lose no frames.
        let mut first_error = self.flush_live().err();
        for (_, mut market) in self.markets {
            if let Err(err) = market.writer.close()
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(())
    }
}

struct MarketRuntime {
    config: MarketConfig,
    market_id_i64: i64,
    book: LocalBook,
    synced: bool,
    last_update_timestamp_ms: Option<i64>,
    last_book_received_ns: Option<i64>,
    next_image_ns: Option<i64>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        config: MarketConfig,
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        recording_start_ns: i64,
        segment_duration: Option<Duration>,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<Self> {
        let market_id_i64 = i64::try_from(config.market_id).with_context(|| {
            format!("Predict market_id {} exceeds i64::MAX", config.market_id)
        })?;
        let live = LiveBatcher::new(
            publisher,
            LiveEnvelopeHeader::for_market(
                predict::VENUE,
                &config.instrument_symbol,
                Some("prediction"),
                publisher_session_id,
            ),
        );
        let market_id_str = config.market_id.to_string();
        let writer = RotatingAvroWriter::spawn(
            "predict-avro-writer",
            RotatingWriterSpec {
                schema,
                codec,
                dataset_dir: data_dir.join("events"),
                market_dir: market_id_str.clone(),
                metadata: vec![
                    ("dataset_kind".to_string(), "events".to_string()),
                    ("exchange".to_string(), "predict".to_string()),
                    ("market_id".to_string(), market_id_str),
                    ("token_id".to_string(), config.token_id.clone()),
                    ("symbol".to_string(), config.instrument_symbol.clone()),
                    ("instrument".to_string(), config.instrument.clone()),
                    (
                        "market_definition".to_string(),
                        config.definition_json.clone(),
                    ),
                    ("schema_version".to_string(), "v1".to_string()),
                ],
                recording_start_ns,
                segment_duration,
                label: "Predict",
            },
        )?;
        Ok(Self {
            config,
            market_id_i64,
            book: LocalBook::default(),
            synced: false,
            last_update_timestamp_ms: None,
            last_book_received_ns: None,
            next_image_ns: None,
            live,
            writer,
        })
    }

    fn append_event(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        order_count: Option<i64>,
        last_order_settled: Option<LastOrderSettledMeta>,
        payload: PredictPayload,
    ) {
        self.append_event_with_live_time(
            timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            order_count,
            last_order_settled,
            payload,
        );
    }

    fn append_minute_image(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        payload: PredictPayload,
    ) {
        self.append_event_with_live_time(
            now_ns,
            now_ns,
            live_received_ns,
            live_received_ns,
            None,
            None,
            payload,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn append_event_with_live_time(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        order_count: Option<i64>,
        last_order_settled: Option<LastOrderSettledMeta>,
        payload: PredictPayload,
    ) {
        let updates = payload.live_updates(ArchivedTradeSide::Aggressor);
        let sequence_number =
            self.live
                .add(live_timestamp_ns, live_received_timestamp_ns, None, updates);
        let market_id = self.market_id_i64;
        let token_id = self.config.token_id.clone();
        let symbol = self.config.instrument_symbol.clone();
        let (los_id, los_price, los_side, los_outcome, los_kind) = match last_order_settled {
            Some(meta) => (
                Some(meta.id),
                Some(meta.price),
                Some(meta.side),
                Some(meta.outcome),
                Some(meta.kind),
            ),
            None => (None, None, None, None, None),
        };
        self.writer.hold_with(received_timestamp_ns, move || {
            let event_type = payload.event_type();
            let payload_value = payload.to_avro();
            Value::Record(vec![
                ("eventType".to_string(), event_type),
                ("sequenceNumber".to_string(), Value::Long(sequence_number)),
                ("timestampNs".to_string(), Value::Long(timestamp_ns)),
                (
                    "receivedTimestampNs".to_string(),
                    Value::Long(received_timestamp_ns),
                ),
                ("marketId".to_string(), Value::Long(market_id)),
                ("tokenId".to_string(), Value::String(token_id)),
                ("symbol".to_string(), Value::String(symbol)),
                ("orderCount".to_string(), optional_long_value(order_count)),
                ("lastOrderSettledId".to_string(), optional_string_value(los_id)),
                (
                    "lastOrderSettledPrice".to_string(),
                    optional_string_value(los_price),
                ),
                (
                    "lastOrderSettledSide".to_string(),
                    optional_string_value(los_side),
                ),
                (
                    "lastOrderSettledOutcome".to_string(),
                    optional_string_value(los_outcome),
                ),
                (
                    "lastOrderSettledKind".to_string(),
                    optional_string_value(los_kind),
                ),
                ("payload".to_string(), payload_value),
            ])
        });
    }
}
