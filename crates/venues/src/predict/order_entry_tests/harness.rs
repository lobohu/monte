//! Fake Predict.fun HTTP + RFC 7692 (`permessage-deflate`) Private WebSocket
//! server for full-lifecycle order-entry testing without touching live APIs.

use crate::deflate_websocket::DEFLATE_TAIL;
use crate::deflate_websocket::handshake::expected_accept_key;
use crate::predict::live::PredictLiveConfig;
use crate::predict::rest::PredictApiKey;
use crate::predict::signing::{PredictNetwork, PredictWalletType};
use flate2::{Compress, Compression, FlushCompress};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, SubmitOrderRequest,
};
use monte_venues_worker_compat::WorkerVenue;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use zeroize::Zeroizing;

// Alias to avoid extra import paths inside crate::predict.
mod monte_venues_worker_compat {
    pub(super) use crate::worker::WorkerVenue;
}

pub(super) const TEST_PRIVATE_KEY: &str =
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
pub(super) const TEST_MARKET_ID: u64 = 5330286;
pub(super) const TEST_POSITION_ID: &str = "1000000000000000000";
pub(super) const TEST_CATEGORY_SLUG: &str = "btc-updown-5m-1797694200";
pub(super) const TEST_API_KEY: &str = "test-predict-api-key-0001";

pub(super) fn test_instrument() -> InstrumentId {
    let id = crate::predict::instrument_id(TEST_CATEGORY_SLUG, "Up", TEST_POSITION_ID).unwrap();
    InstrumentId::from(id)
}

#[derive(Clone, Debug)]
pub(super) struct FakeOrderRecord {
    pub id: String,
    pub market_id: u64,
    pub order_hash: String,
    pub status: String,
}

#[derive(Clone, Debug)]
pub(super) struct FakeActivityRecord {
    pub settlement_id: String,
    pub market_id: u64,
    pub order_id: String,
    pub order_hash: String,
    pub shares_wei: String,
    pub price_wei: String,
    pub fee_wei: String,
}

pub(super) struct FakePredictState {
    pub protocol: String,
    pub decimal_precision: u32,
    pub position_shares_wei: u128,
    pub usdt_balance_wei: u128,
    pub open_orders: Vec<FakeOrderRecord>,
    pub orders_by_hash: HashMap<String, FakeOrderRecord>,
    pub activity: Vec<FakeActivityRecord>,
    pub next_order_id: u64,
    pub auth_count: usize,
    pub current_jwt: String,
    pub force_401_once: bool,
    pub reject_post_order_with: Option<(u16, String)>,
    pub ambiguous_post_order_landed: bool,
    pub remove_calls: Vec<Vec<String>>,
    pub remove_by_hash_calls: Vec<Vec<String>>,
    pub remove_mode_pending_once: bool,
    pub remove_mode_noop_once: bool,
    pub remove_mode_rejected_count: usize,
    pub omit_order_id_on_create: bool,
    pub post_order_delay_ms: u64,
    pub post_order_bodies: Vec<String>,
    pub activity_fee_in_shares: bool,
    pub ws_connections: usize,
    pub ws_sub_topics: Vec<String>,
    pub ws_heartbeats_echoed: Vec<i64>,
    pub ws_sync_echoed: usize,
    pub reject_ws_sub_once: bool,
    pub ws_saw_api_key_headers: Vec<Option<String>>,
    pub ws_outbound: Option<mpsc::UnboundedSender<WsServerCmd>>,
}

impl Default for FakePredictState {
    fn default() -> Self {
        Self {
            protocol: "PREDICT".to_owned(),
            decimal_precision: 2,
            position_shares_wei: 100 * 10u128.pow(18),
            usdt_balance_wei: 500 * 10u128.pow(18),
            open_orders: Vec::new(),
            orders_by_hash: HashMap::new(),
            activity: Vec::new(),
            next_order_id: 1000,
            auth_count: 0,
            current_jwt: "jwt-0".to_owned(),
            force_401_once: false,
            reject_post_order_with: None,
            ambiguous_post_order_landed: false,
            remove_calls: Vec::new(),
            remove_by_hash_calls: Vec::new(),
            remove_mode_pending_once: false,
            remove_mode_noop_once: false,
            remove_mode_rejected_count: 0,
            omit_order_id_on_create: false,
            post_order_delay_ms: 0,
            post_order_bodies: Vec::new(),
            activity_fee_in_shares: false,
            ws_connections: 0,
            ws_sub_topics: Vec::new(),
            ws_heartbeats_echoed: Vec::new(),
            ws_sync_echoed: 0,
            reject_ws_sub_once: false,
            ws_saw_api_key_headers: Vec::new(),
            ws_outbound: None,
        }
    }
}

pub(super) enum WsServerCmd {
    Text { payload: String, compressed: bool },
    Drop,
}

pub(super) struct FakePredictServer {
    pub state: Arc<Mutex<FakePredictState>>,
    pub rest_url: String,
    pub ws_url: String,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FakePredictServer {
    pub(super) fn start(initial: FakePredictState) -> Self {
        let state = Arc::new(Mutex::new(initial));
        let state_bg = Arc::clone(&state);
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_addr = http_listener.local_addr().unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((http_addr, ws_addr));

                let http_state = Arc::clone(&state_bg);
                let http_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = http_listener.accept().await {
                        let st = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let _ = handle_http_conn(stream, st).await;
                        });
                    }
                });

                let ws_state = Arc::clone(&state_bg);
                let ws_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = ws_listener.accept().await {
                        let st = Arc::clone(&ws_state);
                        tokio::spawn(async move {
                            let _ = handle_ws_conn(stream, st).await;
                        });
                    }
                });

                let _ = shutdown_rx.await;
                http_task.abort();
                ws_task.abort();
            });
        });

        let (http_addr, ws_addr) = addr_rx.recv().unwrap();
        Self {
            state,
            rest_url: format!("http://{http_addr}"),
            ws_url: format!("ws://{ws_addr}/ws"),
            shutdown_tx: Some(shutdown_tx),
            thread: Some(thread),
        }
    }

    pub(super) fn config(&self) -> PredictLiveConfig {
        PredictLiveConfig {
            instrument: test_instrument(),
            market_id: TEST_MARKET_ID,
            tick_size: 0.01,
            network: PredictNetwork::Mainnet,
            wallet_type: PredictWalletType::Eoa,
            predict_account_address: None,
            private_key_hex: Zeroizing::new(TEST_PRIVATE_KEY.to_owned()),
            api_key: Some(PredictApiKey::new(TEST_API_KEY.to_owned()).unwrap()),
            builder_code: None,
            rpc_url: Some(format!("{}/rpc", self.rest_url)),
            rest_url_override: Some(self.rest_url.clone()),
            ws_url_override: Some(self.ws_url.clone()),
            jwt_ttl_override: None,
            jwt_renew_after_override: None,
            ws_silence_timeout_override: None,
        }
    }

    pub(super) fn push_ws(&self, payload: String, compressed: bool) {
        let tx = self.state.lock().unwrap().ws_outbound.clone().unwrap();
        let _ = tx.send(WsServerCmd::Text {
            payload,
            compressed,
        });
    }

    pub(super) fn drop_ws(&self) {
        if let Some(tx) = self.state.lock().unwrap().ws_outbound.clone() {
            let _ = tx.send(WsServerCmd::Drop);
        }
    }
}

impl Drop for FakePredictServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

async fn handle_http_conn(
    mut stream: TcpStream,
    state: Arc<Mutex<FakePredictState>>,
) -> Result<(), std::io::Error> {
    loop {
        let Some((method, path, headers, body)) = read_http_request(&mut stream).await? else {
            return Ok(());
        };
        let delay_ms = if method == "POST" && path == "/v2/orders" {
            state.lock().unwrap().post_order_delay_ms
        } else {
            0
        };
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let (status, resp_body) = route_http(&state, &method, &path, &headers, &body);
        let status_text = match status {
            200 => "OK",
            201 => "Created",
            400 => "Bad Request",
            401 => "Unauthorized",
            404 => "Not Found",
            429 => "Too Many Requests",
            503 => "Service Unavailable",
            _ => "Error",
        };
        let resp = format!(
            "HTTP/1.1 {status} {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            resp_body.len(),
            resp_body
        );
        stream.write_all(resp.as_bytes()).await?;
        stream.flush().await?;
    }
}

async fn read_http_request(
    stream: &mut TcpStream,
) -> Result<Option<(String, String, HashMap<String, String>, String)>, std::io::Error> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_ascii_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = String::from_utf8_lossy(&buf[header_end..header_end + content_len]).to_string();
    Ok(Some((method, path, headers, body)))
}

fn route_http(
    state: &Arc<Mutex<FakePredictState>>,
    method: &str,
    path: &str,
    headers: &HashMap<String, String>,
    body: &str,
) -> (u16, String) {
    let mut st = state.lock().unwrap();

    // BSC JSON-RPC mock for Position ERC-1155 balanceOf(address,uint256) (0x00fdd58e)
    // and USDT ERC-20 balanceOf(address) (0x70a08231).
    if method == "POST" && path == "/rpc" {
        let bal_wei = if body.contains("0x00fdd58e") || body.contains("00fdd58e") {
            st.position_shares_wei
        } else {
            st.usdt_balance_wei
        };
        let hex_bal = format!("0x{:064x}", bal_wei);
        return (200, format!(r#"{{"jsonrpc":"2.0","id":1,"result":"{hex_bal}"}}"#));
    }

    if method == "GET" && path == format!("/v1/markets/{TEST_MARKET_ID}") {
        let dp = st.decimal_precision;
        return (
            200,
            format!(
                r#"{{"success":true,"data":{{"id":{TEST_MARKET_ID},"categorySlug":"{TEST_CATEGORY_SLUG}","conditionId":"0xcond1","decimalPrecision":{dp},"feeRateBps":200,"makerFeeBps":0,"isNegRisk":false,"isYieldBearing":false,"outcomes":[{{"name":"Up","indexSet":1,"positionId":"{TEST_POSITION_ID}"}},{{"name":"Down","indexSet":2,"positionId":"2000000000000000000"}}]}}}}"#
            ),
        );
    }

    if method == "GET" && path == format!("/v1/categories/{TEST_CATEGORY_SLUG}") {
        let proto = st.protocol.clone();
        return (
            200,
            format!(
                r#"{{"success":true,"data":{{"slug":"{TEST_CATEGORY_SLUG}","protocol":"{proto}","isNegRisk":false,"isYieldBearing":false}}}}"#
            ),
        );
    }

    if method == "GET" && path == "/v1/auth/message" {
        let n = st.auth_count;
        return (
            200,
            format!(r#"{{"success":true,"data":{{"message":"Sign predict nonce-{n}"}}}}"#),
        );
    }

    if method == "POST" && path == "/v1/auth" {
        st.auth_count += 1;
        let tok = format!("jwt-{}", st.auth_count);
        st.current_jwt = tok.clone();
        return (200, format!(r#"{{"success":true,"data":{{"token":"{tok}"}}}}"#));
    }

    // Authenticated routes below: check Bearer JWT + optional forced 401 once.
    let expected_auth = format!("Bearer {}", st.current_jwt);
    if st.force_401_once {
        st.force_401_once = false;
        return (401, r#"{"success":false,"code":401,"error":"unauthorized","message":"jwt expired","timestamp":"2026-12-20T00:00:00Z"}"#.to_owned());
    }
    if headers.get("authorization").map(String::as_str) != Some(expected_auth.as_str()) {
        return (401, r#"{"success":false,"code":401,"error":"unauthorized","message":"unauthorized","timestamp":"2026-12-20T00:00:00Z"}"#.to_owned());
    }

    if method == "POST" && path == "/v2/orders" {
        st.post_order_bodies.push(body.to_owned());
        if let Some((code, msg)) = st.reject_post_order_with.take() {
            if code >= 500 && st.ambiguous_post_order_landed {
                st.ambiguous_post_order_landed = false;
                if let Some(hash) = extract_json_string(body, "hash") {
                    st.next_order_id += 1;
                    let rec = FakeOrderRecord {
                        id: st.next_order_id.to_string(),
                        market_id: TEST_MARKET_ID,
                        order_hash: hash.to_ascii_lowercase(),
                        status: "OPEN".to_owned(),
                    };
                    st.open_orders.push(rec.clone());
                    st.orders_by_hash.insert(rec.order_hash.clone(), rec);
                }
            }
            return (code, format!(r#"{{"success":false,"code":{code},"error":"bad_request","message":"{msg}","timestamp":"2026-12-20T00:00:00Z"}}"#));
        }
        let hash = extract_json_string(body, "hash").unwrap_or_else(|| "0x00".to_owned());
        st.next_order_id += 1;
        let id = st.next_order_id.to_string();
        let rec = FakeOrderRecord {
            id: id.clone(),
            market_id: TEST_MARKET_ID,
            order_hash: hash.to_ascii_lowercase(),
            status: "OPEN".to_owned(),
        };
        st.open_orders.push(rec.clone());
        st.orders_by_hash.insert(rec.order_hash.clone(), rec);
        if st.omit_order_id_on_create {
            return (
                201,
                format!(r#"{{"success":true,"data":{{"orderHash":"{hash}"}}}}"#),
            );
        }
        return (
            201,
            format!(
                r#"{{"success":true,"data":{{"orderId":"{id}","orderHash":"{hash}"}}}}"#
            ),
        );
    }

    if method == "POST" && path == "/v2/orders/remove" {
        let ids = extract_json_string_array(body, "ids");
        st.remove_calls.push(ids.clone());
        if st.remove_mode_pending_once {
            st.remove_mode_pending_once = false;
            return (
                200,
                format!(
                    r#"{{"success":true,"removed":[],"noop":[],"rejected":[],"pending":{}}}"#,
                    serde_json::to_string(&ids).unwrap()
                ),
            );
        }
        if st.remove_mode_noop_once {
            st.remove_mode_noop_once = false;
            return (
                200,
                format!(
                    r#"{{"success":true,"removed":[],"noop":{},"rejected":[],"pending":[]}}"#,
                    serde_json::to_string(&ids).unwrap()
                ),
            );
        }
        if st.remove_mode_rejected_count > 0 {
            st.remove_mode_rejected_count -= 1;
            return (
                200,
                format!(
                    r#"{{"success":true,"removed":[],"noop":[],"rejected":{},"pending":[]}}"#,
                    serde_json::to_string(&ids).unwrap()
                ),
            );
        }
        let mut removed = Vec::new();
        let mut noop = Vec::new();
        for id in ids {
            let mut found = false;
            st.open_orders.retain(|o| {
                if o.id == id {
                    found = true;
                    false
                } else {
                    true
                }
            });
            for rec in st.orders_by_hash.values_mut() {
                if rec.id == id && rec.status == "OPEN" {
                    rec.status = "CANCELLED".to_owned();
                    found = true;
                }
            }
            if found {
                removed.push(id);
            } else {
                noop.push(id);
            }
        }
        return (
            200,
            format!(
                r#"{{"success":true,"removed":{},"noop":{},"rejected":[],"pending":[]}}"#,
                serde_json::to_string(&removed).unwrap(),
                serde_json::to_string(&noop).unwrap()
            ),
        );
    }

    if method == "POST" && path == "/v2/orders/remove-by-hash" {
        let hashes = extract_json_string_array(body, "hashes");
        st.remove_by_hash_calls.push(hashes.clone());
        if st.remove_mode_rejected_count > 0 {
            st.remove_mode_rejected_count -= 1;
            return (
                200,
                format!(
                    r#"{{"success":true,"removed":[],"noop":[],"rejected":{},"pending":[]}}"#,
                    serde_json::to_string(&hashes).unwrap()
                ),
            );
        }
        let mut removed = Vec::new();
        let mut noop = Vec::new();
        for h in hashes {
            let hl = h.to_ascii_lowercase();
            let mut found = false;
            st.open_orders.retain(|o| {
                if o.order_hash.eq_ignore_ascii_case(&hl) {
                    found = true;
                    false
                } else {
                    true
                }
            });
            if let Some(rec) = st.orders_by_hash.get_mut(&hl)
                && rec.status == "OPEN"
            {
                rec.status = "CANCELLED".to_owned();
                found = true;
            }
            if found {
                removed.push(hl);
            } else {
                noop.push(hl);
            }
        }
        return (
            200,
            format!(
                r#"{{"success":true,"removed":{},"noop":{},"rejected":[],"pending":[]}}"#,
                serde_json::to_string(&removed).unwrap(),
                serde_json::to_string(&noop).unwrap()
            ),
        );
    }

    if method == "GET" && path.starts_with("/v2/orders?") {
        let items: Vec<String> = st
            .open_orders
            .iter()
            .map(|o| {
                format!(
                    r#"{{"id":"{}","marketId":{},"hash":"{}","status":"{}"}}"#,
                    o.id, o.market_id, o.order_hash, o.status
                )
            })
            .collect();
        return (
            200,
            format!(r#"{{"success":true,"data":[{}]}}"#, items.join(",")),
        );
    }

    if method == "GET" && path.starts_with("/v2/orders/") {
        let hash = path.trim_start_matches("/v2/orders/").to_ascii_lowercase();
        if let Some(rec) = st.orders_by_hash.get(&hash) {
            return (
                200,
                format!(
                    r#"{{"success":true,"data":{{"id":"{}","marketId":{},"hash":"{}","status":"{}"}}}}"#,
                    rec.id, rec.market_id, rec.order_hash, rec.status
                ),
            );
        }
        return (404, r#"{"success":false,"code":404,"error":"not_found","message":"order not found","timestamp":"2026-12-20T00:00:00Z"}"#.to_owned());
    }

    if method == "GET" && path.starts_with("/v2/account/activity") {
        let items: Vec<String> = st
            .activity
            .iter()
            .map(|a| {
                format!(
                    r#"{{"name":"MATCH_SUCCESS","createdAt":"{}","transactionHash":"{}","marketId":{},"positionId":"{TEST_POSITION_ID}","orderId":"{}","orderHash":"{}","amount":"{}","price":"{}","collateralAmount":"{}","fee":"{}"}}"#,
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    a.settlement_id,
                    a.market_id,
                    a.order_id,
                    a.order_hash,
                    a.shares_wei,
                    a.price_wei,
                    // Gross collateral + fee when fee_wei != 0 in default legacy records,
                    // matching existing test expectations that fee was paid in COLLATERAL.
                    {
                        let s = a.shares_wei.parse::<u128>().unwrap_or(0);
                        let p = a.price_wei.parse::<u128>().unwrap_or(0);
                        let f = a.fee_wei.parse::<u128>().unwrap_or(0);
                        let gross = crate::predict::units::mul_div_floor_u128(
                            s,
                            p,
                            crate::predict::units::WEI_SCALE,
                        )
                        .unwrap_or(0);
                        if st.activity_fee_in_shares {
                            gross
                        } else {
                            gross.saturating_add(f)
                        }
                    },
                    a.fee_wei,
                )
            })
            .collect();
        return (
            200,
            format!(r#"{{"success":true,"data":[{}]}}"#, items.join(",")),
        );
    }

    if method == "GET" && path.starts_with("/v1/positions") {
        let wei = st.position_shares_wei;
        return (
            200,
            format!(
                r#"{{"success":true,"data":[{{"id":"pos-up","market":{{"id":{TEST_MARKET_ID}}},"outcome":{{"name":"Up","indexSet":1,"positionId":"{TEST_POSITION_ID}","onChainId":"{TEST_POSITION_ID}"}},"amount":"{wei}"}},{{"id":"pos-down","market":{{"id":{TEST_MARKET_ID}}},"outcome":{{"name":"Down","indexSet":2,"positionId":"2000000000000000000","onChainId":"2000000000000000000"}},"amount":"999000000000000000000"}}]}}"#
            ),
        );
    }

    (404, format!(r#"{{"message":"unhandled route {method} {path}"}}"#))
}

async fn handle_ws_conn(
    mut stream: TcpStream,
    state: Arc<Mutex<FakePredictState>>,
) -> Result<(), std::io::Error> {
    let Some((_, _, headers, _)) = read_http_request(&mut stream).await? else {
        return Ok(());
    };
    let ws_key = headers.get("sec-websocket-key").cloned().unwrap_or_default();
    let accept = expected_accept_key(&ws_key);
    let api_key_hdr = headers.get("x-api-key").cloned();

    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await?;

    let (tx, mut rx) = mpsc::unbounded_channel::<WsServerCmd>();
    {
        let mut st = state.lock().unwrap();
        st.ws_connections += 1;
        st.ws_saw_api_key_headers.push(api_key_hdr);
        st.ws_outbound = Some(tx);
    }

    let mut comp = Compress::new(Compression::fast(), false);
    loop {
        tokio::select! {
            cmd = rx.recv() => {
                match cmd {
                    Some(WsServerCmd::Text { payload, compressed }) => {
                        let frame = build_server_text_frame(&mut comp, payload.as_bytes(), compressed);
                        if stream.write_all(&frame).await.is_err() {
                            return Ok(());
                        }
                        let _ = stream.flush().await;
                    }
                    Some(WsServerCmd::Drop) | None => {
                        return Ok(());
                    }
                }
            }
            res = read_client_ws_text(&mut stream) => {
                let Ok(Some(text)) = res else {
                    return Ok(());
                };
                if text.contains(r#""method":"subscribe""#) {
                    let topic = extract_json_string_array(&text, "params")
                        .into_iter()
                        .next()
                        .unwrap_or_default();
                    let reject = {
                        let mut st = state.lock().unwrap();
                        st.ws_sub_topics.push(topic);
                        if st.reject_ws_sub_once {
                            st.reject_ws_sub_once = false;
                            true
                        } else {
                            false
                        }
                    };
                    let ack = if reject {
                        r#"{"type":"R","requestId":1,"success":false,"error":"unauthorized"}"#
                    } else {
                        r#"{"type":"R","requestId":1,"success":true}"#
                    };
                    let frame = build_server_text_frame(&mut comp, ack.as_bytes(), true);
                    stream.write_all(&frame).await?;
                    stream.flush().await?;
                } else if text.contains(r#""method":"heartbeat""#) {
                    if let Some(ts) = extract_json_i64(&text, "data") {
                        let mut st = state.lock().unwrap();
                        if ts < 0 {
                            st.ws_sync_echoed += 1;
                        } else {
                            st.ws_heartbeats_echoed.push(ts);
                        }
                    }
                }
            }
        }
    }
}

fn build_server_text_frame(comp: &mut Compress, plain: &[u8], compressed: bool) -> Vec<u8> {
    let payload = if compressed {
        let mut out = Vec::with_capacity(plain.len() + 32);
        let mut offset = 0usize;
        loop {
            let bi = comp.total_in();
            let bo = comp.total_out();
            out.reserve(512);
            comp.compress_vec(&plain[offset..], &mut out, FlushCompress::Sync)
                .unwrap();
            let consumed = (comp.total_in() - bi) as usize;
            let produced = (comp.total_out() - bo) as usize;
            offset += consumed;
            if offset >= plain.len() && out.ends_with(&DEFLATE_TAIL) {
                break;
            }
            if consumed == 0 && produced == 0 {
                break;
            }
        }
        out.truncate(out.len() - DEFLATE_TAIL.len());
        out
    } else {
        plain.to_vec()
    };

    let mut frame = Vec::with_capacity(payload.len() + 10);
    let b0 = if compressed { 0x81 | 0x40 } else { 0x81 };
    frame.push(b0);
    if payload.len() < 126 {
        frame.push(payload.len() as u8);
    } else if payload.len() < 65536 {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(&payload);
    frame
}

async fn read_client_ws_text(stream: &mut TcpStream) -> Result<Option<String>, std::io::Error> {
    let mut head = [0u8; 2];
    if stream.read_exact(&mut head).await.is_err() {
        return Ok(None);
    }
    let masked = (head[1] & 0x80) != 0;
    let len_code = head[1] & 0x7f;
    let len: usize = match len_code {
        126 => {
            let mut b = [0u8; 2];
            stream.read_exact(&mut b).await?;
            u16::from_be_bytes(b) as usize
        }
        127 => {
            let mut b = [0u8; 8];
            stream.read_exact(&mut b).await?;
            u64::from_be_bytes(b) as usize
        }
        n => n as usize,
    };
    let mut mask = [0u8; 4];
    if masked {
        stream.read_exact(&mut mask).await?;
    }
    let mut data = vec![0u8; len];
    stream.read_exact(&mut data).await?;
    if masked {
        for (i, b) in data.iter_mut().enumerate() {
            *b ^= mask[i % 4];
        }
    }
    Ok(Some(String::from_utf8_lossy(&data).to_string()))
}

fn extract_json_string(body: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\":\"");
    let start = body.find(&needle)? + needle.len();
    let rest = &body[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_owned())
}

fn extract_json_string_array(body: &str, key: &str) -> Vec<String> {
    let needle = format!("\"{key}\":[");
    let Some(start) = body.find(&needle).map(|i| i + needle.len()) else {
        return Vec::new();
    };
    let rest = &body[start..];
    let Some(end) = rest.find(']') else {
        return Vec::new();
    };
    let slice = &rest[..end];
    serde_json::from_str::<Vec<String>>(&format!("[{slice}]")).unwrap_or_default()
}

fn extract_json_i64(body: &str, key: &str) -> Option<i64> {
    let needle = format!("\"{key}\":");
    let start = body.find(&needle)? + needle.len();
    let rest = body[start..].trim_start();
    let end = rest
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

pub(super) fn submit_req(
    id: &str,
    side: Side,
    price: f64,
    quantity: f64,
    order_type: OrderType,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        actor_id: "test".into(),
        internal_order_id: InternalOrderId::from(id),
        instrument: test_instrument(),
        side,
        order_type,
        time_in_force: match order_type {
            OrderType::Limit => TimeInForce::Gtc,
            OrderType::Ioc => TimeInForce::Ioc,
        },
        price,
        quantity,
        post_only,
        reference_price: Some(price),
        timestamp: 1_000,
    }
}

pub(super) fn cancel_req(
    id: &str,
    venue_id: Option<VenueOrderId>,
    side: Side,
    ts: u64,
) -> CancelOrderRequest {
    CancelOrderRequest {
        actor_id: "test".into(),
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: venue_id,
        instrument: test_instrument(),
        side,
        timestamp: ts,
    }
}

pub(super) fn wait_for_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut out = Vec::new();
    while out.len() < count && Instant::now() < deadline {
        out.extend(venue.poll());
        if out.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    out
}

pub(super) fn wait_for_ws_connections(
    server: &FakePredictServer,
    venue: &mut WorkerVenue,
    expected: usize,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let _ = venue.poll();
        let ready = {
            let st = server.state.lock().unwrap();
            st.ws_connections >= expected && st.ws_sub_topics.len() >= expected
        };
        if ready {
            // Probe run_session() with a sentinel heartbeat so the caller never
            // submits before recover()'s post-connect drain finishes.
            let before = server.state.lock().unwrap().ws_sync_echoed;
            server.push_ws(r#"{"type":"M","topic":"heartbeat","data":-1}"#.to_owned(), false);
            while Instant::now() < deadline {
                let _ = venue.poll();
                if server.state.lock().unwrap().ws_sync_echoed > before {
                    return;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!(
        "timed out waiting for {expected} WS connections (got {})",
        server.state.lock().unwrap().ws_connections
    );
}
