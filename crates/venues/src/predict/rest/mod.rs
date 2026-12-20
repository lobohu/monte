//! Authenticated REST client and JWT lifecycle manager for Predict.fun
//! (`PREDICT` protocol V2).

mod rpc;
mod wire;
#[cfg(test)]
mod tests;

pub(crate) use wire::{
    activity_dedup_keys, deserialize_opt_string_or_u64, normalize_epoch_to_ns, parse_rfc3339_to_ns,
    truncate_error_body,
};
pub use wire::{
    CreateOrderResponse, CreateOrderResponseData, PredictRestError, RemoveOrdersResponse,
    RestActivity, RestActivityFee, RestFeeAmount, RestFillAmounts, RestOrder, RestOrderInner,
    RestPosition, classify_cancel_reject, classify_submit_reject, is_definitive_submit_reject,
};

use super::signing::{CreateOrderBody, PredictNetwork, PredictSigner, parse_u256_decimal};
use super::units::{PredictPricePrecision, parse_wei_u128, wei_to_f64};
use super::{MarketDefinition, MarketId, fetch_definitions, rest_client};
use crate::evm::abi::Word;
use crate::worker::now_timestamp_ns;
use chrono::{DateTime, SecondsFormat};
use monte_core::{InstrumentId, Timestamp};
use serde::Serialize;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use wire::{
    AuthMessageData, AuthRequestBody, AuthTokenData, Envelope, RemoveByHashBody, RemoveByIdBody,
    extract_error_detail, format_api_error,
};
use zeroize::Zeroizing;

/// Maximum orders accepted per `POST /v2/orders/remove` or `/remove-by-hash`.
pub const MAX_REMOVE_BATCH: usize = 100;
/// Default Predict JWT lifetime (24 hours).
pub const DEFAULT_JWT_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Default proactive renewal window (~20 hours).
pub const DEFAULT_JWT_RENEW_AFTER: Duration = Duration::from_secs(20 * 60 * 60);
/// Tighter HTTP request timeout for order submit / cancel calls (below 15 s WS heartbeat).
pub const ORDER_HTTP_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_PAGES: usize = 100;
const MAX_NON_2XX_BODY_BYTES: usize = 4 * 1024;
const MAX_AUTH_BODY_BYTES: usize = 64 * 1024;
const MAX_2XX_BODY_BYTES: usize = 16 * 1024 * 1024;
const USER_AGENT: &str = "monte-order-entry";

/// Timed response metadata from an authenticated REST call (excluding any auth RTT).
#[derive(Clone, Debug)]
pub(crate) struct TimedRestOk<T> {
    pub value: T,
    pub send_start_ns: Timestamp,
    pub send_done_ns: Timestamp,
}

/// Timed error metadata from an authenticated REST call.
#[derive(Clone, Debug)]
pub(crate) struct TimedRestErr {
    pub error: PredictRestError,
    pub send_start_ns: Option<Timestamp>,
    pub send_done_ns: Option<Timestamp>,
}

/// Predict Mainnet API key held in zeroizing memory and redacted in logs.
#[derive(Clone)]
pub struct PredictApiKey(Zeroizing<String>);

impl PredictApiKey {
    pub fn new(raw: String) -> Result<Self, String> {
        let raw = Zeroizing::new(raw);
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Predict API key is empty".to_owned());
        }
        Ok(Self(Zeroizing::new(trimmed.to_owned())))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Debug for PredictApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PredictApiKey([REDACTED])")
    }
}

/// Cached wallet JWT held in zeroizing memory and redacted in logs.
#[derive(Clone)]
pub struct PredictJwt {
    token: Zeroizing<String>,
    renew_at: Instant,
    expires_at: Instant,
}

impl PredictJwt {
    pub fn new(token: String, ttl: Duration, renew_after: Duration) -> Self {
        let now = Instant::now();
        let effective_renew = renew_after.min(ttl);
        Self {
            token: Zeroizing::new(token),
            renew_at: now + effective_renew,
            expires_at: now + ttl,
        }
    }

    pub fn token(&self) -> Zeroizing<String> {
        self.token.clone()
    }

    pub fn needs_renewal(&self) -> bool {
        Instant::now() >= self.renew_at
    }

    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.expires_at
    }
}

impl fmt::Debug for PredictJwt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredictJwt")
            .field("token", &"[REDACTED]")
            .field("needs_renewal", &self.needs_renewal())
            .finish()
    }
}

/// Validated market metadata resolved at startup and cached on the worker.
#[derive(Clone, Debug)]
pub struct PredictMarketInfo {
    pub definition: MarketDefinition,
    pub position_id_word: Word,
    pub precision: PredictPricePrecision,
}

/// Persistent REST client for Predict.fun (`PREDICT` protocol V2).
#[derive(Clone)]
pub struct PredictRestClient {
    http: reqwest::Client,
    base_url: String,
    network: PredictNetwork,
    api_key: Option<PredictApiKey>,
    signer: PredictSigner,
    jwt: Arc<RwLock<Option<PredictJwt>>>,
    jwt_generation: Arc<AtomicU64>,
    auth_lock: Arc<Mutex<()>>,
    jwt_ttl: Duration,
    jwt_renew_after: Duration,
}

impl fmt::Debug for PredictRestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredictRestClient")
            .field("base_url", &self.base_url)
            .field("network", &self.network)
            .field("has_api_key", &self.api_key.is_some())
            .field("signer", &self.signer)
            .field("jwt_generation", &self.jwt_generation())
            .finish_non_exhaustive()
    }
}

impl PredictRestClient {
    pub fn new(
        base_url: String,
        network: PredictNetwork,
        api_key: Option<PredictApiKey>,
        signer: PredictSigner,
    ) -> Result<Self, String> {
        if network.uses_api_key() && api_key.is_none() {
            return Err("Predict Mainnet requires an x-api-key".to_owned());
        }
        let http = rest_client()?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            network,
            api_key: if network.uses_api_key() { api_key } else { None },
            signer,
            jwt: Arc::new(RwLock::new(None)),
            jwt_generation: Arc::new(AtomicU64::new(0)),
            auth_lock: Arc::new(Mutex::new(())),
            jwt_ttl: DEFAULT_JWT_TTL,
            jwt_renew_after: DEFAULT_JWT_RENEW_AFTER,
        })
    }

    pub fn with_jwt_schedule(mut self, ttl: Duration, renew_after: Duration) -> Self {
        self.jwt_ttl = ttl;
        self.jwt_renew_after = renew_after;
        self
    }

    pub fn api_key_header(&self) -> Option<&str> {
        if self.network.uses_api_key() {
            self.api_key.as_ref().map(PredictApiKey::as_str)
        } else {
            None
        }
    }

    pub fn signer(&self) -> &PredictSigner {
        &self.signer
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    pub fn jwt_generation(&self) -> u64 {
        self.jwt_generation.load(Ordering::Acquire)
    }

    pub async fn current_jwt(&self) -> Option<Zeroizing<String>> {
        self.jwt.read().await.as_ref().map(PredictJwt::token)
    }

    pub async fn needs_jwt_renewal(&self) -> bool {
        match self.jwt.read().await.as_ref() {
            Some(jwt) => jwt.needs_renewal(),
            None => true,
        }
    }

    /// Ensure a non-expired JWT is cached locally (authenticating if needed) so
    /// callers can exclude `/v1/auth` latency from `send_start_ts`.
    pub async fn ensure_valid_jwt(&self) -> Result<Zeroizing<String>, PredictRestError> {
        self.ensure_jwt_with_gen().await.map(|(tok, _)| tok)
    }

    pub async fn authenticate(&self) -> Result<Zeroizing<String>, PredictRestError> {
        let _auth_guard = self.auth_lock.lock().await;
        self.authenticate_locked().await
    }

    async fn authenticate_after_401(
        &self,
        failed_gen: u64,
    ) -> Result<Zeroizing<String>, PredictRestError> {
        let _auth_guard = self.auth_lock.lock().await;
        if self.jwt_generation.load(Ordering::Acquire) != failed_gen {
            if let Some(jwt) = self.jwt.read().await.as_ref()
                && !jwt.is_expired()
            {
                return Ok(jwt.token());
            }
        }
        self.authenticate_locked().await
    }

    async fn ensure_jwt_with_gen(&self) -> Result<(Zeroizing<String>, u64), PredictRestError> {
        {
            let guard = self.jwt.read().await;
            if let Some(jwt) = guard.as_ref()
                && !jwt.is_expired()
            {
                return Ok((jwt.token(), self.jwt_generation.load(Ordering::Acquire)));
            }
        }
        let _auth_guard = self.auth_lock.lock().await;
        {
            let guard = self.jwt.read().await;
            if let Some(jwt) = guard.as_ref()
                && !jwt.is_expired()
            {
                return Ok((jwt.token(), self.jwt_generation.load(Ordering::Acquire)));
            }
        }
        let tok = self.authenticate_locked().await?;
        Ok((tok, self.jwt_generation.load(Ordering::Acquire)))
    }

    async fn authenticate_locked(&self) -> Result<Zeroizing<String>, PredictRestError> {
        let msg_url = format!("{}/v1/auth/message", self.base_url);
        let msg_resp = self
            .apply_common_headers(self.http.get(&msg_url))
            .send()
            .await
            .map_err(|e| {
                PredictRestError::transport(format!("GET /v1/auth/message failed: {e}"))
            })?;
        let msg_status = msg_resp.status();
        if !msg_status.is_success() {
            let err_body = read_error_body_bounded(msg_resp, MAX_NON_2XX_BODY_BYTES)
                .await
                .map_err(|e| {
                    PredictRestError::transport(format!("GET /v1/auth/message read: {e}"))
                })?;
            return Err(PredictRestError::http(
                msg_status.as_u16(),
                extract_error_detail(&err_body),
            ));
        }
        let msg_body = read_ok_body_bounded(msg_resp, MAX_AUTH_BODY_BYTES)
            .await
            .map_err(|e| PredictRestError::transport(format!("GET /v1/auth/message read: {e}")))?;
        let msg_env: Envelope<AuthMessageData> = serde_json::from_str(&msg_body).map_err(|e| {
            PredictRestError::http(
                msg_status.as_u16(),
                format!("bad /v1/auth/message JSON: {e}"),
            )
        })?;
        let (msg_data, _) = msg_env.into_data(msg_status.as_u16(), "GET /v1/auth/message")?;
        if msg_data.message.is_empty() {
            return Err(PredictRestError::http(
                msg_status.as_u16(),
                "missing auth challenge message",
            ));
        }
        let challenge = msg_data.message;

        let signature = Zeroizing::new(
            self.signer
                .sign_auth_message(&challenge)
                .map_err(PredictRestError::transport)?,
        );

        let auth_url = format!("{}/v1/auth", self.base_url);
        let auth_req = AuthRequestBody {
            signer: self.signer.maker_checksum(),
            message: &challenge,
            signature: signature.as_str(),
        };
        let auth_resp = self
            .apply_common_headers(self.http.post(&auth_url))
            .json(&auth_req)
            .send()
            .await
            .map_err(|e| PredictRestError::transport(format!("POST /v1/auth failed: {e}")))?;
        let auth_status = auth_resp.status();
        if !auth_status.is_success() {
            let err_body = read_error_body_bounded(auth_resp, MAX_NON_2XX_BODY_BYTES)
                .await
                .map_err(|e| PredictRestError::transport(format!("POST /v1/auth read: {e}")))?;
            return Err(PredictRestError::http(
                auth_status.as_u16(),
                extract_error_detail(&err_body),
            ));
        }
        let auth_body = Zeroizing::new(
            read_ok_body_bounded(auth_resp, MAX_AUTH_BODY_BYTES)
                .await
                .map_err(|e| PredictRestError::transport(format!("POST /v1/auth read: {e}")))?,
        );
        let auth_env: Envelope<AuthTokenData> = serde_json::from_str(auth_body.as_str())
            .map_err(|e| {
                PredictRestError::http(auth_status.as_u16(), format!("bad /v1/auth JSON: {e}"))
            })?;
        let (token_data, _) = auth_env.into_data(auth_status.as_u16(), "POST /v1/auth")?;
        let token_str = token_data.token;
        if token_str.trim().is_empty() {
            return Err(PredictRestError::http(
                auth_status.as_u16(),
                "missing JWT token",
            ));
        }

        let stored = PredictJwt::new(token_str, self.jwt_ttl, self.jwt_renew_after);
        let token_copy = stored.token();
        {
            let mut guard = self.jwt.write().await;
            *guard = Some(stored);
            self.jwt_generation.fetch_add(1, Ordering::Release);
        }
        Ok(token_copy)
    }

    fn apply_common_headers(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        req = req.header(reqwest::header::USER_AGENT, USER_AGENT);
        if let Some(key) = self.api_key_header() {
            req = req.header("x-api-key", key);
        }
        req
    }

    async fn send_authed_json<B: Serialize + ?Sized>(
        &self,
        method: reqwest::Method,
        path_and_query: &str,
        body: Option<&B>,
        timeout_override: Option<Duration>,
    ) -> Result<TimedRestOk<(u16, String)>, TimedRestErr> {
        let url = format!("{}{}", self.base_url, path_and_query);
        let mut last_gen: u64 = 0;
        let mut prev_timing: Option<(Timestamp, Timestamp)> = None;

        for attempt in 0..2 {
            let token = if attempt == 0 {
                let (tok, used_gen) = self.ensure_jwt_with_gen().await.map_err(|error| {
                    TimedRestErr {
                        error,
                        send_start_ns: None,
                        send_done_ns: None,
                    }
                })?;
                last_gen = used_gen;
                tok
            } else {
                self.authenticate_after_401(last_gen)
                    .await
                    .map_err(|error| TimedRestErr {
                        error,
                        send_start_ns: prev_timing.map(|(s, _)| s),
                        send_done_ns: prev_timing.map(|(_, d)| d),
                    })?
            };
            let mut req = self
                .apply_common_headers(self.http.request(method.clone(), &url))
                .bearer_auth(token.as_str());
            if let Some(t) = timeout_override {
                req = req.timeout(t);
            }
            if let Some(payload) = body {
                req = req.json(payload);
            }
            let send_start_ns = now_timestamp_ns();
            let resp = req.send().await.map_err(|e| TimedRestErr {
                error: PredictRestError::transport(format!("{method} {path_and_query}: {e}")),
                send_start_ns: Some(send_start_ns),
                send_done_ns: None,
            })?;
            let status = resp.status();
            if !status.is_success() {
                let text = read_error_body_bounded(resp, MAX_NON_2XX_BODY_BYTES)
                    .await
                    .map_err(|e| TimedRestErr {
                        error: PredictRestError::transport(format!(
                            "{method} {path_and_query} body: {e}"
                        )),
                        send_start_ns: Some(send_start_ns),
                        send_done_ns: None,
                    })?;
                let send_done_ns = now_timestamp_ns();
                if status.as_u16() == 401 && attempt == 0 {
                    prev_timing = Some((send_start_ns, send_done_ns));
                    continue;
                }
                return Err(TimedRestErr {
                    error: PredictRestError::http(status.as_u16(), extract_error_detail(&text)),
                    send_start_ns: Some(send_start_ns),
                    send_done_ns: Some(send_done_ns),
                });
            }
            let text = read_ok_body_bounded(resp, MAX_2XX_BODY_BYTES)
                .await
                .map_err(|e| TimedRestErr {
                    error: PredictRestError::transport(format!(
                        "{method} {path_and_query} body: {e}"
                    )),
                    send_start_ns: Some(send_start_ns),
                    send_done_ns: None,
                })?;
            let send_done_ns = now_timestamp_ns();
            return Ok(TimedRestOk {
                value: (status.as_u16(), text),
                send_start_ns,
                send_done_ns,
            });
        }
        Err(TimedRestErr {
            error: PredictRestError::http(401, "Predict authentication failed"),
            send_start_ns: prev_timing.map(|(s, _)| s),
            send_done_ns: prev_timing.map(|(_, d)| d),
        })
    }

    pub async fn fetch_market_info(
        &self,
        market_id: u64,
        expected_instrument: &InstrumentId,
        configured_tick: f64,
    ) -> Result<PredictMarketInfo, String> {
        let defs = fetch_definitions(
            &self.http,
            &self.base_url,
            self.api_key_header(),
            &[MarketId { market_id }],
        )
        .await?;
        let definition = defs
            .into_iter()
            .next()
            .ok_or_else(|| format!("Predict market {market_id} returned no definition"))?;
        if definition.protocol != "PREDICT" {
            return Err(format!(
                "Predict market {market_id} has protocol {:?}; only PREDICT is supported",
                definition.protocol
            ));
        }
        if definition.instrument != expected_instrument.as_str() {
            return Err(format!(
                "Predict market {market_id} resolved to {}, expected configured instrument {}",
                definition.instrument, expected_instrument
            ));
        }
        let venue_tick: f64 = definition.tick_size.parse().map_err(|e| {
            format!(
                "Predict market {market_id} returned invalid tick_size {:?}: {e}",
                definition.tick_size
            )
        })?;
        if (venue_tick - configured_tick).abs() > 1e-12 {
            return Err(format!(
                "Predict market {market_id} tick_size {venue_tick} disagrees with configured tick_size {configured_tick}"
            ));
        }
        let position_id_word = parse_u256_decimal(&definition.token_id)?;
        let precision = PredictPricePrecision::from_decimal_precision(definition.decimal_precision)?;
        Ok(PredictMarketInfo {
            definition,
            position_id_word,
            precision,
        })
    }

    pub(crate) async fn create_order_timed(
        &self,
        body: &CreateOrderBody,
    ) -> Result<TimedRestOk<CreateOrderResponse>, TimedRestErr> {
        let ok = self
            .send_authed_json(
                reqwest::Method::POST,
                "/v2/orders",
                Some(body),
                Some(ORDER_HTTP_TIMEOUT),
            )
            .await?;
        let (status, text) = ok.value;
        let parsed: CreateOrderResponse = serde_json::from_str(&text).map_err(|e| TimedRestErr {
            error: PredictRestError::http(status, format!("bad POST /v2/orders JSON: {e}")),
            send_start_ns: Some(ok.send_start_ns),
            send_done_ns: Some(ok.send_done_ns),
        })?;
        if parsed.success == Some(false) {
            let detail = format_api_error(
                parsed.error.as_deref(),
                parsed.message.as_deref(),
                "order rejected",
            );
            return Err(TimedRestErr {
                error: PredictRestError::definitive_reject(status, detail),
                send_start_ns: Some(ok.send_start_ns),
                send_done_ns: Some(ok.send_done_ns),
            });
        }
        if parsed.data.is_none()
            && parsed.order_id.is_none()
            && parsed.order_hash.is_none()
        {
            let detail = format_api_error(
                parsed.error.as_deref(),
                parsed.message.as_deref(),
                "POST /v2/orders returned missing data",
            );
            return Err(TimedRestErr {
                error: PredictRestError::http(status, detail),
                send_start_ns: Some(ok.send_start_ns),
                send_done_ns: Some(ok.send_done_ns),
            });
        }
        Ok(TimedRestOk {
            value: parsed,
            send_start_ns: ok.send_start_ns,
            send_done_ns: ok.send_done_ns,
        })
    }

    pub async fn create_order(
        &self,
        body: &CreateOrderBody,
    ) -> Result<CreateOrderResponse, PredictRestError> {
        self.create_order_timed(body)
            .await
            .map(|ok| ok.value)
            .map_err(|err| err.error)
    }

    pub(crate) async fn remove_orders_by_id_timed(
        &self,
        ids: &[String],
    ) -> Result<TimedRestOk<RemoveOrdersResponse>, TimedRestErr> {
        let mut combined = RemoveOrdersResponse::default();
        let mut first_start: Option<Timestamp> = None;
        let mut last_done: Option<Timestamp> = None;
        for chunk in ids.chunks(MAX_REMOVE_BATCH) {
            let body = RemoveByIdBody { ids: chunk };
            let ok = self
                .send_authed_json(
                    reqwest::Method::POST,
                    "/v2/orders/remove",
                    Some(&body),
                    Some(ORDER_HTTP_TIMEOUT),
                )
                .await
                .map_err(|mut err| {
                    if let Some(s) = first_start {
                        err.send_start_ns = Some(s);
                    }
                    err
                })?;
            first_start.get_or_insert(ok.send_start_ns);
            last_done = Some(ok.send_done_ns);
            let (status, text) = ok.value;
            let resp: RemoveOrdersResponse =
                serde_json::from_str(&text).map_err(|e| TimedRestErr {
                    error: PredictRestError::http(
                        status,
                        format!("bad /v2/orders/remove JSON: {e}"),
                    ),
                    send_start_ns: first_start,
                    send_done_ns: last_done,
                })?;
            if resp.success == Some(false) || (resp.success.is_none() && resp.error.is_some()) {
                let detail = format_api_error(
                    resp.error.as_deref(),
                    resp.message.as_deref(),
                    "POST /v2/orders/remove returned success=false",
                );
                return Err(TimedRestErr {
                    error: PredictRestError::http(status, detail),
                    send_start_ns: first_start,
                    send_done_ns: last_done,
                });
            }
            combined.extend(resp);
        }
        let now = now_timestamp_ns();
        Ok(TimedRestOk {
            value: combined,
            send_start_ns: first_start.unwrap_or(now),
            send_done_ns: last_done.unwrap_or(now),
        })
    }

    pub async fn remove_orders_by_id(
        &self,
        ids: &[String],
    ) -> Result<RemoveOrdersResponse, PredictRestError> {
        self.remove_orders_by_id_timed(ids)
            .await
            .map(|ok| ok.value)
            .map_err(|err| err.error)
    }

    pub(crate) async fn remove_orders_by_hash_timed(
        &self,
        hashes: &[String],
    ) -> Result<TimedRestOk<RemoveOrdersResponse>, TimedRestErr> {
        let mut combined = RemoveOrdersResponse::default();
        let mut first_start: Option<Timestamp> = None;
        let mut last_done: Option<Timestamp> = None;
        for chunk in hashes.chunks(MAX_REMOVE_BATCH) {
            let body = RemoveByHashBody { hashes: chunk };
            let ok = self
                .send_authed_json(
                    reqwest::Method::POST,
                    "/v2/orders/remove-by-hash",
                    Some(&body),
                    Some(ORDER_HTTP_TIMEOUT),
                )
                .await
                .map_err(|mut err| {
                    if let Some(s) = first_start {
                        err.send_start_ns = Some(s);
                    }
                    err
                })?;
            first_start.get_or_insert(ok.send_start_ns);
            last_done = Some(ok.send_done_ns);
            let (status, text) = ok.value;
            let resp: RemoveOrdersResponse =
                serde_json::from_str(&text).map_err(|e| TimedRestErr {
                    error: PredictRestError::http(
                        status,
                        format!("bad /v2/orders/remove-by-hash JSON: {e}"),
                    ),
                    send_start_ns: first_start,
                    send_done_ns: last_done,
                })?;
            if resp.success == Some(false) || (resp.success.is_none() && resp.error.is_some()) {
                let detail = format_api_error(
                    resp.error.as_deref(),
                    resp.message.as_deref(),
                    "POST /v2/orders/remove-by-hash returned success=false",
                );
                return Err(TimedRestErr {
                    error: PredictRestError::http(status, detail),
                    send_start_ns: first_start,
                    send_done_ns: last_done,
                });
            }
            combined.extend(resp);
        }
        let now = now_timestamp_ns();
        Ok(TimedRestOk {
            value: combined,
            send_start_ns: first_start.unwrap_or(now),
            send_done_ns: last_done.unwrap_or(now),
        })
    }

    pub async fn remove_orders_by_hash(
        &self,
        hashes: &[String],
    ) -> Result<RemoveOrdersResponse, PredictRestError> {
        self.remove_orders_by_hash_timed(hashes)
            .await
            .map(|ok| ok.value)
            .map_err(|err| err.error)
    }

    pub async fn get_open_orders(
        &self,
        market_id: Option<u64>,
    ) -> Result<Vec<RestOrder>, PredictRestError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut path = String::from("/v2/orders?status=OPEN");
            if let Some(id) = market_id {
                path.push_str(&format!("&marketId={id}"));
            }
            if let Some(ref c) = cursor {
                path.push_str("&after=");
                path.push_str(&encode_query_component(c));
            }
            let (status, text) = self
                .send_authed_json::<()>(reqwest::Method::GET, &path, None, None)
                .await
                .map_err(|e| e.error)?
                .value;
            let env: Envelope<Vec<RestOrder>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v2/orders JSON: {e}"))
            })?;
            let (rows, next_cursor) = env.into_data(status, "GET /v2/orders")?;
            let empty = rows.is_empty();
            out.extend(rows);
            if empty {
                return Ok(out);
            }
            match next_cursor.filter(|c| !c.is_empty()) {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => return Ok(out),
            }
        }
        Err(PredictRestError::transport(format!(
            "GET /v2/orders exceeded pagination limit ({MAX_PAGES} pages)"
        )))
    }

    pub async fn get_order_by_hash(
        &self,
        order_hash: &str,
    ) -> Result<Option<RestOrder>, PredictRestError> {
        let path = format!("/v2/orders/{order_hash}");
        match self
            .send_authed_json::<()>(reqwest::Method::GET, &path, None, None)
            .await
        {
            Ok(ok) => {
                let (status, text) = ok.value;
                let env: Envelope<RestOrder> = serde_json::from_str(&text).map_err(|e| {
                    PredictRestError::http(status, format!("bad GET {path} JSON: {e}"))
                })?;
                let (order, _) = env.into_data(status, &format!("GET {path}"))?;
                Ok(Some(order))
            }
            Err(err) if err.error.status == Some(404) => Ok(None),
            Err(err) => Err(err.error),
        }
    }

    /// Fetch `MATCH_SUCCESS` fills from `GET /v2/account/activity`.
    pub async fn get_match_activity(
        &self,
        market_id: Option<u64>,
    ) -> Result<Vec<RestActivity>, PredictRestError> {
        self.get_match_activity_since(market_id, None, None).await
    }

    /// Fetch `MATCH_SUCCESS` fills since `occurred_after_ns`, passing
    /// `occurredAfter` to the API and early-stopping pagination when a row
    /// crosses `occurred_after_ns` or matches any key in `stop_keys`.
    pub async fn get_match_activity_since(
        &self,
        market_id: Option<u64>,
        occurred_after_ns: Option<Timestamp>,
        stop_keys: Option<&HashSet<String>>,
    ) -> Result<Vec<RestActivity>, PredictRestError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        let occurred_after_param = occurred_after_ns.and_then(format_ns_rfc3339);

        for _ in 0..MAX_PAGES {
            let mut path = String::from("/v2/account/activity?eventTypes=MATCH_SUCCESS");
            if let Some(ref ts) = occurred_after_param {
                path.push_str("&occurredAfter=");
                path.push_str(&encode_query_component(ts));
            }
            if let Some(ref c) = cursor {
                path.push_str("&after=");
                path.push_str(&encode_query_component(c));
            }
            let (status, text) = self
                .send_authed_json::<()>(reqwest::Method::GET, &path, None, None)
                .await
                .map_err(|e| e.error)?
                .value;
            let env: Envelope<Vec<RestActivity>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v2/account/activity JSON: {e}"))
            })?;
            let (rows, next_cursor) = env.into_data(status, "GET /v2/account/activity")?;
            let empty = rows.is_empty();
            let mut hit_stop_boundary = false;

            for row in rows {
                if let (Some(cutoff), Some(row_ts)) = (occurred_after_ns, row.event_ts_ns())
                    && row_ts < cutoff
                {
                    hit_stop_boundary = true;
                    continue;
                }
                if let Some(known) = stop_keys
                    && activity_dedup_keys(&row).iter().any(|k| known.contains(k))
                {
                    hit_stop_boundary = true;
                    continue;
                }
                if !row.is_match_success() {
                    continue;
                }
                if let Some(expected_market) = market_id
                    && row.market_id.is_some_and(|m| m != expected_market)
                {
                    continue;
                }
                out.push(row);
            }
            if empty || hit_stop_boundary {
                return Ok(out);
            }
            match next_cursor.filter(|c| !c.is_empty()) {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => return Ok(out),
            }
        }
        Err(PredictRestError::transport(format!(
            "GET /v2/account/activity exceeded pagination limit ({MAX_PAGES} pages)"
        )))
    }

    pub async fn get_position_shares(
        &self,
        market_id: u64,
        position_id: &str,
    ) -> Result<f64, PredictRestError> {
        let mut total_wei: u128 = 0;
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let path = match cursor.as_deref() {
                Some(c) => format!("/v1/positions?after={}", encode_query_component(c)),
                None => "/v1/positions".to_owned(),
            };
            let (status, text) = self
                .send_authed_json::<()>(reqwest::Method::GET, &path, None, None)
                .await
                .map_err(|e| e.error)?
                .value;
            let env: Envelope<Vec<RestPosition>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v1/positions JSON: {e}"))
            })?;
            let (rows, next_cursor) = env.into_data(status, "GET /v1/positions")?;
            let empty = rows.is_empty();
            for row in rows {
                let pos_match = row.resolved_position_id() == Some(position_id);
                let market_ok = row.resolved_market_id().is_none_or(|m| m == market_id);
                if pos_match && market_ok {
                    if let Some(raw_wei) = row.resolved_amount_wei() {
                        let wei = parse_wei_u128(raw_wei).map_err(|e| {
                            PredictRestError::http(
                                status,
                                format!("invalid position wei {raw_wei:?}: {e}"),
                            )
                        })?;
                        total_wei = total_wei.saturating_add(wei);
                    }
                }
            }
            if empty {
                return Ok(wei_to_f64(total_wei));
            }
            match next_cursor.filter(|c| !c.is_empty()) {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => return Ok(wei_to_f64(total_wei)),
            }
        }
        Err(PredictRestError::transport(format!(
            "GET /v1/positions exceeded pagination limit ({MAX_PAGES} pages)"
        )))
    }

}

async fn read_error_body_bounded(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<String, String> {
    let mut buf = Vec::with_capacity(max_bytes.min(4096));
    while buf.len() < max_bytes {
        let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? else {
            break;
        };
        let remaining = max_bytes - buf.len();
        if chunk.len() <= remaining {
            buf.extend_from_slice(&chunk);
        } else {
            buf.extend_from_slice(&chunk[..remaining]);
            break;
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

async fn read_ok_body_bounded(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<String, String> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "response body exceeded {max_bytes}-byte safety limit"
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    String::from_utf8(buf).map_err(|e| format!("non-UTF-8 response body: {e}"))
}

fn format_ns_rfc3339(ns: Timestamp) -> Option<String> {
    let secs = i64::try_from(ns / 1_000_000_000).ok()?;
    let nanos = (ns % 1_000_000_000) as u32;
    DateTime::from_timestamp(secs, nanos)
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
}

fn encode_query_component(raw: &str) -> String {
    url::form_urlencoded::byte_serialize(raw.as_bytes()).collect()
}
