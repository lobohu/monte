//! Authenticated REST client and JWT lifecycle manager for Predict.fun
//! (`PREDICT` protocol V2).

mod wire;

pub use wire::{
    CreateOrderResponse, CreateOrderResponseData, PredictRestError, RemoveOrdersResponse,
    RestActivity, RestActivityFee, RestFeeAmount, RestFillAmounts, RestOrder, RestOrderInner,
    RestPosition, classify_cancel_reject, classify_submit_reject, is_definitive_submit_reject,
};
pub(crate) use wire::deserialize_opt_string_or_u64;

use super::signing::{CreateOrderBody, PredictNetwork, PredictSigner, parse_u256_decimal};
use super::units::{PredictPricePrecision, parse_wei_u128, wei_to_f64};
use super::{MarketDefinition, MarketId, fetch_definitions, rest_client};
use crate::evm::abi::{Word, address_word, encode_call};
use monte_core::InstrumentId;
use serde::Serialize;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use wire::{
    AuthMessageData, AuthRequestBody, AuthTokenData, Envelope, EthCallObject, JsonRpcEthCall,
    JsonRpcResult, RemoveByHashBody, RemoveByIdBody, extract_error_detail, truncate_error_body,
};
use zeroize::Zeroizing;

/// Maximum orders accepted per `POST /v2/orders/remove` or `/remove-by-hash`.
pub const MAX_REMOVE_BATCH: usize = 100;
/// Default Predict JWT lifetime (24 hours).
pub const DEFAULT_JWT_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Default proactive renewal window (~20 hours).
pub const DEFAULT_JWT_RENEW_AFTER: Duration = Duration::from_secs(20 * 60 * 60);
const MAX_PAGES: usize = 100;
const USER_AGENT: &str = "monte-order-entry";

/// Predict Mainnet API key held in zeroizing memory and redacted in logs.
#[derive(Clone)]
pub struct PredictApiKey(Zeroizing<String>);

impl PredictApiKey {
    pub fn new(raw: String) -> Result<Self, String> {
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

    pub async fn current_jwt(&self) -> Option<Zeroizing<String>> {
        self.jwt.read().await.as_ref().map(PredictJwt::token)
    }

    pub async fn needs_jwt_renewal(&self) -> bool {
        match self.jwt.read().await.as_ref() {
            Some(jwt) => jwt.needs_renewal(),
            None => true,
        }
    }

    pub async fn authenticate(&self) -> Result<Zeroizing<String>, PredictRestError> {
        let msg_url = format!("{}/v1/auth/message", self.base_url);
        let msg_resp = self
            .apply_common_headers(self.http.get(&msg_url))
            .send()
            .await
            .map_err(|e| {
                PredictRestError::transport(format!("GET /v1/auth/message failed: {e}"))
            })?;
        let msg_status = msg_resp.status();
        let msg_body = msg_resp
            .text()
            .await
            .map_err(|e| PredictRestError::transport(format!("GET /v1/auth/message read: {e}")))?;
        if !msg_status.is_success() {
            return Err(PredictRestError::http(
                msg_status.as_u16(),
                extract_error_detail(&msg_body),
            ));
        }
        let msg_env: Envelope<AuthMessageData> = serde_json::from_str(&msg_body).map_err(|e| {
            PredictRestError::http(
                msg_status.as_u16(),
                format!("bad /v1/auth/message JSON: {e}"),
            )
        })?;
        let challenge = msg_env
            .data
            .map(|d| d.message)
            .filter(|m| !m.is_empty())
            .ok_or_else(|| {
                PredictRestError::http(msg_status.as_u16(), "missing auth challenge message")
            })?;

        let signature = self
            .signer
            .sign_auth_message(&challenge)
            .map_err(PredictRestError::transport)?;

        let auth_url = format!("{}/v1/auth", self.base_url);
        let auth_req = AuthRequestBody {
            signer: self.signer.maker_checksum(),
            message: &challenge,
            signature: &signature,
        };
        let auth_resp = self
            .apply_common_headers(self.http.post(&auth_url))
            .json(&auth_req)
            .send()
            .await
            .map_err(|e| PredictRestError::transport(format!("POST /v1/auth failed: {e}")))?;
        let auth_status = auth_resp.status();
        let auth_body = auth_resp
            .text()
            .await
            .map_err(|e| PredictRestError::transport(format!("POST /v1/auth read: {e}")))?;
        if !auth_status.is_success() {
            return Err(PredictRestError::http(
                auth_status.as_u16(),
                extract_error_detail(&auth_body),
            ));
        }
        let auth_env: Envelope<AuthTokenData> = serde_json::from_str(&auth_body).map_err(|e| {
            PredictRestError::http(auth_status.as_u16(), format!("bad /v1/auth JSON: {e}"))
        })?;
        let token_str = auth_env
            .data
            .map(|d| d.token)
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| PredictRestError::http(auth_status.as_u16(), "missing JWT token"))?;

        let stored = PredictJwt::new(token_str, self.jwt_ttl, self.jwt_renew_after);
        let token_copy = stored.token();
        *self.jwt.write().await = Some(stored);
        Ok(token_copy)
    }

    async fn ensure_jwt(&self) -> Result<Zeroizing<String>, PredictRestError> {
        {
            let guard = self.jwt.read().await;
            if let Some(jwt) = guard.as_ref()
                && !jwt.is_expired()
            {
                return Ok(jwt.token());
            }
        }
        self.authenticate().await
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
    ) -> Result<(u16, String), PredictRestError> {
        let url = format!("{}{}", self.base_url, path_and_query);
        for attempt in 0..2 {
            let token = if attempt == 0 {
                self.ensure_jwt().await?
            } else {
                self.authenticate().await?
            };
            let mut req = self
                .apply_common_headers(self.http.request(method.clone(), &url))
                .bearer_auth(token.as_str());
            if let Some(payload) = body {
                req = req.json(payload);
            }
            let resp = req.send().await.map_err(|e| {
                PredictRestError::transport(format!("{method} {path_and_query}: {e}"))
            })?;
            let status = resp.status();
            let text = resp.text().await.map_err(|e| {
                PredictRestError::transport(format!("{method} {path_and_query} body: {e}"))
            })?;
            if status.as_u16() == 401 && attempt == 0 {
                continue;
            }
            if !status.is_success() {
                return Err(PredictRestError::http(
                    status.as_u16(),
                    extract_error_detail(&text),
                ));
            }
            return Ok((status.as_u16(), text));
        }
        Err(PredictRestError::http(401, "Predict authentication failed"))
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

    pub async fn create_order(
        &self,
        body: &CreateOrderBody,
    ) -> Result<CreateOrderResponse, PredictRestError> {
        let (status, text) = self
            .send_authed_json(reqwest::Method::POST, "/v2/orders", Some(body))
            .await?;
        let parsed: CreateOrderResponse = serde_json::from_str(&text).map_err(|e| {
            PredictRestError::http(status, format!("bad POST /v2/orders JSON: {e}"))
        })?;
        if parsed.success == Some(false) {
            let detail = match (parsed.error.as_deref(), parsed.message.as_deref()) {
                (Some(code), Some(msg)) if !msg.eq_ignore_ascii_case(code) => {
                    format!("{code}: {msg}")
                }
                (Some(code), _) => code.to_owned(),
                (None, Some(msg)) => msg.to_owned(),
                (None, None) => "order rejected".to_owned(),
            };
            return Err(PredictRestError::http(status, detail));
        }
        Ok(parsed)
    }

    pub async fn remove_orders_by_id(
        &self,
        ids: &[String],
    ) -> Result<RemoveOrdersResponse, PredictRestError> {
        let mut combined = RemoveOrdersResponse::default();
        for chunk in ids.chunks(MAX_REMOVE_BATCH) {
            let body = RemoveByIdBody { ids: chunk };
            let (status, text) = self
                .send_authed_json(reqwest::Method::POST, "/v2/orders/remove", Some(&body))
                .await?;
            let resp: RemoveOrdersResponse = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad /v2/orders/remove JSON: {e}"))
            })?;
            combined.extend(resp);
        }
        Ok(combined)
    }

    pub async fn remove_orders_by_hash(
        &self,
        hashes: &[String],
    ) -> Result<RemoveOrdersResponse, PredictRestError> {
        let mut combined = RemoveOrdersResponse::default();
        for chunk in hashes.chunks(MAX_REMOVE_BATCH) {
            let body = RemoveByHashBody { hashes: chunk };
            let (status, text) = self
                .send_authed_json(
                    reqwest::Method::POST,
                    "/v2/orders/remove-by-hash",
                    Some(&body),
                )
                .await?;
            let resp: RemoveOrdersResponse = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad /v2/orders/remove-by-hash JSON: {e}"))
            })?;
            combined.extend(resp);
        }
        Ok(combined)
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
                .send_authed_json::<()>(reqwest::Method::GET, &path, None)
                .await?;
            let env: Envelope<Vec<RestOrder>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v2/orders JSON: {e}"))
            })?;
            if let Some(rows) = env.data {
                let empty = rows.is_empty();
                out.extend(rows);
                if empty {
                    return Ok(out);
                }
            }
            match env.cursor.filter(|c| !c.is_empty()) {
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
            .send_authed_json::<()>(reqwest::Method::GET, &path, None)
            .await
        {
            Ok((status, text)) => {
                let env: Envelope<RestOrder> = serde_json::from_str(&text).map_err(|e| {
                    PredictRestError::http(status, format!("bad GET {path} JSON: {e}"))
                })?;
                Ok(env.data)
            }
            Err(err) if err.status == Some(404) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Fetch `MATCH_SUCCESS` fills from `GET /v2/account/activity`.
    /// Official V2 endpoint does not accept a `marketId` query param; rows are
    /// filtered by `market_id` client-side when provided.
    pub async fn get_match_activity(
        &self,
        market_id: Option<u64>,
    ) -> Result<Vec<RestActivity>, PredictRestError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut path = String::from("/v2/account/activity?eventTypes=MATCH_SUCCESS");
            if let Some(ref c) = cursor {
                path.push_str("&after=");
                path.push_str(&encode_query_component(c));
            }
            let (status, text) = self
                .send_authed_json::<()>(reqwest::Method::GET, &path, None)
                .await?;
            let env: Envelope<Vec<RestActivity>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v2/account/activity JSON: {e}"))
            })?;
            if let Some(rows) = env.data {
                let empty = rows.is_empty();
                for row in rows {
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
                if empty {
                    return Ok(out);
                }
            }
            match env.cursor.filter(|c| !c.is_empty()) {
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
                .send_authed_json::<()>(reqwest::Method::GET, &path, None)
                .await?;
            let env: Envelope<Vec<RestPosition>> = serde_json::from_str(&text).map_err(|e| {
                PredictRestError::http(status, format!("bad GET /v1/positions JSON: {e}"))
            })?;
            if let Some(rows) = env.data {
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
            }
            match env.cursor.filter(|c| !c.is_empty()) {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => return Ok(wei_to_f64(total_wei)),
            }
        }
        Err(PredictRestError::transport(format!(
            "GET /v1/positions exceeded pagination limit ({MAX_PAGES} pages)"
        )))
    }

    pub async fn get_usdt_balance_rpc(
        &self,
        rpc_url: &str,
        owner: [u8; 20],
    ) -> Result<f64, String> {
        let usdt = super::signing::encode_hex_prefixed(&self.network.usdt_address());
        let call_bytes = encode_call("balanceOf(address)", &[address_word(&owner)]);
        let call_data = super::signing::encode_hex_prefixed(&call_bytes);
        let payload = JsonRpcEthCall {
            jsonrpc: "2.0",
            id: 1,
            method: "eth_call",
            params: (
                EthCallObject {
                    to: &usdt,
                    data: &call_data,
                },
                "latest",
            ),
        };
        let resp = self
            .http
            .post(rpc_url)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("BSC RPC balanceOf failed: {e}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("BSC RPC balanceOf body failed: {e}"))?;
        if !status.is_success() {
            return Err(format!(
                "BSC RPC balanceOf returned {status}: {}",
                truncate_error_body(&text)
            ));
        }
        let parsed: JsonRpcResult =
            serde_json::from_str(&text).map_err(|e| format!("bad BSC RPC JSON: {e}"))?;
        if let Some(err) = parsed.error {
            return Err(format!("BSC RPC error: {}", err.message));
        }
        let hex_word = parsed
            .result
            .ok_or_else(|| "BSC RPC eth_call missing result".to_owned())?;
        let stripped = hex_word
            .trim()
            .strip_prefix("0x")
            .or_else(|| hex_word.trim().strip_prefix("0X"))
            .ok_or_else(|| format!("invalid BSC RPC hex result {hex_word:?}"))?;
        if stripped.is_empty() {
            return Ok(0.0);
        }
        let padded;
        let hex_even = if stripped.len() % 2 == 1 {
            padded = format!("0{stripped}");
            padded.as_str()
        } else {
            stripped
        };
        let bytes =
            hex::decode(hex_even).map_err(|e| format!("bad BSC RPC hex {hex_word:?}: {e}"))?;
        if bytes.len() > 32 {
            return Err(format!("unexpected balanceOf word length {}", bytes.len()));
        }
        let mut word = [0u8; 32];
        word[32 - bytes.len()..].copy_from_slice(&bytes);
        if word[..16].iter().any(|&b| b != 0) {
            return Err("USDT balance exceeds u128".to_owned());
        }
        let wei = u128::from_be_bytes(word[16..].try_into().unwrap());
        Ok(wei_to_f64(wei))
    }
}

fn encode_query_component(raw: &str) -> String {
    url::form_urlencoded::byte_serialize(raw.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_execution::RejectReason;

    #[test]
    fn reject_classification_maps_every_specific_reason() {
        assert!(matches!(
            classify_submit_reject(Some(429), "too many requests"),
            RejectReason::RateLimited(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "POST_ONLY order would cross the book"),
            RejectReason::PostOnlyWouldCross(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "Invalid price: not aligned to tick"),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "Order below minimum value of 1 USDT"),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "Invalid quantity below minimum size"),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(422), "Insufficient collateral balance"),
            RejectReason::InvalidOrder(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(500), "internal matching engine failure"),
            RejectReason::VenueError(_)
        ));
        assert_eq!(
            classify_cancel_reject(Some(400), "order already filled"),
            RejectReason::OrderAlreadyFilled
        );
        assert!(matches!(
            classify_cancel_reject(Some(404), "order not found"),
            RejectReason::OrderNotLive(_)
        ));
    }

    #[test]
    fn api_key_and_jwt_redact_secrets_in_debug() {
        let key = PredictApiKey::new("super-secret-api-key".to_owned()).unwrap();
        assert!(!format!("{key:?}").contains("super-secret"));
        let jwt = PredictJwt::new(
            "eyJhbGciOiJIUzI1NiJ9.secret.sig".to_owned(),
            DEFAULT_JWT_TTL,
            DEFAULT_JWT_RENEW_AFTER,
        );
        assert!(!format!("{jwt:?}").contains("eyJhbGci"));
        assert!(!format!("{jwt:?}").contains("secret"));
    }

    #[test]
    fn parses_official_predict_v2_wire_schemas() {
        // Official ErrorResponse has numeric `code` and machine-readable `error`.
        let err_json = r#"{"success":false,"code":400,"error":"create_order_price_precision_too_high","message":"Too many decimals","timestamp":"2026-12-20T00:00:00Z"}"#;
        let detail = extract_error_detail(err_json);
        assert!(detail.contains("create_order_price_precision_too_high"));
        assert!(matches!(
            classify_submit_reject(Some(400), &detail),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "create_order_min_order_value_not_met: < 1 USDT"),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            classify_submit_reject(Some(400), "create_order_min_order_size_not_met: < 1 share"),
            RejectReason::InvalidSize(_)
        ));

        // Official POST /v2/orders 201 response wraps orderId & orderHash inside `data`.
        let co_json = r#"{"success":true,"data":{"orderId":"98765","orderHash":"0xabcd","removalLockedUntil":"2026-12-20T00:00:05Z"}}"#;
        let co: CreateOrderResponse = serde_json::from_str(co_json).unwrap();
        assert_eq!(co.resolved_order_id(), Some("98765"));
        assert_eq!(co.resolved_order_hash(), Some("0xabcd"));

        // Official GET /v2/orders OrderState uses `hash` (not `orderHash`).
        let ord_json = r#"{"id":"98765","hash":"0xabcd","marketId":5330286,"status":"OPEN","amount":"5000000000000000000","amountFilled":"0"}"#;
        let ord: RestOrder = serde_json::from_str(ord_json).unwrap();
        assert_eq!(ord.resolved_hash(), Some("0xabcd"));
        assert_eq!(ord.amount_filled_wei(), Some(0));

        // Official GET /v2/account/activity ActivityEvent has string `fee`, `amount`, `price`.
        let act_json = r#"{"name":"MATCH_SUCCESS","createdAt":"2026-12-20T00:00:01Z","transactionHash":"0xtx1","marketId":5330286,"orderId":"98765","orderHash":"0xabcd","amount":"5000000000000000000","price":"420000000000000000","collateralAmount":"2100000000000000000","fee":"10000000000000000"}"#;
        let act: RestActivity = serde_json::from_str(act_json).unwrap();
        assert!(act.is_match_success());
        assert_eq!(act.resolved_shares_wei(), Some("5000000000000000000"));
        assert_eq!(act.resolved_price_wei(), Some("420000000000000000"));
        assert_eq!(act.resolved_fee_wei(), Some("10000000000000000"));

        // RemoveOrdersResponse accepts both string and integer IDs.
        let rem_json = r#"{"success":true,"removed":[101,"102"],"noop":[],"rejected":[],"pending":[]}"#;
        let rem: RemoveOrdersResponse = serde_json::from_str(rem_json).unwrap();
        assert_eq!(rem.removed, vec!["101".to_owned(), "102".to_owned()]);
    }
}
