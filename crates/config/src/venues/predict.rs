use crate::validation::{ValidationError, validate_env_names, validate_order_caps};
use monte_core::InstrumentId;
use serde::Deserialize;

/// Default environment variable holding Predict.fun Mainnet `x-api-key`.
pub const DEFAULT_PREDICT_API_KEY_ENV: &str = "PREDICT_API_KEY";

/// A Predict.fun (`PREDICT` protocol V2) binary prediction market traded over
/// Predict's REST V2 order API and RFC 7692 `permessage-deflate` private WS.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredictVenueConfig {
    pub instrument: Option<InstrumentId>,
    /// Native Predict.fun numeric market ID (`GET /v1/markets/{market_id}`).
    pub market_id: Option<u64>,
    /// Price tick the strategy rounds to (`10^-decimalPrecision`); startup
    /// verifies it against Predict's live market definition.
    pub tick_size: Option<f64>,
    /// Target network: `mainnet` (BNB Chain 56, default) or `testnet` (97).
    #[serde(default)]
    pub network: Option<PredictNetworkConfig>,
    /// Wallet signing mode: `eoa` (default) or `predict_account` (Kernel v0.3.1 EIP-1271).
    #[serde(default)]
    pub wallet_type: Option<PredictWalletTypeConfig>,
    /// Predict Account smart-wallet address (`0x` + 40 hex chars). Required
    /// when `wallet_type` is `predict_account`; omitted for `eoa`.
    #[serde(default)]
    pub predict_account_address: Option<String>,
    /// Optional `0x`-prefixed 32-byte (`bytes32`) builder attribution code
    /// signed into V2 orders (`Order.builder`). Defaults to `0x00..00`.
    #[serde(default)]
    pub builder_code: Option<String>,
    /// Optional BSC JSON-RPC URL for reading ERC-20 USDT collateral balance
    /// alongside outcome shares in wallet telemetry.
    #[serde(default)]
    pub rpc_url: Option<String>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Neutral outcome-share balance held when flat (required for live trading).
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Environment variable holding Mainnet `x-api-key`; defaults to `PREDICT_API_KEY`.
    /// Omitted automatically on Testnet.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the EVM signing private key; defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl PredictVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_PREDICT_API_KEY_ENV)
    }

    pub fn is_testnet(&self) -> bool {
        self.network == Some(PredictNetworkConfig::Testnet)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PredictNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredictWalletTypeConfig {
    #[default]
    Eoa,
    PredictAccount,
}

pub(crate) fn validate_predict_venue(
    venue: &PredictVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    match venue.instrument.as_ref() {
        None => errors.push(ValidationError::new("venue.instrument", "missing string field")),
        Some(instrument) if !instrument.as_str().starts_with("PREDICT.") => {
            errors.push(ValidationError::new(
                "venue.instrument",
                "Predict instruments start with PREDICT.",
            ));
        }
        Some(_) => {}
    }
    match venue.market_id {
        None => errors.push(ValidationError::new("venue.market_id", "missing integer field")),
        Some(0) => errors.push(ValidationError::new("venue.market_id", "must be positive")),
        Some(id) if id > i64::MAX as u64 => errors.push(ValidationError::new(
            "venue.market_id",
            "must fit in a signed 64-bit integer",
        )),
        Some(_) => {}
    }
    match venue.tick_size {
        None => errors.push(ValidationError::new("venue.tick_size", "missing numeric field")),
        Some(v) if !v.is_finite() || v <= 0.0 || v >= 1.0 => {
            errors.push(ValidationError::new(
                "venue.tick_size",
                "must be strictly between 0 and 1",
            ));
        }
        Some(v) if !(1u32..=6).any(|p| ((1.0 / 10f64.powi(p as i32)) - v).abs() <= 1e-12) => {
            errors.push(ValidationError::new(
                "venue.tick_size",
                "must be a Predict decimalPrecision tick (10^-p for p in 1..=6)",
            ));
        }
        Some(_) => {}
    }
    let wallet_type = venue.wallet_type.unwrap_or_default();
    let has_predict_account = venue
        .predict_account_address
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    if wallet_type == PredictWalletTypeConfig::PredictAccount && !has_predict_account {
        errors.push(ValidationError::new(
            "venue.predict_account_address",
            "required when wallet_type is predict_account",
        ));
    }
    if let Some(addr) = venue.predict_account_address.as_deref().map(str::trim)
        && !addr.is_empty()
        && (!addr
            .strip_prefix("0x")
            .or_else(|| addr.strip_prefix("0X"))
            .is_some_and(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit())))
    {
        errors.push(ValidationError::new(
            "venue.predict_account_address",
            "must be a 0x-prefixed 40-hex-char EVM address",
        ));
    }
    if let Some(code) = venue.builder_code.as_deref().map(str::trim)
        && !code
            .strip_prefix("0x")
            .or_else(|| code.strip_prefix("0X"))
            .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        errors.push(ValidationError::new(
            "venue.builder_code",
            "must be a 0x-prefixed 64-hex-char bytes32 builder code",
        ));
    }
    if let Some(url) = venue.rpc_url.as_deref().map(str::trim)
        && !url.starts_with("http://")
        && !url.starts_with("https://")
    {
        errors.push(ValidationError::new(
            "venue.rpc_url",
            "must start with http:// or https://",
        ));
    }
    validate_env_names(&[(venue.api_key_env.as_deref(), "venue.api_key_env")], errors);
    if let Some(0) = venue.shutdown_grace_secs {
        errors.push(ValidationError::new(
            "venue.shutdown_grace_secs",
            "must be positive",
        ));
    }
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
