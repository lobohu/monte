//! Assembling the Predict.fun (`PREDICT` protocol V2) live venue from runtime
//! config and the environment.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{
    PredictNetworkConfig, PredictVenueConfig, PredictWalletTypeConfig, VenueConfig,
};
use monte_strategy::OrderSizeRules;
use monte_venues::predict::{
    PredictApiKey, PredictLiveConfig, PredictNetwork, PredictSigner, PredictWalletType,
    connect_predict_live_venue,
};
use monte_venues::strategy_key;
use std::time::Duration;
use zeroize::Zeroizing;

pub fn predict_network(venue: &PredictVenueConfig) -> PredictNetwork {
    match venue.network.unwrap_or_default() {
        PredictNetworkConfig::Mainnet => PredictNetwork::Mainnet,
        PredictNetworkConfig::Testnet => PredictNetwork::Testnet,
    }
}

pub fn predict_wallet_type(venue: &PredictVenueConfig) -> PredictWalletType {
    match venue.wallet_type.unwrap_or_default() {
        PredictWalletTypeConfig::Eoa => PredictWalletType::Eoa,
        PredictWalletTypeConfig::PredictAccount => PredictWalletType::PredictAccount,
    }
}

pub fn predict_venue_config(
    venue: &VenueConfig,
) -> Result<&PredictVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Predict(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn predict_shutdown_grace(venue: &PredictVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Mainnet loads `x-api-key` from `api_key_env`; Testnet returns `Ok(None)` so
/// no API key header is ever sent to Testnet.
pub fn predict_api_key(venue: &PredictVenueConfig) -> Result<Option<PredictApiKey>, String> {
    let network = predict_network(venue);
    if !network.uses_api_key() {
        return Ok(None);
    }
    let raw = strategy_key::from_env_named(venue.api_key_env())?;
    PredictApiKey::new(raw).map(Some)
}

/// Effective account identifier for Predict: the Predict Account smart-wallet
/// address when `wallet_type == predict_account`, else the EOA signer address.
pub fn predict_account_address(
    venue: &PredictVenueConfig,
    private_key_env: &str,
) -> Result<String, String> {
    let key = Zeroizing::new(strategy_key::from_env_named(private_key_env)?);
    let signer = PredictSigner::new(
        key.as_str(),
        predict_network(venue),
        predict_wallet_type(venue),
        venue.predict_account_address.as_deref(),
    )?;
    Ok(signer.maker_checksum().to_ascii_lowercase())
}

pub fn build_predict_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = predict_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let market_id = venue
        .market_id
        .ok_or(RuntimeBuildError::MissingField("venue.market_id"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let network = predict_network(venue);
    let wallet_type = predict_wallet_type(venue);
    let private_key_hex = Zeroizing::new(
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?,
    );
    let api_key = predict_api_key(venue).map_err(venue_error)?;

    // Claim signing key, Predict Account address (if distinct), and Mainnet
    // API key BEFORE any startup cancels run.
    let signer = PredictSigner::new(
        private_key_hex.as_str(),
        network,
        wallet_type,
        venue.predict_account_address.as_deref(),
    )
    .map_err(venue_error)?;
    let signer_addr = signer.signer_checksum().to_ascii_lowercase();
    let maker_addr = signer.maker_checksum().to_ascii_lowercase();
    crate::wallet_lock::claim(&signer_addr)?;
    if let Some(ref key) = api_key {
        crate::wallet_lock::claim_predict_key(&strategy_key::api_key_fingerprint(key.as_str()))?;
    }
    crate::wallet_lock::claim_predict_account(&signer_addr)?;
    if maker_addr != signer_addr {
        crate::wallet_lock::claim_predict_account(&maker_addr)?;
    }

    let (live, _info) = connect_predict_live_venue(PredictLiveConfig {
        instrument,
        market_id,
        tick_size,
        network,
        wallet_type,
        predict_account_address: venue.predict_account_address.clone(),
        private_key_hex,
        api_key,
        builder_code: venue.builder_code.clone(),
        rpc_url: venue.rpc_url.clone(),
        rest_url_override: None,
        ws_url_override: None,
        jwt_ttl_override: None,
        jwt_renew_after_override: None,
    })
    .map_err(|err| venue_error(err.to_string()))?;

    let rules = crate::order_rules::predict_order_rules();
    Ok((
        guard(live, venue.max_order_quantity, venue.max_order_quote_notional),
        rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Predict: {message}"))
}
