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
        ws_silence_timeout_override: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::InstrumentId;

    const TEST_PK: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_EOA_LOWER: &str = "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266";
    const TEST_SMART_WALLET: &str = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";

    fn sample_venue() -> PredictVenueConfig {
        PredictVenueConfig {
            instrument: Some(InstrumentId::from("PREDICT.TEST_UP_12345678")),
            market_id: Some(5330286),
            tick_size: Some(0.01),
            network: Some(PredictNetworkConfig::Mainnet),
            wallet_type: Some(PredictWalletTypeConfig::Eoa),
            api_key_env: Some("PREDICT_UNIT_TEST_API_KEY".to_owned()),
            private_key_env: Some("PREDICT_UNIT_TEST_PRIV_KEY".to_owned()),
            shutdown_grace_secs: Some(12),
            ..Default::default()
        }
    }

    #[test]
    fn helpers_map_network_wallet_type_grace_and_venue_config() {
        let mut v = sample_venue();
        assert_eq!(predict_network(&v), PredictNetwork::Mainnet);
        assert_eq!(predict_wallet_type(&v), PredictWalletType::Eoa);
        assert_eq!(predict_shutdown_grace(&v), Duration::from_secs(12));

        v.network = Some(PredictNetworkConfig::Testnet);
        v.wallet_type = Some(PredictWalletTypeConfig::PredictAccount);
        assert_eq!(predict_network(&v), PredictNetwork::Testnet);
        assert_eq!(predict_wallet_type(&v), PredictWalletType::PredictAccount);

        let wrapped = VenueConfig::Predict(v);
        assert!(predict_venue_config(&wrapped).is_ok());
        let wrong = VenueConfig::Qfex(Default::default());
        assert!(matches!(
            predict_venue_config(&wrong),
            Err(RuntimeBuildError::UnsupportedVenue(_))
        ));
    }

    #[test]
    fn predict_api_key_omits_on_testnet_and_reads_on_mainnet() {
        let mut v = sample_venue();
        v.network = Some(PredictNetworkConfig::Testnet);
        v.api_key_env = Some("PREDICT_NONEXISTENT_TESTNET_API_KEY_ENV".to_owned());
        assert!(predict_api_key(&v).unwrap().is_none());

        v.network = Some(PredictNetworkConfig::Mainnet);
        v.api_key_env = Some("PREDICT_UNIT_TEST_MAINNET_API_KEY".to_owned());
        unsafe { std::env::set_var("PREDICT_UNIT_TEST_MAINNET_API_KEY", "  pk-live-123  ") };
        let key = predict_api_key(&v).unwrap().expect("mainnet API key");
        assert_eq!(key.as_str(), "pk-live-123");
    }

    #[test]
    fn predict_account_address_resolves_eoa_or_smart_wallet() {
        unsafe { std::env::set_var("PREDICT_UNIT_TEST_SIGNER_PK", TEST_PK) };
        let mut v = sample_venue();
        let eoa = predict_account_address(&v, "PREDICT_UNIT_TEST_SIGNER_PK").unwrap();
        assert_eq!(eoa, TEST_EOA_LOWER);

        v.wallet_type = Some(PredictWalletTypeConfig::PredictAccount);
        v.predict_account_address = Some(TEST_SMART_WALLET.to_owned());
        let sw = predict_account_address(&v, "PREDICT_UNIT_TEST_SIGNER_PK").unwrap();
        assert_eq!(sw, TEST_SMART_WALLET.to_ascii_lowercase());
    }
}
