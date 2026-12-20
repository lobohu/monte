//! Persistent wallet-balance reader for Predict.fun outcome shares and optional
//! BSC USDT collateral.
//!
//! Caches the resolved `positionId` and persistent [`PredictRestClient`] / JWT
//! across telemetry polls, and reads both `Position` (ERC-1155) and `USDT`
//! (ERC-20) directly via BSC `eth_call` with zero `/v1/auth` calls whenever
//! `rpc_url` is configured.

use super::super::rest::{PredictApiKey, PredictRestClient};
use super::super::signing::{
    PredictNetwork, PredictSigner, PredictWalletType, parse_u256_decimal,
};
use crate::evm::abi::Word;
use crate::wallet_balances::WalletBalance;
use std::fmt;
use zeroize::Zeroizing;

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

/// Stateful balance reader reused across `BalanceReader::read()` polls.
pub struct PredictBalanceClient {
    rt: tokio::runtime::Runtime,
    rest: PredictRestClient,
    market_id: u64,
    base_url: String,
    share_asset: String,
    rpc_url: Option<String>,
    cached_position: Option<(String, Word)>,
}

impl PredictBalanceClient {
    pub fn new(params: &PredictBalanceParams) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("Predict balance runtime: {e}"))?;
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
        let rest = PredictRestClient::new(
            base_url.clone(),
            params.network,
            params.api_key.clone(),
            signer,
        )?;
        let cached_position = match params
            .position_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(pid) => Some((pid.to_owned(), parse_u256_decimal(pid)?)),
            None => None,
        };
        let share_asset = if params.outcome_label.trim().is_empty() {
            "SHARES".to_owned()
        } else {
            params.outcome_label.trim().to_ascii_uppercase()
        };
        Ok(Self {
            rt,
            rest,
            market_id: params.market_id,
            base_url,
            share_asset,
            rpc_url: params.rpc_url.clone(),
            cached_position,
        })
    }

    pub fn read(&mut self) -> Result<Vec<WalletBalance>, String> {
        let market_id = self.market_id;
        let base_url = &self.base_url;
        let rest = &self.rest;
        let rpc_url = self.rpc_url.as_deref();
        let cached_position = &mut self.cached_position;
        let share_asset = &self.share_asset;

        self.rt.block_on(async {
            if cached_position.is_none() {
                let defs = crate::predict::fetch_definitions(
                    rest.http(),
                    base_url,
                    rest.api_key_header(),
                    &[crate::predict::MarketId { market_id }],
                )
                .await?;
                let pid = defs
                    .into_iter()
                    .next()
                    .map(|d| d.token_id)
                    .ok_or_else(|| format!("Predict market {market_id} returned no definition"))?;
                let word = parse_u256_decimal(&pid)?;
                *cached_position = Some((pid, word));
            }
            let (position_id, position_id_word) = cached_position.as_ref().unwrap();
            let owner = rest.signer().maker_address();

            if let Some(rpc_url) = rpc_url {
                // Direct BSC eth_call to Position (ERC-1155) + USDT (ERC-20):
                // zero `/v1/auth` calls.
                let shares = rest
                    .get_position_shares_rpc(rpc_url, owner, *position_id_word)
                    .await?;
                let usdt = rest.get_usdt_balance_rpc(rpc_url, owner).await?;
                return Ok(vec![
                    WalletBalance {
                        asset: share_asset.clone(),
                        amount: format!("{shares:.6}"),
                        kind: "conditional".to_owned(),
                    },
                    WalletBalance {
                        asset: "USDT".to_owned(),
                        amount: format!("{usdt:.6}"),
                        kind: "collateral".to_owned(),
                    },
                ]);
            }

            // REST fallback reuses the persistent PredictRestClient and cached JWT.
            let shares = rest
                .get_position_shares(market_id, position_id)
                .await
                .map_err(|e| format!("Predict GET /v1/positions: {e}"))?;
            Ok(vec![WalletBalance {
                asset: share_asset.clone(),
                amount: format!("{shares:.6}"),
                kind: "conditional".to_owned(),
            }])
        })
    }
}

/// Read Predict wallet balances: outcome shares at index 0 (required by
/// `AccountRead::BaseBalance` in `venue_position.rs`) and optional USDT at index 1.
pub fn read_predict_wallet_balances(
    params: &PredictBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    PredictBalanceClient::new(params)?.read()
}
