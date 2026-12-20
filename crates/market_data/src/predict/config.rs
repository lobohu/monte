//! Configuration, startup resolution, and incremental hot-reload resolution for
//! the Predict.fun CLOB market-data recorder.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::predict::{self, MarketDefinition, MarketId};
use std::collections::{BTreeSet, HashSet};
use std::path::PathBuf;
use tokio::time::Duration;

pub(crate) const PREDICT_DATA_DIR_NAME: &str = "predict";
pub(crate) const DEFAULT_WS_URL: &str = "wss://ws.predict.fun/ws";

#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) data_dir: PathBuf,
    pub(crate) ws_url: String,
    pub(crate) api_key: Option<String>,
    pub(crate) run_seconds: Option<Duration>,
    pub(crate) segment_duration: Option<Duration>,
    pub(crate) avro_codec: AvroCodecChoice,
    pub(crate) markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
pub(crate) struct MarketConfig {
    /// Predict.fun native numeric market ID.
    pub(crate) market_id: u64,
    /// Primary outcome (`indexSet == 1`) ERC-1155 token ID (`positionId`).
    pub(crate) token_id: String,
    /// Normalized instrument symbol after `PREDICT.`.
    pub(crate) instrument_symbol: String,
    /// Full instrument ID, e.g. `PREDICT.BTC-UPDOWN-5M-1797692400_UP_A1B2C3D4`.
    pub(crate) instrument: String,
    /// Serialized `MarketDefinition` written into each segment's Avro header.
    pub(crate) definition_json: String,
}

/// Incremental config refresh payload produced by the background config watcher.
/// Only newly added market IDs (not already tracked) are resolved via REST so
/// already-tracked markets that become `RESOLVED`/`CLOSED` never block new
/// window pre-registration during 5m/15m rollovers.
#[derive(Clone, Debug)]
pub(crate) struct ConfigRefresh {
    pub(crate) ws_url: String,
    pub(crate) desired_ids: BTreeSet<u64>,
    pub(crate) added_markets: Vec<MarketConfig>,
}

fn definition_to_market_config(def: MarketDefinition) -> Result<MarketConfig> {
    let definition_json =
        serde_json::to_string(&def).context("failed to serialize Predict definition")?;
    let instrument_symbol = def.instrument_symbol().to_string();
    Ok(MarketConfig {
        market_id: def.market_id,
        token_id: def.token_id,
        instrument_symbol,
        instrument: def.instrument,
        definition_json,
    })
}

fn read_ws_rest_api_env() -> (String, String, Option<String>) {
    let ws_url = env_var_any(&["PREDICT_WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_string());
    let rest_url =
        env_var_any(&["PREDICT_REST_URL"]).unwrap_or_else(|| predict::DEFAULT_REST_URL.to_string());
    let api_key = env_var_any(&["PREDICT_API_KEY"])
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    (ws_url, rest_url, api_key)
}

impl Config {
    pub(crate) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(PREDICT_DATA_DIR_NAME);
        let (ws_url, rest_url, api_key) = read_ws_rest_api_env();
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;

        let recorded: Vec<MarketId> = load_recorded()?;
        let client = predict::rest_client().map_err(|err| anyhow!("{err}"))?;
        let definitions =
            predict::fetch_definitions(&client, &rest_url, api_key.as_deref(), &recorded)
                .await
                .map_err(|err| anyhow!("{err}"))
                .with_context(|| format!("failed to resolve Predict markets from {rest_url}"))?;

        let markets = definitions
            .into_iter()
            .map(definition_to_market_config)
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            data_dir,
            ws_url,
            api_key,
            run_seconds,
            segment_duration,
            avro_codec,
            markets,
        })
    }

    /// Reload `MARKET_DATA_RECORDED_INSTRUMENTS` and resolve ONLY newly added
    /// market IDs (those not in `tracked_ids`) against the Predict REST API.
    pub(crate) async fn load_refresh_from_env(
        tracked_ids: &HashSet<u64>,
    ) -> Result<ConfigRefresh> {
        let (ws_url, rest_url, api_key) = read_ws_rest_api_env();
        let recorded: Vec<MarketId> = load_recorded()?;
        Self::load_refresh_for(&rest_url, ws_url, api_key.as_deref(), &recorded, tracked_ids).await
    }

    pub(crate) async fn load_refresh_for(
        rest_url: &str,
        ws_url: String,
        api_key: Option<&str>,
        recorded: &[MarketId],
        tracked_ids: &HashSet<u64>,
    ) -> Result<ConfigRefresh> {
        if recorded.is_empty() {
            bail!("the recorded instruments list no Predict market");
        }
        let mut desired_ids = BTreeSet::new();
        let mut to_resolve = Vec::new();
        for entry in recorded {
            predict::validate_market_id(entry.market_id).map_err(|err| anyhow!("{err}"))?;
            if !desired_ids.insert(entry.market_id) {
                bail!("duplicate Predict market_id {}", entry.market_id);
            }
            if !tracked_ids.contains(&entry.market_id) {
                to_resolve.push(entry.clone());
            }
        }
        to_resolve.sort_unstable_by_key(|m| m.market_id);

        let added_markets = if to_resolve.is_empty() {
            Vec::new()
        } else {
            let client = predict::rest_client().map_err(|err| anyhow!("{err}"))?;
            let definitions = predict::fetch_definitions(&client, rest_url, api_key, &to_resolve)
                .await
                .map_err(|err| anyhow!("{err}"))
                .with_context(|| {
                    format!("failed to resolve new Predict markets from {rest_url}")
                })?;
            definitions
                .into_iter()
                .map(definition_to_market_config)
                .collect::<Result<Vec<_>>>()?
        };

        Ok(ConfigRefresh {
            ws_url,
            desired_ids,
            added_markets,
        })
    }
}
