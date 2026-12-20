//! BSC JSON-RPC `eth_call` balance queries for Predict.fun (`USDT` ERC-20 and
//! `Position` ERC-1155), requiring zero `/v1/auth` JWT calls.

use super::super::signing::encode_hex_prefixed;
use super::super::units::wei_to_f64;
use super::wire::{EthCallObject, JsonRpcEthCall, JsonRpcResult, truncate_error_body};
use super::{
    MAX_AUTH_BODY_BYTES, MAX_NON_2XX_BODY_BYTES, PredictRestClient, USER_AGENT,
    read_error_body_bounded, read_ok_body_bounded,
};
use crate::evm::abi::{Word, address_word, encode_call};

impl PredictRestClient {
    pub async fn get_usdt_balance_rpc(
        &self,
        rpc_url: &str,
        owner: [u8; 20],
    ) -> Result<f64, String> {
        let call_bytes = encode_call("balanceOf(address)", &[address_word(&owner)]);
        let wei = self
            .eth_call_u128_wei(rpc_url, &self.network.usdt_address(), &call_bytes, "USDT")
            .await?;
        Ok(wei_to_f64(wei))
    }

    /// Read outcome-share balance directly from the Predict `Position` ERC-1155
    /// contract via BSC `eth_call` (`balanceOf(address,uint256)`), requiring
    /// zero `/v1/auth` JWT calls.
    pub async fn get_position_shares_rpc(
        &self,
        rpc_url: &str,
        owner: [u8; 20],
        position_id_word: Word,
    ) -> Result<f64, String> {
        let call_bytes = encode_call(
            "balanceOf(address,uint256)",
            &[address_word(&owner), position_id_word],
        );
        let wei = self
            .eth_call_u128_wei(
                rpc_url,
                &self.network.position_address(),
                &call_bytes,
                "Position",
            )
            .await?;
        Ok(wei_to_f64(wei))
    }

    async fn eth_call_u128_wei(
        &self,
        rpc_url: &str,
        contract: &[u8; 20],
        call_bytes: &[u8],
        label: &str,
    ) -> Result<u128, String> {
        let to_hex = encode_hex_prefixed(contract);
        let call_data = encode_hex_prefixed(call_bytes);
        let payload = JsonRpcEthCall {
            jsonrpc: "2.0",
            id: 1,
            method: "eth_call",
            params: (
                EthCallObject {
                    to: &to_hex,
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
            .map_err(|e| format!("BSC RPC {label} balanceOf failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let err_body = read_error_body_bounded(resp, MAX_NON_2XX_BODY_BYTES)
                .await
                .map_err(|e| format!("BSC RPC {label} balanceOf body failed: {e}"))?;
            return Err(format!(
                "BSC RPC {label} balanceOf returned {status}: {}",
                truncate_error_body(&err_body)
            ));
        }
        let text = read_ok_body_bounded(resp, MAX_AUTH_BODY_BYTES)
            .await
            .map_err(|e| format!("BSC RPC {label} balanceOf body failed: {e}"))?;
        let parsed: JsonRpcResult =
            serde_json::from_str(&text).map_err(|e| format!("bad BSC RPC JSON: {e}"))?;
        if let Some(err) = parsed.error {
            return Err(format!(
                "BSC RPC {label} error: {}",
                truncate_error_body(&err.message)
            ));
        }
        let hex_word = parsed
            .result
            .ok_or_else(|| format!("BSC RPC {label} eth_call missing result"))?;
        let stripped = hex_word
            .trim()
            .strip_prefix("0x")
            .or_else(|| hex_word.trim().strip_prefix("0X"))
            .ok_or_else(|| format!("invalid BSC RPC hex result {hex_word:?}"))?;
        if stripped.is_empty() {
            return Ok(0);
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
            return Err(format!("{label} balance exceeds u128"));
        }
        Ok(u128::from_be_bytes(word[16..].try_into().unwrap()))
    }
}
