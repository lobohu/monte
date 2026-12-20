//! Native EIP-712 order signing and Kernel v0.3.1 EIP-1271 smart-wallet
//! signing for Predict.fun (`PREDICT` protocol V2, BNB Chain 56 / Testnet 97).
//!
//! Zero runtime dependencies on `alloy`, `predict-sdk`, or `openssl-sys`:
//! reuses [`crate::evm::abi`], [`crate::evm::eip712`], [`crate::evm::hex`],
//! and [`crate::evm::signer::EvmLocalSigner`]. Static EIP-712 domain separators
//! (`predict.fun Exchange` and `Kernel` v0.3.1) and the EIP-55 checksummed
//! maker address are computed once at construction and cached on
//! [`PredictSigner`], keeping hot-path signing free of domain recomputation and
//! free of `serde_json::Value` / `json!()`.

use super::{DEFAULT_REST_URL, TESTNET_REST_URL};
use crate::evm::abi::{Word, address_word, uint_word};
use crate::evm::eip712::{
    Eip712Domain, personal_message_digest, struct_hash_with_type_hash, typed_data_digest,
};
use crate::evm::signer::EvmLocalSigner;
use serde::{Deserialize, Serialize};
use sha3::{Digest, Keccak256};
use std::fmt;

/// BNB Smart Chain Mainnet chain ID.
pub const BSC_MAINNET_CHAIN_ID: u64 = 56;
/// BNB Smart Chain Testnet chain ID.
pub const BSC_TESTNET_CHAIN_ID: u64 = 97;

/// Production Predict.fun WebSocket URL (requires RFC 7692 `permessage-deflate`).
pub const DEFAULT_WS_URL: &str = "wss://ws.predict.fun/ws";
/// Testnet Predict.fun WebSocket URL.
pub const TESTNET_WS_URL: &str = "wss://ws-testnet.predict.fun/ws";

/// EIP-712 domain name for `protocol == "PREDICT"` (V2).
pub const PREDICT_PROTOCOL_NAME: &str = "predict.fun Exchange";
/// EIP-712 domain version for `protocol == "PREDICT"` (V2).
pub const PREDICT_PROTOCOL_VERSION: &str = "1";
/// Kernel smart-wallet EIP-712 domain name.
pub const KERNEL_DOMAIN_NAME: &str = "Kernel";
/// Kernel smart-wallet EIP-712 domain version.
pub const KERNEL_DOMAIN_VERSION: &str = "0.3.1";

/// Single `Exchange` verifying contract on BNB Mainnet (`PREDICT` protocol V2,
/// shared by standard, `isNegRisk`, and `isYieldBearing` markets).
pub const EXCHANGE_MAINNET: [u8; 20] = [
    0x00, 0x00, 0x00, 0x00, 0x00, 0x9b, 0x45, 0x22, 0x78, 0x35, 0xcf, 0x7d, 0xff, 0xe6, 0x38, 0x5d,
    0x4e, 0xe9, 0x37, 0xcc,
];
/// Single `Exchange` verifying contract on BNB Testnet (`PREDICT` protocol V2).
pub const EXCHANGE_TESTNET: [u8; 20] = [
    0x88, 0x88, 0x88, 0xae, 0x7c, 0x52, 0x8e, 0x2c, 0xff, 0x31, 0x18, 0xc9, 0x03, 0x5a, 0xf5, 0x26,
    0x82, 0x9d, 0xdb, 0x5d,
];
/// `Position` contract on BNB Mainnet (`0x00000000000b18E1D8f3f0E671490cD0C727B19c`).
pub const POSITION_MAINNET: [u8; 20] = [
    0x00, 0x00, 0x00, 0x00, 0x00, 0x0b, 0x18, 0xe1, 0xd8, 0xf3, 0xf0, 0xe6, 0x71, 0x49, 0x0c, 0xd0,
    0xc7, 0x27, 0xb1, 0x9c,
];
/// `Position` contract on BNB Testnet (`0x888888679f1b49EfB69977d4B8a10a488F006086`).
pub const POSITION_TESTNET: [u8; 20] = [
    0x88, 0x88, 0x88, 0x67, 0x9f, 0x1b, 0x49, 0xef, 0xb6, 0x99, 0x77, 0xd4, 0xb8, 0xa1, 0x0a, 0x48,
    0x8f, 0x00, 0x60, 0x86,
];
/// USDT ERC-20 collateral on BNB Mainnet (`0x55d398326f99059fF775485246999027B3197955`).
pub const USDT_MAINNET: [u8; 20] = [
    0x55, 0xd3, 0x98, 0x32, 0x6f, 0x99, 0x05, 0x9f, 0xf7, 0x75, 0x48, 0x52, 0x46, 0x99, 0x90, 0x27,
    0xb3, 0x19, 0x79, 0x55,
];
/// USDT ERC-20 collateral on BNB Testnet (`0xB32171ecD878607FFc4F8FC0bCcE6852BB3149E0`).
pub const USDT_TESTNET: [u8; 20] = [
    0xb3, 0x21, 0x71, 0xec, 0xd8, 0x78, 0x60, 0x7f, 0xfc, 0x4f, 0x8f, 0xc0, 0xbc, 0xce, 0x68, 0x52,
    0xbb, 0x31, 0x49, 0xe0,
];
/// Kernel v0.3.1 factory/implementation (`0xBAC849bB641841b44E965fB01A4Bf5F074f84b4D`).
pub const KERNEL_ADDRESS: [u8; 20] = [
    0xba, 0xc8, 0x49, 0xbb, 0x64, 0x18, 0x41, 0xb4, 0x4e, 0x96, 0x5f, 0xb0, 0x1a, 0x4b, 0xf5, 0xf0,
    0x74, 0xf8, 0x4b, 0x4d,
];
/// Kernel ECDSA validator (`0x845ADb2C711129d4f3966735eD98a9F09fC4cE57`).
pub const ECDSA_VALIDATOR_ADDRESS: [u8; 20] = [
    0x84, 0x5a, 0xdb, 0x2c, 0x71, 0x11, 0x29, 0xd4, 0xf3, 0x96, 0x67, 0x35, 0xed, 0x98, 0xa9, 0xf0,
    0x9f, 0xc4, 0xce, 0x57,
];

/// EIP-712 type string for `PREDICT` protocol V2 `Order`.
pub const ORDER_TYPE_SIGNATURE: &str = "Order(uint256 salt,address maker,uint256 positionId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint256 expiration,bytes32 builder)";
/// Precomputed `keccak256(ORDER_TYPE_SIGNATURE)`.
pub const ORDER_TYPEHASH: Word = [
    0x9a, 0xb1, 0xba, 0x8d, 0x65, 0x95, 0x5f, 0xd7, 0x6c, 0xf6, 0xc0, 0x06, 0xa1, 0xe5, 0x69, 0x78,
    0x38, 0x57, 0xba, 0xf3, 0x68, 0x14, 0x20, 0xf0, 0x6f, 0xe2, 0xb8, 0x93, 0x58, 0xa7, 0xa5, 0x31,
];
/// EIP-712 type string for Kernel v0.3.1 EIP-1271 wrapper.
pub const KERNEL_TYPE_SIGNATURE: &str = "Kernel(bytes32 hash)";
/// Precomputed `keccak256("Kernel(bytes32 hash)")`.
pub const KERNEL_TYPEHASH: Word = [
    0x15, 0x47, 0x32, 0x1c, 0x37, 0x4a, 0xfd, 0xe8, 0xa5, 0x91, 0xd9, 0x72, 0xa0, 0x84, 0xb0, 0x71,
    0xc5, 0x94, 0xc2, 0x75, 0xe3, 0x67, 0x24, 0x93, 0x1f, 0xf9, 0x6c, 0x25, 0xf2, 0x99, 0x9c, 0x83,
];

/// Zero `bytes32` builder code (unattributed order).
pub const ZERO_BUILDER: [u8; 32] = [0u8; 32];

/// Predict.fun target network.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PredictNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl PredictNetwork {
    pub fn chain_id(self) -> u64 {
        match self {
            Self::Mainnet => BSC_MAINNET_CHAIN_ID,
            Self::Testnet => BSC_TESTNET_CHAIN_ID,
        }
    }

    pub fn exchange_address(self) -> [u8; 20] {
        match self {
            Self::Mainnet => EXCHANGE_MAINNET,
            Self::Testnet => EXCHANGE_TESTNET,
        }
    }

    pub fn position_address(self) -> [u8; 20] {
        match self {
            Self::Mainnet => POSITION_MAINNET,
            Self::Testnet => POSITION_TESTNET,
        }
    }

    pub fn usdt_address(self) -> [u8; 20] {
        match self {
            Self::Mainnet => USDT_MAINNET,
            Self::Testnet => USDT_TESTNET,
        }
    }

    pub fn default_rest_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_REST_URL,
            Self::Testnet => TESTNET_REST_URL,
        }
    }

    pub fn default_ws_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_WS_URL,
            Self::Testnet => TESTNET_WS_URL,
        }
    }

    /// Mainnet requires `x-api-key`; Testnet is public and must omit it.
    pub fn uses_api_key(self) -> bool {
        matches!(self, Self::Mainnet)
    }
}

/// Predict.fun wallet signing mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PredictWalletType {
    /// Standard EOA: 65-byte ECDSA `r || s || v` (`v ∈ {27, 28}`).
    #[default]
    Eoa,
    /// Predict Account (ZeroDev Kernel v0.3.1 EIP-1271): 86-byte
    /// `0x01 || ECDSA_VALIDATOR(20B) || sig65`.
    PredictAccount,
}

/// Wire order side (`0 = BUY`, `1 = SELL`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PredictOrderSide {
    Buy = 0,
    Sell = 1,
}

impl PredictOrderSide {
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Predict.fun V2 `timeInForce` values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PredictTimeInForce {
    #[serde(rename = "GTD")]
    Gtd,
    #[serde(rename = "IOC")]
    Ioc,
    #[serde(rename = "FOK")]
    Fok,
}

/// Predict.fun V2 `selfTradePrevention` values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum SelfTradePrevention {
    #[default]
    #[serde(rename = "CANCEL_MAKER")]
    CancelMaker,
    #[serde(rename = "CANCEL_TAKER")]
    CancelTaker,
    #[serde(rename = "CANCEL_BOTH")]
    CancelBoth,
}

/// Predict.fun V2 `reservedBalancePolicy` (IOC/FOK only).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReservedBalancePolicy {
    #[serde(rename = "REJECT_MARKET_ORDER")]
    RejectMarketOrder,
    #[serde(rename = "SKIP_RESERVED_BALANCE_CHECKS")]
    SkipReservedBalanceChecks,
}

/// Unsigned `PREDICT` protocol V2 order fields (exact 8-field EIP-712 struct).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnsignedPredictOrder {
    pub salt: u128,
    pub maker: [u8; 20],
    /// Full 256-bit big-endian `positionId`.
    pub position_id: Word,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub side: PredictOrderSide,
    pub expiration: u64,
    pub builder: Word,
}

/// Signed order ready to embed in `POST /v2/orders`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedPredictOrder {
    pub order_hash: Word,
    pub order_hash_hex: String,
    pub signature: Vec<u8>,
    pub signature_hex: String,
    pub wire: WirePredictOrder,
}

/// Exact JSON `"order"` object inside `POST /v2/orders` (typed `Serialize`,
/// zero `serde_json::Value`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WirePredictOrder {
    pub salt: String,
    pub maker: String,
    pub position_id: String,
    pub maker_amount: String,
    pub taker_amount: String,
    pub side: u8,
    pub expiration: u64,
    pub signature: String,
    /// Omitted when signing `ZERO_BUILDER` per Predict V2 `order-signing` spec.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub builder: Option<String>,
    pub hash: String,
}

/// Exact top-level JSON body for `POST /v2/orders`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOrderBody {
    pub order: WirePredictOrder,
    pub price: String,
    pub time_in_force: PredictTimeInForce,
    pub self_trade_prevention: SelfTradePrevention,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_post_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slippage_bps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_min_amount_out: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserved_balance_policy: Option<ReservedBalancePolicy>,
}

/// Precomputed signer for Predict.fun `PREDICT` protocol V2 orders and
/// `/v1/auth` messages.
#[derive(Clone)]
pub struct PredictSigner {
    signer: EvmLocalSigner,
    network: PredictNetwork,
    wallet_type: PredictWalletType,
    maker: [u8; 20],
    maker_checksum: String,
    signer_checksum: String,
    exchange_domain_separator: Word,
    kernel_domain_separator: Option<Word>,
}

impl fmt::Debug for PredictSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredictSigner")
            .field("network", &self.network)
            .field("wallet_type", &self.wallet_type)
            .field("maker", &self.maker_checksum)
            .field("signer", &self.signer_checksum)
            .finish_non_exhaustive()
    }
}

impl PredictSigner {
    /// Construct a signer and precompute all static EIP-712 domain separators.
    pub fn new(
        private_key_hex: &str,
        network: PredictNetwork,
        wallet_type: PredictWalletType,
        predict_account: Option<&str>,
    ) -> Result<Self, String> {
        let signer = EvmLocalSigner::from_private_key_hex(private_key_hex)
            .map_err(|err| err.to_string())?;
        let signer_addr = signer.address();
        let (maker, kernel_domain_separator) = match wallet_type {
            PredictWalletType::Eoa => {
                if let Some(acct) = predict_account.map(str::trim).filter(|s| !s.is_empty()) {
                    let parsed = parse_address(acct)?;
                    if parsed != signer_addr {
                        return Err(
                            "predict_account_address must be omitted or equal to signer when wallet_type is eoa"
                                .to_owned(),
                        );
                    }
                }
                (signer_addr, None)
            }
            PredictWalletType::PredictAccount => {
                let raw = predict_account
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        "predict_account_address is required when wallet_type is predict_account"
                            .to_owned()
                    })?;
                let account = parse_address(raw)?;
                let kernel_domain = Eip712Domain {
                    name: KERNEL_DOMAIN_NAME.to_owned(),
                    version: KERNEL_DOMAIN_VERSION.to_owned(),
                    chain_id: network.chain_id(),
                    verifying_contract: account,
                };
                (account, Some(kernel_domain.separator()))
            }
        };

        let exchange_domain = Eip712Domain {
            name: PREDICT_PROTOCOL_NAME.to_owned(),
            version: PREDICT_PROTOCOL_VERSION.to_owned(),
            chain_id: network.chain_id(),
            verifying_contract: network.exchange_address(),
        };
        let exchange_domain_separator = exchange_domain.separator();
        let maker_checksum = checksum_address(&maker);
        let signer_checksum = checksum_address(&signer_addr);

        Ok(Self {
            signer,
            network,
            wallet_type,
            maker,
            maker_checksum,
            signer_checksum,
            exchange_domain_separator,
            kernel_domain_separator,
        })
    }

    pub fn network(&self) -> PredictNetwork {
        self.network
    }

    pub fn wallet_type(&self) -> PredictWalletType {
        self.wallet_type
    }

    pub fn signer_address(&self) -> [u8; 20] {
        self.signer.address()
    }

    pub fn maker_address(&self) -> [u8; 20] {
        self.maker
    }

    pub fn maker_checksum(&self) -> &str {
        &self.maker_checksum
    }

    pub fn signer_checksum(&self) -> &str {
        &self.signer_checksum
    }

    pub fn exchange_domain_separator(&self) -> Word {
        self.exchange_domain_separator
    }

    pub fn kernel_domain_separator(&self) -> Option<Word> {
        self.kernel_domain_separator
    }

    #[inline]
    pub fn order_struct_hash(order: &UnsignedPredictOrder) -> Word {
        let fields = [
            uint_word(order.salt),
            address_word(&order.maker),
            order.position_id,
            uint_word(order.maker_amount),
            uint_word(order.taker_amount),
            uint_word(u128::from(order.side.as_u8())),
            uint_word(u128::from(order.expiration)),
            order.builder,
        ];
        struct_hash_with_type_hash(&ORDER_TYPEHASH, &fields)
    }

    #[inline]
    pub fn hash_order(&self, order: &UnsignedPredictOrder) -> Word {
        let struct_hash = Self::order_struct_hash(order);
        typed_data_digest(&self.exchange_domain_separator, &struct_hash)
    }

    pub fn sign_order_hash(&self, order_hash: &Word) -> Result<Vec<u8>, String> {
        match self.wallet_type {
            PredictWalletType::Eoa => {
                let sig = self
                    .signer
                    .sign_digest(order_hash)
                    .map_err(|err| err.to_string())?;
                Ok(sig.to_vec())
            }
            PredictWalletType::PredictAccount => self.sign_kernel_hash(order_hash),
        }
    }

    fn sign_kernel_hash(&self, hash: &Word) -> Result<Vec<u8>, String> {
        let kernel_sep = self
            .kernel_domain_separator
            .as_ref()
            .ok_or_else(|| "missing Kernel domain separator".to_owned())?;
        let kernel_struct = struct_hash_with_type_hash(&KERNEL_TYPEHASH, &[*hash]);
        let wrapped = typed_data_digest(kernel_sep, &kernel_struct);
        let personal = personal_message_digest(&wrapped);
        let sig65 = self
            .signer
            .sign_digest(&personal)
            .map_err(|err| err.to_string())?;
        let mut out = Vec::with_capacity(86);
        out.push(0x01);
        out.extend_from_slice(&ECDSA_VALIDATOR_ADDRESS);
        out.extend_from_slice(&sig65);
        Ok(out)
    }

    pub fn sign_auth_message(&self, message: &str) -> Result<String, String> {
        let msg_hash = personal_message_digest(message.as_bytes());
        let raw_sig = match self.wallet_type {
            PredictWalletType::Eoa => self
                .signer
                .sign_digest(&msg_hash)
                .map_err(|err| err.to_string())?
                .to_vec(),
            PredictWalletType::PredictAccount => self.sign_kernel_hash(&msg_hash)?,
        };
        Ok(encode_hex_prefixed(&raw_sig))
    }

    pub fn sign_order(
        &self,
        order: &UnsignedPredictOrder,
        position_id_str: &str,
        builder_hex: &str,
    ) -> Result<SignedPredictOrder, String> {
        if order.maker != self.maker_address() {
            return Err(format!(
                "unsigned Predict order maker {} does not match signer maker {}",
                encode_hex_prefixed(&order.maker),
                self.maker_checksum
            ));
        }
        let order_hash = self.hash_order(order);
        let signature = self.sign_order_hash(&order_hash)?;
        let order_hash_hex = encode_hex_prefixed(&order_hash);
        let signature_hex = encode_hex_prefixed(&signature);
        let wire = WirePredictOrder {
            salt: order.salt.to_string(),
            maker: self.maker_checksum.clone(),
            position_id: position_id_str.to_owned(),
            maker_amount: order.maker_amount.to_string(),
            taker_amount: order.taker_amount.to_string(),
            side: order.side.as_u8(),
            expiration: order.expiration,
            signature: signature_hex.clone(),
            builder: (order.builder != ZERO_BUILDER).then(|| builder_hex.to_owned()),
            hash: order_hash_hex.clone(),
        };
        Ok(SignedPredictOrder {
            order_hash,
            order_hash_hex,
            signature,
            signature_hex,
            wire,
        })
    }

    pub fn build_create_order_body(
        wire: WirePredictOrder,
        price_wei: u128,
        time_in_force: PredictTimeInForce,
        is_post_only: bool,
        self_trade_prevention: SelfTradePrevention,
    ) -> CreateOrderBody {
        match time_in_force {
            PredictTimeInForce::Gtd => CreateOrderBody {
                order: wire,
                price: price_wei.to_string(),
                time_in_force,
                self_trade_prevention,
                is_post_only: Some(is_post_only),
                slippage_bps: None,
                is_min_amount_out: None,
                reserved_balance_policy: None,
            },
            PredictTimeInForce::Ioc | PredictTimeInForce::Fok => CreateOrderBody {
                order: wire,
                price: price_wei.to_string(),
                time_in_force,
                self_trade_prevention,
                is_post_only: None,
                slippage_bps: Some(0),
                is_min_amount_out: Some(false),
                reserved_balance_policy: None,
            },
        }
    }
}

pub fn encode_hex_prefixed(bytes: &[u8]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("0x");
    for &b in bytes {
        out.push(LUT[(b >> 4) as usize] as char);
        out.push(LUT[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn parse_address(raw: &str) -> Result<[u8; 20], String> {
    let hex_str = raw
        .trim()
        .strip_prefix("0x")
        .or_else(|| raw.trim().strip_prefix("0X"))
        .ok_or_else(|| format!("invalid EVM address {raw:?}: missing 0x prefix"))?;
    if hex_str.len() != 40 {
        return Err(format!(
            "invalid EVM address {raw:?}: expected 40 hex chars, got {}",
            hex_str.len()
        ));
    }
    let mut out = [0u8; 20];
    hex::decode_to_slice(hex_str, &mut out)
        .map_err(|err| format!("invalid EVM address {raw:?}: {err}"))?;
    Ok(out)
}

pub fn parse_builder_code(raw: Option<&str>) -> Result<[u8; 32], String> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(ZERO_BUILDER);
    };
    let hex_str = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .ok_or_else(|| format!("invalid builder_code {raw:?}: missing 0x prefix"))?;
    if hex_str.len() != 64 {
        return Err(format!(
            "invalid builder_code {raw:?}: expected 64 hex chars, got {}",
            hex_str.len()
        ));
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex_str, &mut out)
        .map_err(|err| format!("invalid builder_code {raw:?}: {err}"))?;
    Ok(out)
}

pub fn parse_u256_decimal(raw: &str) -> Result<Word, String> {
    let s = raw.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid uint256 decimal {raw:?}"));
    }
    let mut limbs = [0u64; 4];
    for b in s.bytes() {
        let mut carry = u128::from(b - b'0');
        for limb in limbs.iter_mut().rev() {
            let acc = u128::from(*limb) * 10 + carry;
            *limb = acc as u64;
            carry = acc >> 64;
        }
        if carry != 0 {
            return Err(format!("uint256 decimal overflow: {raw:?}"));
        }
    }
    let mut out = [0u8; 32];
    for (i, limb) in limbs.iter().enumerate() {
        out[i * 8..(i + 1) * 8].copy_from_slice(&limb.to_be_bytes());
    }
    Ok(out)
}

pub fn checksum_address(address: &[u8; 20]) -> String {
    let lower = hex::encode(address);
    let hash = Keccak256::digest(lower.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (idx, ch) in lower.chars().enumerate() {
        if ch.is_ascii_alphabetic() {
            let nibble = if idx.is_multiple_of(2) {
                hash[idx / 2] >> 4
            } else {
                hash[idx / 2] & 0x0f
            };
            if nibble >= 8 {
                out.push(ch.to_ascii_uppercase());
            } else {
                out.push(ch);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::abi::keccak_signature;

    #[test]
    fn precomputed_typehashes_match_keccak() {
        assert_eq!(ORDER_TYPEHASH, keccak_signature(ORDER_TYPE_SIGNATURE));
        assert_eq!(KERNEL_TYPEHASH, keccak_signature(KERNEL_TYPE_SIGNATURE));
    }

    #[test]
    fn reference_struct_hash_matches_protocol_spec() {
        let order = UnsignedPredictOrder {
            salt: 123_456_789,
            maker: [0x11; 20],
            position_id: parse_u256_decimal("1000000000000000000").unwrap(),
            maker_amount: 4_000_000_000_000_000_000,
            taker_amount: 10_000_000_000_000_000_000,
            side: PredictOrderSide::Buy,
            expiration: 1_800_000_000,
            builder: ZERO_BUILDER,
        };
        let hash = PredictSigner::order_struct_hash(&order);
        assert_eq!(
            encode_hex_prefixed(&hash),
            "0x77e55d846aa0d0b7969e0e4cefa01c12ed49e77b421b5289c3c4326a15330473"
        );
    }

    #[test]
    fn parse_u256_handles_large_values_and_overflow() {
        assert_eq!(parse_u256_decimal("0").unwrap(), [0u8; 32]);
        let max = "115792089237316195423570985008687907853269984665640564039457584007913129639935";
        assert_eq!(parse_u256_decimal(max).unwrap(), [0xffu8; 32]);
        let over = "115792089237316195423570985008687907853269984665640564039457584007913129639936";
        assert!(parse_u256_decimal(over).is_err());
        assert!(parse_u256_decimal("").is_err());
        assert!(parse_u256_decimal("-1").is_err());
    }

    #[test]
    fn create_order_body_respects_tif_field_omission_rules() {
        let dummy_wire = WirePredictOrder {
            salt: "1".into(),
            maker: checksum_address(&[0x11; 20]),
            position_id: "100".into(),
            maker_amount: "400".into(),
            taker_amount: "1000".into(),
            side: 0,
            expiration: 1_800_000_000,
            signature: "0x00".into(),
            builder: None,
            hash: encode_hex_prefixed(&[0u8; 32]),
        };

        let gtd = PredictSigner::build_create_order_body(
            dummy_wire.clone(),
            400_000_000_000_000_000,
            PredictTimeInForce::Gtd,
            true,
            SelfTradePrevention::CancelMaker,
        );
        let gtd_json = serde_json::to_string(&gtd).unwrap();
        assert!(gtd_json.contains("\"isPostOnly\":true"));
        assert!(!gtd_json.contains("\"builder\""));
        assert!(!gtd_json.contains("slippageBps"));
        assert!(!gtd_json.contains("isMinAmountOut"));
        assert!(!gtd_json.contains("reservedBalancePolicy"));

        let mut attributed = dummy_wire;
        attributed.builder = Some(encode_hex_prefixed(&[0x11; 32]));
        let ioc = PredictSigner::build_create_order_body(
            attributed,
            400_000_000_000_000_000,
            PredictTimeInForce::Ioc,
            false,
            SelfTradePrevention::CancelMaker,
        );
        let ioc_json = serde_json::to_string(&ioc).unwrap();
        assert!(!ioc_json.contains("isPostOnly"));
        assert!(ioc_json.contains("\"builder\":\"0x1111"));
        assert!(ioc_json.contains("\"slippageBps\":0"));
        assert!(ioc_json.contains("\"isMinAmountOut\":false"));
    }

    #[test]
    fn debug_redacts_private_key() {
        let key = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let signer =
            PredictSigner::new(key, PredictNetwork::Mainnet, PredictWalletType::Eoa, None).unwrap();
        let dbg = format!("{signer:?}");
        assert!(!dbg.contains("ac0974"));
        assert!(!dbg.contains("f2ff80"));
    }
}
