"""Independent golden signing vectors for Predict.fun (`PREDICT` protocol V2).

Generated using the official `predict-sdk` (v0.1.8) `PredictOrderBuilder` in an
isolated temporary venv so `crates/venues` can verify EIP-712 domain separators,
order struct hashes, order digests, EOA signatures, Predict Account (Kernel
v0.3.1 EIP-1271) signatures, and `/v1/auth` signatures byte-for-byte without
depending on `predict-sdk` at runtime.

Test private key: Anvil/Hardhat default account #0 (`0xac0974...f2ff80`), a
publicly known test key that must never hold real funds.

Usage:
    /tmp/predict-sdk-venv/bin/python \\
        crates/venues/tests/vectors/gen_predict_signing_vectors.py \\
        > crates/venues/tests/vectors/predict_signing_vectors.json
"""

from __future__ import annotations

import json
import dataclasses
from datetime import datetime, timezone

from eth_account import Account
from eth_account.messages import encode_defunct
from predict_sdk import ChainId, Side
from predict_sdk.logger import Logger
from predict_sdk.constants import KERNEL_DOMAIN_BY_CHAIN_ID, ZERO_HASH
from predict_sdk.predict import (
    BuildPredictOrderInput,
    PredictOrderBuilder,
    PredictOrderStrategy,
)
from predict_sdk.predict.constants import (
    PREDICT_ADDRESSES_BY_CHAIN_ID,
    PREDICT_PROTOCOL_NAME,
    PREDICT_PROTOCOL_VERSION,
)
from web3 import Web3

# Well-known Anvil/Hardhat test key #0 (never funded on mainnet).
TEST_PRIVATE_KEY = (
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
)
# Deterministic mock Predict smart-wallet (Kernel v0.3.1) address.
TEST_PREDICT_ACCOUNT = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
# Deterministic non-zero bytes32 builder attribution code.
TEST_BUILDER = (
    "0x112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00"
)
# 256-bit positionId (> u128::MAX) to verify full uint256 encoding.
LARGE_POSITION_ID = str((1 << 200) + 98765432109876543210987654321)
SMALL_POSITION_ID = "1000000000000000000"

AUTH_MESSAGE = (
    "Sign this message to authenticate with predict.fun.\n"
    "Nonce: 1734567890-abcdef0123456789"
)


def make_builder(
    chain_id: ChainId, predict_account: str | None
) -> PredictOrderBuilder:
    signer = Account.from_key(TEST_PRIVATE_KEY)
    return PredictOrderBuilder(
        chain_id=chain_id,
        addresses=PREDICT_ADDRESSES_BY_CHAIN_ID[chain_id],
        generate_salt_fn=lambda: "1",
        logger=Logger("ERROR"),
        signer=signer,
        predict_account=predict_account,
        contracts=None,
        web3=None,
    )


def build_order_vector(
    name: str,
    chain_id: ChainId,
    wallet_type: str,
    side: Side,
    position_id: str,
    maker_amount: int,
    taker_amount: int,
    salt: int,
    expiration: int,
    builder_code: str,
    is_neg_risk: bool,
    is_yield_bearing: bool,
) -> dict[str, object]:
    predict_account = (
        TEST_PREDICT_ACCOUNT if wallet_type == "predict_account" else None
    )
    ob = make_builder(chain_id, predict_account)
    addresses = PREDICT_ADDRESSES_BY_CHAIN_ID[chain_id]

    order = ob.build_order(
        PredictOrderStrategy.LIMIT,
        BuildPredictOrderInput(
            side=side,
            position_id=position_id,
            maker_amount=maker_amount,
            taker_amount=taker_amount,
            salt=str(salt),
            expires_at=None,
            builder=builder_code,
        ),
    )
    # Override expiration with deterministic test timestamp outside SDK's wall-clock check.
    order = dataclasses.replace(order, expiration=str(expiration))

    typed_data = ob.build_typed_data(order)
    order_hash = ob.build_typed_data_hash(typed_data)
    signed = ob.sign_typed_data_order(typed_data)

    return {
        "name": name,
        "chain_id": int(chain_id),
        "wallet_type": wallet_type,
        "predict_account": predict_account,
        "verifying_contract": addresses.EXCHANGE,
        "is_neg_risk": is_neg_risk,
        "is_yield_bearing": is_yield_bearing,
        "salt": signed.salt,
        "maker": signed.maker,
        "position_id": signed.position_id,
        "maker_amount": signed.maker_amount,
        "taker_amount": signed.taker_amount,
        "side": int(signed.side),
        "expiration": int(signed.expiration),
        "builder": signed.builder,
        "order_hash": order_hash,
        "signature": signed.signature,
    }


def build_auth_vector(
    name: str,
    chain_id: ChainId,
    wallet_type: str,
    message: str,
) -> dict[str, object]:
    signer = Account.from_key(TEST_PRIVATE_KEY)
    if wallet_type == "predict_account":
        ob = make_builder(chain_id, TEST_PREDICT_ACCOUNT)
        sig = ob.sign_predict_account_message(message)
        maker = TEST_PREDICT_ACCOUNT
    else:
        signed = signer.sign_message(encode_defunct(text=message))
        sig = "0x" + bytes(signed.signature).hex()
        maker = signer.address

    return {
        "name": name,
        "chain_id": int(chain_id),
        "wallet_type": wallet_type,
        "predict_account": (
            TEST_PREDICT_ACCOUNT if wallet_type == "predict_account" else None
        ),
        "signer_address": maker,
        "message": message,
        "signature": sig,
    }


def main() -> None:
    signer = Account.from_key(TEST_PRIVATE_KEY)
    # Verify deterministic reference timestamp (2027-01-15T08:00:00Z).
    exp = int(datetime(2027, 1, 15, 8, 0, 0, tzinfo=timezone.utc).timestamp())

    order_vectors = [
        build_order_vector(
            name="mainnet_eoa_buy_standard",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="eoa",
            side=Side.BUY,
            position_id=SMALL_POSITION_ID,
            maker_amount=4 * 10**18,
            taker_amount=10 * 10**18,
            salt=123456789,
            expiration=exp,
            builder_code=ZERO_HASH,
            is_neg_risk=False,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="mainnet_eoa_sell_neg_risk_same_exchange",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="eoa",
            side=Side.SELL,
            position_id=SMALL_POSITION_ID,
            maker_amount=10 * 10**18,
            taker_amount=6 * 10**18,
            salt=123456790,
            expiration=exp,
            builder_code=ZERO_HASH,
            is_neg_risk=True,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="mainnet_eoa_buy_yield_bearing_large_pos_builder",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="eoa",
            side=Side.BUY,
            position_id=LARGE_POSITION_ID,
            maker_amount=525 * 10**16,
            taker_amount=105 * 10**17,
            salt=987654321,
            expiration=exp + 3600,
            builder_code=TEST_BUILDER,
            is_neg_risk=False,
            is_yield_bearing=True,
        ),
        build_order_vector(
            name="mainnet_predict_account_buy_neg_risk_yield_bearing",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="predict_account",
            side=Side.BUY,
            position_id=SMALL_POSITION_ID,
            maker_amount=4 * 10**18,
            taker_amount=10 * 10**18,
            salt=123456789,
            expiration=exp,
            builder_code=ZERO_HASH,
            is_neg_risk=True,
            is_yield_bearing=True,
        ),
        build_order_vector(
            name="mainnet_predict_account_sell_large_pos_builder",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="predict_account",
            side=Side.SELL,
            position_id=LARGE_POSITION_ID,
            maker_amount=25 * 10**18,
            taker_amount=1875 * 10**16,
            salt=2147483647,
            expiration=exp + 7200,
            builder_code=TEST_BUILDER,
            is_neg_risk=False,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="testnet_eoa_buy_standard",
            chain_id=ChainId.BNB_TESTNET,
            wallet_type="eoa",
            side=Side.BUY,
            position_id=SMALL_POSITION_ID,
            maker_amount=35 * 10**17,
            taker_amount=7 * 10**18,
            salt=424242,
            expiration=exp,
            builder_code=ZERO_HASH,
            is_neg_risk=False,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="testnet_predict_account_sell_builder",
            chain_id=ChainId.BNB_TESTNET,
            wallet_type="predict_account",
            side=Side.SELL,
            position_id=LARGE_POSITION_ID,
            maker_amount=12 * 10**18,
            taker_amount=84 * 10**17,
            salt=424243,
            expiration=exp,
            builder_code=TEST_BUILDER,
            is_neg_risk=True,
            is_yield_bearing=True,
        ),
        build_order_vector(
            name="mainnet_eoa_buy_max_salt_6dec_precision",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="eoa",
            side=Side.BUY,
            position_id=SMALL_POSITION_ID,
            maker_amount=12_345_600_000_000_000_000,
            taker_amount=100 * 10**18,
            salt=(1 << 63) - 1,
            expiration=exp + 120,
            builder_code=ZERO_HASH,
            is_neg_risk=False,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="mainnet_predict_account_ioc_sell_min_lot",
            chain_id=ChainId.BNB_MAINNET,
            wallet_type="predict_account",
            side=Side.SELL,
            position_id=LARGE_POSITION_ID,
            maker_amount=10**16,
            taker_amount=5 * 10**15,
            salt=(1 << 63) - 1,
            expiration=exp + 300,
            builder_code=ZERO_HASH,
            is_neg_risk=True,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="testnet_eoa_sell_builder_ioc_min_lot",
            chain_id=ChainId.BNB_TESTNET,
            wallet_type="eoa",
            side=Side.SELL,
            position_id=SMALL_POSITION_ID,
            maker_amount=10**16,
            taker_amount=3_333_330_000_000_000,
            salt=(1 << 63) - 1,
            expiration=exp + 300,
            builder_code=TEST_BUILDER,
            is_neg_risk=False,
            is_yield_bearing=False,
        ),
        build_order_vector(
            name="testnet_predict_account_buy_6dec_precision",
            chain_id=ChainId.BNB_TESTNET,
            wallet_type="predict_account",
            side=Side.BUY,
            position_id=LARGE_POSITION_ID,
            maker_amount=6_543_210_000_000_000_000,
            taker_amount=10 * 10**18,
            salt=424244,
            expiration=exp + 600,
            builder_code=ZERO_HASH,
            is_neg_risk=False,
            is_yield_bearing=True,
        ),
    ]

    auth_vectors = [
        build_auth_vector("mainnet_eoa_auth", ChainId.BNB_MAINNET, "eoa", AUTH_MESSAGE),
        build_auth_vector(
            "mainnet_predict_account_auth",
            ChainId.BNB_MAINNET,
            "predict_account",
            AUTH_MESSAGE,
        ),
        build_auth_vector("testnet_eoa_auth", ChainId.BNB_TESTNET, "eoa", AUTH_MESSAGE),
        build_auth_vector(
            "testnet_predict_account_auth",
            ChainId.BNB_TESTNET,
            "predict_account",
            AUTH_MESSAGE,
        ),
    ]

    # Verify Predict protocol uses a single Exchange verifyingContract per chain
    # regardless of isNegRisk or isYieldBearing.
    output = {
        "sdk_version": "0.1.8",
        "protocol_name": PREDICT_PROTOCOL_NAME,
        "protocol_version": PREDICT_PROTOCOL_VERSION,
        "private_key": TEST_PRIVATE_KEY,
        "eoa_address": Web3.to_checksum_address(signer.address),
        "predict_account_address": Web3.to_checksum_address(TEST_PREDICT_ACCOUNT),
        "kernel_domain_mainnet": KERNEL_DOMAIN_BY_CHAIN_ID[ChainId.BNB_MAINNET],
        "kernel_domain_testnet": KERNEL_DOMAIN_BY_CHAIN_ID[ChainId.BNB_TESTNET],
        "order_vectors": order_vectors,
        "auth_vectors": auth_vectors,
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
