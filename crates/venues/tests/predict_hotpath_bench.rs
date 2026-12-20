//! Release microbenchmark for Predict.fun local prepare/encode/sign hot path
//! (`action_enqueue_ts -> send_start_ts`):
//!
//!   cargo test --release -p monte-venues --test predict_hotpath_bench -- --ignored --nocapture
//!   valgrind --tool=callgrind <binary> predict_hotpath_bench_callgrind --ignored --exact

use monte_core::Side;
use monte_venues::predict::signing::{
    PredictNetwork, PredictSigner, PredictTimeInForce, PredictWalletType, SelfTradePrevention,
    UnsignedPredictOrder, ZERO_BUILDER, encode_hex_prefixed, parse_u256_decimal,
};
use monte_venues::predict::units::{PredictPricePrecision, quantize_order};
use serde::Serialize;
use std::hint::black_box;
use std::time::Instant;

const TEST_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const TEST_ACCOUNT: &str = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
const TEST_POS_ID: &str = "1000000000000000000";

#[derive(Serialize)]
struct CancelBenchBody<'a> {
    ids: [&'a str; 1],
}

fn run_submit_once(
    signer: &PredictSigner,
    pos_word: [u8; 32],
    builder_hex: &str,
    precision: PredictPricePrecision,
    salt: u128,
) -> usize {
    let q = quantize_order(Side::Buy, 0.42, 10.0, PredictTimeInForce::Gtd, precision).unwrap();
    let unsigned = UnsignedPredictOrder {
        salt,
        maker: signer.maker_address(),
        position_id: pos_word,
        maker_amount: q.maker_amount,
        taker_amount: q.taker_amount,
        side: q.side,
        expiration: 1_800_000_000,
        builder: ZERO_BUILDER,
    };
    let signed = signer.sign_order(&unsigned, TEST_POS_ID, builder_hex).unwrap();
    let body = PredictSigner::build_create_order_body(
        signed.wire,
        q.price_wei,
        PredictTimeInForce::Gtd,
        true,
        SelfTradePrevention::CancelMaker,
    );
    let json = serde_json::to_string(&body).unwrap();
    black_box(json.len())
}

#[test]
#[ignore = "manual release hot-path benchmark"]
fn predict_hotpath_bench_wall_clock() {
    let eoa = PredictSigner::new(TEST_KEY, PredictNetwork::Mainnet, PredictWalletType::Eoa, None)
        .unwrap();
    let kernel = PredictSigner::new(
        TEST_KEY,
        PredictNetwork::Mainnet,
        PredictWalletType::PredictAccount,
        Some(TEST_ACCOUNT),
    )
    .unwrap();
    let pos_word = parse_u256_decimal(TEST_POS_ID).unwrap();
    let builder_hex = encode_hex_prefixed(&ZERO_BUILDER);
    let precision = PredictPricePrecision::from_decimal_precision(2).unwrap();

    // Warmup
    for i in 1..=200u128 {
        black_box(run_submit_once(&eoa, pos_word, &builder_hex, precision, i));
        black_box(run_submit_once(&kernel, pos_word, &builder_hex, precision, i));
    }

    let n = 10_000u128;
    let t0 = Instant::now();
    let mut acc = 0usize;
    for i in 1..=n {
        acc += run_submit_once(&eoa, pos_word, &builder_hex, precision, i);
    }
    let eoa_us = t0.elapsed().as_secs_f64() * 1e6 / (n as f64);

    let t1 = Instant::now();
    for i in 1..=n {
        acc += run_submit_once(&kernel, pos_word, &builder_hex, precision, i);
    }
    let kernel_us = t1.elapsed().as_secs_f64() * 1e6 / (n as f64);

    let cancel_n = 100_000u64;
    let t2 = Instant::now();
    for _ in 0..cancel_n {
        let json = serde_json::to_string(&CancelBenchBody { ids: ["5330286001"] }).unwrap();
        acc += black_box(json.len());
    }
    let cancel_us = t2.elapsed().as_secs_f64() * 1e6 / (cancel_n as f64);

    println!(
        "PREDICT_BENCH eoa_submit_us={eoa_us:.2} kernel_submit_us={kernel_us:.2} cancel_encode_us={cancel_us:.3} sink={acc}"
    );
}

#[test]
#[ignore = "callgrind instruction-count profile target"]
fn predict_hotpath_bench_callgrind() {
    let eoa = PredictSigner::new(TEST_KEY, PredictNetwork::Mainnet, PredictWalletType::Eoa, None)
        .unwrap();
    let kernel = PredictSigner::new(
        TEST_KEY,
        PredictNetwork::Mainnet,
        PredictWalletType::PredictAccount,
        Some(TEST_ACCOUNT),
    )
    .unwrap();
    let pos_word = parse_u256_decimal(TEST_POS_ID).unwrap();
    let builder_hex = encode_hex_prefixed(&ZERO_BUILDER);
    let precision = PredictPricePrecision::from_decimal_precision(2).unwrap();

    let mut acc = 0usize;
    for i in 1..=1_000u128 {
        acc += run_submit_once(&eoa, pos_word, &builder_hex, precision, i);
        acc += run_submit_once(&kernel, pos_word, &builder_hex, precision, i);
        let json = serde_json::to_string(&CancelBenchBody { ids: ["5330286001"] }).unwrap();
        acc += black_box(json.len());
    }
    black_box(acc);
}
