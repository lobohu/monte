//! Exact 1e18-wei fixed-point arithmetic and order validation for Predict.fun
//! (`PREDICT` protocol V2).
//!
//! Predict.fun represents prices, outcome shares, and USDT collateral in 18
//! decimals (`10^18` wei per whole unit). On-chain and API rules:
//! - `0 < price_wei < 10^18`
//! - GTD price must be an exact multiple of `10^(18 - decimalPrecision)`
//! - Quantity sizes on a `0.01`-share grid (`SHARE_LOT_UNITS = 100.0`,
//!   `10^16` wei per lot)
//! - GTD Bid requires exact `(price_wei * shares_wei) % 10^18 == 0`
//! - Bid minimum notional: `>= 1 USDT` (`10^18` wei)
//! - GTD Ask minimum quantity: `>= 1 share` (`10^18` wei)
//! - IOC / FOK Ask minimum quantity: `>= 0.01 share` (`10^16` wei)
//! - Expiration window for all TIFs: `[now + 120s, now + 30d]`

use super::signing::{PredictOrderSide, PredictTimeInForce};
use monte_core::Side;
use monte_execution::RejectReason;

/// 18-decimal wei scale (`10^18` wei = 1 USDT or 1 outcome share).
pub const WEI_SCALE: u128 = 1_000_000_000_000_000_000;
/// Share lot grid: 0.01 shares per lot (`100.0` lots per share).
pub const SHARE_LOT_UNITS: f64 = 100.0;
const SHARE_LOT_SCALE: u128 = 100;
/// Raw wei per 0.01-share lot (`10^16` wei).
pub const SHARE_LOT_WEI: u128 = WEI_SCALE / SHARE_LOT_SCALE;

/// Minimum Bid notional in wei (`1 USDT = 10^18 wei`).
pub const MIN_BID_NOTIONAL_WEI: u128 = WEI_SCALE;
/// Minimum GTD Ask size in wei (`1 share = 10^18 wei`).
pub const MIN_GTD_ASK_SHARES_WEI: u128 = WEI_SCALE;
/// Minimum IOC/FOK Ask size in wei (`0.01 share = 10^16 wei`).
pub const MIN_MARKET_ASK_SHARES_WEI: u128 = SHARE_LOT_WEI;

/// Unified live & simulated minimum quantity (1.0 share for resting GTD orders).
pub const MIN_ORDER_QUANTITY: f64 = 1.0;
/// Unified live & simulated minimum quote notional (1.0 USDT).
pub const MIN_ORDER_NOTIONAL: f64 = 1.0;

/// Minimum allowed order expiration delta from now (seconds).
pub const MIN_EXPIRATION_SECS: u64 = 120;
/// Maximum allowed order expiration delta from now (seconds, 30 days).
pub const MAX_EXPIRATION_SECS: u64 = 30 * 24 * 60 * 60;
/// Default GTD expiration delta (30d minus 5m margin for clock skew).
pub const DEFAULT_GTD_EXPIRATION_SECS: u64 = MAX_EXPIRATION_SECS - 300;
/// Default IOC/FOK expiration delta (5m, matching `predict-sdk`).
pub const DEFAULT_MARKET_EXPIRATION_SECS: u64 = 300;

const MAX_DECIMAL_PRECISION: u32 = 6;
const GRID_TOLERANCE: f64 = 1e-6;

/// Precomputed price quantization rules from `decimalPrecision` (`1..=6`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PredictPricePrecision {
    pub decimal_precision: u32,
    pub price_scale: u64,
    pub price_step_wei: u128,
    pub tick_size: f64,
}

impl PredictPricePrecision {
    pub fn from_decimal_precision(decimal_precision: u32) -> Result<Self, String> {
        if !(1..=MAX_DECIMAL_PRECISION).contains(&decimal_precision) {
            return Err(format!(
                "unsupported Predict decimalPrecision {decimal_precision}; expected 1..={MAX_DECIMAL_PRECISION}"
            ));
        }
        let price_scale = 10u64.pow(decimal_precision);
        let price_step_wei = 10u128.pow(18 - decimal_precision);
        let tick_size = 1.0 / (price_scale as f64);
        Ok(Self {
            decimal_precision,
            price_scale,
            price_step_wei,
            tick_size,
        })
    }

    pub fn from_tick_size(tick_size: f64) -> Result<Self, String> {
        if !tick_size.is_finite() || tick_size <= 0.0 || tick_size >= 1.0 {
            return Err(format!("invalid Predict tick_size {tick_size}"));
        }
        for p in 1..=MAX_DECIMAL_PRECISION {
            let candidate = Self::from_decimal_precision(p)?;
            if (candidate.tick_size - tick_size).abs() <= 1e-12 {
                return Ok(candidate);
            }
        }
        Err(format!(
            "unsupported Predict tick_size {tick_size}; expected 10^-p for p in 1..={MAX_DECIMAL_PRECISION}"
        ))
    }
}

/// Validated, exact 1e18-wei Predict order amounts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuantizedPredictOrder {
    pub side: PredictOrderSide,
    pub price_wei: u128,
    pub shares_wei: u128,
    pub notional_wei: u128,
    pub maker_amount: u128,
    pub taker_amount: u128,
}

pub fn quantize_order(
    side: Side,
    price: f64,
    quantity: f64,
    tif: PredictTimeInForce,
    precision: PredictPricePrecision,
) -> Result<QuantizedPredictOrder, RejectReason> {
    if !price.is_finite() || price <= 0.0 || price >= 1.0 {
        return Err(RejectReason::InvalidPrice(format!(
            "price {price} outside Predict (0, 1) bounds"
        )));
    }
    let scaled_price_f = price * (precision.price_scale as f64);
    let scaled_price_rounded = scaled_price_f.round();
    if (scaled_price_f - scaled_price_rounded).abs() > GRID_TOLERANCE {
        return Err(RejectReason::InvalidPrice(format!(
            "price {price} is not aligned to Predict tick {}",
            precision.tick_size
        )));
    }
    let scaled_price = scaled_price_rounded as u64;
    if scaled_price == 0 || scaled_price >= precision.price_scale {
        return Err(RejectReason::InvalidPrice(format!(
            "price {price} outside Predict (0, 1) tick bounds"
        )));
    }
    let price_wei = u128::from(scaled_price) * precision.price_step_wei;

    if !quantity.is_finite() || quantity <= 0.0 {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} must be positive"
        )));
    }
    let lots_f = quantity * SHARE_LOT_UNITS;
    let lots_rounded = lots_f.round();
    if (lots_f - lots_rounded).abs() > GRID_TOLERANCE || lots_rounded < 1.0 {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} is not aligned to Predict 0.01-share lot grid"
        )));
    }
    if lots_rounded > (u128::MAX / SHARE_LOT_WEI) as f64 {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} overflows 1e18 wei representation"
        )));
    }
    let lots = lots_rounded as u128;
    let shares_wei = lots
        .checked_mul(SHARE_LOT_WEI)
        .ok_or_else(|| RejectReason::InvalidSize(format!("quantity {quantity} overflow")))?;

    quantize_order_wei(side, price_wei, shares_wei, tif, precision)
}

pub fn quantize_order_wei(
    side: Side,
    price_wei: u128,
    shares_wei: u128,
    tif: PredictTimeInForce,
    precision: PredictPricePrecision,
) -> Result<QuantizedPredictOrder, RejectReason> {
    if price_wei == 0 || price_wei >= WEI_SCALE {
        return Err(RejectReason::InvalidPrice(format!(
            "price_wei {price_wei} outside (0, 1e18)"
        )));
    }
    if tif == PredictTimeInForce::Gtd && !price_wei.is_multiple_of(precision.price_step_wei) {
        return Err(RejectReason::InvalidPrice(format!(
            "price_wei {price_wei} is not a multiple of step {}",
            precision.price_step_wei
        )));
    }
    if shares_wei == 0 {
        return Err(RejectReason::InvalidSize(
            "shares_wei must be positive".to_owned(),
        ));
    }

    let notional_wei = match (side, tif) {
        (Side::Buy, PredictTimeInForce::Gtd) => mul_div_exact_u128(price_wei, shares_wei, WEI_SCALE)
            .ok_or_else(|| {
                RejectReason::InvalidOrder(format!(
                    "GTD Bid (price_wei={price_wei} * shares_wei={shares_wei}) is not an exact multiple of 1e18"
                ))
            })?,
        (Side::Buy, _) => mul_div_floor_u128(price_wei, shares_wei, WEI_SCALE).ok_or_else(|| {
            RejectReason::InvalidSize("order notional overflows u128".to_owned())
        })?,
        // For Sell orders, takerAmount is the minimum USDT demanded for makerAmount
        // shares: round UP so effective limit price (takerAmount / makerAmount) is
        // never worse than the requested limit price.
        (Side::Sell, _) => mul_div_ceil_u128(price_wei, shares_wei, WEI_SCALE).ok_or_else(|| {
            RejectReason::InvalidSize("order notional overflows u128".to_owned())
        })?,
    };

    match side {
        Side::Buy => {
            if notional_wei < MIN_BID_NOTIONAL_WEI {
                return Err(RejectReason::BelowMinimumValue(format!(
                    "Bid notional {:.6} USDT is below Predict 1.0 USDT minimum",
                    wei_to_f64(notional_wei)
                )));
            }
            Ok(QuantizedPredictOrder {
                side: PredictOrderSide::Buy,
                price_wei,
                shares_wei,
                notional_wei,
                maker_amount: notional_wei,
                taker_amount: shares_wei,
            })
        }
        Side::Sell => {
            let min_shares = match tif {
                PredictTimeInForce::Gtd => MIN_GTD_ASK_SHARES_WEI,
                PredictTimeInForce::Ioc | PredictTimeInForce::Fok => MIN_MARKET_ASK_SHARES_WEI,
            };
            if shares_wei < min_shares {
                return Err(RejectReason::InvalidSize(format!(
                    "Ask size {:.6} shares is below Predict {:.2}-share minimum for {tif:?}",
                    wei_to_f64(shares_wei),
                    wei_to_f64(min_shares)
                )));
            }
            if notional_wei == 0 {
                return Err(RejectReason::BelowMinimumValue(
                    "Ask quote notional rounds to zero wei".to_owned(),
                ));
            }
            Ok(QuantizedPredictOrder {
                side: PredictOrderSide::Sell,
                price_wei,
                shares_wei,
                notional_wei,
                maker_amount: shares_wei,
                taker_amount: notional_wei,
            })
        }
    }
}

pub fn validate_expiration(now_secs: u64, expiration_secs: u64) -> Result<(), RejectReason> {
    let min_exp = now_secs.saturating_add(MIN_EXPIRATION_SECS);
    let max_exp = now_secs.saturating_add(MAX_EXPIRATION_SECS);
    if expiration_secs < min_exp || expiration_secs > max_exp {
        return Err(RejectReason::InvalidOrder(format!(
            "expiration {expiration_secs} outside Predict [{min_exp}, {max_exp}] window"
        )));
    }
    Ok(())
}

#[inline]
pub fn wei_to_f64(wei: u128) -> f64 {
    (wei as f64) / (WEI_SCALE as f64)
}

pub fn parse_wei_u128(raw: &str) -> Result<u128, String> {
    let s = raw.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid Predict wei string {raw:?}"));
    }
    s.parse::<u128>()
        .map_err(|err| format!("invalid Predict wei string {raw:?}: {err}"))
}

pub fn wei_str_to_f64(raw: &str) -> Result<f64, String> {
    Ok(wei_to_f64(parse_wei_u128(raw)?))
}

/// Exact 256-bit product `(hi, lo)` of two `u128` values (`hi * 2^128 + lo`).
#[inline]
fn mul_u128_wide(a: u128, b: u128) -> (u128, u128) {
    const MASK64: u128 = 0xFFFF_FFFF_FFFF_FFFF;
    let a_lo = a & MASK64;
    let a_hi = a >> 64;
    let b_lo = b & MASK64;
    let b_hi = b >> 64;

    let ll = a_lo * b_lo;
    let lh = a_lo * b_hi;
    let hl = a_hi * b_lo;
    let hh = a_hi * b_hi;

    let mid = (ll >> 64) + (lh & MASK64) + (hl & MASK64);
    let lo = (ll & MASK64) | (mid << 64);
    let hi = hh + (lh >> 64) + (hl >> 64) + (mid >> 64);
    (hi, lo)
}

/// Exact 256-by-128 division returning `(quotient, remainder)` when the quotient
/// fits in `u128` (i.e. `d != 0` and `hi < d`).
#[inline]
fn div_rem_u256_by_u128(hi: u128, lo: u128, d: u128) -> Option<(u128, u128)> {
    if d == 0 || hi >= d {
        return None;
    }
    if hi == 0 {
        return Some((lo / d, lo % d));
    }
    let mut rem = hi;
    let mut quot = 0u128;
    for i in (0..128).rev() {
        let bit = (lo >> i) & 1;
        let overflow = (rem >> 127) != 0;
        rem = (rem << 1) | bit;
        if overflow || rem >= d {
            rem = rem.wrapping_sub(d);
            quot |= 1u128 << i;
        }
    }
    Some((quot, rem))
}

pub fn mul_div_exact_u128(a: u128, b: u128, d: u128) -> Option<u128> {
    let (hi, lo) = mul_u128_wide(a, b);
    let (q, r) = div_rem_u256_by_u128(hi, lo, d)?;
    (r == 0).then_some(q)
}

pub fn mul_div_floor_u128(a: u128, b: u128, d: u128) -> Option<u128> {
    let (hi, lo) = mul_u128_wide(a, b);
    div_rem_u256_by_u128(hi, lo, d).map(|(q, _)| q)
}

pub fn mul_div_ceil_u128(a: u128, b: u128, d: u128) -> Option<u128> {
    let (hi, lo) = mul_u128_wide(a, b);
    let (q, r) = div_rem_u256_by_u128(hi, lo, d)?;
    if r == 0 {
        Some(q)
    } else {
        q.checked_add(1)
    }
}

pub fn mul_div_round_u128(a: u128, b: u128, d: u128) -> Option<u128> {
    let (hi, lo) = mul_u128_wide(a, b);
    let (q, r) = div_rem_u256_by_u128(hi, lo, d)?;
    let half = d / 2;
    let round_up = if d.is_multiple_of(2) {
        r >= half
    } else {
        r > half
    };
    if round_up {
        q.checked_add(1)
    } else {
        Some(q)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantizes_valid_buy_and_sell_orders() {
        let p2 = PredictPricePrecision::from_decimal_precision(2).unwrap();
        let buy = quantize_order(Side::Buy, 0.42, 10.0, PredictTimeInForce::Gtd, p2).unwrap();
        assert_eq!(buy.price_wei, 420_000_000_000_000_000);
        assert_eq!(buy.shares_wei, 10_000_000_000_000_000_000);
        assert_eq!(buy.maker_amount, 4_200_000_000_000_000_000);
        assert_eq!(buy.taker_amount, 10_000_000_000_000_000_000);

        let sell = quantize_order(Side::Sell, 0.58, 12.34, PredictTimeInForce::Gtd, p2).unwrap();
        assert_eq!(sell.maker_amount, 12_340_000_000_000_000_000);
        assert_eq!(sell.taker_amount, 7_157_200_000_000_000_000);
    }

    #[test]
    fn classifies_local_reject_reasons() {
        let p2 = PredictPricePrecision::from_decimal_precision(2).unwrap();
        assert!(matches!(
            quantize_order(Side::Buy, 0.0, 10.0, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_order(Side::Buy, 1.0, 10.0, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_order(Side::Buy, 0.425, 10.0, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_order(Side::Buy, 0.42, 10.005, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            quantize_order(Side::Buy, 0.42, 2.0, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::BelowMinimumValue(_))
        ));
        assert!(matches!(
            quantize_order(Side::Sell, 0.50, 0.99, PredictTimeInForce::Gtd, p2),
            Err(RejectReason::InvalidSize(_))
        ));
        let ioc_sell =
            quantize_order(Side::Sell, 0.50, 0.01, PredictTimeInForce::Ioc, p2).unwrap();
        assert_eq!(ioc_sell.maker_amount, 10_000_000_000_000_000);
        assert_eq!(ioc_sell.taker_amount, 5_000_000_000_000_000);
    }

    #[test]
    fn gtd_bid_requires_exact_wei_divisibility() {
        let p2 = PredictPricePrecision::from_decimal_precision(2).unwrap();
        assert!(matches!(
            quantize_order_wei(
                Side::Buy,
                330_000_000_000_000_000,
                10_000_000_000_000_000_001,
                PredictTimeInForce::Gtd,
                p2,
            ),
            Err(RejectReason::InvalidOrder(_))
        ));
    }

    #[test]
    fn large_share_quantities_do_not_overflow() {
        let p4 = PredictPricePrecision::from_decimal_precision(4).unwrap();
        let q = quantize_order(Side::Buy, 0.5432, 1_000_000.0, PredictTimeInForce::Gtd, p4).unwrap();
        assert_eq!(q.notional_wei, 543_200 * WEI_SCALE);
    }

    #[test]
    fn wide_mul_div_handles_coprime_large_values_and_overflow_bounds() {
        // Coprime inputs where intermediate a * b > u128::MAX and a < d
        // (previously failed in the old fallback path even though true result fits u128).
        let a = WEI_SCALE - 1;
        let b = 10_000_000_000_000_000_000_001u128; // > 10^22, coprime with 10^18
        let floor = mul_div_floor_u128(a, b, WEI_SCALE).unwrap();
        let ceil = mul_div_ceil_u128(a, b, WEI_SCALE).unwrap();
        // (10^18 - 1) * (10^22 + 1) / 10^18 = 10^22 - 10^4 + (10^18 - 1)/10^18
        assert_eq!(floor, b - 10_001);
        assert_eq!(ceil, b - 10_000);
        assert_eq!(mul_div_exact_u128(a, b, WEI_SCALE), None);

        // Division by zero and true u128 quotient overflow return None.
        assert_eq!(mul_div_floor_u128(10, 20, 0), None);
        assert_eq!(mul_div_ceil_u128(10, 20, 0), None);
        assert_eq!(mul_div_floor_u128(u128::MAX, u128::MAX, 1), None);
        assert_eq!(mul_div_ceil_u128(u128::MAX, 2, 2), Some(u128::MAX));
        assert_eq!(mul_div_ceil_u128(u128::MAX, 3, 2), None);
        // Round-to-nearest checks.
        assert_eq!(mul_div_round_u128(1, 3, 2), Some(2));
        assert_eq!(mul_div_round_u128(1, 1, 3), Some(0));
        assert_eq!(mul_div_round_u128(2, 1, 3), Some(1));
    }

    #[test]
    fn sell_rounds_taker_amount_up_while_ioc_buy_rounds_maker_amount_down() {
        let p2 = PredictPricePrecision::from_decimal_precision(2).unwrap();
        // price = 0.33, shares = 10 + 1e-18 wei -> exact product = 3.3 + 3.3e-19
        let shares = 10 * WEI_SCALE + 1;
        let price = 330_000_000_000_000_000u128;
        let sell = quantize_order_wei(Side::Sell, price, shares, PredictTimeInForce::Gtd, p2).unwrap();
        assert_eq!(sell.taker_amount, 3_300_000_000_000_000_001);
        let ioc_buy =
            quantize_order_wei(Side::Buy, price, shares, PredictTimeInForce::Ioc, p2).unwrap();
        assert_eq!(ioc_buy.maker_amount, 3_300_000_000_000_000_000);
    }

    #[test]
    fn rejects_nan_inf_negative_and_boundary_inputs() {
        let p2 = PredictPricePrecision::from_decimal_precision(2).unwrap();
        for bad_price in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.5, 0.0, 1.0, 1.5] {
            assert!(matches!(
                quantize_order(Side::Buy, bad_price, 10.0, PredictTimeInForce::Gtd, p2),
                Err(RejectReason::InvalidPrice(_))
            ));
        }
        for bad_qty in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0, 0.005, 1e30] {
            assert!(matches!(
                quantize_order(Side::Buy, 0.50, bad_qty, PredictTimeInForce::Gtd, p2),
                Err(RejectReason::InvalidSize(_))
            ));
        }
        assert!(PredictPricePrecision::from_decimal_precision(0).is_err());
        assert!(PredictPricePrecision::from_decimal_precision(7).is_err());
        assert!(PredictPricePrecision::from_tick_size(f64::NAN).is_err());
        assert!(PredictPricePrecision::from_tick_size(0.05).is_err());
        assert!(validate_expiration(1_000, 1_119).is_err());
        assert!(validate_expiration(1_000, 1_120).is_ok());
        assert!(validate_expiration(1_000, 1_000 + MAX_EXPIRATION_SECS).is_ok());
        assert!(validate_expiration(1_000, 1_000 + MAX_EXPIRATION_SECS + 1).is_err());
        assert!(parse_wei_u128("").is_err());
        assert!(parse_wei_u128("-1").is_err());
        assert!(parse_wei_u128("12a").is_err());
        // Low-price sell >= 1.0 share is valid even when notional < 1.0 USDT.
        let low_sell = quantize_order(Side::Sell, 0.10, 2.0, PredictTimeInForce::Gtd, p2).unwrap();
        assert_eq!(low_sell.maker_amount, 2 * WEI_SCALE);
        assert_eq!(low_sell.taker_amount, 200_000_000_000_000_000);
    }
}
