"""Predict.fun CLOB signal sampling tests on recorded live mainnet data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.fit_signals import PriceForNotionalFitSignal
from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
)
from monte.signals import BookField, Microprice, Midpoint
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

BTC_INSTRUMENT = "PREDICT.BTC-UPDOWN-5M-1797694200_UP_F5EC945B"
ETH_INSTRUMENT = "PREDICT.ETH-UPDOWN-5M-1797694200_UP_2BAA59DB"
START_NS = 1797694337000000000
# Strictly after the synthetic minute book snapshot written ~60s after start.
POST_MINUTE_SEED_NS = 1797694400000000000
END_NS = 1797694411919807018


def _sample_clock(
    instrument: str,
    start_ns: int,
    end_ns: int,
    output_path: Path,
    *,
    deep_levels: bool = False,
) -> str:
    signals = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
        Midpoint(instrument),
        Microprice(instrument, exclude_own_orders=True),
    ]
    if deep_levels:
        signals.extend(
            [
                BookField(instrument, "bid", "price", 1),
                BookField(instrument, "bid", "quantity", 1),
                BookField(instrument, "ask", "price", 1),
                BookField(instrument, "ask", "quantity", 1),
                BookField(instrument, "bid", "price", 2),
                BookField(instrument, "bid", "quantity", 2),
                BookField(instrument, "ask", "price", 2),
                BookField(instrument, "ask", "quantity", 2),
                PriceForNotionalFitSignal(instrument, 100, max_depth_bps=25).get_signal(),
            ]
        )
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[ClockSampler(interval_ms=1000)],
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    return output_path.read_text(encoding="utf-8")


class PredictSignalSamplingTests(unittest.TestCase):

    def test_predict_btcupdown5m_up_clock_signal_sampling_and_fixture(self) -> None:
        with TemporaryDirectory() as tmp:
            csv1 = _sample_clock(BTC_INSTRUMENT, START_NS, END_NS, Path(tmp) / "run1.csv")
            csv2 = _sample_clock(BTC_INSTRUMENT, START_NS, END_NS, Path(tmp) / "run2.csv")

        # Receive-time replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        mid_col = Midpoint(BTC_INSTRUMENT).id
        micro_col = Microprice(BTC_INSTRUMENT, exclude_own_orders=True).id

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 70)
        prev_ts = 0
        for row in rows:
            ts = int(row["timestamp"])
            self.assertGreater(ts, prev_ts)
            prev_ts = ts
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            mid = float(row[mid_col])
            micro = float(row[micro_col])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{BTC_INSTRUMENT} crossed/locked at {ts}")
            self.assertLess(ap, 1.0)
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertGreater(mid, bp)
            self.assertLess(mid, ap)
            self.assertGreater(micro, bp)
            self.assertLess(micro, ap)

        assert_matches_fixture(
            self,
            csv1,
            FIXTURES_DIR / "predict_btcupdown5m_up_2026-12-19.csv",
            min_rows=70,
        )

    def test_predict_minute_snapshot_seed_matches_full_replay(self) -> None:
        """Starting replay after the 1-minute synthetic snapshot must seed the
        exact same book state (including L1/L2 depth and PriceForNotional) as
        replaying from the start of the recording."""
        for instrument in (BTC_INSTRUMENT, ETH_INSTRUMENT):
            with TemporaryDirectory() as tmp:
                full_csv = _sample_clock(
                    instrument,
                    START_NS,
                    END_NS,
                    Path(tmp) / "full.csv",
                    deep_levels=True,
                )
                seeded_csv = _sample_clock(
                    instrument,
                    POST_MINUTE_SEED_NS,
                    END_NS,
                    Path(tmp) / "seeded.csv",
                    deep_levels=True,
                )

            full_rows = [
                row
                for row in csv.DictReader(full_csv.splitlines())
                if int(row["timestamp"]) > POST_MINUTE_SEED_NS
            ]
            seeded_rows = list(csv.DictReader(seeded_csv.splitlines()))
            self.assertGreaterEqual(len(seeded_rows), 10, f"{instrument} needs >= 10 post-seed rows")
            # Confirm deeper book levels are genuinely populated (non-empty) in the comparison.
            self.assertTrue(
                any(
                    row.get("best_bid_price_2") and row.get("best_ask_price_2")
                    for row in seeded_rows
                ),
                f"{instrument} should have L2 depth populated after minute seed",
            )
            self.assertEqual(
                seeded_rows,
                full_rows,
                f"{instrument} minute-snapshot seeded replay diverged from full-history replay",
            )

    def test_predict_btc_and_eth_books_never_cross_or_lock(self) -> None:
        for instrument, min_rows in ((BTC_INSTRUMENT, 500), (ETH_INSTRUMENT, 300)):
            signals = [
                BookField(instrument, "bid", "price", 0),
                BookField(instrument, "ask", "price", 0),
            ]
            with TemporaryDirectory() as tmp:
                out = Path(tmp) / "book.csv"
                spec = SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[BookSampler(instrument)],
                    start_ts=START_NS,
                    end_ts=END_NS,
                    output_path=str(out),
                    output_format="csv",
                )
                SignalSampling.run(
                    spec,
                    env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
                )
                rows = list(csv.DictReader(out.read_text(encoding="utf-8").splitlines()))

            self.assertGreaterEqual(len(rows), min_rows, f"{instrument} had only {len(rows)} rows")
            for row in rows:
                bp = float(row["best_bid_price_0"])
                ap = float(row["best_ask_price_0"])
                self.assertGreater(bp, 0.0)
                self.assertGreater(ap, bp, f"{instrument} crossed/locked at {row['timestamp']}")
                self.assertLess(ap, 1.0)


if __name__ == "__main__":
    unittest.main()
