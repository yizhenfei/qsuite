"""Offline deterministic unit test suite for R1, R2, and R3 crypto reconciliation."""

from __future__ import annotations

import sys
import unittest
from decimal import Decimal
from pathlib import Path

import numpy as np

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from r1_data_reconcile import (  # noqa: E402
    KlineBar,
    check_cross_exchange_close,
    check_funding_rates,
    check_halted_fill,
    compare_klines_exact,
    normalize_spot_timestamp_ms,
    rollup_1m_bars,
)
from r2_factor_eval_reconcile import (  # noqa: E402
    causal_ewma_vol_scaled_labels,
    causal_mad_zscore_positions,
    check_strict_embargo_folds,
    evaluate_ts_positions_ref,
    pit_align_funding_rates,
)
from r3_backtest_reconcile import UnifiedUsdtLedger, classify_limit_fill  # noqa: E402


def _bar(ts: int, o: str, h: str, lo: str, c: str, vol: str, status: str = "Trading") -> KlineBar:
    v = Decimal(vol)
    return KlineBar(
        open_time_ms=ts,
        open=Decimal(o),
        high=Decimal(h),
        low=Decimal(lo),
        close=Decimal(c),
        volume=v,
        quote_volume=v * Decimal(c),
        trade_count=int(v > 0),
        taker_buy_volume=v / Decimal(2),
        taker_buy_quote=v * Decimal(c) / Decimal(2),
        trade_status=status,
    )


class CryptoReconcileTest(unittest.TestCase):
    def test_r1_1_and_r1_2_rollup_and_us_normalization(self) -> None:
        self.assertEqual(normalize_spot_timestamp_ms(1_735_689_600_000_000), 1_735_689_600_000)
        self.assertEqual(normalize_spot_timestamp_ms(1_735_689_540_000), 1_735_689_540_000)
        bars_1m = [_bar(i * 60_000, "100", "105", "99", str(100 + i), "2") for i in range(15)]
        rolled = rollup_1m_bars(bars_1m, 15 * 60_000)
        self.assertEqual(len(rolled), 1)
        self.assertEqual(rolled[0].open, Decimal(100))
        self.assertEqual(rolled[0].close, Decimal(114))
        self.assertEqual(rolled[0].volume, Decimal(30))
        self.assertEqual(rolled[0].trade_count, 15)
        self.assertEqual(compare_klines_exact(rolled, rolled), [])

    def test_r1_3_r1_4_r1_5_halted_funding_and_cross_exchange(self) -> None:
        bars = [
            _bar(0, "100", "101", "99", "100.5", "3"),
            _bar(60_000, "100.5", "100.5", "100.5", "100.5", "0", status="Halted"),
            _bar(120_000, "102", "103", "101", "102.5", "4"),
        ]
        self.assertEqual(check_halted_fill(bars), [])
        bad = [bars[0], _bar(60_000, "100.5", "101", "100.5", "100.5", "0", status="Halted")]
        self.assertEqual(len(check_halted_fill(bad)), 1)

        local_fr = [(0, Decimal("0.0001")), (28_800_000, Decimal("-0.0002"))]
        ref_fr = [(0, Decimal("0.0001")), (28_800_000, Decimal("-0.0002"))]
        self.assertEqual(check_funding_rates(local_fr, ref_fr), [])

        self.assertEqual(check_cross_exchange_close({0: Decimal(50000)}, {0: Decimal(50100)}), [])
        self.assertEqual(len(check_cross_exchange_close({0: Decimal(50000)}, {0: Decimal(50500)})), 1)

    def test_r2_1_pit_zero_lookahead_funding(self) -> None:
        bar_close = np.array([10_000, 28_799_999, 28_800_000, 30_000_000], dtype=np.int64)
        ev_t = np.array([0, 28_800_000], dtype=np.int64)
        ev_r = np.array([0.0001, -0.0005], dtype=np.float64)
        aligned = pit_align_funding_rates(bar_close, ev_t, ev_r)
        np.testing.assert_allclose(aligned, [0.0001, 0.0001, -0.0005, -0.0005], rtol=0, atol=1e-12)

    def test_r2_2_causal_zscore_and_net_returns_invariance(self) -> None:
        rng = np.random.default_rng(7)
        raw = rng.normal(size=(80, 1))
        pos1 = causal_mad_zscore_positions(raw, eval_start_idx=20, norm_window=15, z_max=2.0)
        raw_mut = raw.copy()
        raw_mut[50:, 0] += 100.0
        pos2 = causal_mad_zscore_positions(raw_mut, eval_start_idx=20, norm_window=15, z_max=2.0)
        # Delay = 1 bar: mutating t=50 only affects positions starting at index 51 (eval idx 31).
        np.testing.assert_array_equal(pos1[:31], pos2[:31])

        prices = 100.0 * np.exp(np.cumsum(rng.normal(0.001, 0.01, size=(len(pos1), 1)), axis=0))
        funding = np.full_like(prices, 0.0001)
        halted = np.zeros_like(prices, dtype=bool)
        res = evaluate_ts_positions_ref(pos1, prices, funding, halted, interval_ms=3_600_000, fee_bps=5.0)
        self.assertGreater(res["total_net_return"], -1.0)
        self.assertGreaterEqual(res["daily_turnover"], 0.0)
        self.assertGreaterEqual(res["max_drawdown"], 0.0)

    def test_r2_3_labels_and_strict_embargo(self) -> None:
        px = np.linspace(100.0, 130.0, 80)
        lbl = causal_ewma_vol_scaled_labels(px, horizon=4, ewma_span=10)
        self.assertTrue(np.isfinite(lbl[20:70]).all())
        self.assertTrue(np.isnan(lbl[76:]).all())
        self.assertEqual(check_strict_embargo_folds([(0, 30, 35, 45, 50, 60)], horizon=4), [])
        self.assertEqual(len(check_strict_embargo_folds([(0, 30, 34, 45, 50, 60)], horizon=4)), 1)

    def test_r3_1_spot_fractional_precision(self) -> None:
        ledger = UnifiedUsdtLedger(cash=Decimal(10000))
        fee = ledger.fill_spot("BTCUSDT.BINANCE", "Buy", Decimal("0.123456789"), Decimal(50000), Decimal("0.001"))
        self.assertEqual(ledger.spot_qty["BTCUSDT.BINANCE"], Decimal("0.12345678"))
        self.assertEqual(ledger.cash, Decimal(10000) - Decimal("0.12345678") * Decimal(50000) - fee)

    def test_r3_2_perp_flip_and_funding(self) -> None:
        ledger = UnifiedUsdtLedger(cash=Decimal(10000), max_leverage=Decimal(3))
        ledger.fill_perp("BTCUSDT-PERP.BINANCE", "Buy", Decimal(1), Decimal(50000), Decimal("0.0005"))
        # Positive funding: long pays.
        delta = ledger.settle_funding("BTCUSDT-PERP.BINANCE", Decimal(50000), Decimal("0.0001"))
        self.assertEqual(delta, Decimal("-5.0000"))
        # Flip long 1 -> short 1 (trade Sell 2).
        realized, _fee, rej = ledger.fill_perp("BTCUSDT-PERP.BINANCE", "Sell", Decimal(2), Decimal(51000), Decimal("0.0005"))
        self.assertFalse(rej)
        self.assertEqual(realized, Decimal(1000))
        self.assertEqual(ledger.perp_qty["BTCUSDT-PERP.BINANCE"], Decimal(-1))

    def test_r3_3_maker_taker_post_only_reduce_only(self) -> None:
        px, role, rej = classify_limit_fill("Buy", Decimal(49900), Decimal(50000), Decimal(50200), Decimal(49800))
        self.assertEqual((px, role, rej), (Decimal(49900), "maker", False))
        px, role, rej = classify_limit_fill("Buy", Decimal(50100), Decimal(50000), Decimal(50200), Decimal(49800))
        self.assertEqual((px, role, rej), (Decimal(50000), "taker", False))
        self.assertTrue(classify_limit_fill("Buy", Decimal(50100), Decimal(50000), Decimal(50200), Decimal(49800), post_only=True)[2])

        ledger = UnifiedUsdtLedger(cash=Decimal(10000))
        self.assertTrue(ledger.fill_perp("BTCUSDT-PERP.BINANCE", "Sell", Decimal(1), Decimal(50000), Decimal("0.0005"), reduce_only=True)[2])

    def test_r3_4_spot_perp_carry_zero_price_residual(self) -> None:
        ledger = UnifiedUsdtLedger(cash=Decimal(100000), max_leverage=Decimal(2))
        f1 = ledger.fill_spot("BTCUSDT.BINANCE", "Buy", Decimal(1), Decimal(50000), Decimal("0.001"))
        _, f2, _ = ledger.fill_perp("BTCUSDT-PERP.BINANCE", "Sell", Decimal(1), Decimal(50000), Decimal("0.0005"))
        fund = ledger.settle_funding("BTCUSDT-PERP.BINANCE", Decimal(60000), Decimal("0.0002"))
        eq = ledger.mark_equity({"BTCUSDT.BINANCE": Decimal(60000)}, {"BTCUSDT-PERP.BINANCE": Decimal(60000)})
        self.assertEqual(eq - Decimal(100000), fund - f1 - f2)

    def test_r3_5_mark_liquidation_ignores_fake_wick(self) -> None:
        ledger = UnifiedUsdtLedger(cash=Decimal(5000), max_leverage=Decimal(10), mmr=Decimal("0.005"))
        ledger.fill_perp("BTCUSDT-PERP.BINANCE", "Buy", Decimal(1), Decimal(50000), Decimal("0.0005"))
        # Fake last-price wick down to 44000 would liquidate, but mark_low holds at 46000 -> NO liquidation.
        self.assertFalse(ledger.check_mark_liquidation("BTCUSDT-PERP.BINANCE", Decimal(46000), Decimal(50500)))
        # Mark price drops to 44000 -> MUST liquidate.
        self.assertTrue(ledger.check_mark_liquidation("BTCUSDT-PERP.BINANCE", Decimal(44000), Decimal(50000)))
        self.assertEqual(ledger.liquidation_count, 1)
        self.assertEqual(ledger.perp_qty["BTCUSDT-PERP.BINANCE"], Decimal(0))


if __name__ == "__main__":
    unittest.main()
