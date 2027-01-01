#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_diag_tech_swing_001.py

5 Mandatory Counterexample & Hand-Reconciliation Unit Tests for DIAG-TECH-SWING-001
(Order GSR-DIAG-TECH-SWING-001):
  1. Zero-lookahead future corruption bit-identical test (EMA20/80/300, k=5 pivots,
     window-W Fibonacci, Sakata 3 patterns, Track 1..5 signals).
  2. Hand-reconciled Sakata 3 patterns (Engulfing/Pinbar/Star), Fibonacci 38.2-61.8%,
     and Track 1..5 (incl. Track 4 EMA20-80 pullback & Track 5 3-layer confluence) +
     exact LONG/SHORT mirror symmetry.
  3. FX tick Bid/Ask + Wed 3x causal swap (50bp markup penalizing both directions) &
     EQIDX daily OHLC SL-first, gap-through-SL honest Open[k], and EXIT_B next-day k+1 BE.
  4. OOS contamination (ts_ms >= 1640995200000 -> RuntimeError) & Gate 1 SHA-256 tamper
     (-> ValueError) fail-closed tests.
  5. Bonferroni M=40 < CLB97.5% strictness, EQIDX Welch excess-alpha vs unconditional 20d LONG,
     50k JPY FX 25x / EQIDX MICRO 10x reconciliation, and 4-criteria PASS_HYPOTHESIS_SEED rule.
"""

from __future__ import annotations

import math
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w12_diag_tech_swing.run_diag_tech_swing_001 import (
    CausalMacroRateLookup,
    assert_strict_is_ts,
    compute_causal_indicators_and_signals,
    compute_r_series_stats,
    compute_welch_excess_alpha,
    evaluate_4_criteria_seed_verdict,
    simulate_eqidx_daily_trade,
    simulate_fx_trade_ticks,
    simulate_mode2a_concurrent,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, 0, tzinfo=timezone.utc).timestamp() * 1000))


def _make_synthetic_ohlc(n: int = 420, seed: int = 20271201) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    base = 100.0 + np.cumsum(rng.normal(0.03, 0.45, size=n))
    o = base.copy()
    c = base + rng.normal(0.02, 0.35, size=n)
    h = np.maximum(o, c) + np.abs(rng.normal(0.25, 0.15, size=n)) + 0.05
    l = np.minimum(o, c) - np.abs(rng.normal(0.25, 0.15, size=n)) - 0.05
    t0 = _utc_ms(2016, 1, 4, 0, 0)
    starts = t0 + np.arange(n, dtype=np.int64) * 4 * 3_600_000
    return pd.DataFrame(
        {
            "bar_start_ts_ms": starts,
            "bar_close_ts_ms": starts + 4 * 3_600_000,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
        }
    )


class TestDiagTechSwing001(unittest.TestCase):
    def test_1_zero_lookahead_ema_pivot_fib_sakata_future_corruption_bit_identical(self) -> None:
        df_orig = _make_synthetic_ohlc(n=440, seed=101)
        t_cut = 360

        df_corrupt = df_orig.copy()
        # Violently corrupt ALL bars strictly after t_cut
        df_corrupt.loc[t_cut + 1 :, "open"] = 9999.0
        df_corrupt.loc[t_cut + 1 :, "high"] = 12345.0
        df_corrupt.loc[t_cut + 1 :, "low"] = 0.001
        df_corrupt.loc[t_cut + 1 :, "close"] = 0.01

        res_orig = compute_causal_indicators_and_signals(df_orig, fib_lookback_W=60)
        res_corr = compute_causal_indicators_and_signals(df_corrupt, fib_lookback_W=60)

        float_cols = ["ema20", "ema80", "ema300", "atr14", "ma_spread_atr_raw", "bar_rejection_raw"]
        bool_cols = [
            "po_up", "po_dn", "near_sr_long", "near_sr_short", "fib_long", "fib_short",
            "sakata_long", "sakata_short",
            "T1_EMA3_SR_LONG", "T1_EMA3_SR_SHORT",
            "T2_SAKATA_SR_LONG", "T2_SAKATA_SR_SHORT",
            "T3_EMA300_FIB_LONG", "T3_EMA300_FIB_SHORT",
            "T4_EMA3_SAKATA_LONG", "T4_EMA3_SAKATA_SHORT",
            "T5_EMA3_FIB_SAKATA_LONG", "T5_EMA3_FIB_SAKATA_SHORT",
        ]
        for col in float_cols:
            a = res_orig.loc[:t_cut, col].to_numpy(dtype=np.float64)
            b = res_corr.loc[:t_cut, col].to_numpy(dtype=np.float64)
            np.testing.assert_array_equal(np.isnan(a), np.isnan(b))
            valid = ~np.isnan(a)
            np.testing.assert_array_equal(a[valid], b[valid])

        for col in bool_cols:
            np.testing.assert_array_equal(
                res_orig.loc[:t_cut, col].to_numpy(dtype=bool),
                res_corr.loc[:t_cut, col].to_numpy(dtype=bool),
            )
        self.assertEqual(
            res_orig.loc[:t_cut, "sakata_tag_long"].tolist(),
            res_corr.loc[:t_cut, "sakata_tag_long"].tolist(),
        )
        self.assertEqual(
            res_orig.loc[:t_cut, "sakata_tag_short"].tolist(),
            res_corr.loc[:t_cut, "sakata_tag_short"].tolist(),
        )

    def test_2_sakata_3patterns_fib_and_track1_to_5_hand_reconciled(self) -> None:
        # Build a clean deterministic rising trend (340 bars) with known ATR ~ 1.0 so PO_UP is True,
        # a confirmed k=5 swing high pivot around 130.0, a Fib impulse Low=125 -> High=135 (R=10,
        # 38.2%-61.8% zone = [128.82, 131.18]), and construct exact Engulfing, Pinbar, and Morning Star bars.
        n = 350
        o = np.zeros(n, dtype=np.float64)
        h = np.zeros(n, dtype=np.float64)
        l = np.zeros(n, dtype=np.float64)
        c = np.zeros(n, dtype=np.float64)

        for i in range(n):
            px = 100.0 + 0.10 * i
            o[i] = px - 0.10
            c[i] = px + 0.10
            h[i] = px + 0.50
            l[i] = px - 0.50

        # Place confirmed k=5 swing low at p=315 (level 130.4 < min(l[310..320])=130.5, confirmed at 320 <= 334)
        # and pullback low at 322 (125.0) followed by impulse high at 332 (136.0) inside W=40 window [300..339]
        l[315] = 130.4
        o[315] = 131.0
        c[315] = 131.2
        # Pullback low at 322 (125.0)
        o[322], h[322], l[322], c[322] = 126.0, 126.5, 125.0, 125.5
        # Ramp up to impulse high at 332 (136.0 -> R_win = 11.0, 38.2%-61.8% = [129.202, 131.798])
        for k, val in enumerate([127.0, 128.5, 130.0, 131.5, 132.8, 133.6, 134.4, 135.0, 135.4, 135.7], start=323):
            o[k], h[k], l[k], c[k] = val - 0.2, val + 0.4, val - 0.4, val + 0.2
        h[332] = 136.0
        # Gentle retracement into Fib zone & near pivot 132.5 & EMA20-80 zone
        for k, val in enumerate([134.8, 134.0, 133.2, 132.4, 131.8], start=333):
            o[k], h[k], l[k], c[k] = val + 0.2, val + 0.4, val - 0.4, val - 0.2

        # Bar 338: Bearish setup bar; Bar 339: Bullish ENGULFING in Fib zone [129.202, 131.798]
        # & near confirmed SR pivot 132.5 & EMA20-80 zone -> triggers T1, T2, T3, T4, T5!
        o[338], h[338], l[338], c[338] = 131.8, 132.0, 130.6, 130.8
        o[339], h[339], l[339], c[339] = 130.7, 132.8, 130.5, 132.6

        # Bar 342: Exact Bullish PINBAR (rng=2.0, lower_wick=1.5/2.0=0.75>=0.60, body=0.2/2.0=0.10<=0.30, close_pos=1.7/2.0=0.85>=0.65)
        o[342], h[342], l[342], c[342] = 132.0, 132.5, 130.5, 132.2

        # Bars 344-346: Exact Morning STAR
        o[344], h[344], l[344], c[344] = 133.5, 133.6, 131.5, 131.6  # big bear >= 0.8*ATR
        o[345], h[345], l[345], c[345] = 131.5, 131.8, 131.2, 131.6  # small doji <= 0.35*ATR
        o[346], h[346], l[346], c[346] = 131.7, 133.2, 131.6, 133.0  # bull close >= 0.5*(133.5+131.6)=132.55

        df_up = pd.DataFrame({"open": o, "high": h, "low": l, "close": c})
        res_up = compute_causal_indicators_and_signals(df_up, fib_lookback_W=40)

        self.assertTrue(bool(res_up.at[339, "po_up"]))
        self.assertTrue(bool(res_up.at[339, "fib_long"]))
        self.assertTrue(bool(res_up.at[339, "near_sr_long"]))
        self.assertEqual(res_up.at[339, "sakata_tag_long"], "ENGULFING")
        for tr_col in (
            "T1_EMA3_SR_LONG",
            "T2_SAKATA_SR_LONG",
            "T3_EMA300_FIB_LONG",
            "T4_EMA3_SAKATA_LONG",
            "T5_EMA3_FIB_SAKATA_LONG",
        ):
            self.assertTrue(bool(res_up.at[339, tr_col]), f"Expected True for {tr_col} at bar 339")

        self.assertEqual(res_up.at[342, "sakata_tag_long"], "PINBAR")
        self.assertEqual(res_up.at[346, "sakata_tag_long"], "STAR")

        # Exact vertical mirror (P_mir = 300.0 - P) MUST flip EVERY LONG signal into the EXACT SHORT signal!
        df_dn = pd.DataFrame({"open": 300.0 - o, "high": 300.0 - l, "low": 300.0 - h, "close": 300.0 - c})
        res_dn = compute_causal_indicators_and_signals(df_dn, fib_lookback_W=40)

        self.assertTrue(bool(res_dn.at[339, "po_dn"]))
        self.assertTrue(bool(res_dn.at[339, "fib_short"]))
        self.assertTrue(bool(res_dn.at[339, "near_sr_short"]))
        self.assertEqual(res_dn.at[339, "sakata_tag_short"], "ENGULFING")
        for tr_col in (
            "T1_EMA3_SR_SHORT",
            "T2_SAKATA_SR_SHORT",
            "T3_EMA300_FIB_SHORT",
            "T4_EMA3_SAKATA_SHORT",
            "T5_EMA3_FIB_SAKATA_SHORT",
        ):
            self.assertTrue(bool(res_dn.at[339, tr_col]), f"Expected True for mirror {tr_col} at bar 339")
        self.assertEqual(res_dn.at[342, "sakata_tag_short"], "PINBAR")
        self.assertEqual(res_dn.at[346, "sakata_tag_short"], "STAR")

    def test_3_fx_tick_and_eqidx_ohlc_sl_first_gap_and_honest_funding_hand_reconciled(self) -> None:
        # Part A: FX Tick Bid/Ask + Honest Gap-Through-SL + Wed 3x Causal Swap (50bp markup penalizing BOTH dirs)
        # Wednesday 2019-06-05 (NY EDT: 17:00 NY = 21:00 UTC)
        t_close = _utc_ms(2019, 6, 5, 16, 0)
        t_entry = _utc_ms(2019, 6, 5, 16, 0)
        t_gap_sl = _utc_ms(2019, 6, 5, 22, 0)  # strictly AFTER Wed 21:00 UTC rollover!
        t_fc = _utc_ms(2019, 6, 6, 16, 0)

        # USDJPY: pip=0.01, pre-entry spread = 1.0p -> 15*1.0=15p, atr14=20p -> planned_sl = max(15, 15, 30) = 30.0p
        tick_ts = np.array([t_close - 10_000, t_entry, t_gap_sl, t_fc], dtype=np.int64)
        tick_bid = np.array([110.00, 110.00, 109.50, 110.80], dtype=np.float64)
        tick_ask = np.array([110.01, 110.01, 109.51, 110.81], dtype=np.float64)

        sim_fx = simulate_fx_trade_ticks(
            entry_ts_ms=t_entry,
            bar_close_ts_ms=t_close,
            forced_close_ts_ms=t_fc,
            direction_sign=1,
            atr14_pips=20.0,
            pip_size=0.01,
            exit_mode="EXIT_A_RR12",
            tick_ts=tick_ts,
            tick_bid=tick_bid,
            tick_ask=tick_ask,
        )
        # Entry Ask = 110.01, init_sl = 110.01 - 0.30 = 109.71; gap Bid = 109.50 -> honest fill 109.50 (-51.0p, gap=21.0p)
        self.assertAlmostEqual(sim_fx["planned_sl_units"], 30.0, places=9)
        self.assertTrue(sim_fx["gap_through_sl"])
        self.assertAlmostEqual(sim_fx["exit_exec"], 109.50, places=9)
        self.assertAlmostEqual(sim_fx["gap_slippage_units"], 21.0, places=9)
        self.assertAlmostEqual(sim_fx["raw_exec_units"], -51.0, places=9)

        # Causal Wed 3x swap check: USD=2.0%, JPY=0.0% -> diff=+2.0%; 50bp markup reduces LONG to +1.5% and worsens SHORT to -2.5%!
        macro_rows = []
        avail_ms = _utc_ms(2019, 6, 4, 21, 0)
        for col, val in [("r_usd_2y_pct", 2.0), ("r_jpy_2y_pct", 0.0), ("r_aud_2y_pct", 1.5), ("r_eur_2y_pct", -0.5)]:
            macro_rows.append({"series_col": col, "obs_date": "2019-06-04", "available_at_ts_ms": avail_ms, "value": val})
        rl = CausalMacroRateLookup(pd.DataFrame(macro_rows))

        sw_l = rl.compute_fx_swap_pips(
            symbol="USDJPY", direction_sign=1, actual_entry_ts_ms=t_entry, actual_exit_ts_ms=t_gap_sl, entry_ref_mid=110.005
        )
        sw_s = rl.compute_fx_swap_pips(
            symbol="USDJPY", direction_sign=-1, actual_entry_ts_ms=t_entry, actual_exit_ts_ms=t_gap_sl, entry_ref_mid=110.005
        )
        self.assertEqual(sw_l["realized_wed_triple"], 1)
        self.assertEqual(sw_l["realized_swap_days"], 3)
        expected_l = 3.0 * ((2.0 - 0.50) / 100.0) * (110.005 / (365.0 * 0.01))
        expected_s = 3.0 * ((-2.0 - 0.50) / 100.0) * (110.005 / (365.0 * 0.01))
        self.assertAlmostEqual(sw_l["swap_pips_base_50bp"], expected_l, places=9)
        self.assertAlmostEqual(sw_s["swap_pips_base_50bp"], expected_s, places=9)
        self.assertLess(sw_l["swap_pips_base_50bp"] + sw_s["swap_pips_base_50bp"], 0.0)

        # Part B: EQIDX Daily OHLC — Same-bar SL-first BEFORE TP, Gap-Through-SL honest Open[k], EXIT_B next-day BE!
        d_ts_o = np.array([_utc_ms(2019, 6, 3, 13, 30), _utc_ms(2019, 6, 4, 13, 30), _utc_ms(2019, 6, 5, 13, 30)], dtype=np.int64)
        d_ts_c = np.array([_utc_ms(2019, 6, 3, 20, 0), _utc_ms(2019, 6, 4, 20, 0), _utc_ms(2019, 6, 5, 20, 0)], dtype=np.int64)
        tdates = ["2019-06-03", "2019-06-04", "2019-06-05"]

        # Case B1: Same-bar SL & TP both touched on day 0 -> SL MUST win!
        sim_b1 = simulate_eqidx_daily_trade(
            opens=np.array([3000.0, 3000.0, 3000.0]),
            highs=np.array([3150.0, 3010.0, 3010.0]),  # touches TP=3100
            lows=np.array([2940.0, 2990.0, 2990.0]),   # ALSO touches SL=2950!
            closes=np.array([3080.0, 3000.0, 3000.0]),
            open_ts_ms=d_ts_o,
            close_ts_ms=d_ts_c,
            trade_dates=tdates,
            entry_idx=0,
            horizon_bars=3,
            direction_sign=1,
            planned_sl_pts=50.0,
            atr14_entry=30.0,
            base_friction_pts=0.7,
            exit_mode="EXIT_A_RR12",
        )
        self.assertEqual(sim_b1["exit_reason"], "SL")
        self.assertAlmostEqual(sim_b1["exit_exec"], 2950.0, places=9)

        # Case B2: EXIT_B reaches +1.0R net on day 0 (High=3060 >= 3050.7), then day 1 gaps below BE (Open=2990 < 3000.7) -> honest Open[1]=2990!
        sim_b2 = simulate_eqidx_daily_trade(
            opens=np.array([3000.0, 2990.0, 3050.0]),
            highs=np.array([3060.0, 3010.0, 3060.0]),
            lows=np.array([2995.0, 2985.0, 3040.0]),
            closes=np.array([3050.0, 3005.0, 3055.0]),
            open_ts_ms=d_ts_o,
            close_ts_ms=d_ts_c,
            trade_dates=tdates,
            entry_idx=0,
            horizon_bars=3,
            direction_sign=1,
            planned_sl_pts=50.0,
            atr14_entry=30.0,
            base_friction_pts=0.7,
            exit_mode="EXIT_B_TRAIL",
        )
        self.assertTrue(sim_b2["be_activated"])
        self.assertTrue(sim_b2["gap_through_sl"])
        self.assertEqual(sim_b2["exit_reason"], "GAP_THROUGH_TRAIL_SL")
        self.assertAlmostEqual(sim_b2["exit_exec"], 2990.0, places=9)

    def test_4_oos_contamination_and_gate1_sha256_fail_closed(self) -> None:
        # OOS timestamp boundary (2022-01-01T00:00:00Z = 1640995200000) MUST raise RuntimeError
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="unit_oos_test")

        # Tampered Gate 1 SHA-256 MUST raise ValueError
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "tampered.json"
            p.write_text('{"ok": true}\n', encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "tampered", "path": str(p), "sha256": "0" * 64}])

    def test_5_bonferroni_m40_confluence_ablation_and_verdict_rule(self) -> None:
        # 1. Bonf(40) strictly tighter than CLB 97.5%
        rng = np.random.default_rng(7)
        sample_r = rng.normal(0.15, 0.90, size=120)
        st = compute_r_series_stats(sample_r, bonf_m=40)
        self.assertLess(float(st["clb_bonf_m"]), float(st["clb_975_t"]))

        # 2. Welch 1-sided excess alpha vs unconditional 20d LONG
        bench = np.full(200, 0.05) + rng.normal(0.0, 0.5, size=200)
        strat_strong = np.full(100, 0.45) + rng.normal(0.0, 0.5, size=100)
        w_strong = compute_welch_excess_alpha(strat_strong, bench)
        self.assertTrue(w_strong["beats_benchmark_p05"])
        self.assertLess(float(w_strong["welch_p_1side_gt"]), 0.05)

        # 3. 50k JPY Mode 2-A FX 25x & EQIDX MICRO 10x reconciliation
        fx_df = pd.DataFrame(
            [
                {
                    "symbol": "USDJPY",
                    "actual_entry_ts_ms": _utc_ms(2019, 1, 10, 0, 0),
                    "actual_exit_ts_ms": _utc_ms(2019, 1, 11, 0, 0),
                    "entry_exec": 110.0,
                    "usdjpy_entry_causal": 110.0,
                    "usdjpy_exit_causal": 110.0,
                    "net_units_s01_base": 50.0,  # +50p * 10 JPY/p = +500 JPY; margin = 1000*110/25 = 4,400 JPY
                }
            ]
        )
        m2_fx = simulate_mode2a_concurrent(fx_df, asset_class="FX")
        self.assertAlmostEqual(m2_fx["net_profit_jpy"], 500.0, places=6)
        self.assertAlmostEqual(m2_fx["peak_concurrent_margin_jpy"], 4400.0, places=6)
        self.assertAlmostEqual(float(m2_fx["min_mmr_pct"]), (50_000.0 / 4400.0) * 100.0, places=6)

        eq_df = pd.DataFrame(
            [
                {
                    "symbol": "US500",
                    "actual_entry_ts_ms": _utc_ms(2019, 1, 10, 14, 30),
                    "actual_exit_ts_ms": _utc_ms(2019, 1, 15, 21, 0),
                    "entry_exec": 3000.0,
                    "usdjpy_entry_causal": 110.0,
                    "usdjpy_exit_causal": 110.0,
                    "net_units_s01_base": 100.0,  # 0.1 * 100 * 110 = +1,100 JPY; margin = 0.1*3000*110/10 = 3,300 JPY
                }
            ]
        )
        m2_eq = simulate_mode2a_concurrent(eq_df, asset_class="EQIDX")
        self.assertAlmostEqual(m2_eq["net_profit_jpy"], 1100.0, places=6)
        self.assertAlmostEqual(m2_eq["peak_concurrent_margin_jpy"], 3300.0, places=6)
        self.assertAlmostEqual(float(m2_eq["min_mmr_pct"]), (50_000.0 / 3300.0) * 100.0, places=6)

        # 4. 4-Criteria PASS_HYPOTHESIS_SEED rule: passes ONLY when ALL 4 criteria hold
        v_pass = evaluate_4_criteria_seed_verdict(
            asset_class="EQIDX", n=80, er_s01_base=0.25, clb_975_t=0.10, clb_bonf40=0.02,
            er_s02_stress=0.18, wf_early_er=0.20, wf_late_er=0.30, bye_er=0.15,
            profitable_years=5, active_years=7, positive_symbols_count=2, eqidx_welch_beats_p05=True,
            mode1_dd_pct=10.0, mode1_ruin=False, mode2a_net_profit_jpy=5000.0, mode2a_dd_pct=9.0,
            mode2a_ruin=False, mode2a_min_mmr_pct=600.0,
        )
        self.assertEqual(v_pass["series_verdict"], "PASS_HYPOTHESIS_SEED")
        self.assertEqual(v_pass["criteria_passed"], 4)

        # Fail if EQIDX fails Welch excess-alpha p<0.05 (even with positive E[R]!)
        v_fail_welch = evaluate_4_criteria_seed_verdict(
            asset_class="EQIDX", n=80, er_s01_base=0.25, clb_975_t=0.10, clb_bonf40=0.02,
            er_s02_stress=0.18, wf_early_er=0.20, wf_late_er=0.30, bye_er=0.15,
            profitable_years=5, active_years=7, positive_symbols_count=2, eqidx_welch_beats_p05=False,
            mode1_dd_pct=10.0, mode1_ruin=False, mode2a_net_profit_jpy=5000.0, mode2a_dd_pct=9.0,
            mode2a_ruin=False, mode2a_min_mmr_pct=600.0,
        )
        self.assertEqual(v_fail_welch["series_verdict"], "FAIL_DIAGNOSTIC")
        self.assertFalse(v_fail_welch["c3_robustness"])

        # Fail if n < 50 (confluence power death!)
        v_fail_n = evaluate_4_criteria_seed_verdict(
            asset_class="FX", n=49, er_s01_base=0.30, clb_975_t=0.12, clb_bonf40=0.03,
            er_s02_stress=0.25, wf_early_er=0.20, wf_late_er=0.30, bye_er=0.15,
            profitable_years=5, active_years=7, positive_symbols_count=3, eqidx_welch_beats_p05=None,
            mode1_dd_pct=8.0, mode1_ruin=False, mode2a_net_profit_jpy=4000.0, mode2a_dd_pct=8.0,
            mode2a_ruin=False, mode2a_min_mmr_pct=400.0,
        )
        self.assertEqual(v_fail_n["series_verdict"], "FAIL_DIAGNOSTIC")
        self.assertFalse(v_fail_n["c1_stat_bonf40"])


if __name__ == "__main__":
    unittest.main()
