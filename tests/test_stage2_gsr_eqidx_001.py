#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_eqidx_001.py

5 mandatory unit & counterexample tests for Order GSR-2027W11-S2-EQIDX-001:
  1. test_1_daily_ohlc_gap_through_sl_same_bar_sl_first_and_usdjpy_jpy_pnl_hand_reconciled
  2. test_2_equity_funding_markup_penalizes_both_long_and_short_and_zero_future_rate_leak
  3. test_3_exit_b_next_bar_be_protection_zero_intrabar_optimism_and_live_slot_release
  4. test_4_oos_gate1_fail_closed_cochran_q_unconditional_benchmark_and_9cell_conservation
  5. test_5_bonferroni_m2_m4_domestic_10x_cfd_micro_vs_standard_and_official_verdict
"""

from __future__ import annotations

import math
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import List

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w11.stage1_profile_gsr_eqidx_001 import (
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS1_LABELS,
    TRACK_A_AXIS2_LABELS,
)
from research.gsr_2027w11.stage2_evaluate_gsr_eqidx_001 import (
    CausalSovereignRateLookup,
    CausalUsdjpyExitLookup,
    compute_cochran_q_heterogeneity,
    compute_excess_alpha_welch,
    compute_grid_and_marginals,
    compute_r_stats,
    evaluate_official_w11_verdict,
    score_trade_scenarios,
    select_live_slot_release_1pos_per_index,
    simulate_daily_ohlc_trade,
    simulate_domestic_10x_equity_cfd_mode2a,
    simulate_mode1_via_audit_core,
    verify_stage1_population,
)


def _ts_ms(y: int, m: int, d: int, hh: int = 14, mm: int = 30) -> int:
    return int(round(datetime(y, m, d, hh, mm, 0, tzinfo=timezone.utc).timestamp() * 1000))


class TestStage2GsrEqidx001(unittest.TestCase):
    def test_1_daily_ohlc_gap_through_sl_same_bar_sl_first_and_usdjpy_jpy_pnl_hand_reconciled(self) -> None:
        dates = ["2018-01-02", "2018-01-03", "2018-01-04", "2018-01-05", "2018-01-08"]
        open_ts = np.array([_ts_ms(2018, 1, d, 14, 30) for d in (2, 3, 4, 5, 8)], dtype=np.int64)
        close_ts = np.array([_ts_ms(2018, 1, d, 21, 0) for d in (2, 3, 4, 5, 8)], dtype=np.int64)

        # (a) Same-bar SL-first (LONG): entry=2700, sl=40 (init_sl=2660); bar 0 has High=2850 (+3.75R) AND Low=2655 (<=2660)
        # Must exit SL_HIT at 2660, NOT profit!
        sim_sl0 = simulate_daily_ohlc_trade(
            opens=np.array([2700.0, 2750.0, 2760.0, 2770.0, 2780.0]),
            highs=np.array([2850.0, 2780.0, 2780.0, 2790.0, 2800.0]),
            lows=np.array([2655.0, 2740.0, 2750.0, 2760.0, 2770.0]),
            closes=np.array([2840.0, 2770.0, 2775.0, 2785.0, 2795.0]),
            open_ts_ms=open_ts,
            close_ts_ms=close_ts,
            trade_dates=dates,
            entry_idx=0,
            horizon_bars=5,
            direction_sign=1,
            planned_sl_pts=40.0,
            atr14_entry=25.0,
            base_friction_pts=1.0,
            exit_mode="EXIT_A_TIMESTOP",
        )
        self.assertEqual(sim_sl0["exit_reason"], "SL_HIT")
        self.assertAlmostEqual(sim_sl0["exit_price"], 2660.0, places=10)
        self.assertAlmostEqual(sim_sl0["gross_pts"], -40.0, places=10)
        self.assertFalse(sim_sl0["gap_through_sl_flag"])
        self.assertEqual(sim_sl0["bars_held"], 1)

        # (b) Honest Gap-Through-SL on k=1 (LONG): entry=2700, sl=40 (init_sl=2660); bar 1 opens at 2630 (< 2660)
        # Must exit GAP_THROUGH_SL at honest Open[1]=2630 (gap_slippage=30 pts = 0.75R, gross=-70 pts)!
        sim_gap_l = simulate_daily_ohlc_trade(
            opens=np.array([2700.0, 2630.0, 2700.0, 2720.0, 2730.0]),
            highs=np.array([2720.0, 2690.0, 2710.0, 2730.0, 2740.0]),
            lows=np.array([2680.0, 2620.0, 2690.0, 2710.0, 2720.0]),
            closes=np.array([2690.0, 2680.0, 2705.0, 2725.0, 2735.0]),
            open_ts_ms=open_ts,
            close_ts_ms=close_ts,
            trade_dates=dates,
            entry_idx=0,
            horizon_bars=5,
            direction_sign=1,
            planned_sl_pts=40.0,
            atr14_entry=25.0,
            base_friction_pts=1.0,
            exit_mode="EXIT_A_TIMESTOP",
        )
        self.assertEqual(sim_gap_l["exit_reason"], "GAP_THROUGH_SL")
        self.assertTrue(sim_gap_l["gap_through_sl_flag"])
        self.assertAlmostEqual(sim_gap_l["exit_price"], 2630.0, places=10)
        self.assertAlmostEqual(sim_gap_l["gap_slippage_pts"], 30.0, places=10)
        self.assertAlmostEqual(sim_gap_l["gap_slippage_r"], 0.75, places=10)
        self.assertAlmostEqual(sim_gap_l["gross_pts"], -70.0, places=10)
        self.assertEqual(sim_gap_l["actual_exit_ts_ms"], int(open_ts[1]))

        # (c) Honest Gap-Through-SL on k=1 (SHORT): entry=2700, sl=40 (init_sl=2740); bar 1 opens at 2765 (> 2740)
        sim_gap_s = simulate_daily_ohlc_trade(
            opens=np.array([2700.0, 2765.0, 2700.0, 2690.0, 2680.0]),
            highs=np.array([2720.0, 2770.0, 2710.0, 2700.0, 2690.0]),
            lows=np.array([2680.0, 2750.0, 2690.0, 2680.0, 2670.0]),
            closes=np.array([2710.0, 2760.0, 2695.0, 2685.0, 2675.0]),
            open_ts_ms=open_ts,
            close_ts_ms=close_ts,
            trade_dates=dates,
            entry_idx=0,
            horizon_bars=5,
            direction_sign=-1,
            planned_sl_pts=40.0,
            atr14_entry=25.0,
            base_friction_pts=1.0,
            exit_mode="EXIT_A_TIMESTOP",
        )
        self.assertEqual(sim_gap_s["exit_reason"], "GAP_THROUGH_SL")
        self.assertAlmostEqual(sim_gap_s["exit_price"], 2765.0, places=10)
        self.assertAlmostEqual(sim_gap_s["gross_pts"], -65.0, places=10)
        self.assertAlmostEqual(sim_gap_s["gap_slippage_r"], 25.0 / 40.0, places=10)

        # (d) Hand-reconciled TIME_STOP + causal exit USDJPY JPY PnL
        sim_ts = simulate_daily_ohlc_trade(
            opens=np.array([2700.0, 2710.0, 2720.0, 2730.0, 2740.0]),
            highs=np.array([2720.0, 2730.0, 2740.0, 2750.0, 2765.0]),
            lows=np.array([2680.0, 2695.0, 2705.0, 2715.0, 2725.0]),
            closes=np.array([2710.0, 2720.0, 2730.0, 2740.0, 2760.0]),
            open_ts_ms=open_ts,
            close_ts_ms=close_ts,
            trade_dates=dates,
            entry_idx=0,
            horizon_bars=5,
            direction_sign=1,
            planned_sl_pts=40.0,
            atr14_entry=25.0,
            base_friction_pts=1.0,
            exit_mode="EXIT_A_TIMESTOP",
        )
        self.assertEqual(sim_ts["exit_reason"], "TIME_STOP")
        self.assertAlmostEqual(sim_ts["gross_pts"], 60.0, places=10)

        jpy_df = pd.DataFrame(
            [
                {"bar_close_ts_ms": int(close_ts[4]) - 60_000, "close": 112.50},
                {"bar_close_ts_ms": int(close_ts[4]) + 60_000, "close": 150.00},  # future! must be ignored
            ]
        )
        jpy_lookup = CausalUsdjpyExitLookup(jpy_df)
        uj_exit, fb = jpy_lookup.lookup(sim_ts["actual_exit_ts_ms"], fallback_rate=110.0)
        self.assertFalse(fb)
        self.assertAlmostEqual(uj_exit, 112.50, places=10)
        # Net points (s01_nofund) = 60 - 1 = 59 pts; MICRO (0.1x) JPY = 0.1 * 59 * 112.50 = 663.75 JPY
        self.assertAlmostEqual(0.1 * 59.0 * uj_exit, 663.75, places=10)
        self.assertAlmostEqual(1.0 * 59.0 * uj_exit, 6637.50, places=10)

    def test_2_equity_funding_markup_penalizes_both_long_and_short_and_zero_future_rate_leak(self) -> None:
        # Macro table: Thu 2018-01-04 22:00Z -> US2Y=2.0%, Fri 2018-01-05 22:00Z -> US2Y=3.0%, Mon 2018-01-08 22:00Z -> US2Y=9.0% (future!)
        macro_rows = [
            {"series_col": "r_usd_2y_pct", "obs_date": "2018-01-04", "value": 2.0, "available_at_ts_ms": _ts_ms(2018, 1, 4, 22, 0)},
            {"series_col": "r_usd_2y_pct", "obs_date": "2018-01-05", "value": 3.0, "available_at_ts_ms": _ts_ms(2018, 1, 5, 22, 0)},
            {"series_col": "r_usd_2y_pct", "obs_date": "2018-01-08", "value": 9.0, "available_at_ts_ms": _ts_ms(2018, 1, 8, 22, 0)},
            {"series_col": "r_jpy_2y_pct", "obs_date": "2018-01-04", "value": -0.1, "available_at_ts_ms": _ts_ms(2018, 1, 4, 22, 0)},
        ]
        lookup = CausalSovereignRateLookup(pd.DataFrame(macro_rows))

        # Trade held Fri 2018-01-05 .. Tue 2018-01-09 -> 4 calendar days: Jan 5, Jan 6, Jan 7, Jan 8
        # Query times:
        #   Jan 5 00:00Z -> latest <= Jan 5 00:00Z is Jan 4 22:00Z (r=2.0%)
        #   Jan 6 00:00Z -> latest <= Jan 6 00:00Z is Jan 5 22:00Z (r=3.0%)
        #   Jan 7 00:00Z -> latest <= Jan 7 00:00Z is Jan 5 22:00Z (r=3.0%)
        #   Jan 8 00:00Z -> latest <= Jan 8 00:00Z is Jan 5 22:00Z (r=3.0%) [Jan 8 22:00Z is FUTURE!]
        entry_open = 3650.0  # daily_unit = 3650 / 365 = 10.0 pts per 100% rate -> 0.1 pts per 1% rate!
        f_long = lookup.compute_trade_funding_pts(
            symbol="US500", direction_sign=1, entry_open=entry_open,
            entry_date_str="2018-01-05", exit_date_str="2018-01-09",
        )
        self.assertEqual(f_long["realized_cal_days"], 4)
        self.assertAlmostEqual(f_long["mean_rate_2y_pct"], (2.0 + 3.0 + 3.0 + 3.0) / 4.0, places=10)
        # Sum of r_2y = 11.0%; with 0bp -> -11.0 * 0.1 = -1.10 pts; with 200bp (+2%*4=8%) -> -(19.0)*0.1 = -1.90 pts
        self.assertAlmostEqual(f_long["funding_pts_0bp"], -1.10, places=10)
        self.assertAlmostEqual(f_long["funding_pts_200bp"], -1.90, places=10)
        self.assertAlmostEqual(f_long["funding_pts_300bp"], -2.30, places=10)
        self.assertAlmostEqual(f_long["funding_pts_400bp"], -2.70, places=10)
        # Higher markup ALWAYS penalizes LONG
        self.assertLess(f_long["funding_pts_400bp"], f_long["funding_pts_300bp"])
        self.assertLess(f_long["funding_pts_300bp"], f_long["funding_pts_200bp"])
        self.assertLess(f_long["funding_pts_200bp"], f_long["funding_pts_0bp"])

        # SHORT: +(r - markup)/100 * daily_unit -> 0bp: +1.10; 200bp: +(11-8)*0.1=+0.30; 300bp: +(11-12)*0.1=-0.10; 400bp: -0.50
        f_short = lookup.compute_trade_funding_pts(
            symbol="US500", direction_sign=-1, entry_open=entry_open,
            entry_date_str="2018-01-05", exit_date_str="2018-01-09",
        )
        self.assertAlmostEqual(f_short["funding_pts_0bp"], +1.10, places=10)
        self.assertAlmostEqual(f_short["funding_pts_200bp"], +0.30, places=10)
        self.assertAlmostEqual(f_short["funding_pts_300bp"], -0.10, places=10)
        self.assertAlmostEqual(f_short["funding_pts_400bp"], -0.50, places=10)
        # Higher markup ALWAYS penalizes SHORT too!
        self.assertLess(f_short["funding_pts_400bp"], f_short["funding_pts_300bp"])
        self.assertLess(f_short["funding_pts_300bp"], f_short["funding_pts_200bp"])
        self.assertLess(f_short["funding_pts_200bp"], f_short["funding_pts_0bp"])

        # Same-day SL hit incurs 0 calendar days & 0 funding
        f_same = lookup.compute_trade_funding_pts(
            symbol="US500", direction_sign=1, entry_open=entry_open,
            entry_date_str="2018-01-05", exit_date_str="2018-01-05",
        )
        self.assertEqual(f_same["realized_cal_days"], 0)
        self.assertEqual(f_same["funding_pts_200bp"], 0.0)

        # Zero future rate leak: corrupting 2018-01-08 22:00Z from 9.0% to 99.0% produces bit-identical funding!
        macro_rows_corr = [dict(r) for r in macro_rows]
        macro_rows_corr[2]["value"] = 99.0
        lookup_corr = CausalSovereignRateLookup(pd.DataFrame(macro_rows_corr))
        f_long_corr = lookup_corr.compute_trade_funding_pts(
            symbol="US500", direction_sign=1, entry_open=entry_open,
            entry_date_str="2018-01-05", exit_date_str="2018-01-09",
        )
        self.assertEqual(f_long, f_long_corr)

    def test_3_exit_b_next_bar_be_protection_zero_intrabar_optimism_and_live_slot_release(self) -> None:
        dates = ["2018-02-01", "2018-02-02", "2018-02-05", "2018-02-06", "2018-02-07"]
        open_ts = np.array([_ts_ms(2018, 2, d, 14, 30) for d in (1, 2, 5, 6, 7)], dtype=np.int64)
        close_ts = np.array([_ts_ms(2018, 2, d, 21, 0) for d in (1, 2, 5, 6, 7)], dtype=np.int64)

        # (a) Zero intrabar optimism: day 0 has High=+2R AND Low <= init_sl -> MUST exit SL_HIT, NOT BE_SL!
        sim_opt = simulate_daily_ohlc_trade(
            opens=np.array([2800.0, 2810.0, 2820.0, 2830.0, 2840.0]),
            highs=np.array([2900.0, 2820.0, 2830.0, 2840.0, 2850.0]),
            lows=np.array([2750.0, 2800.0, 2810.0, 2820.0, 2830.0]),  # init_sl = 2760 -> breached on bar 0!
            closes=np.array([2890.0, 2815.0, 2825.0, 2835.0, 2845.0]),
            open_ts_ms=open_ts, close_ts_ms=close_ts, trade_dates=dates,
            entry_idx=0, horizon_bars=5, direction_sign=1,
            planned_sl_pts=40.0, atr14_entry=30.0, base_friction_pts=1.0,
            exit_mode="EXIT_B_BE_TRAIL",
        )
        self.assertEqual(sim_opt["exit_reason"], "SL_HIT")
        self.assertAlmostEqual(sim_opt["exit_price"], 2760.0, places=10)
        self.assertFalse(sim_opt["be_activated"])

        # (b) Strict k+1 BE activation: day 0 High=2845 (>= 2800+40+1=2841), Low=2790 (> 2760) -> activates BE for day 1!
        # Day 1 dips to Low=2798 (<= be_level=2801) -> exits BE_SL at 2801.0 (trail = 2845 - 1.5*30 = 2800 < 2801)
        sim_be = simulate_daily_ohlc_trade(
            opens=np.array([2800.0, 2830.0, 2820.0, 2830.0, 2840.0]),
            highs=np.array([2845.0, 2835.0, 2830.0, 2840.0, 2850.0]),
            lows=np.array([2790.0, 2798.0, 2810.0, 2820.0, 2830.0]),
            closes=np.array([2835.0, 2820.0, 2825.0, 2835.0, 2845.0]),
            open_ts_ms=open_ts, close_ts_ms=close_ts, trade_dates=dates,
            entry_idx=0, horizon_bars=5, direction_sign=1,
            planned_sl_pts=40.0, atr14_entry=30.0, base_friction_pts=1.0,
            exit_mode="EXIT_B_BE_TRAIL",
        )
        self.assertEqual(sim_be["exit_reason"], "BE_SL")
        self.assertTrue(sim_be["be_activated"])
        self.assertAlmostEqual(sim_be["exit_price"], 2801.0, places=10)
        self.assertEqual(sim_be["bars_held"], 2)

        # (c) Trailing stop & Gap-through-trail on k=1: day 0 High=2920 -> trail = 2920 - 1.5*30 = 2875 > 2801
        # Day 1 opens at 2860 (< 2875) -> GAP_THROUGH_TRAIL_SL at 2860.0!
        sim_tr = simulate_daily_ohlc_trade(
            opens=np.array([2800.0, 2860.0, 2870.0, 2880.0, 2890.0]),
            highs=np.array([2920.0, 2880.0, 2890.0, 2900.0, 2910.0]),
            lows=np.array([2790.0, 2850.0, 2860.0, 2870.0, 2880.0]),
            closes=np.array([2910.0, 2870.0, 2880.0, 2890.0, 2900.0]),
            open_ts_ms=open_ts, close_ts_ms=close_ts, trade_dates=dates,
            entry_idx=0, horizon_bars=5, direction_sign=1,
            planned_sl_pts=40.0, atr14_entry=30.0, base_friction_pts=1.0,
            exit_mode="EXIT_B_BE_TRAIL",
        )
        self.assertEqual(sim_tr["exit_reason"], "GAP_THROUGH_TRAIL_SL")
        self.assertTrue(sim_tr["gap_through_sl_flag"])
        self.assertAlmostEqual(sim_tr["exit_price"], 2860.0, places=10)
        self.assertAlmostEqual(sim_tr["gap_slippage_pts"], 15.0, places=10)

        # (d) Live-Slot-Release 1 pos/index: US500 trade 0 stopped on day 1 releases slot for day 2 (while blocked on day 1);
        # JP225 runs concurrently on day 1!
        lsr_in = pd.DataFrame(
            [
                {"symbol": "US500", "entry_ts_ms": 100, "actual_exit_ts_ms": 200, "tid": "U1"},
                {"symbol": "US500", "entry_ts_ms": 150, "actual_exit_ts_ms": 300, "tid": "U2_blocked"},
                {"symbol": "JP225", "entry_ts_ms": 120, "actual_exit_ts_ms": 250, "tid": "J1_concurrent"},
                {"symbol": "US500", "entry_ts_ms": 201, "actual_exit_ts_ms": 350, "tid": "U3_released"},
                {"symbol": "JP225", "entry_ts_ms": 250, "actual_exit_ts_ms": 400, "tid": "J2_tie_blocked"},
                {"symbol": "JP225", "entry_ts_ms": 251, "actual_exit_ts_ms": 400, "tid": "J3_released"},
            ]
        )
        lsr_out = select_live_slot_release_1pos_per_index(lsr_in)
        self.assertEqual(lsr_out["tid"].tolist(), ["U1", "J1_concurrent", "U3_released", "J3_released"])

    def test_4_oos_gate1_fail_closed_cochran_q_unconditional_benchmark_and_9cell_conservation(self) -> None:
        # (a) OOS fail-closed on macro & USDJPY lookup
        bad_macro = pd.DataFrame(
            [
                {"series_col": "r_usd_2y_pct", "obs_date": "2022-01-03", "value": 0.78, "available_at_ts_ms": OOS_START_MS + 100_000},
                {"series_col": "r_jpy_2y_pct", "obs_date": "2021-12-30", "value": -0.09, "available_at_ts_ms": _ts_ms(2021, 12, 30, 22, 0)},
            ]
        )
        with self.assertRaises(RuntimeError):
            CausalSovereignRateLookup(bad_macro)

        with self.assertRaises(RuntimeError):
            CausalUsdjpyExitLookup(pd.DataFrame([{"bar_close_ts_ms": OOS_START_MS, "close": 115.0}]))

        # (b) Gate 1 Stage 1 population mismatch fail-closed
        tiny_ledger = pd.DataFrame(
            [{"symbol": "US500", "common_causal_valid": True, "signal_track_a_all": True,
              "signal_track_a_nonoverlap": True, "signal_track_b_nonoverlap": False}]
        )
        with self.assertRaises(RuntimeError):
            verify_stage1_population(tiny_ledger)

        # (c) Hand-reconciled Cochran Q & I^2:
        # Group 1: mu=0.40, se=0.10 (w=100); Group 2: mu=0.00, se=0.10 (w=100)
        # mu_fe = 0.20; Q = 100*(0.20)^2 + 100*(-0.20)^2 = 8.0; df=1; I^2 = (8-1)/8 * 100 = 87.5%
        q_res = compute_cochran_q_heterogeneity(
            {"US500": {"mean_r": 0.40, "se_hac": 0.10}, "JP225": {"mean_r": 0.00, "se_hac": 0.10}}
        )
        self.assertAlmostEqual(q_res["fixed_effect_mean_r"], 0.20, places=10)
        self.assertAlmostEqual(q_res["cochran_q"], 8.0, places=10)
        self.assertAlmostEqual(q_res["i_squared_pct"], 87.5, places=10)
        self.assertTrue(q_res["heterogeneous_p05"])

        # (d) Excess alpha Welch test (positive lift & zero-variance safety under -W error)
        ex_pos = compute_excess_alpha_welch(
            np.array([0.4, 0.5, 0.6, 0.45, 0.55, 0.5]),
            np.array([0.0, 0.05, -0.05, 0.02, -0.02, 0.0]),
            strat_label="S", bench_label="B",
        )
        self.assertGreater(ex_pos["excess_mean_r"], 0.4)
        self.assertTrue(ex_pos["beats_benchmark_p05_1side"])

        ex_const = compute_excess_alpha_welch(
            np.array([0.1, 0.1, 0.1, 0.1]),
            np.array([0.1, 0.1, 0.1, 0.1]),
            strat_label="S0", bench_label="B0",
        )
        self.assertIsNone(ex_const["welch_t_stat"])

        # (e) 9-cell conservation & PSEUDO_PLATEAU_WARNING
        rows = []
        # Make axis1=[0,5) strongly positive (+0.8, n=12), axis1=[5,10) strongly positive (+0.6, n=12),
        # axis1=[10,15] negative (-0.2, n=12) -> prefix cumulative positive while peripheral slice negative -> WARNING!
        for a1, r_val in zip(TRACK_A_AXIS1_LABELS, (0.8, 0.6, -0.2)):
            for a2 in TRACK_A_AXIS2_LABELS:
                for _ in range(4):
                    rows.append(
                        {
                            "axis1_bin": a1,
                            "axis2_bin": a2,
                            "grid_9cell_id": f"{a1}|{a2}",
                            "r_s01_base_fund_200bp": r_val,
                        }
                    )
        g = compute_grid_and_marginals(pd.DataFrame(rows), track="TRACK_A")
        self.assertTrue(g["conservation_n_exact"])
        self.assertEqual(g["conservation_total_n"], 36)
        self.assertTrue(g["pseudo_plateau_warning"])

    def test_5_bonferroni_m2_m4_domestic_10x_cfd_micro_vs_standard_and_official_verdict(self) -> None:
        # (a) Bonferroni M=2 vs M=4 strict ordering
        rng = np.random.default_rng(42)
        arr = rng.normal(loc=0.35, scale=0.80, size=100)
        st = compute_r_stats(arr, bonf_m2=2, bonf_m4=4)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])

        # (b) Mode 1 (gsr_audit_core OFFICIAL_AUDIT) & Mode 2-A MICRO vs STANDARD 10x CFD
        # 2 concurrent trades: US500 (open=4500, usdjpy=115 -> MICRO margin=5,175 JPY; STANDARD margin=51,750 JPY > 50k -> SKIPPED!)
        # and JP225 (open=28000 -> MICRO margin=2,800 JPY; STANDARD margin=28,000 JPY <= 50k -> EXECUTED!)
        df_cap = pd.DataFrame(
            [
                {
                    "symbol": "US500",
                    "direction_sign": 1,
                    "planned_sl_pts": 50.0,
                    "entry_open": 4500.0,
                    "fx_jpy_entry_causal": 115.0,
                    "usdjpy_exit_causal": 115.0,
                    "entry_ts_ms": 1000,
                    "actual_entry_ts_ms": 1000,
                    "actual_exit_ts_ms": 3000,
                    "net_pts_s01_base_fund_200bp": 50.0,  # +1R
                },
                {
                    "symbol": "JP225",
                    "direction_sign": 1,
                    "planned_sl_pts": 400.0,
                    "entry_open": 28000.0,
                    "fx_jpy_entry_causal": 1.0,
                    "usdjpy_exit_causal": 1.0,
                    "entry_ts_ms": 1500,
                    "actual_entry_ts_ms": 1500,
                    "actual_exit_ts_ms": 2500,
                    "net_pts_s01_base_fund_200bp": -400.0,  # -1R
                },
            ]
        )
        m1 = simulate_mode1_via_audit_core(df_cap)
        self.assertTrue(m1["eligible_for_official_audit"])
        self.assertAlmostEqual(m1["net_profit_jpy"], 0.0, places=6)

        m2_micro = simulate_domestic_10x_equity_cfd_mode2a(df_cap, contract_tier="MICRO")
        self.assertEqual(m2_micro["executed_trades"], 2)
        self.assertEqual(m2_micro["margin_skipped_trades"], 0)
        self.assertEqual(m2_micro["max_concurrent_positions"], 2)
        # Peak concurrent margin = 5175 + 2800 = 7975 JPY -> MMR = 50000 / 7975 * 100 = 626.96%
        self.assertAlmostEqual(m2_micro["peak_concurrent_margin_jpy"], 7975.0, places=2)
        # Net JPY = US500 (0.1*50*115=+575) + JP225 (1.0*-400=-400) = +175 JPY
        self.assertAlmostEqual(m2_micro["net_profit_jpy"], 175.0, places=2)

        m2_std = simulate_domestic_10x_equity_cfd_mode2a(df_cap, contract_tier="STANDARD")
        # US500 STANDARD margin = 51,750 > 50,000 -> skipped! Only JP225 executed (margin 28,000, pnl -4,000)
        self.assertEqual(m2_std["executed_trades"], 1)
        self.assertEqual(m2_std["margin_skipped_trades"], 1)
        self.assertAlmostEqual(m2_std["net_profit_jpy"], -4000.0, places=2)

        # (c) Official 4-criteria verdict fail-closed checks
        base_kwargs = dict(
            er_s01_base=0.25, clb_975_t=0.08, clb_bonf2=0.04, er_s02_stress=0.18,
            wf_early_er=0.20, wf_late_er=0.30, best_year_excl_er=0.15,
            profitable_years=5, total_active_years=7,
            us500_er=0.28, jp225_er=0.21,
            mode1_dd_pct=12.0, mode1_ruin=False,
            mode2a_micro_net_profit_jpy=15000.0, mode2a_micro_dd_pct=14.0,
            mode2a_micro_ruin=False, mode2a_micro_min_mmr_pct=500.0,
        )
        v_pass = evaluate_official_w11_verdict(**base_kwargs)
        self.assertTrue(v_pass["all_criteria_passed"])
        self.assertEqual(v_pass["official_verdict"], "IS_PASS_CANDIDATE")

        # Failing >= 5/7 profitable years (4/7) -> FAIL
        v_4yr = evaluate_official_w11_verdict(**{**base_kwargs, "profitable_years": 4})
        self.assertFalse(v_4yr["criterion_3_robustness"])
        self.assertEqual(v_4yr["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Failing BOTH indices positive (JP225 <= 0) -> FAIL
        v_jp = evaluate_official_w11_verdict(**{**base_kwargs, "jp225_er": -0.02})
        self.assertFalse(v_jp["criterion_3_robustness"])
        self.assertEqual(v_jp["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Failing Mode 2-A MICRO DD > 25% -> FAIL
        v_dd = evaluate_official_w11_verdict(**{**base_kwargs, "mode2a_micro_dd_pct": 25.5})
        self.assertFalse(v_dd["criterion_4_capital_50k_10x_micro_cfd"])
        self.assertEqual(v_dd["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")


if __name__ == "__main__":
    unittest.main()
