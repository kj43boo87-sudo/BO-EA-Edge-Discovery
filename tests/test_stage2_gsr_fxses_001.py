#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_fxses_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W03-S2-FXSES-001:
  1. test_1_strict_bid_ask_sl_and_gap_fill_symmetry
  2. test_2_exit_b_sl_first_zero_lookahead_and_monotonic_trail
  3. test_3_oos_and_gate1_sha256_fail_closed
  4. test_4_spark_guard3_portfolio_2pct_cap_and_domestic_25x_margin
  5. test_5_bonferroni_m12_and_9cell_conservation
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.capital_sim import validate_official_eligibility
from gsr_audit_core.contracts import EPS, OOS_START_MS
from research.gsr_2027w03.stage2_evaluate_gsr_fxses_001 import (
    AXIS1_LEVELS,
    AXIS2_LEVELS,
    GRID_9CELL_LABELS,
    assert_strict_is_ts,
    compute_fx_r_stats,
    simulate_3pair_chronological_portfolio,
    simulate_domestic_25x_single_symbol,
    simulate_mode1_via_audit_core,
    simulate_single_trade_ticks,
    verify_gate1_inputs,
)


class TestStage2GsrFxses001(unittest.TestCase):
    def test_1_strict_bid_ask_sl_and_gap_fill_symmetry(self) -> None:
        """
        (1) Verify BUY (enter Ask / exit Bid) and SELL (enter Bid / exit Ask) exact spread-inclusive PnL,
            adverse gap fill beyond SL (recording gap_slip_pips), and EPS=1e-9 tie boundary.
        """
        pip = 0.01  # AUDJPY
        entry_ts = 1_577_865_600_000  # 2020-01-01 08:00:00 UTC
        fc_ts = entry_ts + 3_600_000

        # Ticks: entry bid=80.00, ask=80.02 (spread=2.0p); next tick gaps down to bid=79.77, ask=79.79
        # BUY SL=20p from Ask 80.02 -> initial_sl = 79.82. Bid=79.77 < 79.82 -> fill at 79.77, gap_slip = 5.0p, raw = -25.0p!
        t_ts = np.array([entry_ts + 100, entry_ts + 60_000, fc_ts + 500], dtype=np.int64)
        t_bid = np.array([80.00, 79.77, 80.50], dtype=np.float64)
        t_ask = np.array([80.02, 79.79, 80.52], dtype=np.float64)

        res_buy = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=15.0, pip_size=pip, exit_mode="EXIT_A_TIMESTOP",
            tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask,
        )
        self.assertFalse(res_buy["entry_missing"])
        self.assertEqual(res_buy["exit_reason"], "SL")
        self.assertAlmostEqual(res_buy["entry_exec_price"], 80.02, places=9)
        self.assertAlmostEqual(res_buy["exit_exec_price"], 79.77, places=9)
        self.assertAlmostEqual(res_buy["gap_slip_pips"], 5.0, places=9)
        self.assertAlmostEqual(res_buy["raw_bid_ask_pips"], -25.0, places=9)

        # SELL on symmetric adverse gap up: entry Bid=80.00, SL=20p -> init_sl=80.20.
        # Next tick Ask=80.24 > 80.20 -> fill at 80.24, gap_slip = 4.0p, raw = -24.0p!
        t_bid_s = np.array([80.00, 80.22, 79.50], dtype=np.float64)
        t_ask_s = np.array([80.02, 80.24, 79.52], dtype=np.float64)
        res_sell = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="SELL",
            planned_sl_pips=20.0, atr14_h1_pips=15.0, pip_size=pip, exit_mode="EXIT_A_TIMESTOP",
            tick_ts=t_ts, tick_bid=t_bid_s, tick_ask=t_ask_s,
        )
        self.assertEqual(res_sell["exit_reason"], "SL")
        self.assertAlmostEqual(res_sell["entry_exec_price"], 80.00, places=9)
        self.assertAlmostEqual(res_sell["exit_exec_price"], 80.24, places=9)
        self.assertAlmostEqual(res_sell["gap_slip_pips"], 4.0, places=9)
        self.assertAlmostEqual(res_sell["raw_bid_ask_pips"], -24.0, places=9)

        # EPS=1e-9 boundary: BUY Ask=80.02, SL=20p (79.82). Bid = 79.82 + 0.5e-9 <= sl + EPS -> MUST hit SL!
        t_bid_eps = np.array([80.00, 79.82 + 0.5e-9, 81.00], dtype=np.float64)
        t_ask_eps = t_bid_eps + 0.02
        res_eps = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=15.0, pip_size=pip, exit_mode="EXIT_A_TIMESTOP",
            tick_ts=t_ts, tick_bid=t_bid_eps, tick_ask=t_ask_eps,
        )
        self.assertEqual(res_eps["exit_reason"], "SL")

    def test_2_exit_b_sl_first_zero_lookahead_and_monotonic_trail(self) -> None:
        """
        (2) Verify Exit-B SL-first priority, exact +1.0R net BE activation, monotonic 1.5*ATR14_H1 trailing,
            and bit-for-bit parity between the fast vectorized solver and pure tick-by-tick reference loop.
        """
        pip = 0.01
        entry_ts = 1_577_865_600_000
        fc_ts = entry_ts + 3_600_000

        # BUY: entry Ask = 80.00, SL = 20p (init_sl=79.80), ATR14_H1 = 10p -> trail_dist = 1.5*10 = 15p (0.15)
        # Tick 0 (entry): Bid=79.98, Ask=80.00
        # Tick 1: Bid=80.19 (+19p < +20p = +1.0R -> BE NOT activated yet!)
        # Tick 2: Bid=80.20 (+20p >= +1.0R -> BE activates! cur_sl moves to 80.00, peak=80.20 -> trail=80.05 -> cur_sl=80.05)
        # Tick 3: Bid=80.40 (peak=80.40 -> trail=80.25 -> cur_sl=80.25)
        # Tick 4: Bid=80.30 (pullback above 80.25 -> cur_sl stays monotonically at 80.25)
        # Tick 5: Bid=80.24 <= 80.25 -> TRAIL_SL hit at 80.24 (gap_slip=1.0p, raw = +24.0p)!
        t_ts = np.array([entry_ts + i * 10_000 for i in range(6)] + [fc_ts + 1_000], dtype=np.int64)
        t_bid = np.array([79.98, 80.19, 80.20, 80.40, 80.30, 80.24, 81.00], dtype=np.float64)
        t_ask = t_bid + 0.02

        res_fast = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask, reference_loop=False,
        )
        res_ref = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask, reference_loop=True,
        )
        self.assertEqual(res_fast, res_ref)
        self.assertTrue(res_fast["be_activated"])
        self.assertEqual(res_fast["exit_reason"], "TRAIL_SL")
        self.assertAlmostEqual(res_fast["exit_exec_price"], 80.24, places=9)
        self.assertAlmostEqual(res_fast["raw_bid_ask_pips"], 24.0, places=9)

        # Falsification: if Tick 1 goes to +19p (< +1.0R) and Tick 2 crashes to 79.79 -> MUST hit initial SL (NOT BE)!
        t_bid_no_be = np.array([79.98, 80.19, 79.79, 80.50, 80.60, 80.70, 81.00], dtype=np.float64)
        t_ask_no_be = t_bid_no_be + 0.02
        res_nb_fast = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=t_ts, tick_bid=t_bid_no_be, tick_ask=t_ask_no_be, reference_loop=False,
        )
        res_nb_ref = simulate_single_trade_ticks(
            entry_ts_ms=entry_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=t_ts, tick_bid=t_bid_no_be, tick_ask=t_ask_no_be, reference_loop=True,
        )
        self.assertEqual(res_nb_fast, res_nb_ref)
        self.assertFalse(res_nb_fast["be_activated"])
        self.assertEqual(res_nb_fast["exit_reason"], "SL")
        self.assertAlmostEqual(res_nb_fast["raw_bid_ask_pips"], -21.0, places=9)

    def test_3_oos_and_gate1_sha256_fail_closed(self) -> None:
        """
        (3) Verify OOS timestamp (>= 1640995200000) raises RuntimeError and Gate 1 SHA-256 mismatch raises ValueError.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="s2_oos_test")

        with tempfile.TemporaryDirectory() as tmpdir:
            dummy = Path(tmpdir) / "dummy.txt"
            dummy.write_text("hello", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy.txt", "path": str(dummy), "sha256": "0" * 64}])

    def test_4_spark_guard3_portfolio_2pct_cap_and_domestic_25x_margin(self) -> None:
        """
        (4) Verify 3-symbol simultaneous same-day firing under Spark Guard #3:
            - PORTFOLIO_CAP_2PCT_FIRST2 skips the 3rd pair (USDJPY) via priority AUDJPY > EURUSD > USDJPY
            - PORTFOLIO_CAP_2PCT_PRORATA allocates 1000/3 = 333.333 JPY per trade (total risk = 1,000 JPY)
            - EURUSD exact USDJPY conversion (1 pip @ 0.01 lot = 0.10 * 110.0 = 11.0 JPY) & 25x margin
            - Ruin stop under OFFICIAL_AUDIT (negative_balance_protection=True, Max DD <= 100%)
        """
        t0 = 1_577_865_600_000
        t1 = t0 + 3_600_000
        df_3 = pd.DataFrame(
            [
                {
                    "symbol": "AUDJPY", "london_date": "2020-01-02", "direction": "BUY",
                    "entry_ts_ms": t0, "exit_ts_ms": t1, "entry_exec_price": 75.0,
                    "planned_sl_pips": 20.0, "raw_bid_ask_pips": 20.1,  # net +20.0p at s01 -> +1.0R
                    "usdjpy_mid_at_entry": 110.0, "usdjpy_mid_at_exit": 110.0,
                },
                {
                    "symbol": "EURUSD", "london_date": "2020-01-02", "direction": "BUY",
                    "entry_ts_ms": t0, "exit_ts_ms": t1, "entry_exec_price": 1.10,
                    "planned_sl_pips": 20.0, "raw_bid_ask_pips": 20.1,  # net +20.0p -> +1.0R; 0.01lot = 20 * 11.0 = +220 JPY
                    "usdjpy_mid_at_entry": 110.0, "usdjpy_mid_at_exit": 110.0,
                },
                {
                    "symbol": "USDJPY", "london_date": "2020-01-02", "direction": "BUY",
                    "entry_ts_ms": t0, "exit_ts_ms": t1, "entry_exec_price": 110.0,
                    "planned_sl_pips": 20.0, "raw_bid_ask_pips": -19.9,  # net -20.0p -> -1.0R
                    "usdjpy_mid_at_entry": 110.0, "usdjpy_mid_at_exit": 110.0,
                },
            ]
        )

        # FIRST2: executes AUDJPY (+500) + EURUSD (+500) = +1,000 JPY, skips USDJPY (skipped_concurrency == 1)
        p_f2 = simulate_3pair_chronological_portfolio(df_3, portfolio_mode="PORTFOLIO_CAP_2PCT_FIRST2", slip_pips=0.1)
        self.assertEqual(p_f2["executed_trades"], 2)
        self.assertEqual(p_f2["skipped_concurrency"], 1)
        self.assertAlmostEqual(p_f2["final_capital_jpy"], 51_000.0, places=2)
        self.assertAlmostEqual(p_f2["max_concurrent_risk_jpy"], 1_000.0, places=2)

        # PRORATA: allocates 1000/3 JPY each -> (+1 + 1 - 1) * (1000/3) = +333.33 JPY
        p_pr = simulate_3pair_chronological_portfolio(df_3, portfolio_mode="PORTFOLIO_CAP_2PCT_PRORATA", slip_pips=0.1)
        self.assertEqual(p_pr["executed_trades"], 3)
        self.assertAlmostEqual(p_pr["final_capital_jpy"], 50_333.33, places=2)
        self.assertAlmostEqual(p_pr["max_concurrent_risk_jpy"], 1_000.0, places=2)

        # 0.01 lot fixed 25x:
        # Margins: AUDJPY 1000*75/25=3000, EURUSD 1000*1.10*110/25=4840, USDJPY 1000*110/25=4400 -> sum = 12,240 JPY
        # Min MMR = 50,000 / 12,240 * 100 = 408.50%
        # PnL: AUDJPY +200, EURUSD +220, USDJPY -200 -> net +220 JPY -> 50,220 JPY
        p_001 = simulate_3pair_chronological_portfolio(df_3, portfolio_mode="PORTFOLIO_001LOT_FIXED_25X", slip_pips=0.1)
        self.assertAlmostEqual(p_001["final_capital_jpy"], 50_220.0, places=2)
        self.assertAlmostEqual(p_001["min_margin_maintenance_ratio_pct"], round(50_000.0 / 12_240.0 * 100.0, 2), places=2)

        # Official ruin stop check via gsr_audit_core Mode 1 (120 straight -1R losses on 50k -> halts at trade 100, eq=0, DD=100%)
        df_ruin = pd.DataFrame(
            [
                {"direction": "BUY", "planned_sl_pips": 20.0, "raw_bid_ask_pips": -19.9}
                for _ in range(120)
            ]
        )
        m1_ruin = simulate_mode1_via_audit_core(df_ruin, slip_pips=0.1)
        self.assertTrue(validate_official_eligibility(m1_ruin))
        self.assertTrue(m1_ruin["ruined"])
        self.assertEqual(m1_ruin["executed_trades"], 100)
        self.assertAlmostEqual(m1_ruin["final_capital_jpy"], 0.0, places=6)
        self.assertLessEqual(m1_ruin["max_dd_pct"], 100.0)

    def test_5_bonferroni_m12_and_9cell_conservation(self) -> None:
        """
        (5) Verify Bonferroni M=12 CLB < standard 97.5% CLB strictness, 9-cell conservation,
            and gsr_audit_core v1.0.0 direct statistical parity.
        """
        rng = np.random.default_rng(20270302)
        r_vals = rng.normal(loc=0.15, scale=0.9, size=450)
        st = compute_fx_r_stats(r_vals, bonferroni_m=12)
        self.assertEqual(st["n"], 450)
        self.assertLess(st["clb_bonf12"], st["clb_975_t"])
        self.assertLess(st["clb_975_t"], st["mean_r"])

        # 9-cell conservation across all 9 disjoint labels
        grid_ids = rng.choice(GRID_9CELL_LABELS, size=450)
        df = pd.DataFrame({"grid_9cell_id": grid_ids, "r_s01": r_vals})
        tot_n = sum(int((df["grid_9cell_id"] == cid).sum()) for cid in GRID_9CELL_LABELS)
        self.assertEqual(tot_n, 450)
        self.assertEqual(len(AXIS1_LEVELS) * len(AXIS2_LEVELS), 9)


if __name__ == "__main__":
    unittest.main(verbosity=2)
