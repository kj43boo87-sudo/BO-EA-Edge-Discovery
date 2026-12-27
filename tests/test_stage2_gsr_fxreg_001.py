#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_fxreg_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W04-S2-FXREG-001:
  1. test_1_exit_b_strict_bid_ask_sl_first_and_parity
  2. test_2_oos_and_gate1_sha256_fail_closed
  3. test_3_strengthened_hurdle_clb_plus005_and_monday_excluded_gate
  4. test_4_ablation_complement_conservation_and_bonf_m2
  5. test_5_2pair_portfolio_concurrent_risk_2pct_and_25x_mmr
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w04.stage2_evaluate_gsr_fxreg_001 import (
    assert_strict_is_ts,
    compute_fx_r_stats,
    compute_welch_complement_test,
    evaluate_strengthened_gates,
    read_is_tick_parquet_checked,
    simulate_2pair_chronological_portfolio,
    simulate_single_trade_ticks,
    verify_gate1_inputs,
)


class TestStage2GsrFxreg001(unittest.TestCase):
    def test_1_exit_b_strict_bid_ask_sl_first_and_parity(self) -> None:
        """
        (1) Verify BUY/SELL strict Bid/Ask fills, tick-level SL-first priority, +1.0R net BE activation,
            monotonic 1.5*ATR14_H1 trailing stop, and bit-for-bit parity between vectorized solver
            and pure tick-by-tick reference loop.
        """
        pip = 0.01
        t0 = 1_577_865_600_000
        fc = t0 + 10 * 3_600_000

        # BUY case: enter Ask=100.02, SL=20p (init_sl=99.82), ATR14_H1=10p -> trail_dist=15p.
        # Tick 1: Bid=100.22 (+20p >= +1.0R net) -> BE activates! SL moves to 100.02, trail=100.22-0.15=100.07 -> cur_sl=100.07.
        # Tick 2: Bid=100.40 -> peak=100.40, trail=100.40-0.15=100.25 -> cur_sl=100.25.
        # Tick 3: Bid=100.30 -> peak stays 100.40, cur_sl stays monotonic 100.25.
        # Tick 4: Bid=100.23 <= 100.25 -> TRAIL_SL hit with 2p gap slip -> exit_exec=100.23, raw_pips=+21.0p!
        t_ts = np.array([t0, t0 + 1_000, t0 + 2_000, t0 + 3_000, t0 + 4_000, fc], dtype=np.int64)
        t_bid = np.array([100.00, 100.22, 100.40, 100.30, 100.23, 100.50], dtype=np.float64)
        t_ask = t_bid + 0.02

        fast_b = simulate_single_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=fc, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask, reference_loop=False,
        )
        ref_b = simulate_single_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=fc, direction="BUY",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask, reference_loop=True,
        )
        self.assertEqual(fast_b, ref_b)
        self.assertEqual(fast_b["exit_reason"], "TRAIL_SL")
        self.assertTrue(fast_b["be_activated"])
        self.assertAlmostEqual(fast_b["entry_exec_price"], 100.02, places=9)
        self.assertAlmostEqual(fast_b["exit_exec_price"], 100.23, places=9)
        self.assertAlmostEqual(fast_b["gap_slip_pips"], 2.0, places=9)
        self.assertAlmostEqual(fast_b["raw_bid_ask_pips"], 21.0, places=9)

        # SELL symmetry & SL-first check: enter Bid=100.00, SL=20p (init_sl=100.20).
        # Tick 1 hits Ask=100.22 >= 100.20 BEFORE Tick 2 drops to Ask=99.50 -> must exit SL at Tick 1!
        s_bid = np.array([100.00, 100.20, 99.48, 99.40], dtype=np.float64)
        s_ask = s_bid + 0.02
        s_ts = np.array([t0, t0 + 1_000, t0 + 2_000, fc], dtype=np.int64)
        fast_s = simulate_single_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=fc, direction="SELL",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=s_ts, tick_bid=s_bid, tick_ask=s_ask, reference_loop=False,
        )
        ref_s = simulate_single_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=fc, direction="SELL",
            planned_sl_pips=20.0, atr14_h1_pips=10.0, pip_size=pip,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=s_ts, tick_bid=s_bid, tick_ask=s_ask, reference_loop=True,
        )
        self.assertEqual(fast_s, ref_s)
        self.assertEqual(fast_s["exit_reason"], "SL")
        self.assertFalse(fast_s["be_activated"])
        self.assertAlmostEqual(fast_s["raw_bid_ask_pips"], -22.0, places=9)

    def test_2_oos_and_gate1_sha256_fail_closed(self) -> None:
        """
        (2) Verify OOS timestamp (>= 1640995200000) raises RuntimeError and Gate 1 SHA-256 mismatch raises ValueError.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1_000, OOS_START_MS], dtype=np.int64), context="unit_oos")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "bad_ticks.parquet"
            df = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 1_000, OOS_START_MS], dtype=np.int64),
                    "bid": [115.0, 115.1],
                    "ask": [115.01, 115.11],
                }
            )
            pq.write_table(pa.Table.from_pandas(df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_tick_parquet_checked(bad_pq, context="unit_pq")

            sample_txt = Path(tmpdir) / "dummy.txt"
            sample_txt.write_text("hello", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy.txt", "path": str(sample_txt), "sha256": "0" * 64}])

    def test_3_strengthened_hurdle_clb_plus005_and_monday_excluded_gate(self) -> None:
        """
        (3) Falsify strengthened anti-snooping gates:
            - Case A: CLB = +0.02 R (> 0 but <= +0.05 R) MUST FAIL strengthened Gate 2!
            - Case B: CLB = +0.08 R (> +0.05 R) but Monday-excluded Tue-Fri E[R] = -0.01 R MUST FAIL Gate 3!
            - Case C: All strengthened hurdles satisfied -> MUST PASS (IS_PASS_CANDIDATE).
        """
        common = dict(
            gate1_ok=True,
            clb_bonf2=0.01,
            boot_er_ci_lower_975=0.02,
            wf_early_er=0.10,
            wf_late_er=0.12,
            best_year_excl_er=0.08,
            pseudo_plateau_warning=False,
            er_s02=0.10,
            mode1_dd_pct=15.0,
            mode1_ruin=False,
            mode2a_dd_pct=8.0,
            mode2a_ruin=False,
        )

        # Case A: CLB = +0.02 R -> Gate 2 FAIL!
        res_a = evaluate_strengthened_gates(clb_975_t=0.02, monday_excl_er=0.10, **common)
        self.assertFalse(res_a["gate2_pass"])
        self.assertFalse(res_a["gate2_breakdown"]["clb_gt_plus005"])
        self.assertTrue(res_a["gate3_pass"])
        self.assertEqual(res_a["verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Case B: Monday-excluded Tue-Fri negative -> Gate 3 FAIL!
        res_b = evaluate_strengthened_gates(clb_975_t=0.08, monday_excl_er=-0.01, **common)
        self.assertTrue(res_b["gate2_pass"])
        self.assertFalse(res_b["gate3_pass"])
        self.assertFalse(res_b["gate3_breakdown"]["monday_excl_gt_0"])
        self.assertEqual(res_b["verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Case C: All strengthened hurdles met -> IS_PASS_CANDIDATE!
        res_c = evaluate_strengthened_gates(clb_975_t=0.08, monday_excl_er=0.07, **common)
        self.assertTrue(res_c["all_gates_pass"])
        self.assertEqual(res_c["verdict"], "IS_PASS_CANDIDATE")

    def test_4_ablation_complement_conservation_and_bonf_m2(self) -> None:
        """
        (4) Verify BASE_CORE == PRIMARY_PASS + OUTSIDE_PRIMARY population & sum_r conservation,
            Welch complement test sign, and strictness Bonferroni M=2 CLB < standard 97.5% CLB.
        """
        rng = np.random.default_rng(42)
        r_prim = rng.normal(loc=0.25, scale=1.1, size=200)
        r_out = rng.normal(loc=0.00, scale=1.1, size=900)
        r_base = np.concatenate([r_prim, r_out])

        st_prim = compute_fx_r_stats(r_prim, bonferroni_m=2)
        st_out = compute_fx_r_stats(r_out, bonferroni_m=2)
        st_base = compute_fx_r_stats(r_base, bonferroni_m=2)

        # Population and sum_r conservation
        self.assertEqual(st_base["n"], st_prim["n"] + st_out["n"])
        self.assertAlmostEqual(st_base["sum_r"], st_prim["sum_r"] + st_out["sum_r"], places=9)

        # Bonferroni M=2 strictness
        self.assertIsNotNone(st_prim["clb_975_t"])
        self.assertIsNotNone(st_prim["clb_bonf2"])
        self.assertLess(st_prim["clb_bonf2"], st_prim["clb_975_t"])

        # Welch complement test detects positive lift
        wt = compute_welch_complement_test(r_prim, r_out)
        self.assertGreater(wt["delta_er"], 0.0)
        self.assertGreater(wt["welch_t"], 0.0)
        self.assertLess(wt["welch_p_1side_gt"], 0.05)

    def test_5_2pair_portfolio_concurrent_risk_2pct_and_25x_mmr(self) -> None:
        """
        (5) Verify 2-pair same-day firing under Spark Guard #3:
            - PORTFOLIO_2PAIR_1R_500JPY caps max concurrent risk at exactly 1,000 JPY (2.0%)
            - PORTFOLIO_2PAIR_001LOT_FIXED_25X computes exact 25x combined margin & min MMR%
            - Simultaneous dual-SL day count matches hand calculation exactly
        """
        t_day1 = 1_578_211_200_000  # 2020-01-05
        t_day2 = t_day1 + 86_400_000
        # Day 1: BOTH USDJPY (@110.00, SL=20p) and AUDJPY (@75.00, SL=20p) fire simultaneously and BOTH hit SL (-20p)
        #   0.01 lot 25x margin on Day 1:
        #     USDJPY = 1000 * 110 / 25 = 4,400 JPY
        #     AUDJPY = 1000 * 75 / 25  = 3,000 JPY
        #     Combined margin = 7,400 JPY -> MMR at entry (eq=50,000) = 50,000 / 7,400 * 100 = 675.68%
        # Day 2: Only USDJPY fires and wins (+40p) -> 1 overlapping day, 1 dual-SL day
        df_pf = pd.DataFrame(
            [
                {
                    "symbol": "USDJPY", "london_date": "2020-01-05",
                    "entry_ts_ms": t_day1, "exit_ts_ms": t_day1 + 3_600_000,
                    "entry_exec_price": 110.00, "planned_sl_pips": 20.0,
                    "raw_bid_ask_pips": -19.9, "r_s01": -1.0, "exit_reason": "SL",
                },
                {
                    "symbol": "AUDJPY", "london_date": "2020-01-05",
                    "entry_ts_ms": t_day1, "exit_ts_ms": t_day1 + 3_600_000,
                    "entry_exec_price": 75.00, "planned_sl_pips": 20.0,
                    "raw_bid_ask_pips": -19.9, "r_s01": -1.0, "exit_reason": "SL",
                },
                {
                    "symbol": "USDJPY", "london_date": "2020-01-06",
                    "entry_ts_ms": t_day2, "exit_ts_ms": t_day2 + 3_600_000,
                    "entry_exec_price": 110.00, "planned_sl_pips": 20.0,
                    "raw_bid_ask_pips": 40.1, "r_s01": 2.0, "exit_reason": "TIME_STOP",
                },
            ]
        )

        p_1r = simulate_2pair_chronological_portfolio(df_pf, portfolio_mode="PORTFOLIO_2PAIR_1R_500JPY", slip_pips=0.1)
        self.assertEqual(p_1r["executed_trades"], 3)
        self.assertEqual(p_1r["max_concurrent_positions"], 2)
        self.assertAlmostEqual(p_1r["max_concurrent_risk_jpy"], 1_000.0, places=6)
        self.assertEqual(p_1r["overlapping_days"], 1)
        self.assertEqual(p_1r["simultaneous_dual_sl_days"], 1)
        # PnL: Day1 (-500 - 500 = -1000) + Day2 (+1000) = 0 -> final 50,000 JPY, max DD = 1000 / 50000 = 2.0%
        self.assertAlmostEqual(p_1r["final_capital_jpy"], 50_000.0, places=2)
        self.assertAlmostEqual(p_1r["max_dd_pct"], 2.0, places=4)

        p_001 = simulate_2pair_chronological_portfolio(df_pf, portfolio_mode="PORTFOLIO_2PAIR_001LOT_FIXED_25X", slip_pips=0.1)
        expected_mmr = round((50_000.0 / (4_400.0 + 3_000.0)) * 100.0, 2)
        self.assertAlmostEqual(p_001["min_margin_maintenance_ratio_pct"], expected_mmr, places=2)
        self.assertEqual(p_001["simultaneous_dual_sl_days"], 1)
        # 0.01 lot PnL: Day1 (-200 - 200 = -400) + Day2 (+400) = 0 -> final 50,000 JPY
        self.assertAlmostEqual(p_001["final_capital_jpy"], 50_000.0, places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
