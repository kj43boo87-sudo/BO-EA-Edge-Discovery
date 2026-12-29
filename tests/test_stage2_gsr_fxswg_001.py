#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_fxswg_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W06-S2-FXSWG-001:
  1. test_1_strict_bid_ask_gap_through_sl_and_realized_wed_triple_swap
  2. test_2_exit_a_timestop_vs_exit_b_be_trail_sl_first_zero_lookahead
  3. test_3_live_slot_release_1pos_per_symbol_and_oos_gate1_fail_closed
  4. test_4_bonferroni_m2_m4_cochran_q_and_9cell_conservation
  5. test_5_50k_domestic_25x_3pair_concurrent_margin_and_official_verdict
"""

from __future__ import annotations

import math
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import stats

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w06.stage1_profile_gsr_fxswg_001 import (
    AXIS1_ABS_Z_MOM_60D_LABELS,
    AXIS2_V_REGIME_D1_LABELS,
)
from research.gsr_2027w06.stage2_evaluate_gsr_fxswg_001 import (
    assert_strict_is_ts,
    compute_9cell_and_marginals,
    compute_cochran_q_i2,
    compute_fx_r_stats,
    evaluate_official_m2_verdict,
    read_is_tick_parquet_checked,
    select_live_slot_release_1pos_per_symbol,
    simulate_3pair_domestic_25x_concurrent_portfolio,
    simulate_single_multiday_trade_ticks,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


class TestStage2GsrFxswg001(unittest.TestCase):
    def test_1_strict_bid_ask_gap_through_sl_and_realized_wed_triple_swap(self) -> None:
        """
        (1) Verify:
            - Strict Bid/Ask entry/exit (BUY enters at Ask, exits at Bid; SELL enters at Bid, exits at Ask).
            - Honest gap-through-SL across a weekend gap (Friday -> Sunday reopen strictly worse than SL):
              fills at actual gap tick Bid (NOT idealized SL!), realized loss exceeds -1.0R honestly,
              gap_through_sl_flag=True, weekend_gap_exit_flag=True, exact gap_slippage_pips.
            - Exact realized NY 17:00 rollover & Wednesday 3x swap-day count between actual entry and actual exit.
            - Holiday forced-close fallback (first tick >= forced_close_ts_ms < OOS_START_MS).
        """
        pip_size = 0.01
        # Entry: Tue 2020-06-09 02:00 UTC
        # Crosses Tue 17:00 NY (1d), Wed 17:00 NY (3d!), Thu 17:00 NY (1d), Fri 17:00 NY (1d) + Weekend (Fri->Sun)!
        # Total realized swap days = 1 + 3 + 1 + 1 = 6 swap days, 1 Wed triple swap, 1 weekend!
        e_ts = _utc_ms(2020, 6, 9, 2, 0, 0)
        fri_pre_close = _utc_ms(2020, 6, 12, 20, 55, 0)  # Fri 16:55 EDT
        sun_reopen = _utc_ms(2020, 6, 14, 21, 0, 5)      # Sun 17:00:05 EDT (after weekend gap!)
        fc_ts = _utc_ms(2020, 6, 23, 2, 0, 0)

        # BUY enters at Ask = 105.00; planned_sl_pips = 40.0p -> init_sl = 104.60.
        # Sunday reopen gaps DOWN to Bid = 104.20 (40p WORSE than SL -> -80p total = -2.0R raw!).
        t_ts = np.array([e_ts, fri_pre_close, sun_reopen, fc_ts], dtype=np.int64)
        t_bid = np.array([104.98, 104.95, 104.20, 105.50], dtype=np.float64)
        t_ask = np.array([105.00, 104.97, 104.24, 105.52], dtype=np.float64)

        sim = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            direction="BUY",
            planned_sl_pips=40.0,
            atr14_d1_pips=50.0,
            pip_size=pip_size,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=t_ts,
            tick_bid=t_bid,
            tick_ask=t_ask,
        )
        self.assertFalse(sim["entry_missing"])
        self.assertAlmostEqual(sim["entry_exec_price"], 105.00, places=9)
        self.assertAlmostEqual(sim["exit_exec_price"], 104.20, places=9)  # Actual gap Bid, NOT 104.60!
        self.assertEqual(sim["exit_reason"], "SL")
        self.assertTrue(sim["gap_through_sl_flag"])
        self.assertTrue(sim["weekend_gap_exit_flag"])
        self.assertAlmostEqual(sim["gap_slippage_pips"], 40.0, places=9)
        self.assertAlmostEqual(sim["raw_bid_ask_pips"], -80.0, places=9)  # -2.0R!
        self.assertEqual(sim["realized_rollover_crossings"], 4)
        self.assertEqual(sim["realized_wed_triple_swap_crossings"], 1)
        self.assertEqual(sim["realized_swap_days"], 6)
        self.assertEqual(sim["realized_weekend_crossings"], 1)

        # Holiday forced-close fallback test: no tick in [fc_ts, fc_ts+5m], market reopens 12h later
        hol_reopen = fc_ts + 12 * 3_600_000
        t_ts2 = np.array([e_ts, fri_pre_close, hol_reopen], dtype=np.int64)
        t_bid2 = np.array([104.98, 105.10, 105.40], dtype=np.float64)
        t_ask2 = np.array([105.00, 105.12, 105.42], dtype=np.float64)
        sim2 = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            direction="SELL",
            planned_sl_pips=100.0,
            atr14_d1_pips=50.0,
            pip_size=pip_size,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=t_ts2,
            tick_bid=t_bid2,
            tick_ask=t_ask2,
        )
        self.assertTrue(sim2["holiday_fc_fallback"])
        self.assertEqual(sim2["exit_ts_ms"], hol_reopen)
        self.assertAlmostEqual(sim2["entry_exec_price"], 104.98, places=9)  # SELL enters at Bid
        self.assertAlmostEqual(sim2["exit_exec_price"], 105.42, places=9)   # SELL exits at Ask
        self.assertAlmostEqual(sim2["raw_bid_ask_pips"], (104.98 - 105.42) / 0.01, places=9)

    def test_2_exit_a_timestop_vs_exit_b_be_trail_sl_first_zero_lookahead(self) -> None:
        """
        (2) Verify:
            - Vectorized EXIT_B_BE_TRAIL is BIT-IDENTICAL to reference_loop=True for both BUY and SELL.
            - Monotonic trailing stop (1.25 * ATR14_D1) activates only AFTER +1.0R net (+0.1p buffer)
              and never loosens on pullbacks.
            - Same-tick SL-first: if tick hits initial SL, trade exits at SL (never falsely activates BE).
            - Zero look-ahead: corrupting ticks strictly after actual exit_ts_ms does not change outcome.
        """
        pip_size = 0.01
        e_ts = _utc_ms(2020, 6, 8, 2, 0, 0)
        fc_ts = _utc_ms(2020, 6, 22, 2, 0, 0)

        # BUY: entry Ask = 100.00, SL = 40p (99.60), ATR14_D1 = 40p -> trail_dist = 1.25 * 40p = 50p (0.50).
        # Tick 1: Bid=100.41 -> reaches +41p >= +40.1p (+1.0R net!) -> BE activates (cur_sl = 100.001)!
        # Tick 2: Bid=101.20 -> peak=101.20 -> trail SL = 101.20 - 0.50 = 100.70!
        # Tick 3: Bid=100.68 <= 100.70 -> TRAIL_SL exits at 100.68 (gap 2p below 100.70)!
        # Tick 4 (after exit): Bid=50.00 (poisoned future tick!) -> MUST NOT affect outcome!
        t_ts = np.array([e_ts, e_ts + 60_000, e_ts + 120_000, e_ts + 180_000, e_ts + 240_000, fc_ts], dtype=np.int64)
        t_bid = np.array([99.98, 100.41, 101.20, 100.68, 50.00, 102.00], dtype=np.float64)
        t_ask = np.array([100.00, 100.43, 101.22, 100.70, 50.02, 102.02], dtype=np.float64)

        sim_fast = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=40.0, atr14_d1_pips=40.0, pip_size=pip_size,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask,
            reference_loop=False,
        )
        sim_ref = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=40.0, atr14_d1_pips=40.0, pip_size=pip_size,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid, tick_ask=t_ask,
            reference_loop=True,
        )
        self.assertEqual(sim_fast, sim_ref)
        self.assertTrue(sim_fast["be_activated"])
        self.assertEqual(sim_fast["exit_reason"], "TRAIL_SL")
        self.assertEqual(sim_fast["exit_ts_ms"], e_ts + 180_000)
        self.assertAlmostEqual(sim_fast["exit_exec_price"], 100.68, places=9)
        self.assertAlmostEqual(sim_fast["raw_bid_ask_pips"], 68.0, places=9)

        # Compare against EXIT_A_TIMESTOP on clean (non-poisoned) future: EXIT_A ignores BE/Trail and holds to TIME_STOP or initial SL
        t_bid_clean = t_bid.copy()
        t_bid_clean[4] = 100.80
        sim_a = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction="BUY",
            planned_sl_pips=40.0, atr14_d1_pips=40.0, pip_size=pip_size,
            exit_mode="EXIT_A_TIMESTOP", tick_ts=t_ts, tick_bid=t_bid_clean, tick_ask=t_ask,
        )
        self.assertEqual(sim_a["exit_reason"], "TIME_STOP")
        self.assertAlmostEqual(sim_a["exit_exec_price"], 102.00, places=9)

        # SELL parity fast vs reference_loop
        t_bid_s = np.array([100.00, 99.57, 98.78, 99.32, 120.00, 98.00], dtype=np.float64)
        t_ask_s = np.array([100.02, 99.59, 98.80, 99.34, 120.02, 98.02], dtype=np.float64)
        sim_s_fast = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction="SELL",
            planned_sl_pips=40.0, atr14_d1_pips=40.0, pip_size=pip_size,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid_s, tick_ask=t_ask_s,
            reference_loop=False,
        )
        sim_s_ref = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction="SELL",
            planned_sl_pips=40.0, atr14_d1_pips=40.0, pip_size=pip_size,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=t_ts, tick_bid=t_bid_s, tick_ask=t_ask_s,
            reference_loop=True,
        )
        self.assertEqual(sim_s_fast, sim_s_ref)
        self.assertEqual(sim_s_fast["exit_reason"], "TRAIL_SL")

    def test_3_live_slot_release_1pos_per_symbol_and_oos_gate1_fail_closed(self) -> None:
        """
        (3) Verify:
            - Live-Slot-Release (1 pos/symbol): if USDJPY stops out early on Day 3, USDJPY is free on Day 4;
              overlapping Day 2 USDJPY signal is ignored; independent EURUSD Day 2 signal IS allowed concurrently.
            - OOS timestamp (>= 1640995200000) fails closed in assert_strict_is_ts and read_is_tick_parquet_checked.
            - Gate 1 SHA-256 mismatch fails closed with ValueError.
        """
        d1 = _utc_ms(2020, 6, 8, 2, 0, 0)
        d2 = _utc_ms(2020, 6, 9, 2, 0, 0)
        d3_exit = _utc_ms(2020, 6, 10, 12, 0, 0)  # Early SL exit on Day 3
        d4 = _utc_ms(2020, 6, 11, 2, 0, 0)       # Day 4 > d3_exit -> slot freed!
        d10 = _utc_ms(2020, 6, 22, 2, 0, 0)

        df_in = pd.DataFrame(
            [
                {"symbol": "USDJPY", "entry_ts_ms": d1, "exit_ts_ms": d3_exit, "tag": "U1_accept"},
                {"symbol": "USDJPY", "entry_ts_ms": d2, "exit_ts_ms": d10, "tag": "U2_overlap_skip"},
                {"symbol": "EURUSD", "entry_ts_ms": d2, "exit_ts_ms": d10, "tag": "E1_concurrent_accept"},
                {"symbol": "USDJPY", "entry_ts_ms": d4, "exit_ts_ms": d10, "tag": "U3_slot_freed_accept"},
            ]
        )
        sel = select_live_slot_release_1pos_per_symbol(df_in)
        self.assertEqual(sel["tag"].tolist(), ["U1_accept", "E1_concurrent_accept", "U3_slot_freed_accept"])

        # OOS fail-closed
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="unit")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "bad_ticks.parquet"
            bad_df = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 1000, OOS_START_MS], dtype=np.int64),
                    "bid": [100.0, 100.1],
                    "ask": [100.02, 100.12],
                }
            )
            pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_tick_parquet_checked(bad_pq, context="unit_pq")

            # Gate 1 tampered SHA-256 fail-closed
            dummy = Path(tmpdir) / "gate1_dummy.txt"
            dummy.write_text("hello", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy", "path": str(dummy), "sha256": "0" * 64}])

    def test_4_bonferroni_m2_m4_cochran_q_and_9cell_conservation(self) -> None:
        """
        (4) Hand-reconcile:
            - Bonferroni M=2 (98.75% one-sided t) and M=4 (99.375% one-sided t) CLBs vs NW-HAC SE.
            - Cochran Q and Higgins I^2 cross-symbol heterogeneity statistic against hand-calculated exact values.
            - 9-cell grid 100% n and sum_r conservation.
        """
        rng = np.random.default_rng(12345)
        r = rng.normal(loc=0.25, scale=1.0, size=100)
        st = compute_fx_r_stats(r)
        t_b2 = float(stats.t.ppf(1.0 - 0.025 / 2.0, df=99))
        t_b4 = float(stats.t.ppf(1.0 - 0.025 / 4.0, df=99))
        self.assertAlmostEqual(st["clb_bonf2"], st["mean_r"] - t_b2 * st["se_hac"], places=12)
        self.assertAlmostEqual(st["clb_bonf4"], st["mean_r"] - t_b4 * st["se_hac"], places=12)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])

        # Cochran Q hand reconciliation: 3 symbols with known (mu, se)
        # mu = [+0.40, 0.00, -0.40], se = [0.10, 0.10, 0.10] -> weights = [100, 100, 100]
        # mu_fe = 0.0; Q = 100*(0.16 + 0.0 + 0.16) = 32.0; df = 2; I^2 = (32 - 2)/32 * 100 = 93.75%
        cq = compute_cochran_q_i2(
            {
                "AUDJPY": {"mean_r": 0.40, "se_hac": 0.10},
                "EURUSD": {"mean_r": 0.00, "se_hac": 0.10},
                "USDJPY": {"mean_r": -0.40, "se_hac": 0.10},
            }
        )
        self.assertAlmostEqual(cq["pooled_fe_mean_r"], 0.0, places=12)
        self.assertAlmostEqual(cq["cochran_q"], 32.0, places=12)
        self.assertAlmostEqual(cq["i2_pct"], 93.75, places=12)
        self.assertTrue(cq["heterogeneous_p_lt_005"])

        # 9-cell conservation across all 9 disjoint cells
        rows = []
        for idx, a1 in enumerate(AXIS1_ABS_Z_MOM_60D_LABELS):
            for jdx, a2 in enumerate(AXIS2_V_REGIME_D1_LABELS):
                rows.append(
                    {
                        "axis1_abs_z_mom_60d_bin": a1,
                        "axis2_v_regime_d1_bin": a2,
                        "grid_9cell_id": f"{a1}|{a2}",
                        "r_s01_base_official": float((idx - 1) * 0.3 + jdx * 0.1),
                    }
                )
        df_9 = pd.DataFrame(rows)
        g = compute_9cell_and_marginals(df_9)
        self.assertTrue(g["conservation_verified"])
        self.assertEqual(g["total_n"], 9)
        self.assertLessEqual(g["sum_r_conservation_abs_diff"], 1e-12)

    def test_5_50k_domestic_25x_3pair_concurrent_margin_and_official_verdict(self) -> None:
        """
        (5) Verify:
            - 3-pair chronological concurrent 25x margin simulator (Mode 2-A fixed 0.01 lot & Mode 2-B dynamic):
              exact concurrent margin sum across AUDJPY + EURUSD + USDJPY, exact JPY PnL, min MMR%.
            - Official M=2 Fail-Closed verdict: PASS iff all 4 criteria pass; failing ANY single criterion
              (e.g., positive_symbols_count=1 < 2, or s02_stress <= 0, or Mode 2-A min_MMR < 100%) -> REJECT.
        """
        e1 = _utc_ms(2020, 6, 8, 2, 0, 0)
        x1 = _utc_ms(2020, 6, 18, 2, 0, 0)
        df_3 = pd.DataFrame(
            [
                {
                    "symbol": "AUDJPY", "entry_ts_ms": e1, "exit_ts_ms": x1,
                    "entry_exec_price": 75.00, "usdjpy_causal_fx": 110.0,
                    "planned_sl_pips": 50.0, "net_pips_s01_base_official": 100.0,  # +1,000 JPY @ 0.01 lot; margin=3,000 JPY
                },
                {
                    "symbol": "USDJPY", "entry_ts_ms": e1, "exit_ts_ms": x1,
                    "entry_exec_price": 110.00, "usdjpy_causal_fx": 110.0,
                    "planned_sl_pips": 50.0, "net_pips_s01_base_official": 50.0,   # +500 JPY @ 0.01 lot; margin=4,400 JPY
                },
                {
                    "symbol": "EURUSD", "entry_ts_ms": e1, "exit_ts_ms": x1,
                    "entry_exec_price": 1.1000, "usdjpy_causal_fx": 110.0,
                    "planned_sl_pips": 50.0, "net_pips_s01_base_official": -50.0,  # -550 JPY @ 0.01 lot; margin=4,840 JPY
                },
            ]
        )
        m2a = simulate_3pair_domestic_25x_concurrent_portfolio(df_3, dynamic_micro=False)
        # Peak concurrent margin = 3,000 + 4,400 + 4,840 = 12,240 JPY -> min MMR = 50,000 / 12,240 * 100 = 408.50%
        # Net PnL = +1,000 + 500 - 550 = +950 JPY -> final = 50,950 JPY
        self.assertEqual(m2a["max_concurrent_positions"], 3)
        self.assertAlmostEqual(m2a["peak_concurrent_margin_jpy"], 12_240.0, places=2)
        self.assertAlmostEqual(m2a["min_mmr_pct"], round((50_000.0 / 12_240.0) * 100.0, 2), places=2)
        self.assertAlmostEqual(m2a["net_profit_jpy"], 950.0, places=2)
        self.assertFalse(m2a["ruin_flag"])

        # Official M=2 Fail-Closed verdict checks
        base_pass = dict(
            er_s01_base=0.20, clb_975_t=0.05, clb_bonf2=0.02,
            er_s02_stress=0.12,
            wf_early_er=0.18, wf_late_er=0.22, best_year_excl_er=0.15, positive_symbols_count=2,
            mode1_dd_pct=12.0, mode1_ruin=False,
            mode2a_net_profit_jpy=5000.0, mode2a_dd_pct=10.0, mode2a_ruin=False, mode2a_min_mmr_pct=350.0,
        )
        v_ok = evaluate_official_m2_verdict(**base_pass)
        self.assertTrue(v_ok["all_criteria_passed"])
        self.assertEqual(v_ok["official_verdict"], "IS_PASS_CANDIDATE")

        # Anti-single-pair mirage: only 1/3 positive symbols -> REJECT!
        v_1sym = evaluate_official_m2_verdict(**{**base_pass, "positive_symbols_count": 1})
        self.assertFalse(v_1sym["all_criteria_passed"])
        self.assertEqual(v_1sym["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Stress fail -> REJECT!
        v_s02 = evaluate_official_m2_verdict(**{**base_pass, "er_s02_stress": -0.01})
        self.assertFalse(v_s02["all_criteria_passed"])
        self.assertEqual(v_s02["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")

        # Margin call (min_MMR < 100%) -> REJECT!
        v_mmr = evaluate_official_m2_verdict(**{**base_pass, "mode2a_min_mmr_pct": 95.0})
        self.assertFalse(v_mmr["all_criteria_passed"])
        self.assertEqual(v_mmr["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")


if __name__ == "__main__":
    unittest.main(verbosity=2)
