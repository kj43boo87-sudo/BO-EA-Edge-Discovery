#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_fxcs_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W07-S2-FXCS-001:
  1. test_1_synchronized_2leg_bid_ask_gap_through_sl_and_zero_lookahead
  2. test_2_exit_a_timestop_vs_exit_b_tp15r_be_sl_first_and_wed_triple_swap
  3. test_3_live_slot_release_1spread_and_oos_gate1_fail_closed
  4. test_4_discrete_001lot_jpy_pnl_notional_tilt_cochran_q_and_9cell_conservation
  5. test_5_bonferroni_m2_m4_50k_25x_2leg_margin_and_official_verdict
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

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w07.stage1_profile_gsr_fxcs_001 import (
    TRACK_A_9CELL_LABELS,
    TRACK_B_9CELL_LABELS,
)
from research.gsr_2027w07.stage2_evaluate_gsr_fxcs_001 import (
    apply_scenarios_to_sim_result,
    assert_strict_is_ts,
    compute_9cell_and_marginals,
    compute_cochran_q_i2,
    compute_fx_r_stats,
    compute_notional_tilt_reconciliation,
    evaluate_official_m2_verdict,
    read_is_tick_parquet_checked,
    select_live_slot_release_1spread,
    simulate_2leg_spread_trade_ticks,
    simulate_mode1_equal_notional_via_audit_core,
    simulate_mode2a_discrete_001lot_2leg,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


class TestStage2GsrFxcs001(unittest.TestCase):
    def test_1_synchronized_2leg_bid_ask_gap_through_sl_and_zero_lookahead(self) -> None:
        """
        (1) Verify:
            - Asynchronous Leg 1 & Leg 2 entries synchronize at entry_sync_ts_ms = max(t1, t2).
            - Weekend gap-through-SL (Fri -> Sun) fills BOTH legs at actual causal market Bid/Ask
              (realized loss exceeds -1.0R honestly, weekend_gap_exit_flag=True, gap_through_sl_flag=True).
            - Zero look-ahead: corrupting ALL future ticks strictly AFTER the SL timestamp leaves
              every field BIT-IDENTICAL.
            - Vectorized fast path is BIT-IDENTICAL to explicit reference_loop=True.
        """
        # Entry Fri 2020-06-12 02:00Z, FC Fri 2020-06-19 02:00Z
        e_ts = _utc_ms(2020, 6, 12, 2, 0, 0)
        fc_ts = _utc_ms(2020, 6, 19, 2, 0, 0)
        t_fri_pre_close = _utc_ms(2020, 6, 12, 20, 50, 0)
        t_sun_gap = _utc_ms(2020, 6, 14, 21, 5, 0)  # Sunday open gap!
        t_mon_later = _utc_ms(2020, 6, 15, 10, 0, 0)

        # SYN_AUDUSD LONG: BUY AUDJPY (enter Ask=80.02, exit Bid) + SELL USDJPY (enter Bid=110.00, exit Ask)
        # Asynchronous entry: AUDJPY arrives at e_ts + 1s, USDJPY at e_ts + 3s -> entry_sync_ts = e_ts + 3s
        t1 = np.array([e_ts + 1_000, t_fri_pre_close, t_sun_gap, t_mon_later, fc_ts], dtype=np.int64)
        b1 = np.array([80.00, 79.90, 78.70, 82.00, 83.00], dtype=np.float64)
        a1 = np.array([80.02, 79.92, 78.72, 82.02, 83.02], dtype=np.float64)

        t2 = np.array([e_ts + 3_000, t_fri_pre_close + 500, t_sun_gap + 0, t_mon_later, fc_ts], dtype=np.int64)
        b2 = np.array([110.00, 110.05, 110.20, 108.00, 107.00], dtype=np.float64)
        a2 = np.array([110.02, 110.07, 110.22, 108.02, 107.02], dtype=np.float64)

        sl_lr = 0.0100  # 100 bp SL
        res_fast = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_AUDUSD",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t1, b1, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=False,
        )
        res_ref = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_AUDUSD",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t1, b1, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=True,
        )
        self.assertEqual(res_fast, res_ref)
        self.assertEqual(res_fast["entry_sync_ts_ms"], e_ts + 3_000)
        self.assertEqual(res_fast["exit_ts_ms"], t_sun_gap)
        self.assertEqual(res_fast["exit_reason"], "SL")
        self.assertTrue(res_fast["gap_through_sl_flag"])
        self.assertTrue(res_fast["weekend_gap_exit_flag"])

        # Hand-check exact realized equal-notional log-return & gap slippage (> -1.0R!)
        exp_y = math.log(78.70 / 80.02) + math.log(110.00 / 110.22)
        self.assertLess(exp_y, -sl_lr)
        self.assertAlmostEqual(res_fast["y_raw_bid_ask"], exp_y, places=14)
        self.assertAlmostEqual(res_fast["gap_slippage_r"], (-sl_lr - exp_y) / sl_lr, places=12)

        # Zero look-ahead test: poison ALL ticks strictly after t_sun_gap to 999999.0 -> bit-identical!
        b1_p, a1_p = b1.copy(), a1.copy()
        b2_p, a2_p = b2.copy(), a2.copy()
        b1_p[t1 > t_sun_gap] = 999999.0
        a1_p[t1 > t_sun_gap] = 999999.9
        b2_p[t2 > t_sun_gap] = 999999.0
        a2_p[t2 > t_sun_gap] = 999999.9
        res_poison = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_AUDUSD",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t1, b1_p, a1_p),
            leg2_ticks=(t2, b2_p, a2_p),
        )
        self.assertEqual(res_fast, res_poison)

    def test_2_exit_a_timestop_vs_exit_b_tp15r_be_sl_first_and_wed_triple_swap(self) -> None:
        """
        (2) Verify:
            - EXIT_A holds 5 weekdays (crossing Wed 3x swap -> exact 7 swap days, 1 weekend)
              while EXIT_B activates Net BE at +1.0R and exits at BE_SL on pullback.
            - EXIT_B hits TP at >= +1.5R cleanly.
            - Exact bit-identical parity between vectorized fast path and reference_loop=True.
            - Exact hand-reconciled 4 scenarios (s00_raw, s01_noswap, s01_base_official, s02_stress_mandatory).
        """
        # Entry Mon 2020-06-08 02:00Z -> FC Mon 2020-06-15 02:00Z (5 rollovers, 1 Wed 3x = 7 swap days, 1 weekend)
        e_ts = _utc_ms(2020, 6, 8, 2, 0, 0)
        t_tue = _utc_ms(2020, 6, 9, 12, 0, 0)
        t_thu = _utc_ms(2020, 6, 11, 12, 0, 0)
        fc_ts = _utc_ms(2020, 6, 15, 2, 0, 0)
        sl_lr = 0.0100

        # SYN_EURJPY LONG: BUY EURUSD (Ask=1.1000) + BUY USDJPY (Ask=110.00)
        # At t_tue: EURUSD Bid rises to 1.1130 (+1.175% > +1.0R) while USDJPY flat -> BE activates in EXIT_B!
        # At t_thu: EURUSD Bid drops back to 1.1000 (0.0R <= +be_slip_logret) -> EXIT_B stops at BE_SL!
        # At fc_ts: EURUSD Bid rebounds to 1.1080 -> EXIT_A exits at TIME_STOP with 7 swap days!
        t1 = np.array([e_ts, t_tue, t_thu, fc_ts], dtype=np.int64)
        b1 = np.array([1.0999, 1.1130, 1.1000, 1.1080], dtype=np.float64)
        a1 = np.array([1.1000, 1.1131, 1.1001, 1.1081], dtype=np.float64)

        t2 = np.array([e_ts, t_tue, t_thu, fc_ts], dtype=np.int64)
        b2 = np.array([109.99, 110.00, 110.00, 110.00], dtype=np.float64)
        a2 = np.array([110.00, 110.01, 110.01, 110.01], dtype=np.float64)

        res_a = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t1, b1, a1),
            leg2_ticks=(t2, b2, a2),
        )
        res_b_fast = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_B_TP15R_BE",
            leg1_ticks=(t1, b1, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=False,
        )
        res_b_ref = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_B_TP15R_BE",
            leg1_ticks=(t1, b1, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=True,
        )
        self.assertEqual(res_b_fast, res_b_ref)
        self.assertEqual(res_a["exit_reason"], "TIME_STOP")
        self.assertEqual(res_a["realized_swap_days"], 7)
        self.assertEqual(res_a["realized_wed_triple_swap_crossings"], 1)
        self.assertEqual(res_a["realized_weekend_crossings"], 1)

        self.assertEqual(res_b_fast["exit_reason"], "BE_SL")
        self.assertTrue(res_b_fast["be_activated"])
        self.assertEqual(res_b_fast["exit_ts_ms"], t_thu)
        # Mon -> Thu crosses Mon, Tue, Wed(3x) = 5 swap days, 0 weekends!
        self.assertEqual(res_b_fast["realized_swap_days"], 5)
        self.assertEqual(res_b_fast["realized_weekend_crossings"], 0)

        # Verify TP (+1.5R) hit in EXIT_B
        b1_tp = np.array([1.0999, 1.1180, 1.1000, 1.1080], dtype=np.float64)  # ln(1.118/1.100)=+1.623% >= +1.5R
        res_tp_f = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_B_TP15R_BE",
            leg1_ticks=(t1, b1_tp, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=False,
        )
        res_tp_r = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=sl_lr,
            exit_mode="EXIT_B_TP15R_BE",
            leg1_ticks=(t1, b1_tp, a1),
            leg2_ticks=(t2, b2, a2),
            reference_loop=True,
        )
        self.assertEqual(res_tp_f, res_tp_r)
        self.assertEqual(res_tp_f["exit_reason"], "TP")
        self.assertEqual(res_tp_f["exit_ts_ms"], t_tue)

        # Hand-check 4 scenarios on res_a
        sc = apply_scenarios_to_sim_result(res_a, sl_lr)
        y_raw = math.log(1.1080 / 1.1000) + math.log(110.00 / 110.00)
        l1_1p = 0.0001 / 1.1000
        l2_1p = 0.01 / 110.00
        b_1p = 0.5 * (l1_1p + l2_1p)
        self.assertAlmostEqual(sc["r_s00_raw"], y_raw / sl_lr, places=12)
        self.assertAlmostEqual(sc["r_s01_noswap"], (y_raw - 0.1 * (l1_1p + l2_1p)) / sl_lr, places=12)
        self.assertAlmostEqual(sc["r_s01_base_official"], (y_raw - 0.1 * (l1_1p + l2_1p) - 0.3 * 7.0 * b_1p) / sl_lr, places=12)
        self.assertAlmostEqual(sc["r_s02_stress_mandatory"], (y_raw - 0.2 * (l1_1p + l2_1p) - 0.6 * 7.0 * b_1p) / sl_lr, places=12)

    def test_3_live_slot_release_1spread_and_oos_gate1_fail_closed(self) -> None:
        """
        (3) Verify:
            - Live-slot-release 1-spread selector accepts next signal iff next.entry_ts_ms > prev.exit_ts_ms.
            - OOS timestamp (>= 1640995200000) fails closed with RuntimeError.
            - Gate 1 SHA-256 mismatch fails closed with ValueError.
        """
        df = pd.DataFrame(
            [
                {"entry_ts_ms": 1000, "exit_ts_ms": 5000, "spread_name": "SYN_AUDUSD"},  # accepted
                {"entry_ts_ms": 3000, "exit_ts_ms": 6000, "spread_name": "SYN_EURJPY"},  # overlaps -> skipped
                {"entry_ts_ms": 5000, "exit_ts_ms": 8000, "spread_name": "SYN_AUDUSD"},  # equal boundary -> skipped (strict <)
                {"entry_ts_ms": 5001, "exit_ts_ms": 9000, "spread_name": "SYN_EURJPY"},  # strictly > 5000 -> accepted!
                {"entry_ts_ms": 9500, "exit_ts_ms": 11000, "spread_name": "SYN_AUDUSD"}, # strictly > 9000 -> accepted!
            ]
        )
        sel = select_live_slot_release_1spread(df)
        self.assertEqual(sel["entry_ts_ms"].tolist(), [1000, 5001, 9500])

        # OOS fail-closed
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="unit_oos")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "oos_tick.parquet"
            bad_df = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 1000, OOS_START_MS], dtype=np.int64),
                    "bid": [110.0, 110.1],
                    "ask": [110.01, 110.11],
                }
            )
            pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_tick_parquet_checked(bad_pq, context="unit_oos_pq")

            # Gate 1 SHA-256 mismatch fail-closed
            dummy = Path(tmpdir) / "dummy.txt"
            dummy.write_text("hello", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy", "path": str(dummy), "sha256": "0" * 64}])

    def test_4_discrete_001lot_jpy_pnl_notional_tilt_cochran_q_and_9cell_conservation(self) -> None:
        """
        (4) Hand-reconcile:
            - Exact discrete 0.01 lot x 2-leg JPY PnL for SYN_AUDUSD & SYN_EURJPY.
            - Notional-tilt reconciliation (Mode 1 vs Mode 2-A).
            - Cochran Q / I^2 heterogeneity test between SYN_AUDUSD and SYN_EURJPY.
            - 9-cell conservation & PSEUDO_PLATEAU_WARNING detection for Track A & Track B.
        """
        # Part A: Exact 0.01 lot x 2-leg JPY PnL for SYN_AUDUSD (+1) & SYN_EURJPY (+1)
        e_ts = _utc_ms(2020, 6, 8, 2, 0, 0)
        fc_ts = _utc_ms(2020, 6, 9, 2, 0, 0)  # 1 rollover (Mon -> Tue = 1 swap day)
        t_arr = np.array([e_ts, fc_ts], dtype=np.int64)

        # SYN_AUDUSD (+1): BUY AUDJPY Ask=80.00 -> Bid=81.00 (+1,000 JPY); SELL USDJPY Bid=110.00 -> Ask=110.50 (-500 JPY) => +500 JPY
        sim_au = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_AUDUSD",
            spread_dir=1,
            planned_sl_logret=0.0100,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t_arr, np.array([79.99, 81.00]), np.array([80.00, 81.01])),
            leg2_ticks=(t_arr, np.array([110.00, 110.49]), np.array([110.01, 110.50])),
        )
        self.assertAlmostEqual(sim_au["raw_2leg_jpy_001lot"], 500.0, places=9)
        self.assertAlmostEqual(sim_au["req_margin_2leg_jpy_001lot"], (80_000.0 + 110_000.0) / 25.0, places=9)
        self.assertAlmostEqual(sim_au["leg_notional_ratio_1_over_2"], 80.0 / 110.0, places=9)

        # SYN_EURJPY (+1): BUY EURUSD Ask=1.1500 -> Bid=1.1600 (+10 USD * usdjpy_exit_mid 111.00 = +1,110 JPY)
        #                  + BUY USDJPY Ask=110.00 -> Bid=110.995 (mid 111.00, +995 JPY) => +2,105 JPY
        sim_ej = simulate_2leg_spread_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            spread_name="SYN_EURJPY",
            spread_dir=1,
            planned_sl_logret=0.0100,
            exit_mode="EXIT_A_TIMESTOP",
            leg1_ticks=(t_arr, np.array([1.1499, 1.1600]), np.array([1.1500, 1.1601])),
            leg2_ticks=(t_arr, np.array([109.99, 110.995]), np.array([110.00, 111.005])),
        )
        self.assertAlmostEqual(sim_ej["usdjpy_exit_mid_causal"], 111.0, places=9)
        self.assertAlmostEqual(sim_ej["raw_2leg_jpy_001lot"], 10.0 * 111.0 + 995.0, places=9)
        self.assertAlmostEqual(sim_ej["req_margin_2leg_jpy_001lot"], (1000.0 * 1.15 * 110.0 + 110_000.0) / 25.0, places=9)

        # Part B: Notional-tilt reconciliation
        df_tilt = pd.DataFrame(
            [
                {"spread_name": "SYN_AUDUSD", "r_s01_base_official": 1.0, "planned_sl_risk_jpy_001lot": 950.0, "jpy_s01_base_official": 900.0, "leg_notional_ratio_1_over_2": 0.727},
                {"spread_name": "SYN_EURJPY", "r_s01_base_official": -0.5, "planned_sl_risk_jpy_001lot": 1100.0, "jpy_s01_base_official": -580.0, "leg_notional_ratio_1_over_2": 1.150},
            ]
        )
        tr = compute_notional_tilt_reconciliation(df_tilt)
        # Equal notional scaled: 950 + (-550) = 400; Discrete: 900 + (-580) = 320 -> impact = -80 JPY
        self.assertAlmostEqual(tr["overall"]["total_jpy_tilt_impact"], -80.0, places=6)
        self.assertAlmostEqual(tr["by_spread"]["SYN_AUDUSD"]["total_jpy_tilt_impact"], -50.0, places=6)
        self.assertAlmostEqual(tr["by_spread"]["SYN_EURJPY"]["total_jpy_tilt_impact"], -30.0, places=6)

        # Part C: Cochran Q / I^2 exact hand check (k=2: mu1=+0.40, se1=0.10 -> w1=100; mu2=-0.20, se2=0.10 -> w2=100)
        # mu_fe = +0.10; Q = 100*(0.3)^2 + 100*(-0.3)^2 = 18.0; I^2 = (18 - 1)/18 * 100 = 94.4444%
        cq = compute_cochran_q_i2(
            {
                "SYN_AUDUSD": {"mean_r": 0.40, "se_hac": 0.10},
                "SYN_EURJPY": {"mean_r": -0.20, "se_hac": 0.10},
            }
        )
        self.assertEqual(cq["df"], 1)
        self.assertAlmostEqual(cq["cochran_q"], 18.0, places=9)
        self.assertAlmostEqual(cq["i2_pct"], (17.0 / 18.0) * 100.0, places=9)
        self.assertTrue(cq["heterogeneous_p_lt_005"])

        # Part D: 9-cell conservation & PSEUDO_PLATEAU_WARNING
        rows_9 = []
        # Populate Track A 9 cells: first axis bin positive (+0.50), second axis bin negative (-0.10) -> triggers pseudo-plateau!
        for idx, cid in enumerate(TRACK_A_9CELL_LABELS):
            a1, a2 = cid.split("|")
            val = 0.50 if a1 == "[0.75, 1.15)" else (-0.10 if a1 == "[1.15, 1.65)" else 0.05)
            for _ in range(12):
                rows_9.append({"axis1_bin": a1, "axis2_bin": a2, "grid_9cell_id": cid, "r_s01_base_official": val})
        df_9 = pd.DataFrame(rows_9)
        g9 = compute_9cell_and_marginals(df_9, track="TRACK_A")
        self.assertTrue(g9["conservation_verified"])
        self.assertEqual(g9["total_n"], 12 * 9)
        self.assertLess(g9["sum_r_conservation_abs_diff"], 1e-12)
        self.assertTrue(g9["pseudo_plateau_warning"])

    def test_5_bonferroni_m2_m4_50k_25x_2leg_margin_and_official_verdict(self) -> None:
        """
        (5) Verify:
            - Strict ordering clb_bonf4 < clb_bonf2 < clb_975_t < mean_r.
            - Mode 1 (gsr_audit_core OFFICIAL_AUDIT) and Mode 2-A (2-leg 25x margin & MMR) exact outputs.
            - Fail-Closed 4-criteria official M=2 verdict logic.
        """
        rng = np.random.default_rng(42)
        arr = rng.normal(loc=0.25, scale=0.80, size=120)
        st = compute_fx_r_stats(arr)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])
        self.assertLess(st["clb_975_t"], st["mean_r"])

        # Mode 1 & Mode 2-A exact capital simulation
        df_cap = pd.DataFrame(
            [
                {
                    "direction_int": 1,
                    "entry_sync_ts_ms": 1000,
                    "exit_ts_ms": 2000,
                    "r_s01_base_official": 1.0,
                    "jpy_s01_base_official": 800.0,
                    "req_margin_2leg_jpy_001lot": 7600.0,
                },
                {
                    "direction_int": -1,
                    "entry_sync_ts_ms": 3000,
                    "exit_ts_ms": 4000,
                    "r_s01_base_official": -0.5,
                    "jpy_s01_base_official": -400.0,
                    "req_margin_2leg_jpy_001lot": 9460.0,
                },
            ]
        )
        m1 = simulate_mode1_equal_notional_via_audit_core(df_cap)
        self.assertAlmostEqual(m1["final_capital_jpy"], 50_250.0, places=4)
        self.assertFalse(m1["ruin_flag"])

        m2a = simulate_mode2a_discrete_001lot_2leg(df_cap)
        self.assertAlmostEqual(m2a["final_capital_jpy"], 50_400.0, places=4)
        self.assertAlmostEqual(m2a["net_profit_jpy"], 400.0, places=4)
        self.assertAlmostEqual(m2a["peak_concurrent_margin_jpy"], 9460.0, places=4)
        # Min MMR occurs on trade 2 entry: equity = 50,800 / margin 9,460 * 100 = 536.9979%
        self.assertAlmostEqual(m2a["min_mmr_pct"], round((50_800.0 / 9_460.0) * 100.0, 2), places=2)
        self.assertFalse(m2a["ruin_flag"])

        # Official 4-criteria Fail-Closed verdict: all pass -> IS_PASS_CANDIDATE
        ok_kwargs = dict(
            er_s01_base=0.20,
            clb_975_t=0.05,
            clb_bonf2=0.02,
            er_s02_stress=0.10,
            wf_early_er=0.18,
            wf_late_er=0.22,
            best_year_excl_er=0.14,
            positive_spreads_count=2,
            mode1_dd_pct=12.0,
            mode1_ruin=False,
            mode2a_net_profit_jpy=5000.0,
            mode2a_dd_pct=14.0,
            mode2a_ruin=False,
            mode2a_min_mmr_pct=450.0,
        )
        v_ok = evaluate_official_m2_verdict(**ok_kwargs)
        self.assertTrue(v_ok["all_criteria_passed"])
        self.assertEqual(v_ok["official_verdict"], "IS_PASS_CANDIDATE")

        # Flip ANY single requirement -> must immediately fail closed!
        for key, bad_val in (
            ("clb_bonf2", -0.001),
            ("er_s02_stress", -0.01),
            ("positive_spreads_count", 1),
            ("wf_late_er", -0.05),
            ("mode1_dd_pct", 25.5),
            ("mode2a_net_profit_jpy", -10.0),
            ("mode2a_min_mmr_pct", 99.5),
        ):
            kw = dict(ok_kwargs)
            kw[key] = bad_val
            v_bad = evaluate_official_m2_verdict(**kw)
            self.assertFalse(v_bad["all_criteria_passed"], f"Expected FAIL when {key}={bad_val}")
            self.assertEqual(v_bad["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")


if __name__ == "__main__":
    unittest.main(verbosity=2)
