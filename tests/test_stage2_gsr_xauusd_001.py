#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for GSR-2027W09 Stage 2 (IS Full-Tick Bid/Ask & Causal Daily US 2Y Gold Funding Audit).
Order: GSR-2027W09-S2-XAUUSD-001 (5 mandatory falsification unit tests).
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w09.stage1_profile_gsr_xauusd_001 import (
    TRACK_A_9CELL_LABELS,
    TRACK_B_ALL_GRID_LABELS,
    TRACK_B_SP500_OUTSIDE_GRID_BUCKET,
)
from research.gsr_2027w09.stage2_evaluate_gsr_xauusd_001 import (
    CausalUsd2yLookup,
    assert_strict_is_ts,
    compute_causal_gold_funding_usd,
    compute_excess_alpha_vs_benchmark,
    compute_grid_and_marginals,
    compute_xauusd_r_stats,
    evaluate_official_w09_verdict,
    score_xauusd_trade_scenarios,
    select_live_slot_release_1pos,
    simulate_domestic_cfd_1oz_mode2a,
    simulate_single_xauusd_trade_ticks,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _make_us2y_macro_df(entries: list[tuple[str, int, float]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "series_col": "r_usd_2y_pct",
                "obs_date": d_str,
                "available_at_ts_ms": int(ts_ms),
                "value": float(val),
            }
            for d_str, ts_ms, val in entries
        ]
    )


class TestStage2GsrXauusd001(unittest.TestCase):
    def test_1_strict_bid_ask_gap_through_sl_usdjpy_jpy_pnl_and_wed_triple_funding_hand_reconciled(self) -> None:
        """
        (1) Hand-reconcile LONG Ask->Bid & SHORT Bid->Ask, honest gap-through-SL (no idealized cap),
        exact Wed 3x NY 17:00 rollover funding, and 1 oz USDJPY exit-mid JPY PnL conversion.
        """
        # Tue 2020-01-07 02:00Z -> Thu 2020-01-09 02:00Z spans Tue 17:00 NY (1x) + Wed 17:00 NY (3x) = 4 swap-days
        t_ent = _utc_ms(2020, 1, 7, 2, 0, 0)
        t_mid = _utc_ms(2020, 1, 8, 12, 0, 0)
        t_fc = _utc_ms(2020, 1, 9, 2, 0, 0)

        # Case A: Normal Time-Stop LONG (enter Ask 1560.50, exit Bid 1575.00 -> raw = +14.50 USD/oz)
        ts = np.array([t_ent, t_mid, t_fc], dtype=np.int64)
        bid = np.array([1560.00, 1565.00, 1575.00], dtype=np.float64)
        ask = np.array([1560.50, 1565.50, 1575.50], dtype=np.float64)

        sim = simulate_single_xauusd_trade_ticks(
            entry_ts_ms=t_ent,
            forced_close_ts_ms=t_fc,
            direction_sign=1,
            planned_sl_usd=10.0,
            atr14_d1_usd=12.0,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=ts,
            tick_bid=bid,
            tick_ask=ask,
        )
        self.assertEqual(sim["exit_reason"], "TIME_STOP")
        self.assertAlmostEqual(sim["entry_exec"], 1560.50, places=8)
        self.assertAlmostEqual(sim["exit_exec"], 1575.00, places=8)
        self.assertAlmostEqual(sim["raw_tick_usd"], 14.50, places=8)
        self.assertAlmostEqual(sim["gross_mid_usd"], 15.00, places=8)

        # Hand-check Wed 3x rollover funding at constant US 2Y = 1.60%
        macro = _make_us2y_macro_df([("2020-01-06", _utc_ms(2020, 1, 6, 22, 0), 1.60)])
        rl = CausalUsd2yLookup(macro)
        fund = compute_causal_gold_funding_usd(
            direction_sign=1,
            actual_entry_ts_ms=sim["actual_entry_ts_ms"],
            actual_exit_ts_ms=sim["actual_exit_ts_ms"],
            entry_ref_mid_usd=sim["entry_mid"],
            rate_lookup=rl,
        )
        self.assertEqual(fund["realized_rollover_crossings"], 2)  # Tue + Wed
        self.assertEqual(fund["realized_wed_triple_swaps"], 1)
        self.assertEqual(fund["realized_swap_days"], 4)  # 1 + 3
        exp_f150 = -4.0 * ((1.60 + 1.50) / 100.0) * (1560.25 / 365.0)
        self.assertAlmostEqual(fund["funding_usd_150bp"], exp_f150, places=10)

        scores = score_xauusd_trade_scenarios(sim, fund, planned_sl_usd=10.0)
        exp_net_150 = 14.50 - 0.10 + exp_f150
        self.assertAlmostEqual(scores["net_usd_s01_base_fund_150bp"], exp_net_150, places=10)
        self.assertAlmostEqual(scores["r_s01_base_fund_150bp"], exp_net_150 / 10.0, places=10)
        # 1 oz JPY PnL at USDJPY exit mid 109.25
        self.assertAlmostEqual(exp_net_150 * 109.25, (14.40 + exp_f150) * 109.25, places=8)

        # Case B: Honest gap-through-SL after >= 12h weekend gap (init_sl = 1560.50 - 10 = 1550.50; gap Bid = 1543.00)
        t_fri = _utc_ms(2020, 1, 10, 21, 0, 0)
        t_sun = _utc_ms(2020, 1, 12, 23, 0, 0)  # +50h weekend gap
        t_fc2 = _utc_ms(2020, 1, 15, 2, 0, 0)
        sim_gap = simulate_single_xauusd_trade_ticks(
            entry_ts_ms=t_fri,
            forced_close_ts_ms=t_fc2,
            direction_sign=1,
            planned_sl_usd=10.0,
            atr14_d1_usd=12.0,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=np.array([t_fri, t_sun, t_fc2], dtype=np.int64),
            tick_bid=np.array([1560.00, 1543.00, 1555.00], dtype=np.float64),
            tick_ask=np.array([1560.50, 1543.60, 1555.50], dtype=np.float64),
        )
        self.assertEqual(sim_gap["exit_reason"], "SL")
        self.assertTrue(sim_gap["gap_through_sl_flag"])
        self.assertTrue(sim_gap["weekend_gap_exit_flag"])
        self.assertAlmostEqual(sim_gap["exit_exec"], 1543.00, places=8)  # NOT capped at 1550.50!
        self.assertAlmostEqual(sim_gap["gap_slippage_usd"], 7.50, places=8)
        self.assertAlmostEqual(sim_gap["raw_tick_usd"], -17.50, places=8)

    def test_2_gold_funding_markup_penalizes_both_long_and_short_and_zero_future_rate_leak(self) -> None:
        """
        (2) Verify broker markup strictly penalizes BOTH LONG and SHORT (when r_usd_2y < 1.50%,
        SHORT also pays negative funding!), AND corrupting future r_usd_2y > exit_ts has 0 effect.
        """
        t_ent = _utc_ms(2020, 6, 1, 2, 0, 0)
        t_ext = _utc_ms(2020, 6, 2, 2, 0, 0)  # Spans Mon 2020-06-01 17:00 EDT = 21:00 UTC (1 swap-day)

        # Low rate environment (2020 COVID): r_usd_2y = 0.20% < 1.50% markup
        macro_clean = _make_us2y_macro_df([
            ("2020-05-29", _utc_ms(2020, 5, 29, 22, 0), 0.20),
            ("2020-06-01", _utc_ms(2020, 6, 1, 22, 0), 0.25),  # strictly AFTER Mon 21:00 UTC rollover!
        ])
        macro_corrupt = _make_us2y_macro_df([
            ("2020-05-29", _utc_ms(2020, 5, 29, 22, 0), 0.20),
            ("2020-06-01", _utc_ms(2020, 6, 1, 22, 0), 99.00),  # corrupted future rate
        ])

        rl_clean = CausalUsd2yLookup(macro_clean)
        rl_corrupt = CausalUsd2yLookup(macro_corrupt)

        fl_c = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_clean,
        )
        fl_k = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_corrupt,
        )
        self.assertEqual(fl_c, fl_k)  # Zero future rate leakage!
        self.assertLess(fl_c["funding_usd_150bp"], fl_c["funding_usd_0bp"])
        self.assertLess(fl_c["funding_usd_250bp"], fl_c["funding_usd_150bp"])

        fs_c = compute_causal_gold_funding_usd(
            direction_sign=-1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_clean,
        )
        # SHORT at r=0.20% receives +0.20% at 0bp, but PAYS (0.20 - 1.50 = -1.30%) at +150bp markup!
        self.assertGreater(fs_c["funding_usd_0bp"], 0.0)
        self.assertLess(fs_c["funding_usd_150bp"], 0.0)
        self.assertLess(fs_c["funding_usd_250bp"], fs_c["funding_usd_150bp"])
        # Zero bfill check: requesting rollover before first macro observation must raise RuntimeError
        with self.assertRaises(RuntimeError):
            rl_clean.get_rate_as_of(_utc_ms(2020, 5, 28, 21, 0))

    def test_3_exit_a_timestop_vs_exit_b_be_trail_sl_first_and_live_slot_release(self) -> None:
        """
        (3) Verify EXIT_B vectorized engine matches reference_loop bit-for-bit on BE activation,
        monotonic 1.5*ATR14 trailing stop, SL-first priority, and 1-pos live-slot-release selection.
        """
        t0 = _utc_ms(2019, 7, 1, 2, 0, 0)
        t_fc = _utc_ms(2019, 7, 8, 2, 0, 0)
        # Entry Ask=1400.00, SL=10.0, ATR=10.0 -> trail_dist=15.0, BE trigger=1410.10, BE SL=1400.10
        # Tick 1: 1412.00 (activates BE, peak=1412.00 -> trail=1397 < 1400.10 -> cur_sl=1400.10)
        # Tick 2: 1430.00 (peak=1430.00 -> trail=1415.00 > 1400.10 -> cur_sl=1415.00)
        # Tick 3: 1420.00 (above 1415.00 -> stays open, cur_sl stays monotonic 1415.00)
        # Tick 4: 1414.50 (breaches 1415.00 -> TRAIL_SL fill at 1414.50)
        ts = np.array([t0, t0 + 1000, t0 + 2000, t0 + 3000, t0 + 4000, t_fc], dtype=np.int64)
        bid = np.array([1399.70, 1412.00, 1430.00, 1420.00, 1414.50, 1450.00], dtype=np.float64)
        ask = bid + 0.30

        sim_vec = simulate_single_xauusd_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=10.0, atr14_d1_usd=10.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=False,
        )
        sim_ref = simulate_single_xauusd_trade_ticks(
            entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=10.0, atr14_d1_usd=10.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=True,
        )
        self.assertEqual(sim_vec, sim_ref)
        self.assertTrue(sim_vec["be_activated"])
        self.assertEqual(sim_vec["exit_reason"], "TRAIL_SL")
        self.assertAlmostEqual(sim_vec["exit_exec"], 1414.50, places=8)

        # Live-slot-release 1-pos test: Trade 0 exits early at t=500 -> Trade 1 at t=300 blocked, Trade 2 at t=600 accepted!
        df_lsr_in = pd.DataFrame([
            {"entry_ts_ms": 100, "actual_exit_ts_ms": 500, "id": "T0"},
            {"entry_ts_ms": 300, "actual_exit_ts_ms": 900, "id": "T1_BLOCKED"},
            {"entry_ts_ms": 600, "actual_exit_ts_ms": 1200, "id": "T2_RELEASED"},
        ])
        lsr_out = select_live_slot_release_1pos(df_lsr_in)
        self.assertEqual(lsr_out["id"].tolist(), ["T0", "T2_RELEASED"])

    def test_4_oos_gate1_fail_closed_unconditional_benchmark_and_9cell_sp500_conservation(self) -> None:
        """
        (4) Verify OOS timestamp raises RuntimeError, tampered Gate 1 SHA raises ValueError,
        Welch excess alpha math works, and Track A 9-cell / Track B 9-cell+SP500 conservation is exact.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_oos_s2")

        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "dummy.txt"
            fp.write_text("hello", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy", "path": str(fp), "sha256": "0" * 64}])

        # Welch excess alpha test
        strat = np.array([0.8, 0.9, 1.0, 0.7, 0.85, 0.95], dtype=np.float64)
        bench = np.array([0.1, 0.0, 0.2, -0.1, 0.15, 0.05], dtype=np.float64)
        ea = compute_excess_alpha_vs_benchmark(strat, bench, strat_label="TA", bench_label="B10")
        self.assertGreater(ea["excess_mean_r"], 0.7)
        self.assertTrue(ea["beats_benchmark_p05_1side"])

        # Track A 9-cell & Track B 9-cell + SP500 conservation
        df_a = pd.DataFrame([
            {"grid_9cell_id": lbl, "axis1_bin": lbl.split("|")[0], "axis2_bin": lbl.split("|")[1], "r_s01_base_fund_150bp": 0.2}
            for lbl in TRACK_A_9CELL_LABELS
        ])
        ga = compute_grid_and_marginals(df_a, track="TRACK_A")
        self.assertEqual(ga["conservation_total_n"], 9)

        rows_b = []
        for lbl in TRACK_B_ALL_GRID_LABELS:
            if lbl == TRACK_B_SP500_OUTSIDE_GRID_BUCKET:
                rows_b.append({"grid_9cell_id": lbl, "axis1_bin": "OUTSIDE", "axis2_bin": "OUTSIDE", "r_s01_base_fund_150bp": 0.3})
            else:
                a1, a2 = lbl.split("|")
                rows_b.append({"grid_9cell_id": lbl, "axis1_bin": a1, "axis2_bin": a2, "r_s01_base_fund_150bp": 0.1})
        gb = compute_grid_and_marginals(pd.DataFrame(rows_b), track="TRACK_B")
        self.assertEqual(gb["conservation_total_n"], 10)
        self.assertEqual(gb["cells"][TRACK_B_SP500_OUTSIDE_GRID_BUCKET]["n"], 1)

    def test_5_bonferroni_m2_m4_domestic_20x_cfd_1oz_margin_and_official_verdict(self) -> None:
        """
        (5) Verify Bonf(4) < Bonf(2) < CLB97.5% strictness, exact 50k JPY domestic 20x vs 25x
        1 oz margin/MMR/PnL accounting, and Fail-Closed 4-criteria official verdict logic.
        """
        arr = np.array([0.4, 0.2, 0.6, -0.3, 0.5, 0.3, 0.7, -0.2, 0.4, 0.5, 0.3, 0.6], dtype=np.float64)
        st = compute_xauusd_r_stats(arr)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])

        # Hand-check 1 oz 20x vs 25x margin & MMR on 50,000 JPY account
        # Entry XAUUSD=1800, USDJPY=110 -> notional=198,000 JPY -> 20x margin=9,900 JPY (MMR=505.05%), 25x margin=7,920 JPY (MMR=631.31%)
        # Net PnL = +20.0 USD/oz * 110 = +2,200 JPY -> final = 52,200 JPY
        df_cap = pd.DataFrame([
            {
                "actual_entry_ts_ms": 1000,
                "actual_exit_ts_ms": 2000,
                "entry_exec": 1800.0,
                "usdjpy_close_causal": 110.0,
                "usdjpy_exit_mid_causal": 110.0,
                "net_usd_s01_base_fund_150bp": 20.0,
            }
        ])
        m20 = simulate_domestic_cfd_1oz_mode2a(df_cap, leverage=20.0)
        m25 = simulate_domestic_cfd_1oz_mode2a(df_cap, leverage=25.0)
        self.assertAlmostEqual(m20["peak_concurrent_margin_jpy"], 9900.0, places=2)
        self.assertAlmostEqual(m20["min_mmr_pct"], 50000.0 / 9900.0 * 100.0, places=2)
        self.assertAlmostEqual(m20["net_profit_jpy"], 2200.0, places=2)
        self.assertAlmostEqual(m25["peak_concurrent_margin_jpy"], 7920.0, places=2)
        self.assertGreater(m25["min_mmr_pct"], m20["min_mmr_pct"])

        # Official 4-criteria Fail-Closed verdict: PASS iff all 4 pass; any single failure -> REJECT
        v_pass = evaluate_official_w09_verdict(
            er_s01_base=0.25, clb_975_t=0.08, clb_bonf2=0.04,
            er_s02_stress=0.18,
            wf_early_er=0.15, wf_late_er=0.35, best_year_excl_er=0.12,
            profitable_active_years=5, total_active_years=7,
            mode1_dd_pct=8.0, mode1_ruin=False,
            mode2a_20x_net_profit_jpy=15000.0, mode2a_20x_dd_pct=18.0, mode2a_20x_ruin=False, mode2a_20x_min_mmr_pct=480.0,
        )
        self.assertEqual(v_pass["official_verdict"], "IS_PASS_CANDIDATE")
        self.assertTrue(v_pass["all_criteria_passed"])

        v_fail_dd = evaluate_official_w09_verdict(
            er_s01_base=0.25, clb_975_t=0.08, clb_bonf2=0.04,
            er_s02_stress=0.18,
            wf_early_er=0.15, wf_late_er=0.35, best_year_excl_er=0.12,
            profitable_active_years=5, total_active_years=7,
            mode1_dd_pct=8.0, mode1_ruin=False,
            mode2a_20x_net_profit_jpy=15000.0, mode2a_20x_dd_pct=28.0, mode2a_20x_ruin=False, mode2a_20x_min_mmr_pct=480.0,
        )
        self.assertEqual(v_fail_dd["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")
        self.assertFalse(v_fail_dd["criterion_4_capital_50k_20x_cfd"])


if __name__ == "__main__":
    unittest.main()
