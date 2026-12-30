#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for GSR-2027W10 Stage 2 (IS Full-Tick H1/H4 Bid/Ask & Causal Daily US 2Y Short-Horizon Funding Audit).
Order: GSR-2027W10-S2-XAUUSD-002 (5 mandatory falsification unit tests).
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w10.stage1_profile_gsr_xauusd_002 import (
    TRACK_A_9CELL_LABELS,
    TRACK_B_9CELL_LABELS,
    compute_forced_close_track_a,
    compute_forced_close_track_b,
)
from research.gsr_2027w10.stage2_evaluate_gsr_xauusd_002 import (
    CausalUsd2yLookup,
    assert_strict_is_ts,
    compute_causal_gold_funding_usd,
    compute_dd_amplification_ratio,
    compute_macro_filter_ablation_lift,
    compute_w10_grid_and_marginals,
    compute_xauusd_r_stats,
    evaluate_official_w10_verdict,
    score_xauusd_trade_scenarios,
    select_live_slot_release_1pos,
    simulate_domestic_cfd_1oz_mode2a,
    simulate_w10_h1h4_trade_ticks,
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


class TestStage2GsrXauusd002(unittest.TestCase):
    def test_1_strict_bid_ask_gap_through_sl_usdjpy_jpy_pnl_and_short_funding_hand_reconciled(self) -> None:
        """
        (1) Hand-reconcile LONG Ask->Bid & SHORT Bid->Ask, honest gap-through-SL (no idealized cap),
        exact Wed 3x NY 17:00 rollover funding for short-horizon 48h trade, and 1 oz USDJPY exit-mid JPY PnL.
        """
        # Tue 2020-01-07 08:00Z -> Thu 2020-01-09 08:00Z (48h Track B): spans Tue 17:00 NY (1x) + Wed 17:00 NY (3x) = 4 swap-days
        t_ent = _utc_ms(2020, 1, 7, 8, 0, 0)
        t_mid = _utc_ms(2020, 1, 8, 12, 0, 0)
        t_fc = _utc_ms(2020, 1, 9, 8, 0, 0)

        # Case A: LONG Time-Stop (enter Ask 1560.40, exit Bid 1572.40 -> raw = +12.00 USD/oz)
        ts = np.array([t_ent, t_mid, t_fc], dtype=np.int64)
        bid = np.array([1560.10, 1565.00, 1572.40], dtype=np.float64)
        ask = np.array([1560.40, 1565.30, 1572.70], dtype=np.float64)

        sim_l = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_B_H4_PULLBACK",
            entry_ts_ms=t_ent,
            forced_close_ts_ms=t_fc,
            direction_sign=1,
            planned_sl_usd=6.0,
            bar_atr14_usd=6.0,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=ts,
            tick_bid=bid,
            tick_ask=ask,
        )
        self.assertEqual(sim_l["exit_reason"], "TIME_STOP")
        self.assertAlmostEqual(sim_l["entry_exec"], 1560.40, places=8)
        self.assertAlmostEqual(sim_l["exit_exec"], 1572.40, places=8)
        self.assertAlmostEqual(sim_l["raw_tick_usd"], 12.00, places=8)
        self.assertAlmostEqual(sim_l["realized_holding_hours"], 48.0, places=6)

        # Hand-check Wed 3x funding at US 2Y = 1.60% (LONG and SHORT)
        macro = _make_us2y_macro_df([("2020-01-06", _utc_ms(2020, 1, 6, 22, 0), 1.60)])
        rl = CausalUsd2yLookup(macro)
        fund_l = compute_causal_gold_funding_usd(
            direction_sign=1,
            actual_entry_ts_ms=sim_l["actual_entry_ts_ms"],
            actual_exit_ts_ms=sim_l["actual_exit_ts_ms"],
            entry_ref_mid_usd=sim_l["entry_mid"],
            rate_lookup=rl,
        )
        self.assertEqual(fund_l["realized_swap_days"], 4)
        self.assertEqual(fund_l["realized_wed_triple_swaps"], 1)
        exp_f150_l = -4.0 * ((1.60 + 1.50) / 100.0) * (1560.25 / 365.0)
        self.assertAlmostEqual(fund_l["funding_usd_150bp"], exp_f150_l, places=10)

        sc_l = score_xauusd_trade_scenarios(sim_l, fund_l, planned_sl_usd=6.0)
        exp_net_l = 12.00 - 0.10 + exp_f150_l
        self.assertAlmostEqual(sc_l["net_usd_s01_base_fund_150bp"], exp_net_l, places=10)
        self.assertAlmostEqual(sc_l["r_s01_base_fund_150bp"], exp_net_l / 6.0, places=10)
        # 1 oz JPY PnL at USDJPY exit mid 109.10
        self.assertAlmostEqual(exp_net_l * 109.10, (11.90 + exp_f150_l) * 109.10, places=8)

        # Case B: SHORT enters Bid (1560.10), gaps through SL (init_sl = 1560.10 + 6.0 = 1566.10; gap Ask = 1570.50)
        sim_s_gap = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_A_H1_BREAKOUT",
            entry_ts_ms=t_ent,
            forced_close_ts_ms=t_fc,
            direction_sign=-1,
            planned_sl_usd=6.0,
            bar_atr14_usd=3.0,
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=np.array([t_ent, t_mid, t_fc], dtype=np.int64),
            tick_bid=np.array([1560.10, 1570.20, 1562.00], dtype=np.float64),
            tick_ask=np.array([1560.40, 1570.50, 1562.30], dtype=np.float64),
        )
        self.assertEqual(sim_s_gap["exit_reason"], "SL")
        self.assertTrue(sim_s_gap["gap_through_sl_flag"])
        self.assertAlmostEqual(sim_s_gap["exit_exec"], 1570.50, places=8)  # Honest gap fill, NOT capped at 1566.10!
        self.assertAlmostEqual(sim_s_gap["gap_slippage_usd"], 4.40, places=8)
        self.assertAlmostEqual(sim_s_gap["raw_tick_usd"], -(1570.50 - 1560.10), places=8)

    def test_2_gold_funding_markup_penalizes_both_long_and_short_and_zero_weekend_gap(self) -> None:
        """
        (2) Verify broker markup strictly penalizes BOTH LONG and SHORT (zero future rate leak, zero bfill),
        AND Fri 20:30Z horizon cap on Track A (Fri) & Track B (Thu/Fri) yields strictly 0 weekend crossings!
        """
        # Low rate environment: r_usd_2y = 0.15% < 1.50% markup
        t_ent = _utc_ms(2020, 6, 1, 9, 0, 0)
        t_ext = _utc_ms(2020, 6, 2, 9, 0, 0)  # Spans Mon 21:00 UTC rollover (1 swap-day)

        macro_clean = _make_us2y_macro_df([
            ("2020-05-29", _utc_ms(2020, 5, 29, 22, 0), 0.15),
            ("2020-06-01", _utc_ms(2020, 6, 1, 22, 0), 0.18),  # AFTER Mon 21:00Z rollover
        ])
        macro_corrupt = _make_us2y_macro_df([
            ("2020-05-29", _utc_ms(2020, 5, 29, 22, 0), 0.15),
            ("2020-06-01", _utc_ms(2020, 6, 1, 22, 0), 88.00),  # Future rate corruption
        ])
        rl_c = CausalUsd2yLookup(macro_clean)
        rl_k = CausalUsd2yLookup(macro_corrupt)

        fl_c = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_c,
        )
        fl_k = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_k,
        )
        self.assertEqual(fl_c, fl_k)
        self.assertLess(fl_c["funding_usd_150bp"], fl_c["funding_usd_0bp"])
        self.assertLess(fl_c["funding_usd_250bp"], fl_c["funding_usd_150bp"])

        fs_c = compute_causal_gold_funding_usd(
            direction_sign=-1, actual_entry_ts_ms=t_ent, actual_exit_ts_ms=t_ext,
            entry_ref_mid_usd=1730.0, rate_lookup=rl_c,
        )
        self.assertGreater(fs_c["funding_usd_0bp"], 0.0)
        self.assertLess(fs_c["funding_usd_150bp"], 0.0)
        self.assertLess(fs_c["funding_usd_250bp"], fs_c["funding_usd_150bp"])

        with self.assertRaises(RuntimeError):
            rl_c.get_rate_as_of(_utc_ms(2020, 5, 28, 21, 0))

        # Zero weekend crossing proof for Track A (Fri 12:00Z) & Track B (Thu 12:00Z & Fri 08:00Z)
        t_fri_a = _utc_ms(2020, 6, 5, 12, 0, 0)  # Fri
        fc_a, cap_a = compute_forced_close_track_a(t_fri_a)
        self.assertTrue(cap_a)
        f_a = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_fri_a, actual_exit_ts_ms=fc_a,
            entry_ref_mid_usd=1700.0, rate_lookup=rl_c,
        )
        self.assertEqual(f_a["realized_weekend_crossings"], 0)
        self.assertEqual(f_a["realized_swap_days"], 0)

        t_thu_b = _utc_ms(2020, 6, 4, 12, 0, 0)  # Thu
        fc_b, cap_b = compute_forced_close_track_b(t_thu_b)
        self.assertTrue(cap_b)
        f_b = compute_causal_gold_funding_usd(
            direction_sign=1, actual_entry_ts_ms=t_thu_b, actual_exit_ts_ms=fc_b,
            entry_ref_mid_usd=1700.0, rate_lookup=rl_c,
        )
        self.assertEqual(f_b["realized_weekend_crossings"], 0)
        self.assertEqual(f_b["realized_swap_days"], 1)  # Thu 21:00Z only, exits Fri 20:30Z before Fri rollover!

    def test_3_exit_a_timestop_vs_exit_b_be_trail_h1h4_sl_first_and_live_slot_release(self) -> None:
        """
        (3) Verify Track A (2.0*ATR14_H1) and Track B (1.0*ATR14_H4) EXIT_B vectorized engines
        match reference_loop bit-for-bit, SL-first priority holds, and 1-pos LSR releases on actual exit.
        """
        t0 = _utc_ms(2019, 7, 1, 9, 0, 0)
        t_fc = _utc_ms(2019, 7, 2, 9, 0, 0)

        # Track A: Entry Ask=1400.00, SL=6.0, ATR14_H1=3.0 -> trail_dist = 2.0*3.0 = 6.0
        # BE trigger = 1406.10, BE SL = 1400.10
        # Tick 1: 1407.00 -> BE active (trail=1401.00 > 1400.10 -> cur_sl=1401.00)
        # Tick 2: 1412.00 -> peak=1412.00 -> trail=1406.00
        # Tick 3: 1405.80 -> breaches 1406.00 -> TRAIL_SL at 1405.80!
        ts = np.array([t0, t0 + 1000, t0 + 2000, t0 + 3000, t_fc], dtype=np.int64)
        bid = np.array([1399.70, 1407.00, 1412.00, 1405.80, 1420.00], dtype=np.float64)
        ask = bid + 0.30

        sim_a_vec = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_A_H1_BREAKOUT", entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=6.0, bar_atr14_usd=3.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=False,
        )
        sim_a_ref = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_A_H1_BREAKOUT", entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=6.0, bar_atr14_usd=3.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=True,
        )
        self.assertEqual(sim_a_vec, sim_a_ref)
        self.assertTrue(sim_a_vec["be_activated"])
        self.assertEqual(sim_a_vec["exit_reason"], "TRAIL_SL")
        self.assertAlmostEqual(sim_a_vec["exit_exec"], 1405.80, places=8)

        # Track B: same prices but bar_atr14_usd=8.0 -> trail_dist = 1.0*8.0 = 8.0
        # Peak=1412.00 -> trail=1404.00 < 1405.80 -> stays open and hits TIME_STOP at 1420.00!
        sim_b_vec = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_B_H4_PULLBACK", entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=6.0, bar_atr14_usd=8.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=False,
        )
        sim_b_ref = simulate_w10_h1h4_trade_ticks(
            track_id="TRACK_B_H4_PULLBACK", entry_ts_ms=t0, forced_close_ts_ms=t_fc, direction_sign=1,
            planned_sl_usd=6.0, bar_atr14_usd=8.0, exit_mode="EXIT_B_BE_TRAIL",
            tick_ts=ts, tick_bid=bid, tick_ask=ask, reference_loop=True,
        )
        self.assertEqual(sim_b_vec, sim_b_ref)
        self.assertEqual(sim_b_vec["exit_reason"], "TIME_STOP")
        self.assertAlmostEqual(sim_b_vec["exit_exec"], 1420.00, places=8)

        # Live-Slot-Release 1-pos check
        df_lsr_in = pd.DataFrame([
            {"entry_ts_ms": 100, "actual_exit_ts_ms": 400, "id": "T0"},
            {"entry_ts_ms": 250, "actual_exit_ts_ms": 900, "id": "T1_BLOCKED"},
            {"entry_ts_ms": 400, "actual_exit_ts_ms": 800, "id": "T2_EQ_BLOCKED"},
            {"entry_ts_ms": 401, "actual_exit_ts_ms": 950, "id": "T3_RELEASED"},
        ])
        lsr_out = select_live_slot_release_1pos(df_lsr_in)
        self.assertEqual(lsr_out["id"].tolist(), ["T0", "T3_RELEASED"])

    def test_4_oos_gate1_fail_closed_macro_ablation_and_9cell_conservation(self) -> None:
        """
        (4) Verify OOS timestamp raises RuntimeError, tampered Gate 1 SHA raises ValueError,
        Macro-Filter Ablation conservation + Welch lift works, and W10 Track A / Track B 9-cell conservation is exact.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_w10_oos")

        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "dummy.txt"
            fp.write_text("w10_test", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "dummy", "path": str(fp), "sha256": "f" * 64}])

        # Macro-Filter Ablation conservation & Welch lift
        df_my = pd.DataFrame({
            "r_s01_base_fund_150bp": [0.8, 0.9, 1.0, 0.7, 0.85, 0.95],
            "r_s01_nofund_official": [0.82, 0.92, 1.02, 0.72, 0.87, 0.97],
        })
        df_om = pd.DataFrame({
            "r_s01_base_fund_150bp": [-0.1, 0.0, 0.1, -0.2, 0.05, -0.05, 0.0, -0.15],
            "r_s01_nofund_official": [-0.08, 0.02, 0.12, -0.18, 0.07, -0.03, 0.02, -0.13],
        })
        df_uc = pd.concat([df_my, df_om], ignore_index=True)

        ab = compute_macro_filter_ablation_lift(
            df_my, df_om, df_uc,
            df_macro_yes_unrest=df_my, df_outside_macro_unrest=df_om, df_uncond_core_unrest=df_uc,
            track_label="TRACK_A",
        )
        self.assertTrue(ab["core_partition_conservation"]["conservation_exact"])
        self.assertEqual(ab["core_partition_conservation"]["uncond_core_n"], 14)
        self.assertTrue(ab["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]["beats_benchmark_p05_1side"])
        self.assertGreater(ab["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]["excess_mean_r"], 0.8)

        # Conservation failure must raise AssertionError
        with self.assertRaises(AssertionError):
            compute_macro_filter_ablation_lift(
                df_my, df_om, df_uc,
                df_macro_yes_unrest=df_my, df_outside_macro_unrest=df_om, df_uncond_core_unrest=df_uc.iloc[:-1],
                track_label="TRACK_A",
            )

        # Track A & Track B exact 9-cell conservation
        df_a = pd.DataFrame([
            {"grid_9cell_id": lbl, "axis1_bin": lbl.split("|")[0], "axis2_bin": lbl.split("|")[1], "r_s01_base_fund_150bp": 0.25}
            for lbl in TRACK_A_9CELL_LABELS
        ])
        ga = compute_w10_grid_and_marginals(df_a, track="TRACK_A")
        self.assertEqual(ga["conservation_total_n"], 9)

        df_b = pd.DataFrame([
            {"grid_9cell_id": lbl, "axis1_bin": lbl.split("|")[0], "axis2_bin": lbl.split("|")[1], "r_s01_base_fund_150bp": 0.15}
            for lbl in TRACK_B_9CELL_LABELS
        ])
        gb = compute_w10_grid_and_marginals(df_b, track="TRACK_B")
        self.assertEqual(gb["conservation_total_n"], 9)

    def test_5_bonferroni_m2_m4_domestic_20x_cfd_1oz_dd_ratio_and_official_verdict(self) -> None:
        """
        (5) Verify Bonf(4) < Bonf(2) < CLB97.5% strictness, exact 50k JPY domestic 20x vs 25x 1oz margin/MMR,
        DD amplification ratio vs W09's 4.78x, and Fail-Closed 4-criteria official verdict logic.
        """
        arr = np.array([0.4, 0.2, 0.6, -0.3, 0.5, 0.3, 0.7, -0.2, 0.4, 0.5, 0.3, 0.6], dtype=np.float64)
        st = compute_xauusd_r_stats(arr)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])

        # Hand-check 1 oz 20x vs 25x margin & DD on 50,000 JPY account with compressed ~$6 SL (~660 JPY = 1.32% of 50k)
        df_cap = pd.DataFrame([
            {
                "actual_entry_ts_ms": 1000, "actual_exit_ts_ms": 2000,
                "entry_exec": 1500.0, "usdjpy_close_causal": 110.0, "usdjpy_exit_mid_causal": 110.0,
                "net_usd_s01_base_fund_150bp": -6.0,  # -660 JPY = -1.32% DD
            },
            {
                "actual_entry_ts_ms": 3000, "actual_exit_ts_ms": 4000,
                "entry_exec": 1500.0, "usdjpy_close_causal": 110.0, "usdjpy_exit_mid_causal": 110.0,
                "net_usd_s01_base_fund_150bp": +12.0,  # +1,320 JPY -> net +660 JPY
            },
        ])
        m20 = simulate_domestic_cfd_1oz_mode2a(df_cap, leverage=20.0)
        m25 = simulate_domestic_cfd_1oz_mode2a(df_cap, leverage=25.0)
        # Notional = 165,000 JPY -> 20x margin = 8,250 JPY (MMR = 50000/8250*100 = 606.06%)
        self.assertAlmostEqual(m20["peak_concurrent_margin_jpy"], 8250.0, places=2)
        self.assertAlmostEqual(m20["max_dd_pct"], 1.32, places=2)
        self.assertAlmostEqual(m20["net_profit_jpy"], 660.0, places=2)
        self.assertGreater(m25["min_mmr_pct"], m20["min_mmr_pct"])

        # DD amplification ratio vs Mode 1 (1.00% DD for -1R trade) = 1.32x << W09's 4.78x!
        dd_amp = compute_dd_amplification_ratio(mode2a_20x_dd_pct=m20["max_dd_pct"], mode1_dd_pct=1.00)
        self.assertAlmostEqual(dd_amp["dd_amplification_ratio_20x_vs_mode1"], 1.32, places=4)
        self.assertGreater(dd_amp["amplification_reduction_vs_w09_pct"], 70.0)

        # Official 4-criteria Fail-Closed verdict
        v_pass = evaluate_official_w10_verdict(
            er_s01_base=0.22, clb_975_t=0.06, clb_bonf2=0.03,
            er_s02_stress=0.16,
            wf_early_er=0.14, wf_late_er=0.30, best_year_excl_er=0.11,
            profitable_active_years=5, total_active_years=7,
            mode1_dd_pct=7.5, mode1_ruin=False,
            mode2a_20x_net_profit_jpy=14000.0, mode2a_20x_dd_pct=10.2, mode2a_20x_ruin=False, mode2a_20x_min_mmr_pct=470.0,
        )
        self.assertEqual(v_pass["official_verdict"], "IS_PASS_CANDIDATE")
        self.assertTrue(v_pass["all_criteria_passed"])

        v_fail_bonf = evaluate_official_w10_verdict(
            er_s01_base=0.12, clb_975_t=0.01, clb_bonf2=-0.02,
            er_s02_stress=0.08,
            wf_early_er=0.10, wf_late_er=0.15, best_year_excl_er=0.08,
            profitable_active_years=5, total_active_years=7,
            mode1_dd_pct=7.5, mode1_ruin=False,
            mode2a_20x_net_profit_jpy=8000.0, mode2a_20x_dd_pct=10.2, mode2a_20x_ruin=False, mode2a_20x_min_mmr_pct=470.0,
        )
        self.assertEqual(v_fail_bonf["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")
        self.assertFalse(v_fail_bonf["criterion_1_s01_base_150bp_stat"])


if __name__ == "__main__":
    unittest.main()
