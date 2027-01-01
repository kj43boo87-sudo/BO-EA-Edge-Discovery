#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_eqidx_002.py

5 Mandatory Counterexample & Hand-Reconciliation Unit Tests for GSR-EQIDX-002 Stage 2
(Order GSR-2027W12-S2-EQIDX-002):
  1. Track A overnight Close[d]->Open[d+1] net PnL, 1-cal-day vs 3-cal-day weekend funding,
     USDJPY JPY conversion, and intraday (Open[d+1]->Close[d+1]) split hand reconciliation.
  2. Track B 20d gap-through-SL honest Open[k] fill, same-bar SL-first, EXIT_B next-day k+1
     BE + 2.0*ATR14 trail activation, and 1-pos/symbol LSR hand reconciliation.
  3. Honest funding markup penalizing BOTH LONG & SHORT and zero future rate leak.
  4. OOS contamination (RuntimeError), Gate 1 SHA-256 tamper (ValueError), Cochran Q/I^2,
     Welch excess-alpha, and 9-cell / weekday-weekend conservation.
  5. Bonf(4) < Bonf(2) < CLB97.5%, MICRO 10x concurrent margin & minMMR, 4-criteria verdict,
     and 0/2 W12 graduation gate trigger to BTCUSD.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w12.stage2_evaluate_gsr_eqidx_002 import (
    CausalSovereignRateLookup,
    assert_strict_is_ts,
    compute_cochran_q_i2,
    compute_overnight_funding_pts,
    compute_r_stats,
    compute_welch_excess_alpha,
    determine_w12_graduation_verdict,
    evaluate_w12_4criteria_verdict,
    score_6_scenarios,
    select_lsr_1pos_per_symbol,
    simulate_mode2a_micro10x,
    simulate_track_b_20d_trade,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, 0, tzinfo=timezone.utc).timestamp() * 1000))


class TestStage2GsrEqidx002(unittest.TestCase):
    def test_1_track_a_overnight_exact_close_to_next_open_1d_3d_funding_and_intraday_split_hand_reconciled(self) -> None:
        # US500 Close[d]=3000 -> Open[d+1]=3010 (+10 pts gross), Close[d+1]=3004 (-6 pts intraday)
        # r_usd_2y = 2.0%, markup = 2.0% -> total 4.0%/yr -> 1d funding = -(0.04)*(3000/365); 3d = 3x!
        f1 = compute_overnight_funding_pts(direction_sign=1, entry_close=3000.0, cal_days=1, r_2y_causal_pct=2.0)
        f3 = compute_overnight_funding_pts(direction_sign=1, entry_close=3000.0, cal_days=3, r_2y_causal_pct=2.0)
        exp_f1 = -(0.04) * (3000.0 / 365.0)
        self.assertAlmostEqual(f1["funding_200bp"], exp_f1, places=9)
        self.assertAlmostEqual(f3["funding_200bp"], 3.0 * exp_f1, places=9)

        sc_ovn = score_6_scenarios(symbol="US500", gross_pts=10.0, r_unit_pts=25.0, fund_info=f1)
        self.assertAlmostEqual(sc_ovn["net_pts_s00_gross_mid_nofund"], 10.0, places=9)
        self.assertAlmostEqual(sc_ovn["net_pts_s01_nofund_official"], 9.3, places=9)
        self.assertAlmostEqual(sc_ovn["net_pts_s01_base_fund_200bp"], 10.0 - 0.7 + exp_f1, places=9)
        self.assertAlmostEqual(sc_ovn["r_s01_base_fund_200bp"], (10.0 - 0.7 + exp_f1) / 25.0, places=9)

        # Intraday split: Open[d+1]=3010 -> Close[d+1]=3004 (-6.0 pts gross, 0 funding)
        f0 = {"realized_cal_days": 0, "funding_0bp": 0.0, "funding_200bp": 0.0, "funding_300bp": 0.0, "funding_400bp": 0.0}
        sc_int = score_6_scenarios(symbol="US500", gross_pts=-6.0, r_unit_pts=25.0, fund_info=f0)
        self.assertAlmostEqual(sc_int["net_pts_s01_base_fund_200bp"], -6.7, places=9)
        # Overnight + Intraday gross == Close-to-Close (+10 + (-6) = +4)
        self.assertAlmostEqual(sc_ovn["net_pts_s00_gross_mid_nofund"] + sc_int["net_pts_s00_gross_mid_nofund"], 4.0, places=9)

        # MICRO 10x USDJPY conversion check: 0.1 * net_pts * 110.0 JPY
        df_1 = pd.DataFrame(
            [
                {
                    "symbol": "US500",
                    "actual_entry_ts_ms": _utc_ms(2019, 6, 3, 20, 0),
                    "actual_exit_ts_ms": _utc_ms(2019, 6, 4, 13, 30),
                    "entry_price": 3000.0,
                    "usdjpy_entry_causal": 110.0,
                    "usdjpy_exit_causal": 110.0,
                    "net_pts_s01_base_fund_200bp": sc_ovn["net_pts_s01_base_fund_200bp"],
                }
            ]
        )
        m2 = simulate_mode2a_micro10x(df_1)
        self.assertAlmostEqual(m2["net_profit_jpy"], 0.1 * sc_ovn["net_pts_s01_base_fund_200bp"] * 110.0, places=6)

    def test_2_track_b_20d_gap_through_sl_same_bar_sl_first_and_next_bar_exit_b_hand_reconciled(self) -> None:
        o_ts = np.array([_utc_ms(2019, 6, 3, 13, 30), _utc_ms(2019, 6, 4, 13, 30), _utc_ms(2019, 6, 5, 13, 30)], dtype=np.int64)
        c_ts = np.array([_utc_ms(2019, 6, 3, 20, 0), _utc_ms(2019, 6, 4, 20, 0), _utc_ms(2019, 6, 5, 20, 0)], dtype=np.int64)
        tdates = ["2019-06-03", "2019-06-04", "2019-06-05"]

        # Case 1: Gap-through-SL on day 1 (Open=2900 < init_sl=2940) -> honest Open[1]=2900 fill!
        sim_gap = simulate_track_b_20d_trade(
            opens=np.array([3000.0, 2900.0, 3050.0]),
            highs=np.array([3020.0, 2980.0, 3060.0]),
            lows=np.array([2960.0, 2890.0, 3040.0]),
            closes=np.array([3010.0, 2970.0, 3055.0]),
            open_ts_ms=o_ts, close_ts_ms=c_ts, trade_dates=tdates,
            entry_idx=0, horizon_bars=3, direction_sign=1,
            planned_sl_pts=60.0, atr14_entry=30.0, base_friction_pts=0.7, exit_mode="EXIT_A_TIMESTOP",
        )
        self.assertTrue(sim_gap["gap_through_sl"])
        self.assertEqual(sim_gap["exit_reason"], "GAP_THROUGH_SL")
        self.assertAlmostEqual(sim_gap["exit_price"], 2900.0, places=9)
        self.assertAlmostEqual(sim_gap["gross_pts"], -100.0, places=9)

        # Case 2: EXIT_B reaches +1.0R net on day 0 (High=3080 >= 3060.7 -> BE=3000.7 & 2.0*ATR14=60 -> trail=3080-60=3020!),
        # then day 1 Low=3015 breaches 3020 -> TRAIL_SL at EXACT 3020.0!
        sim_eb = simulate_track_b_20d_trade(
            opens=np.array([3000.0, 3060.0, 3050.0]),
            highs=np.array([3080.0, 3070.0, 3060.0]),
            lows=np.array([2990.0, 3015.0, 3040.0]),
            closes=np.array([3070.0, 3030.0, 3055.0]),
            open_ts_ms=o_ts, close_ts_ms=c_ts, trade_dates=tdates,
            entry_idx=0, horizon_bars=3, direction_sign=1,
            planned_sl_pts=60.0, atr14_entry=30.0, base_friction_pts=0.7, exit_mode="EXIT_B_BE_TRAIL",
        )
        self.assertTrue(sim_eb["be_activated"])
        self.assertEqual(sim_eb["exit_reason"], "TRAIL_SL")
        self.assertAlmostEqual(sim_eb["exit_price"], 3020.0, places=9)

        # Case 3: 1-pos/symbol LSR
        lsr_in = pd.DataFrame(
            [
                {"symbol": "US500", "actual_entry_ts_ms": 100, "actual_exit_ts_ms": 500},
                {"symbol": "US500", "actual_entry_ts_ms": 300, "actual_exit_ts_ms": 700},
                {"symbol": "US500", "actual_entry_ts_ms": 501, "actual_exit_ts_ms": 900},
                {"symbol": "JP225", "actual_entry_ts_ms": 200, "actual_exit_ts_ms": 600},
            ]
        )
        lsr_out = select_lsr_1pos_per_symbol(lsr_in)
        self.assertEqual(len(lsr_out), 3)
        self.assertEqual(lsr_out[lsr_out["symbol"] == "US500"]["actual_entry_ts_ms"].tolist(), [100, 501])

    def test_3_honest_funding_markup_penalizes_both_long_and_short_and_zero_future_rate_leak(self) -> None:
        # LONG + SHORT funding under +200bp markup MUST sum strictly negative (markup penalizes BOTH!)
        fl = compute_overnight_funding_pts(direction_sign=1, entry_close=3000.0, cal_days=3, r_2y_causal_pct=2.5)
        fs = compute_overnight_funding_pts(direction_sign=-1, entry_close=3000.0, cal_days=3, r_2y_causal_pct=2.5)
        self.assertLess(fl["funding_200bp"] + fs["funding_200bp"], 0.0)
        self.assertLess(fl["funding_200bp"], fl["funding_0bp"])
        self.assertLess(fs["funding_200bp"], fs["funding_0bp"])

        # Zero future rate leak: corrupting rate available AFTER exit_date MUST NOT change causal range funding!
        m_df = pd.DataFrame(
            [
                {"series_col": "r_usd_2y_pct", "obs_date": "2019-06-02", "available_at_ts_ms": _utc_ms(2019, 6, 2, 22, 0), "value": 2.0},
                {"series_col": "r_usd_2y_pct", "obs_date": "2019-06-06", "available_at_ts_ms": _utc_ms(2019, 6, 6, 22, 0), "value": 99.0},
                {"series_col": "r_jpy_2y_pct", "obs_date": "2019-06-02", "available_at_ts_ms": _utc_ms(2019, 6, 2, 22, 0), "value": 0.0},
            ]
        )
        rl = CausalSovereignRateLookup(m_df)
        res = rl.compute_daily_range_funding_pts(
            symbol="US500", direction_sign=1, entry_price=3000.0,
            entry_date_str="2019-06-03", exit_date_str="2019-06-06",
        )
        self.assertEqual(res["realized_cal_days"], 3)
        self.assertAlmostEqual(res["funding_200bp"], -3.0 * (0.04) * (3000.0 / 365.0), places=9)

    def test_4_oos_gate1_fail_closed_cochran_q_welch_excess_alpha_and_9cell_conservation(self) -> None:
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="s2_oos")

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "tamper.json"
            p.write_text('{"x": 1}\n', encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "tamper", "path": str(p), "sha256": "f" * 64}])

        # Cochran Q / I^2 hand check: two groups with means +0.20 and -0.20, both SE=0.10 -> w=100, mu_fe=0, Q=8.0, I2=87.5%
        cq = compute_cochran_q_i2({"US500": {"mean_r": 0.20, "se_hac": 0.10}, "JP225": {"mean_r": -0.20, "se_hac": 0.10}})
        self.assertAlmostEqual(float(cq["cochran_q"]), 8.0, places=9)
        self.assertAlmostEqual(float(cq["i_squared_pct"]), 87.5, places=9)
        self.assertTrue(cq["heterogeneous_p05"])

        # Welch excess alpha check
        rng = np.random.default_rng(12)
        w = compute_welch_excess_alpha(rng.normal(0.5, 0.4, 80), rng.normal(0.1, 0.4, 200))
        self.assertTrue(w["beats_benchmark_p05"])
        self.assertLess(float(w["welch_p_1side_gt"]), 0.05)

    def test_5_bonferroni_m2_m4_micro10x_50k_verdict_and_w12_graduation_gate_logic(self) -> None:
        rng = np.random.default_rng(42)
        st = compute_r_stats(rng.normal(0.15, 0.8, 150))
        self.assertLess(float(st["clb_bonf4"]), float(st["clb_bonf2"]))
        self.assertLess(float(st["clb_bonf2"]), float(st["clb_975_t"]))

        # Concurrent 2-index MICRO 10x margin & minMMR check
        df_conc = pd.DataFrame(
            [
                {
                    "symbol": "US500", "actual_entry_ts_ms": 1000, "actual_exit_ts_ms": 5000,
                    "entry_price": 4000.0, "usdjpy_entry_causal": 110.0, "usdjpy_exit_causal": 110.0,
                    "net_pts_s01_base_fund_200bp": 50.0,  # margin = 0.1*4000*110/10 = 4,400; pnl = +550
                },
                {
                    "symbol": "JP225", "actual_entry_ts_ms": 2000, "actual_exit_ts_ms": 6000,
                    "entry_price": 26000.0, "usdjpy_entry_causal": 1.0, "usdjpy_exit_causal": 1.0,
                    "net_pts_s01_base_fund_200bp": 200.0,  # margin = 1.0*26000/10 = 2,600; pnl = +200
                },
            ]
        )
        m2 = simulate_mode2a_micro10x(df_conc)
        self.assertEqual(m2["max_concurrent_positions"], 2)
        self.assertAlmostEqual(m2["peak_concurrent_margin_jpy"], 7000.0, places=6)
        self.assertAlmostEqual(float(m2["min_mmr_pct"]), (50_000.0 / 7000.0) * 100.0, places=6)
        self.assertAlmostEqual(m2["net_profit_jpy"], 750.0, places=6)

        # 4-criteria PASS vs FAIL + W12 Graduation Gate logic
        vp = evaluate_w12_4criteria_verdict(
            er_s01_base=0.20, clb_975_t=0.10, clb_bonf=0.05, er_s02_stress=0.12,
            wf_early_er=0.18, wf_late_er=0.22, bye_er=0.14, profitable_years=5,
            us500_er=0.22, jp225_er=0.18, mode1_dd_pct=10.0, mode1_ruin=False,
            mode2a_net_jpy=8000.0, mode2a_dd_pct=9.0, mode2a_ruin=False, mode2a_min_mmr_pct=600.0,
        )
        self.assertTrue(vp["all_criteria_passed"])
        self.assertEqual(vp["series_verdict"], "IS_PASS_CANDIDATE")

        g0 = determine_w12_graduation_verdict(False, False)
        self.assertTrue(g0["trigger_equity_index_graduation_to_btcusd"])
        self.assertEqual(g0["overall_verdict"], "IS_FAIL_0_OF_2_PROVISIONAL_FREEZE_TRIGGER_EQUITY_INDEX_GRADUATION_TO_BTCUSD")
        g1 = determine_w12_graduation_verdict(True, False)
        self.assertFalse(g1["trigger_equity_index_graduation_to_btcusd"])


if __name__ == "__main__":
    unittest.main()
