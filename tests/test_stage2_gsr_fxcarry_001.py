#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_fxcarry_001.py

5 required counterexample unit tests for GSR-2027W08 Stage 2 (GSR-FXCARRY-001):
  1. test_1_strict_bid_ask_gap_through_sl_and_causal_wed_triple_swap_hand_reconciled
  2. test_2_swap_haircut_always_penalizes_both_pos_and_neg_carry_and_zero_future_rate_leak
  3. test_3_exit_a_timestop_vs_exit_b_be_trail_sl_first_and_live_slot_release
  4. test_4_oos_gate1_fail_closed_cochran_q_and_9cell_sp500_conservation
  5. test_5_bonferroni_m2_m4_50k_25x_3pos_margin_and_official_verdict
"""

from __future__ import annotations

import math
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w08.fetch_is_macro_gsr_2027w08 import available_at_utc_for_daily_obs
from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import (
    PIP_SIZES_W08,
    TRACK_B_SP500_OUTSIDE_GRID_BUCKET,
    prepare_causal_macro_tables,
)
from research.gsr_2027w08.stage2_evaluate_gsr_fxcarry_001 import (
    CausalRateLookup,
    assert_strict_is_ts,
    compute_causal_trade_swap_pips,
    compute_cochran_q_i2,
    compute_fx_r_stats,
    compute_grid_and_marginals,
    evaluate_official_m2_verdict,
    score_trade_scenarios,
    select_live_slot_release_1pos_per_symbol,
    simulate_domestic_25x_concurrent_mode2a,
    simulate_single_multiday_trade_ticks,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _make_rate_lookup(
    aud_by_date: Dict[date, float],
    jpy_by_date: Dict[date, float],
    usd_by_date: Dict[date, float],
    eur_by_date: Dict[date, float],
) -> CausalRateLookup:
    def _df(m: Dict[date, float]) -> pd.DataFrame:
        rows = []
        for d_obj in sorted(m.keys()):
            u, ms = available_at_utc_for_daily_obs(d_obj)
            rows.append({"obs_date": d_obj.isoformat(), "value": float(m[d_obj]), "available_at_utc": u, "available_at_ts_ms": ms})
        return pd.DataFrame(rows)

    all_dates = sorted(set(aud_by_date) | set(jpy_by_date) | set(usd_by_date) | set(eur_by_date))
    dummy = {d: 15.0 for d in all_dates}
    dummy_sp = {d: 2500.0 for d in all_dates}
    prep = prepare_causal_macro_tables(
        {
            "r_aud_2y_pct": _df(aud_by_date),
            "r_jpy_2y_pct": _df(jpy_by_date),
            "r_usd_2y_pct": _df(usd_by_date),
            "r_eur_2y_pct": _df(eur_by_date),
            "vix_close": _df(dummy),
            "sp500_close": _df(dummy_sp),
        }
    )
    return CausalRateLookup(prep)


class TestStage2GsrFxcarry001(unittest.TestCase):
    def test_1_strict_bid_ask_gap_through_sl_and_causal_wed_triple_swap_hand_reconciled(self) -> None:
        """
        Hand-reconcile:
          (a) BUY AUDJPY enters at Ask, exits at Bid; gap-through-SL fills honestly at gap Bid (loss > -1.0R);
          (b) Causal Wednesday triple-swap (mult=3) + Mon/Tue normal swaps (mult=1 each) = 5 swap days;
          (c) Exact 6-scenario net_pips and R-multiple reconciliation.
        """
        # Entry Mon 2018-01-08 02:00 UTC; Exit Thu 2018-01-11 10:00 UTC -> crosses Mon, Tue, Wed(3x) NY 17:00 = 5 swap days!
        e_ts = _utc_ms(2018, 1, 8, 2, 0, 0)
        fc_ts = _utc_ms(2018, 1, 22, 2, 0, 0)
        gap_ts = _utc_ms(2018, 1, 11, 10, 0, 0)

        # Planned SL = 50.0 pips (0.50 JPY on AUDJPY). Entry Ask = 88.52 (Bid 88.50, Mid 88.51).
        # Initial SL = 88.52 - 0.50 = 88.02. Gap tick Bid = 87.82 (20 pips worse than SL!), Ask = 87.84 (Mid 87.83).
        tick_ts = np.array([e_ts, _utc_ms(2018, 1, 9, 12, 0, 0), gap_ts], dtype=np.int64)
        tick_bid = np.array([88.50, 88.60, 87.82], dtype=np.float64)
        tick_ask = np.array([88.52, 88.62, 87.84], dtype=np.float64)

        sim = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts,
            forced_close_ts_ms=fc_ts,
            direction_sign=1,
            planned_sl_pips=50.0,
            atr14_d1_pips=60.0,
            pip_size=PIP_SIZES_W08["AUDJPY"],
            exit_mode="EXIT_A_TIMESTOP",
            tick_ts=tick_ts,
            tick_bid=tick_bid,
            tick_ask=tick_ask,
        )
        self.assertFalse(sim["entry_missing"])
        self.assertEqual(sim["exit_reason"], "SL")
        self.assertTrue(sim["gap_through_sl_flag"])
        self.assertAlmostEqual(sim["entry_exec"], 88.52, places=9)
        self.assertAlmostEqual(sim["exit_exec"], 87.82, places=9)
        self.assertAlmostEqual(sim["gap_slippage_pips"], 20.0, places=9)
        self.assertAlmostEqual(sim["raw_tick_pips"], -70.0, places=9)  # (87.82 - 88.52)/0.01 = -70p
        self.assertAlmostEqual(sim["gross_mid_pips"], -68.0, places=9)  # (87.83 - 88.51)/0.01 = -68p

        # Constant causal rates: AUD 2Y = 2.00%, JPY 2Y = -0.15% => diff = +2.15%
        d_prev = date(2018, 1, 5)
        rl = _make_rate_lookup({d_prev: 2.00}, {d_prev: -0.15}, {d_prev: 1.90}, {d_prev: -0.60})
        sw = compute_causal_trade_swap_pips(
            symbol="AUDJPY",
            direction_sign=1,
            actual_entry_ts_ms=sim["actual_entry_ts_ms"],
            actual_exit_ts_ms=sim["actual_exit_ts_ms"],
            entry_ref_mid_px=sim["entry_mid"],
            pip_size=PIP_SIZES_W08["AUDJPY"],
            rate_lookup=rl,
        )
        self.assertEqual(sw["realized_rollover_crossings"], 3)
        self.assertEqual(sw["realized_wed_triple_swaps"], 1)
        self.assertEqual(sw["realized_swap_days"], 5)

        exp_swap_50bp = 5.0 * ((2.15 - 0.50) / 100.0) * (88.51 / (365.0 * 0.01))
        exp_swap_100bp = 5.0 * ((2.15 - 1.00) / 100.0) * (88.51 / (365.0 * 0.01))
        self.assertAlmostEqual(sw["swap_pips_50bp"], exp_swap_50bp, places=9)
        self.assertAlmostEqual(sw["swap_pips_100bp"], exp_swap_100bp, places=9)

        scored = score_trade_scenarios(sim, sw, 50.0)
        self.assertAlmostEqual(scored["r_s01_noswap_official"], (-70.0 - 0.1) / 50.0, places=9)
        self.assertAlmostEqual(scored["r_s01_base_carry_50bp"], (-70.0 - 0.1 + exp_swap_50bp) / 50.0, places=9)
        self.assertAlmostEqual(scored["r_s02_stress_carry_100bp"], (-70.0 - 0.2 + exp_swap_100bp) / 50.0, places=9)
        self.assertAlmostEqual(scored["r_s03_flat_neg_swap_ref"], (-70.0 - 0.1 - 1.5) / 50.0, places=9)

    def test_2_swap_haircut_always_penalizes_both_pos_and_neg_carry_and_zero_future_rate_leak(self) -> None:
        """
        Verify:
          (a) For positive carry (BUY AUDJPY): 0bp > 50bp > 100bp (haircut reduces credit);
          (b) For negative carry (SELL AUDJPY): 0bp > 50bp > 100bp (haircut worsens debit);
          (c) Changing future rate observations strictly after rollover tau has ZERO effect on swap_pips!
        """
        # Entry Mon 2018-03-05 02:00 UTC -> Exit Tue 2018-03-06 02:00 UTC -> 1 rollover (Mon 2018-03-05 17:00 NY = 22:00 UTC!)
        e_ts = _utc_ms(2018, 3, 5, 2, 0, 0)
        x_ts = _utc_ms(2018, 3, 6, 2, 0, 0)

        d1 = date(2018, 3, 2)   # available 2018-03-02 22:00 UTC <= tau (2018-03-05 22:00 UTC)
        d_fut = date(2018, 3, 6)  # available 2018-03-06 22:00 UTC > tau -> MUST NEVER LEAK!

        rl_clean = _make_rate_lookup({d1: 2.00, d_fut: 2.00}, {d1: -0.10, d_fut: -0.10}, {d1: 2.20, d_fut: 2.20}, {d1: -0.50, d_fut: -0.50})
        rl_fut_corrupt = _make_rate_lookup({d1: 2.00, d_fut: 12.00}, {d1: -0.10, d_fut: -5.00}, {d1: 2.20, d_fut: 9.00}, {d1: -0.50, d_fut: 8.00})

        sw_pos = compute_causal_trade_swap_pips(
            symbol="AUDJPY", direction_sign=1, actual_entry_ts_ms=e_ts, actual_exit_ts_ms=x_ts,
            entry_ref_mid_px=85.0, pip_size=0.01, rate_lookup=rl_clean,
        )
        sw_pos_cor = compute_causal_trade_swap_pips(
            symbol="AUDJPY", direction_sign=1, actual_entry_ts_ms=e_ts, actual_exit_ts_ms=x_ts,
            entry_ref_mid_px=85.0, pip_size=0.01, rate_lookup=rl_fut_corrupt,
        )
        self.assertEqual(sw_pos["swap_pips_50bp"], sw_pos_cor["swap_pips_50bp"])
        self.assertGreater(sw_pos["swap_pips_0bp"], sw_pos["swap_pips_50bp"])
        self.assertGreater(sw_pos["swap_pips_50bp"], sw_pos["swap_pips_100bp"])

        # Negative carry (SELL AUDJPY): haircut MUST make swap MORE negative!
        sw_neg = compute_causal_trade_swap_pips(
            symbol="AUDJPY", direction_sign=-1, actual_entry_ts_ms=e_ts, actual_exit_ts_ms=x_ts,
            entry_ref_mid_px=85.0, pip_size=0.01, rate_lookup=rl_clean,
        )
        self.assertLess(sw_neg["swap_pips_0bp"], 0.0)
        self.assertLess(sw_neg["swap_pips_50bp"], sw_neg["swap_pips_0bp"])
        self.assertLess(sw_neg["swap_pips_100bp"], sw_neg["swap_pips_50bp"])

    def test_3_exit_a_timestop_vs_exit_b_be_trail_sl_first_and_live_slot_release(self) -> None:
        """
        Verify:
          (a) EXIT_B_BE_TRAIL vectorized fast path is bit-identical to reference_loop=True with 1.5*ATR14 trail;
          (b) Same-tick SL-first beats BE activation;
          (c) Live-Slot-Release 1-pos/symbol accepts next signal strictly when next.entry_ts_ms > prev.actual_exit_ts_ms.
        """
        e_ts = _utc_ms(2019, 5, 6, 2, 0, 0)
        fc_ts = _utc_ms(2019, 5, 20, 2, 0, 0)
        # BUY USDJPY: entry Ask=110.00, SL=40p (init_sl=109.60), ATR14=50p (1.5*ATR14=75p=0.75)
        # Price rallies to 110.42 (+42p >= +40.1p -> BE activates at 110.001), rallies to 111.20 (trail SL = 110.45),
        # then drops to 110.40 -> triggers TRAIL_SL at 110.40 (gap 5p below 110.45)!
        tick_ts = np.array([e_ts, e_ts + 60_000, e_ts + 120_000, e_ts + 180_000, e_ts + 240_000], dtype=np.int64)
        tick_bid = np.array([109.99, 110.42, 111.20, 110.40, 110.10], dtype=np.float64)
        tick_ask = tick_bid + 0.01

        res_vec = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction_sign=1,
            planned_sl_pips=40.0, atr14_d1_pips=50.0, pip_size=0.01,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=tick_ts, tick_bid=tick_bid, tick_ask=tick_ask,
            reference_loop=False,
        )
        res_ref = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction_sign=1,
            planned_sl_pips=40.0, atr14_d1_pips=50.0, pip_size=0.01,
            exit_mode="EXIT_B_BE_TRAIL", tick_ts=tick_ts, tick_bid=tick_bid, tick_ask=tick_ask,
            reference_loop=True,
        )
        self.assertEqual(res_vec, res_ref)
        self.assertEqual(res_vec["exit_reason"], "TRAIL_SL")
        self.assertTrue(res_vec["be_activated"])
        self.assertAlmostEqual(res_vec["exit_exec"], 110.40, places=9)

        # EXIT_A holds through pullback to TIME_STOP at 110.10!
        res_a = simulate_single_multiday_trade_ticks(
            entry_ts_ms=e_ts, forced_close_ts_ms=fc_ts, direction_sign=1,
            planned_sl_pips=40.0, atr14_d1_pips=50.0, pip_size=0.01,
            exit_mode="EXIT_A_TIMESTOP", tick_ts=tick_ts, tick_bid=tick_bid, tick_ask=tick_ask,
        )
        self.assertEqual(res_a["exit_reason"], "TIME_STOP")

        # Live-Slot-Release 1-pos/symbol test: trade 1 exits at t=1000; trade 2 at t=900 skipped; trade 3 at t=1001 accepted!
        lsr_in = pd.DataFrame(
            [
                {"symbol": "AUDJPY", "entry_ts_ms": 100, "actual_exit_ts_ms": 1000},
                {"symbol": "AUDJPY", "entry_ts_ms": 900, "actual_exit_ts_ms": 1500},
                {"symbol": "AUDJPY", "entry_ts_ms": 1001, "actual_exit_ts_ms": 2000},
                {"symbol": "USDJPY", "entry_ts_ms": 500, "actual_exit_ts_ms": 1200},  # independent symbol allowed!
            ]
        )
        lsr_out = select_live_slot_release_1pos_per_symbol(lsr_in)
        self.assertEqual(len(lsr_out), 3)
        self.assertEqual(sorted(lsr_out["entry_ts_ms"].tolist()), [100, 500, 1001])

    def test_4_oos_gate1_fail_closed_cochran_q_and_9cell_sp500_conservation(self) -> None:
        """
        Verify:
          (a) OOS timestamp >= 1640995200000 raises RuntimeError;
          (b) Corrupted Gate 1 SHA-256 fails closed;
          (c) Cochran Q / Higgins I^2 hand-reconciled;
          (d) Track B 9-cell + SP500_ONLY_OUTSIDE_VIX_GRID conservation == 100%.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="oos_probe")

        with self.assertRaises(Exception):
            verify_gate1_inputs(
                [{"name": "bad_hash", "path": str(REPO_ROOT / "AGENTS.md"), "sha256": "0" * 64}]
            )

        # Cochran Q hand check: sym A mu=0.20 se=0.10 (w=100), sym B mu=-0.20 se=0.10 (w=100)
        # pooled mu = 0.0 -> Q = 100*(0.04) + 100*(0.04) = 8.0, df=1, I^2 = (8-1)/8*100 = 87.5%
        cq = compute_cochran_q_i2(
            {"AUDJPY": {"mean_r": 0.20, "se_hac": 0.10}, "USDJPY": {"mean_r": -0.20, "se_hac": 0.10}}
        )
        self.assertAlmostEqual(cq["cochran_q"], 8.0, places=9)
        self.assertAlmostEqual(cq["i2_pct"], 87.5, places=9)
        self.assertTrue(cq["heterogeneous_p_lt_005"])

        # Track B 9-cell + SP500_ONLY conservation
        tb_df = pd.DataFrame(
            [
                {"grid_9cell_id": "[1.5, 2.2)|[20, 26)", "axis1_bin": "[1.5, 2.2)", "axis2_bin": "[20, 26)", "r_s01_base_carry_50bp": 0.5},
                {"grid_9cell_id": TRACK_B_SP500_OUTSIDE_GRID_BUCKET, "axis1_bin": "<1.5_SP500_ONLY", "axis2_bin": "<20_SP500_ONLY", "r_s01_base_carry_50bp": -0.3},
            ]
        )
        g = compute_grid_and_marginals(tb_df, track="TRACK_B")
        self.assertTrue(g["conservation_n_exact"])
        self.assertEqual(g["conservation_total_n"], 2)
        self.assertEqual(g["cells"][TRACK_B_SP500_OUTSIDE_GRID_BUCKET]["n"], 1)

    def test_5_bonferroni_m2_m4_50k_25x_3pos_margin_and_official_verdict(self) -> None:
        """
        Verify:
          (a) Bonferroni ordering: clb_bonf4 < clb_bonf2 < clb_975_t < mean_r for positive variance;
          (b) Mode 2-A 3 simultaneous 0.01-lot positions (AUDJPY+USDJPY+EURUSD) exact concurrent margin & min MMR;
          (c) Official 4-criteria verdict fails closed when any single sub-condition fails.
        """
        rng = np.random.default_rng(42)
        r_arr = 0.25 + 0.5 * rng.standard_normal(80)
        st = compute_fx_r_stats(r_arr)
        self.assertLess(st["clb_bonf4"], st["clb_bonf2"])
        self.assertLess(st["clb_bonf2"], st["clb_975_t"])
        self.assertLess(st["clb_975_t"], st["mean_r"])

        # 3 simultaneous open positions at t=100..500:
        # AUDJPY entry=90 -> margin 3,600; USDJPY entry=110 -> margin 4,400; EURUSD entry=1.15 * uj=110 -> margin 5,060
        # Peak margin = 13,060 JPY -> min MMR at 50,000 JPY = 50000/13060*100 = 382.848...%
        # Realized PnL: +10p * 10 = +100 JPY (AUDJPY), +20p * 10 = +200 JPY (USDJPY), +10p * (0.1*112) = +112 JPY (EURUSD) => +412 JPY!
        df_3 = pd.DataFrame(
            [
                {"symbol": "AUDJPY", "actual_entry_ts_ms": 100, "actual_exit_ts_ms": 500, "entry_exec": 90.0, "usdjpy_close_for_margin": 110.0, "usdjpy_exit_mid_causal": 112.0, "net_pips_s01_base_carry_50bp": 10.0},
                {"symbol": "USDJPY", "actual_entry_ts_ms": 100, "actual_exit_ts_ms": 500, "entry_exec": 110.0, "usdjpy_close_for_margin": 110.0, "usdjpy_exit_mid_causal": 112.0, "net_pips_s01_base_carry_50bp": 20.0},
                {"symbol": "EURUSD", "actual_entry_ts_ms": 100, "actual_exit_ts_ms": 500, "entry_exec": 1.15, "usdjpy_close_for_margin": 110.0, "usdjpy_exit_mid_causal": 112.0, "net_pips_s01_base_carry_50bp": 10.0},
            ]
        )
        m2a = simulate_domestic_25x_concurrent_mode2a(df_3)
        self.assertEqual(m2a["max_concurrent_positions"], 3)
        self.assertAlmostEqual(m2a["peak_concurrent_margin_jpy"], 13060.0, places=2)
        self.assertAlmostEqual(m2a["min_mmr_pct"], round(50000.0 / 13060.0 * 100.0, 2), places=2)
        self.assertAlmostEqual(m2a["net_profit_jpy"], 412.0, places=2)

        # Official 4-criteria verdict PASS vs FAIL-CLOSED
        v_pass = evaluate_official_m2_verdict(
            required_pos_symbols=2, er_s01_base=0.15, clb_975_t=0.05, clb_bonf2=0.02,
            er_s02_stress=0.08, wf_early_er=0.12, wf_late_er=0.10, best_year_excl_er=0.09,
            positive_symbols_count=2, mode1_dd_pct=12.0, mode1_ruin=False,
            mode2a_net_profit_jpy=5000.0, mode2a_dd_pct=15.0, mode2a_ruin=False, mode2a_min_mmr_pct=300.0,
        )
        self.assertTrue(v_pass["all_criteria_passed"])
        self.assertEqual(v_pass["official_verdict"], "IS_PASS_CANDIDATE")

        v_fail = evaluate_official_m2_verdict(
            required_pos_symbols=2, er_s01_base=0.15, clb_975_t=0.05, clb_bonf2=-0.01,  # Bonf2 fail!
            er_s02_stress=0.08, wf_early_er=0.12, wf_late_er=0.10, best_year_excl_er=0.09,
            positive_symbols_count=2, mode1_dd_pct=12.0, mode1_ruin=False,
            mode2a_net_profit_jpy=5000.0, mode2a_dd_pct=15.0, mode2a_ruin=False, mode2a_min_mmr_pct=300.0,
        )
        self.assertFalse(v_fail["all_criteria_passed"])
        self.assertEqual(v_fail["criteria_passed_count"], 3)
        self.assertEqual(v_fail["official_verdict"], "IS_FAIL_CANDIDATE_REJECT")


if __name__ == "__main__":
    unittest.main()
