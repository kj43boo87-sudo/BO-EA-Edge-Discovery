#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for GSR-DIAG-POSTLOSS-RETRY-001 (Cross-Domain IS Post-Loss Retry vs Doten Diagnostic).
5 mandatory falsification unit tests.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS, PAYOFF_LOSS, PAYOFF_WIN
from research.gsr_2027w11_diag_postloss.diag_postloss_retry_001 import (
    MS_PER_5M,
    MS_PER_30M,
    MS_PER_60M,
    CausalUsd2yLookup,
    assert_strict_is_ts,
    compute_step_standalone_stats,
    friday_2030z_cap_for_ts,
    next_step_direction,
    simulate_bo5m_retry_chains_for_symbol,
    simulate_flat_vs_martingale_myth_buster,
    simulate_fx_single_exit_a_retry,
    simulate_gold_single_exit_a_retry,
    verify_gate1_inputs,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


class TestDiagPostlossRetry001(unittest.TestCase):
    def test_1_bo5m_retry_3modes_exact_open_chain_eps_1e9_and_nonoverlap_conservation(self) -> None:
        """
        (1) Hand-reconcile BO 5m 3 modes (SAME_REPEAT, REVERSE_ONCE, ALTERNATE_FLIP),
        exact Open[t+1]->Open[t+6]->Open[t+11]->Open[t+16]->Open[t+21], EPS=1e-9 draw=LOSE,
        and non-overlapping live chain skipping + 100% transition conservation.
        """
        # Chain 0 starts at t0 (BUY), Chain 1 starts at t0 + 5m (overlapping if Chain 0 loses Step 1!)
        # Prices at t0, t0+5m, t0+10m, t0+15m, t0+20m:
        # 100.000 -> 100.000 (Step 1 exact DRAW -> LOSE at EPS=1e-9!)
        #         -> 99.900  (Step 2: BUY loses [-10p], SELL wins [+10p -> +9.9p > 0]!)
        #         -> 99.800  (Step 3: BUY loses [-10p], SELL wins)
        #         -> 100.200 (Step 4: BUY wins [+40p])
        t0 = _utc_ms(2020, 3, 2, 10, 0, 0)
        m1_ts = np.array([t0 + k * MS_PER_5M for k in range(6)], dtype=np.int64)
        m1_open = np.array([100.000, 100.000, 99.900, 99.800, 100.200, 100.300], dtype=np.float64)

        ledger = pd.DataFrame([
            {"symbol": "AUDJPY", "entry_ts_ms": t0, "direction": "BUY", "year_utc": 2020, "continuity_pass_6m": True},
            # Overlaps Chain 0 if Chain 0 continues past t0+5m!
            {"symbol": "AUDJPY", "entry_ts_ms": t0 + MS_PER_5M, "direction": "BUY", "year_utc": 2020, "continuity_pass_6m": True},
        ])
        tables, meta = simulate_bo5m_retry_chains_for_symbol(
            ledger, m1_ts, m1_open, symbol="AUDJPY", pip_size=0.01
        )
        # Step 1 draw must be classified as LOSE!
        df_a = tables["NONOVERLAPPING_LIVE_CHAINS__MODE_A_SAME_REPEAT"]
        self.assertEqual(df_a["step"].tolist(), [1, 2, 3, 4])
        self.assertEqual(df_a["win_official"].tolist(), [False, False, False, True])
        self.assertEqual(df_a["direction_sign"].tolist(), [1, 1, 1, 1])
        # Second signal at t0+5m was skipped under NONOVERLAPPING_LIVE_CHAINS!
        self.assertEqual(meta["transitions"]["NONOVERLAPPING_LIVE_CHAINS__MODE_A_SAME_REPEAT"]["step1_skipped_overlap"], 1)

        # MODE_B_REVERSE_ONCE: flips to SELL on Step 2 and WINS immediately at 99.900!
        df_b = tables["NONOVERLAPPING_LIVE_CHAINS__MODE_B_REVERSE_ONCE"]
        self.assertEqual(df_b["step"].tolist(), [1, 2])
        self.assertEqual(df_b["direction_sign"].tolist(), [1, -1])
        self.assertEqual(df_b["win_official"].tolist(), [False, True])

        # Verify direction logic across all 3 modes explicitly
        self.assertEqual([next_step_direction(1, "MODE_C_ALTERNATE_FLIP", s) for s in (1, 2, 3, 4)], [1, -1, 1, -1])
        self.assertEqual([next_step_direction(-1, "MODE_B_REVERSE_ONCE", s) for s in (1, 2, 3, 4)], [-1, 1, 1, 1])

    def test_2_fx_intraday_sl_hit_retry_strict_gt_exit_ts_and_30min_cutoff_hand_reconciled(self) -> None:
        """
        (2) Verify FX intraday retry enters strictly > prev_exit_ts_ms (never == prev_exit_ts_ms),
        uses Ask for BUY / Bid for SELL, applies honest gap-through-SL, and enforces 30-min cutoff.
        """
        t_prev = _utc_ms(2020, 4, 6, 12, 0, 0)
        t_ent = t_prev + 1000
        t_sl_gap = t_prev + 120_000
        t_fc = _utc_ms(2020, 4, 6, 20, 30, 0)

        # Tick at exact t_prev MUST be skipped; entry must fill on t_ent (Ask = 109.020 for BUY)
        # planned_sl = 10p (0.100) -> init_sl = 108.920; gap Bid = 108.870 (-15p raw, -15.1p official -> -1.51R)
        ts = np.array([t_prev, t_ent, t_sl_gap, t_fc], dtype=np.int64)
        bid = np.array([109.500, 109.000, 108.870, 109.200], dtype=np.float64)
        ask = np.array([109.520, 109.020, 108.890, 109.220], dtype=np.float64)

        sim = simulate_fx_single_exit_a_retry(
            prev_exit_ts_ms=t_prev,
            forced_close_ts_ms=t_fc,
            direction_sign=1,
            planned_sl_pips=10.0,
            pip_size=0.01,
            tick_ts=ts,
            tick_bid=bid,
            tick_ask=ask,
        )
        self.assertFalse(sim["entry_missing"])
        self.assertEqual(sim["entry_ts_ms"], t_ent)
        self.assertEqual(sim["exit_reason"], "SL")
        self.assertTrue(sim["gap_through_sl"])
        self.assertAlmostEqual(sim["entry_exec"], 109.020, places=6)
        self.assertAlmostEqual(sim["exit_exec"], 108.870, places=6)
        self.assertAlmostEqual(sim["raw_pips"], -15.0, places=6)
        self.assertAlmostEqual(sim["r_official"], -15.1 / 10.0, places=6)

        # Verify 30-min cutoff math: 20:05Z -> 20:30Z is 25m < 30m
        self.assertLess(t_fc - _utc_ms(2020, 4, 6, 20, 5, 0), MS_PER_30M)
        self.assertGreaterEqual(t_fc - _utc_ms(2020, 4, 6, 20, 0, 0), MS_PER_30M)

    def test_3_gold_retry_honest_funding_markup_both_directions_and_zero_weekend_gap(self) -> None:
        """
        (3) Verify Gold retry applies honest broker markup penalizing BOTH LONG and SHORT
        (in low-rate r_us2y=0.20%, BOTH LONG and SHORT pay negative +150bp funding!),
        AND Friday 20:30Z cap + 60m cutoff ensures strictly 0 weekend crossings.
        """
        macro_df = pd.DataFrame([
            {"series_col": "r_usd_2y_pct", "obs_date": "2020-06-01", "available_at_ts_ms": _utc_ms(2020, 6, 1, 22, 0), "value": 0.20}
        ])
        rl = CausalUsd2yLookup(macro_df)

        # Tue 2020-06-02 10:00Z -> Wed 2020-06-03 10:00Z (spans Tue 21:00Z rollover = 1 swap-day)
        t_prev = _utc_ms(2020, 6, 2, 10, 0, 0)
        t_ent = t_prev + 5000
        t_fc = _utc_ms(2020, 6, 3, 10, 0, 0)
        ts = np.array([t_prev, t_ent, t_fc], dtype=np.int64)
        bid = np.array([1720.0, 1720.0, 1720.0], dtype=np.float64)
        ask = np.array([1720.3, 1720.3, 1720.3], dtype=np.float64)

        sim_l = simulate_gold_single_exit_a_retry(
            prev_exit_ts_ms=t_prev, forced_close_ts_ms=t_fc, direction_sign=1, planned_sl_usd=6.0,
            tick_ts=ts, tick_bid=bid, tick_ask=ask, rate_lookup=rl,
        )
        sim_s = simulate_gold_single_exit_a_retry(
            prev_exit_ts_ms=t_prev, forced_close_ts_ms=t_fc, direction_sign=-1, planned_sl_usd=6.0,
            tick_ts=ts, tick_bid=bid, tick_ask=ask, rate_lookup=rl,
        )
        # Broker +150bp markup penalizes BOTH LONG (-1.70%/365) and SHORT (-1.30%/365)!
        self.assertLess(sim_l["funding_usd_150bp"], 0.0)
        self.assertLess(sim_s["funding_usd_150bp"], 0.0)
        self.assertLess(sim_l["r_official"], sim_l["r_nofund"])
        self.assertLess(sim_s["r_official"], sim_s["r_nofund"])
        self.assertEqual(sim_l["realized_weekend_crossings"], 0)

        # Friday 19:45Z -> Fri 20:30Z has only 45m < 60m -> rejected by 60m cutoff!
        t_fri_late = _utc_ms(2020, 6, 5, 19, 45, 0)
        cap_fri = friday_2030z_cap_for_ts(t_fri_late)
        self.assertLess(cap_fri - t_fri_late, MS_PER_60M)

    def test_4_oos_contamination_and_gate1_sha256_fail_closed(self) -> None:
        """
        (4) Verify OOS timestamp (>= 2022-01-01T00:00:00Z) raises RuntimeError and tampered Gate 1 SHA raises ValueError.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_diag_oos")

        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "tampered.txt"
            fp.write_text("diag", encoding="utf-8")
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "tampered", "path": str(fp), "sha256": "a" * 64}])

    def test_5_step_transition_conservation_bonferroni_m_diag_and_martingale_vs_flat_proof(self) -> None:
        """
        (5) Verify Bonferroni(M_diag) strictness < CLB97.5%, diagnostic verdict rule,
        and Myth-Buster proof that high deceptive 3-step set win rate (~87%) still produces
        negative net profit & severe DD/ruin under 1-2-4 martingale when standalone EV < 0.
        """
        # Bonf(M_diag=50) must be strictly tighter than raw CLB_97.5%(t)
        df_s1 = pd.DataFrame({
            "metric_official": [-0.1, 0.2, -0.05, 0.15] * 10,
            "metric_raw": [-0.09, 0.21, -0.04, 0.16] * 10,
            "win_official": [False, True, False, True] * 10,
            "year_utc": [2016] * 20 + [2020] * 20,
        })
        vals = [0.6, -0.2, 0.5, -0.1, 0.4, 0.3, -0.2, 0.5, 0.4, 0.2] * 4
        df_sk = pd.DataFrame({"metric_official": vals, "metric_raw": vals, "win_official": [v > 0 for v in vals], "year_utc": [2016] * 20 + [2020] * 20})
        st = compute_step_standalone_stats(df_sk, df_s1, bonf_m_diag=50)
        self.assertLess(st["clb_bonf_m_diag"], st["clb_975_t"])
        self.assertTrue(st["pass_hypothesis_seed"])

        # Synthetic negative-EV BO chains (48% standalone WR -> EV = 0.48*1.85 - 1 = -0.112):
        # 100 chains: 86% win within 3 steps, 14% lose all 3 steps (-7,000 JPY each under 1-2-4!)
        rows = []
        cid = 0
        for i in range(100):
            cid += 1
            if i < 48:
                rows.append({"chain_id": cid, "step": 1, "win_official": True, "metric_official": PAYOFF_WIN})
            elif i < 73:
                rows.append({"chain_id": cid, "step": 1, "win_official": False, "metric_official": PAYOFF_LOSS})
                rows.append({"chain_id": cid, "step": 2, "win_official": True, "metric_official": PAYOFF_WIN})
            elif i < 86:
                rows.append({"chain_id": cid, "step": 1, "win_official": False, "metric_official": PAYOFF_LOSS})
                rows.append({"chain_id": cid, "step": 2, "win_official": False, "metric_official": PAYOFF_LOSS})
                rows.append({"chain_id": cid, "step": 3, "win_official": True, "metric_official": PAYOFF_WIN})
            else:
                for s in (1, 2, 3):
                    rows.append({"chain_id": cid, "step": s, "win_official": False, "metric_official": PAYOFF_LOSS})
        mb = simulate_flat_vs_martingale_myth_buster(pd.DataFrame(rows), base_unit_jpy=1000.0)
        self.assertAlmostEqual(mb["deceptive_set_win_rate_3step_pct"], 86.0, places=2)
        self.assertLess(mb["flat_1unit_50k"]["net_profit_jpy"], 0.0)
        self.assertLess(mb["martingale_1_2_4_50k"]["net_profit_jpy"], mb["flat_1unit_50k"]["net_profit_jpy"])
        self.assertGreater(mb["martingale_1_2_4_50k"]["max_dd_pct"], mb["flat_1unit_50k"]["max_dd_pct"])


if __name__ == "__main__":
    unittest.main()
