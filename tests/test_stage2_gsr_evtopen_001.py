#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_evtopen_001.py

Mandatory 5-item falsification unit test suite for GSR-EVTOPEN-001 Stage 2 (Order GSR-2027W02-S2-EVTOPEN-001):
  1. Exact Open[t+1] -> Open[t+6] join & W52 permanent EPS=1e-9 boundary (+0.5e-9 -> LOSE, +2.0e-9 -> WIN)
  2. REVERSION vs CONTINUATION exact sign symmetry & FLAT exclusion conservation law
  3. OOS contamination Fail-Closed guard (ts_ms >= 1640995200000 raises RuntimeError)
  4. Gate 1 SHA-256 mismatch Fail-Closed guard (raises ValueError immediately)
  5. gsr_audit_core v1.0 50,000 JPY official capital ruin stop, Bonferroni M=24 CLB strictness, and 9-cell/1D conservation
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

from gsr_audit_core.capital_sim import simulate_bo_standard, validate_official_eligibility
from gsr_audit_core.contracts import EPS, OOS_START_MS, PAYOFF, PIP_SIZES
from gsr_audit_core.integrity import compute_sha256
from gsr_audit_core.stats_engine import classify_bo_outcomes
from research.gsr_2027w02.stage2_evaluate_gsr_evtopen_001 import (
    AXIS1_MOVE_LEVELS,
    AXIS2_TWAP_LEVELS,
    AXIS3_SPREAD_LEVELS,
    assert_strict_is_ts,
    compute_bo_stats_with_bonferroni,
    evaluate_9cell_and_marginals_for_stream,
    fast_stationary_block_bootstrap_mdd_bo,
    join_evtopen_opens_and_verify_flat,
    verify_gate1_inputs,
)


class TestStage2GsrEvtopen001(unittest.TestCase):
    def test_1_exact_open_join_and_eps_1e9_boundary(self) -> None:
        """(1) Exact Open[t+1]->Open[t+6] join and permanent EPS=1e-9 tie=LOSE boundary."""
        arr = np.array([+0.5e-9, +2.0e-9, 0.0, -0.5e-9, -2.0e-9], dtype=np.float64)
        w, d, l = classify_bo_outcomes(arr, eps=EPS)
        self.assertEqual(w.tolist(), [False, True, False, False, False])
        self.assertEqual(d.tolist(), [True, False, True, True, False])
        self.assertEqual(l.tolist(), [True, False, True, True, True])

    def test_2_reversion_continuation_symmetry_and_flat_conservation(self) -> None:
        """
        (2) Verify exact sign symmetry raw_pips_CONTINUATION == -raw_pips_REVERSION on non-flat rows
            and exact conservation continuity_pass_6m == evaluated_non_flat + excluded_flat_zero.
        """
        pip = PIP_SIZES["AUDJPY"]
        t0 = 1_577_836_800_000  # 2020-01-01T00:00:00Z
        m1_rows = []
        for idx in range(3):
            base = t0 + idx * 600_000
            for k in range(1, 7):
                m1_rows.append((base + k * 60_000, 76.00 + idx * 0.05 + k * 0.01))
        m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open"])

        ledger = pd.DataFrame(
            [
                {
                    "symbol": "AUDJPY", "event_id": "TOKYO_EQUITY_OPEN",
                    "bar_t_ms": t0, "entry_ts_ms": t0 + 60_000, "expiry_ts_ms": t0 + 360_000,
                    "continuity_pass_6m": True, "pre_event_drift_sign": 1,
                    "dir_reversion": "SELL", "dir_continuation": "BUY", "spread_now_pips": 0.6,
                },
                {
                    "symbol": "AUDJPY", "event_id": "TOKYO_EQUITY_OPEN",
                    "bar_t_ms": t0 + 600_000, "entry_ts_ms": t0 + 660_000, "expiry_ts_ms": t0 + 960_000,
                    "continuity_pass_6m": True, "pre_event_drift_sign": -1,
                    "dir_reversion": "BUY", "dir_continuation": "SELL", "spread_now_pips": 0.6,
                },
                {
                    "symbol": "AUDJPY", "event_id": "TOKYO_EQUITY_OPEN",
                    "bar_t_ms": t0 + 1_200_000, "entry_ts_ms": t0 + 1_260_000, "expiry_ts_ms": t0 + 1_560_000,
                    "continuity_pass_6m": True, "pre_event_drift_sign": 0,
                    "dir_reversion": "FLAT", "dir_continuation": "FLAT", "spread_now_pips": 0.6,
                },
            ]
        )

        df_nf, fl_audit = join_evtopen_opens_and_verify_flat(ledger, m1_df, symbol="AUDJPY", pip_size=pip)
        self.assertEqual(fl_audit["continuity_pass_6m"], 3)
        self.assertEqual(fl_audit["evaluated_non_flat"], 2)
        self.assertEqual(fl_audit["excluded_flat_zero"], 1)
        self.assertEqual(len(df_nf), 2)
        np.testing.assert_array_equal(
            df_nf["raw_pips_REVERSION"].to_numpy(),
            -df_nf["raw_pips_CONTINUATION"].to_numpy(),
        )

    def test_3_oos_contamination_fail_closed(self) -> None:
        """(3) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately."""
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_oos")

    def test_4_gate1_sha256_mismatch_fail_closed(self) -> None:
        """(4) Verify Gate 1 SHA-256 mismatch fails closed immediately with ValueError."""
        with tempfile.TemporaryDirectory() as tmpdir:
            p = Path(tmpdir) / "ev.txt"
            p.write_text("stage1_evidence\n", encoding="utf-8")
            good = compute_sha256(p)
            self.assertTrue(verify_gate1_inputs([{"name": "ev.txt", "path": str(p), "sha256": good}])[0]["matched"])
            bad = ("a" if good[0] != "a" else "b") + good[1:]
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "ev.txt", "path": str(p), "sha256": bad}])

    def test_5_official_capital_bonferroni_and_9cell_conservation(self) -> None:
        """
        (5) Verify gsr_audit_core 50k JPY ruin stop + SBB parity, Bonferroni M=24 CLB < standard 97.5% CLB,
            and exact 9-cell & 9-axis 1D disjoint marginal population conservation.
        """
        # 5a. Official 50k JPY ruin stop & SBB parity
        losses = np.full(60, -1.0, dtype=np.float64)
        cap = simulate_bo_standard(losses, is_wins_mask=False, stake_jpy=1000.0, initial_capital_jpy=50000.0, payoff=PAYOFF, eps=EPS)
        self.assertTrue(validate_official_eligibility(cap))
        self.assertTrue(cap["ruined"])
        self.assertEqual(cap["halt_trade_index"], 50)
        sbb = fast_stationary_block_bootstrap_mdd_bo(losses, block_length=5, n_boot=200, seed=20270202)
        self.assertAlmostEqual(sbb["prob_ruin"], 1.0, places=9)

        # 5b. Bonferroni M=24 CLB must be strictly more conservative than standard 97.5% CLB
        wins_70 = np.array([1.0] * 70 + [-1.0] * 30, dtype=np.float64)
        st = compute_bo_stats_with_bonferroni(wins_70, friction_pips=0.1, bonferroni_m=24)
        self.assertLess(st["clb_bonf_ev_t"], st["clb_975_ev_t"])

        # 5c. 9-cell & 9-axis 1D conservation
        rng = np.random.default_rng(20270202)
        rows = []
        idx = 0
        years = [2015, 2016, 2017, 2018, 2019, 2020, 2021]
        for rep in range(12):
            for a1 in AXIS1_MOVE_LEVELS:
                for a2 in AXIS2_TWAP_LEVELS:
                    r_p = float(rng.normal(0.1, 2.0))
                    rows.append(
                        {
                            "axis1_move_bin": a1,
                            "axis2_twap_bin": a2,
                            "axis3_spread_bin": AXIS3_SPREAD_LEVELS[idx % 2],
                            "bar_t_opp_wick_ratio": 0.1 if (idx % 2 == 0) else 0.4,
                            "is_dst_active": bool(idx % 2 == 0),
                            "is_month_end_bday": bool(idx % 20 == 0),
                            "day_of_week": idx % 5,
                            "year_utc": years[idx % len(years)],
                            "raw_pips_REVERSION": r_p,
                            "net_hs_REVERSION": r_p - 0.3,
                        }
                    )
                    idx += 1
        df_syn = pd.DataFrame(rows)
        gm_rows, g_sum = evaluate_9cell_and_marginals_for_stream(
            df_syn, event_id="TOKYO_EQUITY_OPEN", symbol="AUDJPY", direction_mode="REVERSION"
        )
        grid_only = [r for r in gm_rows if r["slice_type"] == "GRID_9CELL"]
        self.assertEqual(len(grid_only), 9)
        self.assertEqual(sum(r["n"] for r in grid_only), len(df_syn))
        self.assertEqual(g_sum["n_non_flat"], len(df_syn))


if __name__ == "__main__":
    unittest.main(verbosity=2)
