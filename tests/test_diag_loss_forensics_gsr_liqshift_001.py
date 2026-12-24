#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_diag_loss_forensics_gsr_liqshift_001.py

Mandatory 4-item falsification unit test suite for Order GSR-2027W02-DIAG-LOSS-FORENSICS-001:
  1. Zero-lookahead falsification test for 60s intra-bar tick features & H1 features
     (extreme corruption of ticks/M1 at >= entry_ts_ms changes causal features by 0 bits)
  2. Loss 4-type taxonomy (TYPE_A/B/C/D) exact mutual exclusivity & conservation (WIN + A + B + C + D == N)
  3. Loss_Eliminated_% / Win_Collateral_% / Efficiency_Ratio exact manual reconciliation
  4. OOS contamination Fail-Closed guard (ts_ms >= 1640995200000 raises RuntimeError)
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import EPS, OOS_START_MS, PIP_SIZES
from research.gsr_2027w02.diag_loss_forensics_gsr_liqshift_001 import (
    assert_strict_is_ts,
    classify_loss_taxonomy_p01,
    compute_causal_60s_microstructure_from_ticks,
    compute_causal_h1_collision_features,
    compute_countermeasure_dilemma_metrics,
)


class TestDiagLossForensicsGsrLiqshift001(unittest.TestCase):
    def test_1_zero_lookahead_60s_tick_and_h1_features(self) -> None:
        """
        (1) Corrupting ALL ticks and M1 bars at >= entry_ts_ms (= bar_t_ms + 60,000) to extreme
            values must leave every Module 2 (60s tick) and Module 3 (H1) causal feature bit-identical.
        """
        pip_size = PIP_SIZES["AUDJPY"]
        t0 = 1_577_836_800_000  # 2020-01-01T00:00:00Z (IS)
        n_bars = 120
        m1_ts = t0 + np.arange(n_bars, dtype=np.int64) * 60_000
        m1_open = 76.0 + np.linspace(0.0, 0.50, n_bars, dtype=np.float64)
        m1_close = m1_open + 0.01
        m1_clean = pd.DataFrame(
            {
                "timestamp_ms": m1_ts,
                "open": m1_open,
                "high": m1_close + 0.02,
                "low": m1_open - 0.02,
                "close": m1_close,
            }
        )

        # Target decision bar t at index 70 (entry_ts_ms = m1_ts[71])
        bar_t = int(m1_ts[70])
        entry_t = bar_t + 60_000

        # Build ticks inside bar t ([bar_t, entry_t)) AND future ticks at >= entry_t
        tick_ts_list = []
        tick_bid_list = []
        tick_ask_list = []
        # First 45s: 9 ticks
        for i in range(9):
            tick_ts_list.append(bar_t + i * 4_500)
            tick_bid_list.append(76.30 + i * 0.002)
            tick_ask_list.append(76.30 + i * 0.002 + 0.006)
        # Last 15s: 4 ticks reversing down (for upward sweep_sign=+1)
        for i in range(4):
            tick_ts_list.append(bar_t + 46_000 + i * 3_000)
            tick_bid_list.append(76.316 - i * 0.003)
            tick_ask_list.append(76.316 - i * 0.003 + 0.004)
        # Future ticks starting right at entry_t (ts == bar_t + 60,000)
        for i in range(10):
            tick_ts_list.append(entry_t + i * 1_000)
            tick_bid_list.append(76.30)
            tick_ask_list.append(76.31)

        tk_ts = np.array(tick_ts_list, dtype=np.int64)
        tk_bid_clean = np.array(tick_bid_list, dtype=np.float64)
        tk_ask_clean = np.array(tick_ask_list, dtype=np.float64)

        # Extreme corruption strictly at >= entry_t
        tk_bid_poison = tk_bid_clean.copy()
        tk_ask_poison = tk_ask_clean.copy()
        fut_tk = tk_ts >= entry_t
        tk_bid_poison[fut_tk] = 999999.0
        tk_ask_poison[fut_tk] = 999999.9

        m1_poison = m1_clean.copy()
        m1_poison.loc[m1_poison["timestamp_ms"] >= entry_t, ["open", "high", "low", "close"]] = 999999.0

        t_bars = np.array([bar_t], dtype=np.int64)
        t_signs = np.array([1], dtype=np.int8)
        atr14 = np.array([1.5], dtype=np.float64)

        micro_clean = compute_causal_60s_microstructure_from_ticks(
            t_bars, t_signs, tk_ts, tk_bid_clean, tk_ask_clean, pip_size=pip_size
        )
        micro_poison = compute_causal_60s_microstructure_from_ticks(
            t_bars, t_signs, tk_ts, tk_bid_poison, tk_ask_poison, pip_size=pip_size
        )
        pd.testing.assert_frame_equal(micro_clean, micro_poison, check_exact=True)

        # Verify numerical expectations on micro_clean
        self.assertEqual(int(micro_clean.loc[0, "ticks_first45s"]), 9)
        self.assertEqual(int(micro_clean.loc[0, "ticks_last15s"]), 4)
        self.assertGreater(float(micro_clean.loc[0, "last15s_reversal_micro_pips"]), 0.0)
        self.assertLess(float(micro_clean.loc[0, "quote_asym_last15s"]), 0.0)

        h1_mv_c, h1_z_c = compute_causal_h1_collision_features(
            m1_clean, t_bars, t_signs, atr14, pip_size=pip_size
        )
        h1_mv_p, h1_z_p = compute_causal_h1_collision_features(
            m1_poison, t_bars, t_signs, atr14, pip_size=pip_size
        )
        np.testing.assert_array_equal(h1_mv_c, h1_mv_p)
        np.testing.assert_array_equal(h1_z_c, h1_z_p)

    def test_2_loss_4type_taxonomy_mutual_exclusivity_and_conservation(self) -> None:
        """
        (2) Verify exact classification into WIN_P01 / TYPE_A / TYPE_B / TYPE_C / TYPE_D
            and exact conservation WIN + A + B + C + D == N including EPS=1e-9 boundaries.
        """
        raw_pips_5m = np.array(
            [
                +0.50,           # WIN_P01 (> 0.1 + EPS)
                +0.10 + 2e-9,    # WIN_P01
                +0.10 + 0.5e-9,  # TYPE_D (+0.0p WIN, +0.1p DRAW_AS_LOSE)
                +0.05,           # TYPE_D (+0.0p WIN, +0.1p LOSE)
                0.0,             # lose_p00, mid_max = -0.3 -> TYPE_A
                -1.0,            # lose_p00, mid_max = 0.10 -> TYPE_A (<= 0.1)
                -0.8,            # lose_p00, mid_max = 0.30 -> TYPE_C ((0.1, 0.5))
                -0.2,            # lose_p00, mid_max = 0.50 -> TYPE_B (>= 0.5)
                -2.0,            # lose_p00, mid_max = 1.20 -> TYPE_B
                -0.5,            # lose_p00, mid_max = NaN  -> TYPE_A
            ],
            dtype=np.float64,
        )
        mid_max_1to4 = np.array(
            [1.0, 0.2, 0.8, 0.0, -0.3, 0.10, 0.30, 0.50, 1.20, np.nan],
            dtype=np.float64,
        )

        cls = classify_loss_taxonomy_p01(raw_pips_5m, mid_max_1to4, eps=EPS)
        expected = [
            "WIN_P01",
            "WIN_P01",
            "TYPE_D_FRICTION_ONLY_LOSS",
            "TYPE_D_FRICTION_ONLY_LOSS",
            "TYPE_A_PREMATURE_RUNOVER",
            "TYPE_A_PREMATURE_RUNOVER",
            "TYPE_C_WEAK_BOUNCE_FADE",
            "TYPE_B_LATE_REVERSION_MISS",
            "TYPE_B_LATE_REVERSION_MISS",
            "TYPE_A_PREMATURE_RUNOVER",
        ]
        self.assertEqual(cls.tolist(), expected)

        counts = {k: int(np.sum(cls == k)) for k in set(expected)}
        self.assertEqual(sum(counts.values()), len(raw_pips_5m))
        self.assertEqual(counts["WIN_P01"], 2)
        self.assertEqual(counts["TYPE_A_PREMATURE_RUNOVER"], 3)
        self.assertEqual(counts["TYPE_B_LATE_REVERSION_MISS"], 2)
        self.assertEqual(counts["TYPE_C_WEAK_BOUNCE_FADE"], 1)
        self.assertEqual(counts["TYPE_D_FRICTION_ONLY_LOSS"], 2)

    def test_3_dilemma_loss_elim_and_win_collateral_reconciliation(self) -> None:
        """
        (3) Verify exact hand-reconciled Loss_Eliminated_%, Win_Collateral_%, and Efficiency_Ratio.
        """
        # 10 trades: 4 WIN, 6 LOSE
        # Filter keeps: 3 WIN, 2 LOSE -> eliminates 4/6 losses (66.6667%) and 1/4 wins (25.0%)
        # Efficiency ratio = 66.6666667 / 25.0 = 2.6666667
        wins = np.array([True, True, True, True, False, False, False, False, False, False], dtype=bool)
        keep = np.array([True, True, True, False, True, True, False, False, False, False], dtype=bool)

        m = compute_countermeasure_dilemma_metrics(wins, keep)
        self.assertEqual(m["n_base"], 10)
        self.assertEqual(m["n_rem"], 5)
        self.assertEqual(m["losses_eliminated"], 4)
        self.assertEqual(m["wins_collateral"], 1)
        self.assertAlmostEqual(m["loss_elim_pct"], 400.0 / 6.0, places=9)
        self.assertAlmostEqual(m["win_collateral_pct"], 25.0, places=9)
        self.assertAlmostEqual(m["loss_elim_efficiency_ratio"], (400.0 / 6.0) / 25.0, places=9)

    def test_4_oos_contamination_fail_closed(self) -> None:
        """
        (4) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately in both
            timestamp guard and causal microstructure / H1 engines.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_oos")

        with self.assertRaises(RuntimeError):
            compute_causal_60s_microstructure_from_ticks(
                np.array([OOS_START_MS - 60_000], dtype=np.int64),
                np.array([1], dtype=np.int8),
                np.array([OOS_START_MS], dtype=np.int64),
                np.array([100.0], dtype=np.float64),
                np.array([100.01], dtype=np.float64),
                pip_size=0.01,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
