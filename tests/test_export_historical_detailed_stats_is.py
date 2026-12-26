#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_export_historical_detailed_stats_is.py

Mandatory 4-item falsification unit test suite for TASK_A (Order GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT):
  1. RLE win/loss streak histogram exact conservation law: sum(k * count_k) == total_wins / total_losses
  2. Monthly winrate aggregation exact conservation law & monthly max streak verification
  3. Drawdown peak->trough extraction & OFFICIAL_50K_RUIN_STOP ruin halt hand-reconciliation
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

from gsr_audit_core.contracts import EPS, OOS_START_MS, series_to_epoch_ms
from tools.export_historical_detailed_stats_is import (
    assert_strict_is_ts,
    compute_drawdown_points_both_modes,
    compute_monthly_winrates,
    compute_rle_streak_histogram,
)


class TestExportHistoricalDetailedStatsIs(unittest.TestCase):
    def test_1_rle_streak_histogram_conservation_and_exact_counts(self) -> None:
        """
        (1) Verify RLE produces exact counts (e.g., 3-win streak occurs twice) and satisfies
            sum(k * occurrence_count) == total_wins and total_losses.
        """
        # Sequence: W,W,W, L,L, W,W,W, L, W (7 wins: 3,3,1; 3 losses: 2,1)
        wins = np.array([True, True, True, False, False, True, True, True, False, True], dtype=bool)
        ts_utc = [f"2020-01-02T00:{i:02d}:00Z" for i in range(len(wins))]

        rows = compute_rle_streak_histogram(
            wins, ts_utc, case_id="T1", candidate_id="C1", symbol="AUDJPY"
        )
        win_rows = {r["streak_length_k"]: r for r in rows if r["streak_type"] == "WIN"}
        lose_rows = {r["streak_length_k"]: r for r in rows if r["streak_type"] == "LOSE"}

        self.assertEqual(win_rows[3]["occurrence_count"], 2)
        self.assertEqual(win_rows[1]["occurrence_count"], 1)
        self.assertEqual(win_rows[3]["max_streak_for_series"], 3)
        self.assertEqual(win_rows[3]["max_streak_start_utc"], "2020-01-02T00:00:00Z")
        self.assertEqual(win_rows[3]["max_streak_end_utc"], "2020-01-02T00:02:00Z")

        self.assertEqual(lose_rows[2]["occurrence_count"], 1)
        self.assertEqual(lose_rows[1]["occurrence_count"], 1)

        self.assertEqual(sum(r["streak_length_k"] * r["occurrence_count"] for r in win_rows.values()), 7)
        self.assertEqual(sum(r["streak_length_k"] * r["occurrence_count"] for r in lose_rows.values()), 3)

    def test_2_monthly_aggregation_conservation_and_eps_draw(self) -> None:
        """
        (2) Verify monthly aggregation exact sum conservation, EPS=1e-9 draw=LOSE classification,
            and monthly max win/loss streak counts.
        """
        ts_dt = pd.Series(
            pd.to_datetime(
                [
                    "2020-01-05T01:00:00Z",
                    "2020-01-06T01:00:00Z",
                    "2020-01-07T01:00:00Z",
                    "2020-02-03T01:00:00Z",
                    "2020-02-04T01:00:00Z",
                ],
                utc=True,
            )
        )
        ts_ms = series_to_epoch_ms(ts_dt).to_numpy(dtype=np.int64)
        # Jan: WIN, WIN, DRAW_AS_LOSE (+0.5e-9); Feb: STRICT_LOSE, STRICT_LOSE
        net_pips = np.array([1.0, 2.0, 0.5e-9, -1.0, -2.0], dtype=np.float64)

        rows = compute_monthly_winrates(
            net_pips, ts_ms, case_id="T2", candidate_id="C2", symbol="EURUSD"
        )
        self.assertEqual(len(rows), 2)
        jan, feb = rows[0], rows[1]
        self.assertEqual(jan["year_month"], "2020-01")
        self.assertEqual(jan["n"], 3)
        self.assertEqual(jan["wins"], 2)
        self.assertEqual(jan["draws_as_lose"], 1)
        self.assertEqual(jan["strict_losses"], 0)
        self.assertEqual(jan["monthly_max_win_streak"], 2)
        self.assertEqual(jan["monthly_max_loss_streak"], 1)
        self.assertAlmostEqual(jan["monthly_pnl_jpy"], 2 * 850.0 - 1000.0, places=6)

        self.assertEqual(feb["year_month"], "2020-02")
        self.assertEqual(feb["n"], 2)
        self.assertEqual(feb["wins"], 0)
        self.assertEqual(feb["strict_losses"], 2)
        self.assertEqual(feb["monthly_max_loss_streak"], 2)
        self.assertAlmostEqual(feb["monthly_pnl_jpy"], -2000.0, places=6)

        self.assertEqual(sum(r["n"] for r in rows), len(net_pips))

    def test_3_drawdown_peak_to_trough_and_official_ruin_stop(self) -> None:
        """
        (3) Verify peak->trough DD extraction in both OFFICIAL_50K_RUIN_STOP (halts at trade 50
            on 60 straight losses, max DD = 100%, ruin_flag=True) and CONTINUOUS_UNBOUNDED_ALL
            (all 60 losses = 60,000 JPY DD).
        """
        net_pips = np.full(60, -1.0, dtype=np.float64)
        ts_utc = [f"2020-03-01T{i // 60:02d}:{i % 60:02d}:00Z" for i in range(60)]

        rows, dd_sum = compute_drawdown_points_both_modes(
            net_pips, ts_utc, case_id="T3", candidate_id="C3", symbol="USDJPY"
        )
        off_rows = [r for r in rows if r["sim_mode"] == "OFFICIAL_50K_RUIN_STOP"]
        unb_rows = [r for r in rows if r["sim_mode"] == "CONTINUOUS_UNBOUNDED_ALL"]

        self.assertEqual(len(off_rows), 1)
        self.assertEqual(off_rows[0]["dd_jpy"], 50000.0)
        self.assertAlmostEqual(off_rows[0]["dd_pct_of_peak"], 100.0, places=4)
        self.assertTrue(off_rows[0]["ruin_flag"])
        self.assertEqual(off_rows[0]["ruin_trade_idx"], 50)
        self.assertEqual(off_rows[0]["trough_trade_idx"], 49)
        self.assertEqual(off_rows[0]["recovery_utc"], "UNRECOVERED")

        self.assertEqual(len(unb_rows), 1)
        self.assertEqual(unb_rows[0]["dd_jpy"], 60000.0)
        self.assertEqual(unb_rows[0]["trough_equity_jpy"], -10000.0)
        self.assertFalse(unb_rows[0]["ruin_flag"])
        self.assertTrue(dd_sum["official_ruin_flag"])

    def test_4_oos_contamination_fail_closed(self) -> None:
        """(4) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately."""
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_oos")


if __name__ == "__main__":
    unittest.main(verbosity=2)
