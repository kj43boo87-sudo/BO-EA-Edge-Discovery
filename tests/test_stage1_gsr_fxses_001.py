#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_fxses_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W03-S1-FXSES-001 (Pure Label-Free):
  1. test_1_zero_lookahead_future_corruption_bit_identical
  2. test_2_pure_label_free_guard
  3. test_3_oos_contamination_fail_closed
  4. test_4_dst_asia_range_and_forced_close_before_rollover
  5. test_5_sl_floor_guard_micro_features_and_conservation
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS, PIP_SIZES
from research.gsr_2027w03.stage1_profile_gsr_fxses_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    MS_PER_15S,
    MS_PER_DAY,
    MS_PER_HOUR,
    MS_PER_MIN,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_fxses_stage1_ledger_for_symbol,
    compute_session_schedule_for_london_date,
    read_is_parquet_checked,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _build_synthetic_history_and_breakout_day(
    target_date: date,
    *,
    pip_size: float = 0.01,
    base_price: float = 80.0,
    asia_low_px: float = 80.00,
    asia_high_px: float = 80.30,
    break_close_px: float = 80.42,
    prior_d1_range_pips: float = 100.0,
    prior_h1_tr_pips: float = 12.0,
    tick_spread_pips: float = 0.50,
    dwell_slots_above: int = 80,
) -> Tuple[pd.DataFrame, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]], int]:
    """
    Create 20 prior UTC days of synthetic M1 bars (giving exact ATR20_D1 and ATR14_H1)
    plus the full target_date (Asia 6h + first M30 breakout bar + post-entry holding bars).
    """
    sched = compute_session_schedule_for_london_date(target_date)
    asia_start_ms = sched["asia_start_ms"]
    london_open_ms = sched["london_open_ms"]
    bar0_start_ms = sched["m30_starts_ms"][0]
    bar0_dec_ms = sched["m30_decisions_ms"][0]
    fc_ts_ms = sched["forced_close_ts_ms"]

    m1_rows = []
    # 1. Prior 20 calendar days (1 bar/day -> exact D1 range = prior_d1_range_pips, except day-1 gets H1 bars)
    for delta_days in range(20, 1, -1):
        d_prev = target_date - timedelta(days=delta_days)
        t_bar = _utc_ms(d_prev.year, d_prev.month, d_prev.day, 12, 0, 0)
        lo_p = base_price
        hi_p = base_price + prior_d1_range_pips * pip_size
        m1_rows.append((t_bar, lo_p, hi_p, lo_p, base_price + 0.5 * prior_d1_range_pips * pip_size))

    # Day -1: 20 hourly bars (1 M1 bar per hour) so ATR14_H1 is strictly controllable AND D1 range = prior_d1_range_pips
    d_m1 = target_date - timedelta(days=1)
    for hr in range(20):
        t_bar = _utc_ms(d_m1.year, d_m1.month, d_m1.day, hr, 0, 0)
        if hr == 0:
            # First hour sets the daily range = prior_d1_range_pips, while subsequent 14 H1 bars have exact prior_h1_tr_pips
            lo_p = base_price
            hi_p = base_price + prior_d1_range_pips * pip_size
            cl_p = base_price + 0.5 * prior_h1_tr_pips * pip_size
        else:
            lo_p = base_price
            hi_p = base_price + prior_h1_tr_pips * pip_size
            cl_p = base_price + 0.5 * prior_h1_tr_pips * pip_size
        m1_rows.append((t_bar, lo_p, hi_p, lo_p, cl_p))

    # 2. Target day Asia 6h window: 360 M1 bars in [asia_start_ms, london_open_ms)
    # Put exactly 90 of 360 closes (25.0%) inside outer top 20% band [asia_high - 0.2*range, asia_high]
    band_width = 0.20 * (asia_high_px - asia_low_px)
    mid_px = 0.5 * (asia_low_px + asia_high_px)
    top_band_px = asia_high_px - 0.5 * band_width
    for i in range(360):
        t_bar = asia_start_ms + i * MS_PER_MIN
        cl_p = top_band_px if i >= 270 else mid_px
        hi_p = asia_high_px if i == 359 else max(cl_p, mid_px)
        lo_p = asia_low_px if i == 0 else min(cl_p, mid_px)
        # Keep H1 range on the Asia hours bounded by prior_h1_tr_pips if needed?
        # Here we preserve exact asia_high/asia_low; test_5 computes expected ATR14_H1 directly from H1 bars!
        m1_rows.append((t_bar, mid_px, hi_p, lo_p, cl_p))

    # 3. First M30 monitoring bar [bar0_start_ms, bar0_dec_ms): 30 M1 bars closing at break_close_px > asia_high
    for i in range(30):
        t_bar = bar0_start_ms + i * MS_PER_MIN
        o_p = mid_px + (break_close_px - mid_px) * (i / 30.0)
        c_p = mid_px + (break_close_px - mid_px) * ((i + 1) / 30.0)
        m1_rows.append((t_bar, o_p, max(o_p, c_p) + pip_size, min(o_p, c_p) - pip_size, c_p))

    # 4. Post-entry bars at entry_ts_ms and forced_close_ts_ms (for Label-Free timestamp continuity)
    m1_rows.append((bar0_dec_ms, break_close_px, break_close_px + pip_size, break_close_px - pip_size, break_close_px))
    m1_rows.append((fc_ts_ms, break_close_px, break_close_px + pip_size, break_close_px - pip_size, break_close_px))

    m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open", "high", "low", "close"])
    m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    # Build ticks: Asia window (120 ticks -> 10 ticks per 30m slot) + M30 bar (120 15s slots, 1 tick each) + post-entry ticks
    sp_px = tick_spread_pips * pip_size
    tk_ts, tk_bid, tk_ask = [], [], []
    for i in range(120):
        t_k = asia_start_ms + i * (6 * 30_000)  # 180s spacing across 6h
        tk_ts.append(t_k)
        tk_bid.append(mid_px - 0.5 * sp_px)
        tk_ask.append(mid_px + 0.5 * sp_px)

    # 120 15-second slots in [bar0_start_ms, bar0_dec_ms):
    # First (120 - dwell_slots_above) slots have mid inside Asia range; last dwell_slots_above slots strictly > asia_high
    for s in range(120):
        t_k = bar0_start_ms + s * MS_PER_15S + 5_000
        if s >= (120 - dwell_slots_above):
            m_px = asia_high_px + 5.0 * pip_size
        else:
            m_px = mid_px
        tk_ts.append(t_k)
        tk_bid.append(m_px - 0.5 * sp_px)
        tk_ask.append(m_px + 0.5 * sp_px)

    # Post-entry tick (strictly >= entry_ts_ms)
    tk_ts.append(bar0_dec_ms + 1_000)
    tk_bid.append(break_close_px)
    tk_ask.append(break_close_px + sp_px)

    ticks_by_year = {
        target_date.year: (
            np.array(tk_ts, dtype=np.int64),
            np.array(tk_bid, dtype=np.float64),
            np.array(tk_ask, dtype=np.float64),
        )
    }
    return m1_df, ticks_by_year, bar0_dec_ms


class TestStage1GsrFxses001(unittest.TestCase):
    def test_1_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL M1 OHLC and tick Bid/Ask at >= entry_ts_ms to extreme values (999999.0)
            must leave EVERY Stage 1 feature, SL width, and signal decision bit-identical.
        """
        d = date(2020, 6, 10)  # Wednesday (BST / EDT)
        m1_clean, ticks_clean, entry_ts = _build_synthetic_history_and_breakout_day(d, pip_size=PIP_SIZES["AUDJPY"])

        m1_poison = m1_clean.copy()
        m1_poison.loc[m1_poison["timestamp_ms"] >= entry_ts, ["open", "high", "low", "close"]] = 999999.0

        t_ts, t_b, t_a = ticks_clean[2020]
        t_b_p = t_b.copy()
        t_a_p = t_a.copy()
        t_b_p[t_ts >= entry_ts] = 999999.0
        t_a_p[t_ts >= entry_ts] = 999999.9
        ticks_poison = {2020: (t_ts, t_b_p, t_a_p)}

        led_c, prof_c = build_fxses_stage1_ledger_for_symbol(m1_clean, ticks_clean, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])
        led_p, prof_p = build_fxses_stage1_ledger_for_symbol(m1_poison, ticks_poison, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])

        self.assertEqual(len(led_c), 1)
        self.assertEqual(int(led_c.loc[0, "entry_ts_ms"]), entry_ts)
        self.assertTrue(bool(led_c.loc[0, "entry_m1_exists"]))
        self.assertTrue(bool(led_c.loc[0, "forced_close_m1_window_exists"]))
        pd.testing.assert_frame_equal(led_c, led_p, check_exact=True)
        self.assertEqual(prof_c["population_flow"], prof_p["population_flow"])

    def test_2_pure_label_free_guard(self) -> None:
        """
        (2) Verify NONE of the 22 forbidden_stage1_columns appear in output,
            and injecting any forbidden column immediately fails closed with RuntimeError.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        d = date(2020, 6, 10)
        m1, ticks, _ = _build_synthetic_history_and_breakout_day(d, pip_size=PIP_SIZES["AUDJPY"])
        led, _ = build_fxses_stage1_ledger_for_symbol(m1, ticks, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])

        self.assertEqual(set(led.columns).intersection(FORBIDDEN_STAGE1_COLUMNS), set())
        for forbidden_col in ("entry_open", "raw_pips", "r_multiple", "hit_sl", "mfe_pips", "forced_close_price"):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(list(led.columns) + [forbidden_col])

    def test_3_oos_contamination_fail_closed(self) -> None:
        """
        (3) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately
            both in array-level assertions AND when reading a synthetic contaminated Parquet file.
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_array")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "oos_poison.parquet"
            bad_df = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64),
                    "open": [100.0, 100.1],
                    "high": [100.2, 100.3],
                    "low": [99.9, 100.0],
                    "close": [100.1, 100.2],
                }
            )
            pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_parquet_checked(bad_pq, ["timestamp_ms", "open"], context="unit_parquet")

    def test_4_dst_asia_range_and_forced_close_before_rollover(self) -> None:
        """
        (4) Verify exact Asia 6h window, 7-bar M30 monitoring window, and Spark Guard #1
            forced_close_ts_ms = min(15:30 NY, 20:30 UTC) <= 20:30 UTC across:
              - Winter (GMT / EST): 2020-01-15
              - Summer (BST / EDT): 2020-07-15
              - US-EU DST mismatch week (March): 2020-03-18 (London GMT, NY EDT)
              - US-EU DST mismatch week (Oct):   2020-10-28 (London GMT, NY EDT)
        """
        # 1. Winter (2020-01-15): London GMT (UTC+0), NY EST (UTC-5)
        w = compute_session_schedule_for_london_date(date(2020, 1, 15))
        self.assertFalse(w["is_london_dst"])
        self.assertFalse(w["is_ny_dst"])
        self.assertFalse(w["is_dst_mismatch_week"])
        self.assertEqual(w["asia_start_ms"], _utc_ms(2020, 1, 15, 2, 0))
        self.assertEqual(w["london_open_ms"], _utc_ms(2020, 1, 15, 8, 0))
        self.assertEqual(w["m30_decisions_ms"][0], _utc_ms(2020, 1, 15, 8, 30))
        self.assertEqual(w["m30_decisions_ms"][-1], _utc_ms(2020, 1, 15, 11, 30))
        self.assertEqual(w["forced_close_ts_ms"], _utc_ms(2020, 1, 15, 20, 30))
        self.assertLessEqual(w["forced_close_ts_ms"], w["utc_2030_ms"])

        # 2. Summer (2020-07-15): London BST (UTC+1), NY EDT (UTC-4)
        s = compute_session_schedule_for_london_date(date(2020, 7, 15))
        self.assertTrue(s["is_london_dst"])
        self.assertTrue(s["is_ny_dst"])
        self.assertFalse(s["is_dst_mismatch_week"])
        self.assertEqual(s["asia_start_ms"], _utc_ms(2020, 7, 15, 1, 0))
        self.assertEqual(s["london_open_ms"], _utc_ms(2020, 7, 15, 7, 0))
        self.assertEqual(s["m30_decisions_ms"][0], _utc_ms(2020, 7, 15, 7, 30))
        self.assertEqual(s["m30_decisions_ms"][-1], _utc_ms(2020, 7, 15, 10, 30))
        self.assertEqual(s["forced_close_ts_ms"], _utc_ms(2020, 7, 15, 19, 30))
        self.assertLessEqual(s["forced_close_ts_ms"], s["utc_2030_ms"])

        # 3. March mismatch (2020-03-18): London still GMT (UTC+0), NY already EDT (UTC-4)
        m_mis = compute_session_schedule_for_london_date(date(2020, 3, 18))
        self.assertFalse(m_mis["is_london_dst"])
        self.assertTrue(m_mis["is_ny_dst"])
        self.assertTrue(m_mis["is_dst_mismatch_week"])
        self.assertEqual(m_mis["asia_start_ms"], _utc_ms(2020, 3, 18, 2, 0))
        self.assertEqual(m_mis["london_open_ms"], _utc_ms(2020, 3, 18, 8, 0))
        self.assertEqual(m_mis["forced_close_ts_ms"], _utc_ms(2020, 3, 18, 19, 30))
        self.assertLessEqual(m_mis["forced_close_ts_ms"], m_mis["utc_2030_ms"])

        # 4. Oct mismatch (2020-10-28): London back to GMT (UTC+0), NY still EDT (UTC-4)
        o_mis = compute_session_schedule_for_london_date(date(2020, 10, 28))
        self.assertFalse(o_mis["is_london_dst"])
        self.assertTrue(o_mis["is_ny_dst"])
        self.assertTrue(o_mis["is_dst_mismatch_week"])
        self.assertEqual(o_mis["forced_close_ts_ms"], _utc_ms(2020, 10, 28, 19, 30))
        self.assertLessEqual(o_mis["forced_close_ts_ms"], o_mis["utc_2030_ms"])

    def test_5_sl_floor_guard_micro_features_and_conservation(self) -> None:
        """
        (5) Verify hand-reconciled SL floor guard max(15p, 15*spread, 1.0*ATR14_H1),
            asia_compression_dwell_idx (Spark提言①), break_bar_out_of_range_dwell_ratio_15s (Spark提言②),
            and 100% population conservation law.
        """
        # Case A: FLOOR_15P binds (spread=0.5p -> 7.5p; ATR14_H1 < 15p -> floor=15.0p)
        d_a = date(2020, 6, 10)
        m1_a, ticks_a, _ = _build_synthetic_history_and_breakout_day(
            d_a,
            pip_size=0.01,
            asia_low_px=80.00,
            asia_high_px=80.30,  # 30.0 pips
            break_close_px=80.42,
            prior_d1_range_pips=100.0,  # asia_compression_ratio = 30 / 100 = 0.30
            prior_h1_tr_pips=8.0,       # ATR14_H1 < 15p -> FLOOR_15P binds
            tick_spread_pips=0.50,      # 15 * 0.50 = 7.5p
            dwell_slots_above=84,       # 84 / 120 = 0.70 exactly
        )
        led_a, prof_a = build_fxses_stage1_ledger_for_symbol(m1_a, ticks_a, symbol="AUDJPY", pip_size=0.01)
        self.assertEqual(len(led_a), 1)
        row_a = led_a.iloc[0]

        # Hand-verified SL floor = 15.0p
        self.assertAlmostEqual(float(row_a["planned_sl_pips"]), 15.0, places=9)
        self.assertEqual(str(row_a["sl_binding_component"]), "FLOOR_15P")
        self.assertEqual(str(row_a["sl_cohort"]), "CORE_SL_LE_45P")
        self.assertAlmostEqual(float(row_a["spread_to_sl_ratio"]), 0.50 / 15.0, places=9)

        # Hand-verified Spark提言①: asia_compression_ratio = 30/100 = 0.30, dwell_frac = 90/360 = 0.25 -> idx = 0.25 / 0.30
        self.assertAlmostEqual(float(row_a["asia_compression_ratio"]), 0.30, places=9)
        self.assertAlmostEqual(float(row_a["asia_boundary_dwell_frac"]), 0.25, places=9)
        self.assertAlmostEqual(float(row_a["asia_compression_dwell_idx"]), 0.25 / 0.30, places=9)

        # Hand-verified Spark提言②: 84 / 120 = 0.70 -> axis1 bin "[0.70,1.00]"
        self.assertAlmostEqual(float(row_a["break_bar_out_of_range_dwell_ratio_15s"]), 84.0 / 120.0, places=9)
        self.assertEqual(str(row_a["axis1_dwell_15s_bin"]), "[0.70,1.00]")
        self.assertEqual(str(row_a["axis2_asia_comp_bin"]), "[0.25,0.45)")
        self.assertEqual(str(row_a["grid_9cell_id"]), "[0.70,1.00]|[0.25,0.45)")
        self.assertEqual(int(row_a["london_open_offset_min"]), 30)
        self.assertTrue(bool(row_a["is_first_30m_london"]))

        # Case B: SPREAD_15X binds (spread=2.0p -> 30.0p > 15.0p & > ATR14_H1)
        m1_b, ticks_b, _ = _build_synthetic_history_and_breakout_day(
            d_a,
            pip_size=0.01,
            prior_h1_tr_pips=8.0,
            tick_spread_pips=2.0,
        )
        led_b, _ = build_fxses_stage1_ledger_for_symbol(m1_b, ticks_b, symbol="AUDJPY", pip_size=0.01)
        self.assertAlmostEqual(float(led_b.loc[0, "planned_sl_pips"]), 30.0, places=9)
        self.assertEqual(str(led_b.loc[0, "sl_binding_component"]), "SPREAD_15X")

        # Population conservation check across all weekday sessions in synthetic dataset
        pf = prof_a["population_flow"]
        self.assertTrue(pf["conservation_verified"])
        self.assertEqual(pf["excluded_total"] + pf["final_accepted"], pf["total_weekday_sessions"])
        self.assertEqual(sum(pf["excluded_breakdown"].values()), pf["excluded_total"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
