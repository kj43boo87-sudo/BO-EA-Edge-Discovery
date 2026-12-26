#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_fxreg_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W04-S1-FXREG-001 (Pure Label-Free):
  1. test_1_zero_lookahead_future_corruption_bit_identical
  2. test_2_pure_label_free_guard
  3. test_3_oos_contamination_fail_closed
  4. test_4_h4_ols_z_trend_and_h1_v_regime_hand_reconciled
  5. test_5_population_conservation_dst_and_2pair_concurrency
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w04.stage1_profile_gsr_fxreg_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    MS_PER_4H,
    MS_PER_HOUR,
    MS_PER_MIN,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_fxreg_stage1_ledger_for_symbol,
    compute_2pair_concurrent_firing_distribution,
    compute_session_schedule_for_london_date,
    read_is_parquet_checked,
    validate_symbols_contract,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _build_synthetic_fxreg_history(
    target_date: date,
    *,
    pip_size: float = 0.01,
    prior_h1_count: int = 300,
    prior_h1_tr_pips: float = 10.0,
    recent_h1_tr_pips: float = 15.0,
    h4_slope_pips_per_bar: float = 2.0,
    asia_low_px: float = 105.00,
    asia_high_px: float = 105.30,
    break_close_px: float = 105.45,
    tick_spread_pips: float = 0.30,
) -> Tuple[pd.DataFrame, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]], int]:
    """
    Build deterministic synthetic M1 & Tick history covering:
      - >= 240 prior H1 bars (and >= 30 completed H4 bars) before target_date's Asia window
      - Exact Asia 6h window (360 M1 bars) + first M30 breakout bar (30 M1 bars)
      - Post-entry M1 bars at entry_ts_ms and forced_close_ts_ms
    """
    sched = compute_session_schedule_for_london_date(target_date)
    asia_start_ms = sched["asia_start_ms"]
    bar0_start_ms = sched["m30_starts_ms"][0]
    bar0_dec_ms = sched["m30_decisions_ms"][0]
    fc_ts_ms = sched["forced_close_ts_ms"]

    m1_rows: List[Tuple[int, float, float, float, float]] = []

    # 1. Prior hourly bars strictly before asia_start_ms (1 M1 bar per H1 bucket)
    # Place 300 consecutive H1 buckets ending at asia_start_ms.
    # For the last 160 hours (40 H4 buckets), give a smooth linear drift per H4 bucket
    # so we can cleanly test Gate A & Gate B!
    base_px = 100.0
    for idx in range(prior_h1_count):
        h1_start = asia_start_ms - (prior_h1_count - idx) * MS_PER_HOUR
        h4_idx = idx // 4
        # Smooth upward drift across H4 buckets
        c_p = base_px + (h4_idx * h4_slope_pips_per_bar) * pip_size
        tr_p = recent_h1_tr_pips if idx >= prior_h1_count - 20 else prior_h1_tr_pips
        lo_p = c_p - 0.5 * tr_p * pip_size
        hi_p = c_p + 0.5 * tr_p * pip_size
        m1_rows.append((h1_start, c_p, hi_p, lo_p, c_p))

    # 2. Target day Asia 6h window: 360 M1 bars in [asia_start_ms, london_open_ms)
    mid_px = 0.5 * (asia_low_px + asia_high_px)
    for i in range(360):
        t_bar = asia_start_ms + i * MS_PER_MIN
        hi_p = asia_high_px if i == 359 else mid_px + 0.5 * recent_h1_tr_pips * pip_size * 0.5
        lo_p = asia_low_px if i == 0 else mid_px - 0.5 * recent_h1_tr_pips * pip_size * 0.5
        m1_rows.append((t_bar, mid_px, hi_p, lo_p, mid_px))

    # 3. First M30 monitoring bar [bar0_start_ms, bar0_dec_ms): 30 M1 bars closing at break_close_px > asia_high
    for i in range(30):
        t_bar = bar0_start_ms + i * MS_PER_MIN
        o_p = mid_px + (break_close_px - mid_px) * (i / 30.0)
        c_p = mid_px + (break_close_px - mid_px) * ((i + 1) / 30.0)
        m1_rows.append((t_bar, o_p, max(o_p, c_p) + pip_size, min(o_p, c_p) - pip_size, c_p))

    # 4. Post-entry bars at entry_ts_ms and forced_close_ts_ms
    m1_rows.append((bar0_dec_ms, break_close_px, break_close_px + pip_size, break_close_px - pip_size, break_close_px))
    m1_rows.append((fc_ts_ms, break_close_px, break_close_px + pip_size, break_close_px - pip_size, break_close_px))

    m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open", "high", "low", "close"])
    m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    # Pre-signal 60s ticks strictly in [bar0_dec_ms - 60_000, bar0_dec_ms) + post-entry tick
    sp_px = tick_spread_pips * pip_size
    tk_ts = [bar0_dec_ms - 45_000, bar0_dec_ms - 20_000, bar0_dec_ms - 5_000, bar0_dec_ms + 1_000]
    tk_bid = [break_close_px - 0.5 * sp_px] * 4
    tk_ask = [break_close_px + 0.5 * sp_px] * 4

    ticks_by_year = {
        target_date.year: (
            np.array(tk_ts, dtype=np.int64),
            np.array(tk_bid, dtype=np.float64),
            np.array(tk_ask, dtype=np.float64),
        )
    }
    return m1_df, ticks_by_year, bar0_dec_ms


class TestStage1GsrFxreg001(unittest.TestCase):
    def test_1_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL M1 OHLC and tick Bid/Ask at >= entry_ts_ms to extreme values (999999.0)
            must leave EVERY Stage 1 feature, H4/H1 regime gate, SL width, and signal decision bit-identical.
        """
        d = date(2020, 6, 10)  # Wednesday (BST / EDT)
        m1_clean, ticks_clean, entry_ts = _build_synthetic_fxreg_history(d, pip_size=0.01)

        m1_poison = m1_clean.copy()
        m1_poison.loc[m1_poison["timestamp_ms"] >= entry_ts, ["open", "high", "low", "close"]] = 999999.0

        t_ts, t_b, t_a = ticks_clean[2020]
        t_b_p = t_b.copy()
        t_a_p = t_a.copy()
        t_b_p[t_ts >= entry_ts] = 999999.0
        t_a_p[t_ts >= entry_ts] = 999999.9
        ticks_poison = {2020: (t_ts, t_b_p, t_a_p)}

        led_c, prof_c = build_fxreg_stage1_ledger_for_symbol(m1_clean, ticks_clean, symbol="USDJPY", pip_size=0.01)
        led_p, prof_p = build_fxreg_stage1_ledger_for_symbol(m1_poison, ticks_poison, symbol="USDJPY", pip_size=0.01)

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
        m1, ticks, _ = _build_synthetic_fxreg_history(d, pip_size=0.01)
        led, _ = build_fxreg_stage1_ledger_for_symbol(m1, ticks, symbol="AUDJPY", pip_size=0.01)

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

    def test_4_h4_ols_z_trend_and_h1_v_regime_hand_reconciled(self) -> None:
        """
        (4) Hand-reconcile exact H4 completed-bar boundary (in-progress H4 bar strictly excluded!),
            30-bar OLS slope beta_h4_pips_per_bar, ATR14_H4, signed_z_trend_h4,
            prior 480-bar H1 ATR14 median, and v_regime_h1.
        """
        # Pick winter date 2020-01-15 (London GMT = UTC+0):
        #   asia_start_ms = 02:00 UTC, london_open_ms = 08:00 UTC,
        #   first M30 decision = 08:30 UTC ->
        #     - Last completed H4 bar ends at 08:00 UTC (bucket [04:00, 08:00)).
        #       The in-progress H4 bar [08:00, 12:00) ends at 12:00 UTC > 08:30 UTC -> MUST BE EXCLUDED!
        #     - Last completed H1 bar ends at 08:00 UTC (bucket [07:00, 08:00)).
        #       The in-progress H1 bar [08:00, 09:00) ends at 09:00 UTC > 08:30 UTC -> MUST BE EXCLUDED!
        d = date(2020, 1, 15)
        pip_size = 0.01
        sched = compute_session_schedule_for_london_date(d)
        asia_start_ms = sched["asia_start_ms"]  # 02:00 UTC
        london_open_ms = sched["london_open_ms"]  # 08:00 UTC
        bar0_start_ms = sched["m30_starts_ms"][0]  # 08:00 UTC
        bar0_dec_ms = sched["m30_decisions_ms"][0]  # 08:30 UTC

        # Construct 320 consecutive completed H1 buckets ending exactly at 08:00 UTC (i.e., 80 completed H4 buckets!)
        # For the first 306 H1 bars (indices 0..305): constant H1 TR = 10.0 pips, flat close = 100.00.
        # For the last 14 H1 bars (indices 306..319, covering [18:00 prev day .. 08:00 UTC]):
        # wait: we also need 30 completed H4 buckets (last 120 H1 bars, indices 200..319) to have EXACT linear H4 closes!
        # Let's construct:
        #   - H4 buckets k = 0..79 (80 completed H4 buckets ending at 08:00 UTC, each has 4 H1 buckets = 320 H1 bars).
        #   - H4 bucket k ends at: london_open_ms - (79 - k) * 4h.
        #   - Specifically for the last 30 completed H4 buckets (k = 50..79, local j = 0..29):
        #     set H4 close = (100.00 + 3.0 * j * 0.01) so exact OLS slope = +3.0 pips/bar!
        #     and for each H4 bucket k = 50..79, keep H4 High - Low = 20.0 pips and prev_close inside [Low, High]
        #     so every H4 TR = 20.0 pips -> ATR14_H4 = 20.0 pips -> z_trend_h4 = 3.0 / 20.0 = +0.15 exactly!
        #   - For H1 bars:
        #     indices 0..299 (300 H1 bars): H1 TR = 10.0 pips -> all prior ATR14_H1 = 10.0 pips -> med_20d = 10.0 pips!
        #     Wait: to guarantee exact H4 TR = 20.0 pips while Asia [02:00..08:00) has 360 M1 bars and last 14 H1 bars have TR = 14.0 pips:
        #     Let's put exact H1 bars directly and compute exact expected values analytically from the H4/H1 bar definitions!
        m1_rows: List[Tuple[int, float, float, float, float]] = []
        total_h1 = 320  # 80 H4 buckets ending at london_open_ms (08:00 UTC)
        start_h1_ms = london_open_ms - total_h1 * MS_PER_HOUR

        # Phase 1: First 200 H1 bars (50 H4 buckets) — flat 100.00, exact H1 TR = 10.0p
        for idx in range(200):
            t_ms = start_h1_ms + idx * MS_PER_HOUR
            m1_rows.append((t_ms, 100.00, 100.05, 99.95, 100.00))

        # Phase 2: Next 114 H1 bars (up to asia_start_ms = 02:00 UTC, which is index 314)
        # H4 bucket index relative to the last 30 completed H4 buckets: j = (idx - 200) // 4 in 0..29
        # Notice asia_start_ms = 02:00 UTC = london_open_ms - 6h = index 314 (inside j=28: [00:00..04:00), and j=29: [04:00..08:00))
        # To make every H4 bucket j=0..29 have exact close = 100.00 + 3.0 * j * 0.01 AND exact H4 TR = 20.0p:
        # Put H1 TR = 10.0p for idx < 306, and H1 TR = 14.0p for idx >= 306 (last 14 H1 bars: 306..319)!
        # Wait: within each H4 bucket j, if close steps +3.0p on the last H1 of that H4 bucket, H1 TR on that H1 bar is max(H-L, |H-prevC|, |L-prevC|).
        # Even cleaner: make each H1 bar in j=0..29 have close = base_j (rising +0.75p per H1 bar = +3.0p per H4 bar!).
        # With step +0.75p/H1 and H1 half-range 5.0p (idx<306) or 7.0p (idx>=306), prev_c is always strictly inside [L, H],
        # so H1 TR == H - L == 10.0p (for idx < 306) and 14.0p (for idx >= 306) EXACTLY!
        for idx in range(200, 314):
            t_ms = start_h1_ms + idx * MS_PER_HOUR
            j_h4 = (idx - 200) // 4
            sub_h1 = (idx - 200) % 4  # 0, 1, 2, 3
            c_p = 100.00 + (3.0 * j_h4 + 0.75 * (sub_h1 - 3)) * pip_size
            half_r = (7.0 if idx >= 306 else 5.0) * pip_size
            m1_rows.append((t_ms, c_p, c_p + half_r, c_p - half_r, c_p))

        # Phase 3: Asia 6h window [02:00 UTC, 08:00 UTC) = indices 314..319 (6 H1 bars, 60 M1 bars each = 360 M1 bars)
        # Each H1 bar in 314..319 keeps exact H1 range = 14.0p and linear close matching the exact same formula!
        for h_offset in range(6):
            idx = 314 + h_offset
            j_h4 = (idx - 200) // 4
            sub_h1 = (idx - 200) % 4
            c_p = 100.00 + (3.0 * j_h4 + 0.75 * (sub_h1 - 3)) * pip_size
            half_r = 7.0 * pip_size
            h1_start = start_h1_ms + idx * MS_PER_HOUR
            for m_i in range(60):
                t_ms = h1_start + m_i * MS_PER_MIN
                hi_p = c_p + half_r if m_i == 0 else c_p
                lo_p = c_p - half_r if m_i == 1 else c_p
                m1_rows.append((t_ms, c_p, hi_p, lo_p, c_p))

        # Asia high = max over [02:00..08:00) = c_p(idx=319) + 7.0p = (100.00 + 3.0*29*0.01) + 0.07 = 100.94
        asia_high_expected = 100.00 + (3.0 * 29) * pip_size + 7.0 * pip_size  # 100.94
        # Phase 4: First M30 bar [08:00, 08:30 UTC): 30 M1 bars with EXTREME spike to 120.00 inside this in-progress H4/H1 bar!
        # Because [08:00, 12:00) H4 and [08:00, 09:00) H1 are NOT completed at 08:30 UTC,
        # this huge 120.00 price MUST NOT contaminate beta_h4, atr14_h4, atr14_h1, or v_regime_h1!
        break_close = 120.00
        for m_i in range(30):
            t_ms = bar0_start_ms + m_i * MS_PER_MIN
            m1_rows.append((t_ms, break_close, break_close + 0.05, break_close - 0.05, break_close))

        m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open", "high", "low", "close"])
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

        sp_px = 0.30 * pip_size
        ticks_by_year = {
            2020: (
                np.array([bar0_dec_ms - 10_000], dtype=np.int64),
                np.array([break_close - 0.5 * sp_px], dtype=np.float64),
                np.array([break_close + 0.5 * sp_px], dtype=np.float64),
            )
        }

        led, _ = build_fxreg_stage1_ledger_for_symbol(m1_df, ticks_by_year, symbol="USDJPY", pip_size=pip_size)
        self.assertEqual(len(led), 1)
        row = led.iloc[0]

        # 1. Verify exact completed H4 & H1 bar boundaries (in-progress 08:00..12:00 H4 & 08:00..09:00 H1 excluded!)
        self.assertEqual(int(row["last_completed_h4_end_ms"]), london_open_ms)
        self.assertEqual(int(row["last_completed_h1_end_ms"]), london_open_ms)
        self.assertAlmostEqual(float(row["asia_high"]), asia_high_expected, places=9)

        # 2. Verify exact 30-bar H4 OLS slope = +3.0 pips/bar (unaffected by 120.00 in-progress bar!)
        self.assertAlmostEqual(float(row["beta_h4_pips_per_bar"]), 3.0, places=9)

        # 3. Hand-reconcile ATR14_H4 across the last 14 completed H4 buckets (j = 16..29):
        #    For j in 16..25 (10 buckets, idx 264..303): sub_h1=0 has low = c_j - 2.25p - 5p = c_j - 7.25p,
        #    sub_h1=3 has high = c_j + 5p -> H4 range = 12.25p (prev_close = c_j - 3p is inside [L, H]).
        #    For j = 26 (idx 304..307): sub_h1=0,1 have half_r=5p (min low = c_j - 7.25p),
        #    sub_h1=2 has half_r=7p (low = c_j - 0.75p - 7p = c_j - 7.75p), sub_h1=3 has high = c_j + 7p -> H4 range = 14.75p.
        #    For j in 27..29 (3 buckets, idx 308..319): half_r=7p -> low = c_j - 9.25p, high = c_j + 7p -> H4 range = 16.25p.
        expected_atr14_h4 = (10 * 12.25 + 1 * 14.75 + 3 * 16.25) / 14.0
        self.assertAlmostEqual(float(row["atr14_h4_pips"]), expected_atr14_h4, places=9)

        expected_z = 3.0 / expected_atr14_h4
        self.assertAlmostEqual(float(row["z_trend_h4"]), expected_z, places=9)
        self.assertAlmostEqual(float(row["signed_z_trend_h4"]), expected_z, places=9)  # break_dir = +1
        self.assertTrue(bool(row["gate_a_pass_t00"]))
        self.assertTrue(bool(row["gate_a_pass_t10"]))  # 3.0 / 13.25 = +0.2264 > 0.10

        # 4. Hand-reconcile ATR14_H1 = 14.0p, med_20d = 10.0p, v_regime_h1 = 1.40 >= 1.0!
        self.assertAlmostEqual(float(row["atr14_h1_pips"]), 14.0, places=9)
        self.assertAlmostEqual(float(row["med_20d_atr14_h1_pips"]), 10.0, places=9)
        self.assertAlmostEqual(float(row["v_regime_h1"]), 1.40, places=9)
        self.assertTrue(bool(row["gate_b_pass"]))
        self.assertTrue(bool(row["fxreg_primary_pass"]))
        self.assertTrue(bool(row["fxreg_sens10_pass"]))
        self.assertEqual(str(row["axis1_signed_z_trend_bin"]), "(0.10,inf)")
        self.assertEqual(str(row["axis2_v_regime_bin"]), "[1.30,inf)")
        self.assertEqual(str(row["grid_9cell_id"]), "(0.10,inf)|[1.30,inf)")

    def test_5_population_conservation_dst_and_2pair_concurrency(self) -> None:
        """
        (5) Verify 100% population conservation, EURUSD zero-row / fail-closed rejection,
            DST mismatch week forced_close_ts_ms <= 20:30 UTC, and 2-pair concurrency conservation.
        """
        # 1. EURUSD explicitly rejected by design
        with self.assertRaises(ValueError):
            validate_symbols_contract(["USDJPY", "EURUSD"])

        # 2. DST schedule check across Winter, Summer, March mismatch, October mismatch
        for d_chk, exp_fc_utc_h in (
            (date(2020, 1, 15), 20),  # GMT / EST -> 20:30 UTC
            (date(2020, 7, 15), 19),  # BST / EDT -> 19:30 UTC
            (date(2020, 3, 18), 19),  # GMT / EDT mismatch -> 19:30 UTC
            (date(2020, 10, 28), 19), # GMT / EDT mismatch -> 19:30 UTC
        ):
            sc = compute_session_schedule_for_london_date(d_chk)
            self.assertEqual(sc["forced_close_ts_ms"], _utc_ms(d_chk.year, d_chk.month, d_chk.day, exp_fc_utc_h, 30))
            self.assertLessEqual(sc["forced_close_ts_ms"], sc["utc_2030_ms"])

        # 3. Population conservation + 2-pair concurrency conservation across 2 active days:
        #    Day 1 (2020-06-10): BOTH USDJPY and AUDJPY fire
        #    Day 2 (2020-06-11): ONLY USDJPY fires
        d1 = date(2020, 6, 10)
        d2 = date(2020, 6, 11)
        m1_u1, tk_u1, _ = _build_synthetic_fxreg_history(d1, pip_size=0.01)
        m1_a1, tk_a1, _ = _build_synthetic_fxreg_history(d1, pip_size=0.01)
        m1_u2, tk_u2, _ = _build_synthetic_fxreg_history(d2, pip_size=0.01)

        led_u1, prof_u1 = build_fxreg_stage1_ledger_for_symbol(m1_u1, tk_u1, symbol="USDJPY", pip_size=0.01)
        led_a1, prof_a1 = build_fxreg_stage1_ledger_for_symbol(m1_a1, tk_a1, symbol="AUDJPY", pip_size=0.01)
        led_u2, _ = build_fxreg_stage1_ledger_for_symbol(m1_u2, tk_u2, symbol="USDJPY", pip_size=0.01)

        # Population conservation check
        for prof in (prof_u1, prof_a1):
            pf = prof["population_flow"]
            self.assertTrue(pf["conservation_verified"])
            self.assertEqual(pf["excluded_total"] + pf["final_accepted"], pf["total_weekday_sessions"])
            self.assertEqual(sum(pf["excluded_breakdown"].values()), pf["excluded_total"])

        # Combine into 2-pair ledger (3 rows: 2 on d1, 1 on d2)
        led_all = pd.concat([led_u1, led_a1, led_u2], ignore_index=True)
        self.assertEqual(int((led_all["symbol"] == "EURUSD").sum()), 0)

        cf = compute_2pair_concurrent_firing_distribution(led_all)
        self.assertEqual(cf["ALL_ACCEPTED"]["total_active_days"], 2)
        self.assertEqual(cf["ALL_ACCEPTED"]["total_signals"], 3)
        self.assertEqual(cf["ALL_ACCEPTED"]["days_1_symbol"], 1)
        self.assertEqual(cf["ALL_ACCEPTED"]["days_2_symbols"], 1)
        self.assertTrue(cf["ALL_ACCEPTED"]["conservation_verified"])
        self.assertAlmostEqual(cf["ALL_ACCEPTED"]["implied_max_concurrent_risk_pct_at_1pct_per_sym"], 2.0, places=9)


if __name__ == "__main__":
    unittest.main(verbosity=2)
