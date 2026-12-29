#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_fxswg_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W06-S1-FXSWG-001 (Pure Label-Free):
  1. test_1_zero_lookahead_future_corruption_bit_identical
  2. test_2_pure_label_free_22_forbidden_columns_fail_closed
  3. test_3_oos_contamination_fail_closed
  4. test_4_ny_close_d1_resampling_tsmom_and_sl_hand_reconciled
  5. test_5_population_conservation_non_overlap_and_rollover_swap_days
"""

from __future__ import annotations

import math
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
from research.gsr_2027w06.stage1_profile_gsr_fxswg_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    IS_HORIZON_CAP_MS,
    MS_PER_MIN,
    _ny_1700_utc_ms,
    _utc_ms,
    add_weekdays,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_fxswg_stage1_ledger_for_symbol,
    build_ny_close_d1_bars,
    compute_10d_nonoverlap_flags,
    compute_3pair_multiday_concurrency_and_margin,
    compute_multiday_schedule_for_d1_date,
    compute_rollover_and_swap_schedule,
    read_is_parquet_checked,
)


def _generate_weekdays(start_d: date, count: int) -> List[date]:
    out: List[date] = []
    cur = start_d
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def _build_synthetic_d1_m1_series(
    d1_specs: List[Tuple[date, float, float, float, float]],
    *,
    bars_per_day: int = 620,
    pip_size: float = 0.01,
    spread_pips_by_entry_date: Dict[date, float] | None = None,
    default_spread_pips: float = 0.50,
    add_post_horizon_m1: bool = True,
) -> Tuple[pd.DataFrame, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]]:
    """
    Construct deterministic M1 bars inside each trading day's exact NY-Close window
    [17:00 NY on D-1, 17:00 NY on D) so that each D1 bar reproduces exact (O, H, L, C),
    plus pre-entry 60s ticks in [entry_ts_ms - 60_000, entry_ts_ms) and post-entry ticks.
    """
    m1_rows: List[Tuple[int, float, float, float, float]] = []
    tk_by_yr_lists: Dict[int, Tuple[List[int], List[float], List[float]]] = {}

    for d_obj, o_p, h_p, l_p, c_p in d1_specs:
        start_ms, _ = _ny_1700_utc_ms(d_obj - timedelta(days=1))
        close_ms, _ = _ny_1700_utc_ms(d_obj)
        assert bars_per_day >= 4 and start_ms + (bars_per_day - 1) * MS_PER_MIN < close_ms

        # Place first bar at start_ms (open=o_p), bar 1 hits high, bar 2 hits low, last bar at close_ms - 60s (close=c_p)
        mid_p = 0.5 * (o_p + c_p)
        for k in range(bars_per_day):
            if k == bars_per_day - 1:
                t_b = close_ms - MS_PER_MIN
                m1_rows.append((t_b, mid_p, max(mid_p, c_p), min(mid_p, c_p), c_p))
            elif k == 0:
                t_b = start_ms
                m1_rows.append((t_b, o_p, max(o_p, mid_p), min(o_p, mid_p), mid_p))
            elif k == 1:
                t_b = start_ms + MS_PER_MIN
                m1_rows.append((t_b, mid_p, h_p, mid_p, mid_p))
            elif k == 2:
                t_b = start_ms + 2 * MS_PER_MIN
                m1_rows.append((t_b, mid_p, mid_p, l_p, mid_p))
            else:
                t_b = start_ms + k * MS_PER_MIN
                m1_rows.append((t_b, mid_p, mid_p, mid_p, mid_p))

        # Pre-entry 60s ticks strictly in [entry_ts_ms - 60_000, entry_ts_ms) + post-entry tick
        e_date = add_weekdays(d_obj, 1)
        e_ms = _utc_ms(e_date.year, e_date.month, e_date.day, 2, 0, 0)
        sp_p = (
            spread_pips_by_entry_date.get(e_date, default_spread_pips)
            if spread_pips_by_entry_date is not None
            else default_spread_pips
        )
        sp_px = sp_p * pip_size
        yr = e_date.year
        if yr not in tk_by_yr_lists:
            tk_by_yr_lists[yr] = ([], [], [])
        for off in (-45_000, -20_000, -5_000, 1_000):
            tk_by_yr_lists[yr][0].append(e_ms + off)
            tk_by_yr_lists[yr][1].append(c_p - 0.5 * sp_px)
            tk_by_yr_lists[yr][2].append(c_p + 0.5 * sp_px)

    # Optionally add entry_ts and forced_close_ts M1 timestamps after the last D1 bar
    if add_post_horizon_m1 and d1_specs:
        last_d, _, _, _, last_c = d1_specs[-1]
        sched = compute_multiday_schedule_for_d1_date(last_d)
        for extra_ts in (sched["entry_ts_ms"], sched["forced_close_ts_ms"]):
            if extra_ts < OOS_START_MS:
                m1_rows.append((extra_ts, last_c, last_c + pip_size, last_c - pip_size, last_c))

    m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open", "high", "low", "close"])
    m1_df = m1_df.drop_duplicates(subset=["timestamp_ms"], keep="first")
    m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    ticks_by_year: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    for yr, (ts_l, b_l, a_l) in tk_by_yr_lists.items():
        order = np.argsort(np.array(ts_l, dtype=np.int64), kind="mergesort")
        ticks_by_year[yr] = (
            np.array(ts_l, dtype=np.int64)[order],
            np.array(b_l, dtype=np.float64)[order],
            np.array(a_l, dtype=np.float64)[order],
        )
    return m1_df, ticks_by_year


class TestStage1GsrFxswg001(unittest.TestCase):
    def test_1_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL M1 OHLC and tick Bid/Ask at >= entry_ts_ms of a target signal day
            (AND even corrupting forming next-day M1 bars strictly after d1_close_ts_ms!)
            to extreme values (999999.0) must leave EVERY Stage 1 feature, Track A/B signal,
            SL width, spread-to-SL ratio, and 9-cell bin for that target day BIT-IDENTICAL.
        """
        days = _generate_weekdays(date(2020, 1, 6), 68)
        pip_size = 0.01
        specs: List[Tuple[date, float, float, float, float]] = []
        # Create steady upward trend with slight alternating jitter so sigma_20d / sigma_60d > 0
        # and Day 62 triggers Track A BUY cleanly.
        px = 105.00
        for idx, d_obj in enumerate(days):
            step = 0.14 if (idx % 2 == 0) else 0.04
            if idx == 62:
                step = 0.55  # sharp Donchian 10d upside breakout
            o_p = px
            c_p = px + step
            h_p = max(o_p, c_p) + 0.20
            l_p = min(o_p, c_p) - 0.20
            specs.append((d_obj, o_p, h_p, l_p, c_p))
            px = c_p

        m1_clean, ticks_clean = _build_synthetic_d1_m1_series(specs, bars_per_day=605, pip_size=pip_size)

        target_d = days[62]
        sched = compute_multiday_schedule_for_d1_date(target_d)
        target_close_ms = sched["d1_close_ts_ms"]
        target_entry_ms = sched["entry_ts_ms"]

        # Poison ALL M1 prices >= target_close_ms (including the forming day before entry AND everything >= entry!)
        m1_poison = m1_clean.copy()
        m1_poison.loc[m1_poison["timestamp_ms"] >= target_close_ms, ["open", "high", "low", "close"]] = 999999.0

        # Poison ALL Tick Bid/Ask >= target_entry_ms
        ticks_poison: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
        for yr, (t_ts, t_b, t_a) in ticks_clean.items():
            b_p = t_b.copy()
            a_p = t_a.copy()
            mask = t_ts >= target_entry_ms
            b_p[mask] = 999999.0
            a_p[mask] = 999999.9
            ticks_poison[yr] = (t_ts, b_p, a_p)

        led_c, _ = build_fxswg_stage1_ledger_for_symbol(m1_clean, ticks_clean, symbol="USDJPY", pip_size=pip_size)
        led_p, _ = build_fxswg_stage1_ledger_for_symbol(m1_poison, ticks_poison, symbol="USDJPY", pip_size=pip_size)

        # Restrict to rows up through target_d (days 60..62)
        sub_c = led_c[led_c["signal_d1_date"] <= target_d.isoformat()].reset_index(drop=True)
        sub_p = led_p[led_p["signal_d1_date"] <= target_d.isoformat()].reset_index(drop=True)

        self.assertEqual(len(sub_c), 3)  # indices 60, 61, 62
        self.assertTrue(bool(sub_c.iloc[-1]["track_a_signal"]))
        self.assertEqual(str(sub_c.iloc[-1]["track_a_side"]), "BUY")
        pd.testing.assert_frame_equal(sub_c, sub_p, check_exact=True)

    def test_2_pure_label_free_22_forbidden_columns_fail_closed(self) -> None:
        """
        (2) Verify exact 22 forbidden_stage1_columns are absent from output ledger,
            and injecting ANY of the 22 forbidden columns fails closed with RuntimeError.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        days = _generate_weekdays(date(2020, 1, 6), 63)
        specs = [
            (d, 1.10 + i * 0.001, 1.10 + i * 0.001 + 0.003, 1.10 + i * 0.001 - 0.002, 1.10 + (i + 1) * 0.001)
            for i, d in enumerate(days)
        ]
        m1, ticks = _build_synthetic_d1_m1_series(specs, bars_per_day=605, pip_size=0.0001)
        led, _ = build_fxswg_stage1_ledger_for_symbol(m1, ticks, symbol="EURUSD", pip_size=0.0001)

        self.assertGreaterEqual(len(led), 1)
        self.assertEqual(set(led.columns).intersection(FORBIDDEN_STAGE1_COLUMNS), set())
        for forbidden_col in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(list(led.columns) + [forbidden_col])

    def test_3_oos_contamination_fail_closed(self) -> None:
        """
        (3) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately in:
            - assert_strict_is_ts (wrapping gsr_audit_core.contracts.assert_is_only)
            - read_is_parquet_checked on a synthetic OOS-contaminated Parquet file
            - build_fxswg_stage1_ledger_for_symbol on contaminated M1 or Tick arrays
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_array")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "oos_poison.parquet"
            bad_df = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64),
                    "open": [80.0, 80.1],
                    "high": [80.2, 80.3],
                    "low": [79.9, 80.0],
                    "close": [80.1, 80.2],
                }
            )
            pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_parquet_checked(bad_pq, ["timestamp_ms", "open"], context="unit_parquet")

            with self.assertRaises(RuntimeError):
                build_fxswg_stage1_ledger_for_symbol(bad_df, {}, symbol="AUDJPY", pip_size=0.01)

    def test_4_ny_close_d1_resampling_tsmom_and_sl_hand_reconciled(self) -> None:
        """
        (4) Hand-reconcile:
            - NY-Close 17:00 America/New_York D1 resampling across winter EST (22:00 UTC) and summer EDT (21:00 UTC),
              Sunday 17:00 NY mapping into Monday, weekend pre-17:00 exclusion, and <600 M1 bar exclusion.
            - Exact log_ret_1d, sigma_20d, sigma_60d, z_mom_20d, z_mom_60d, z_ret_5d, atr14_d1_pips,
              med_60d_atr14_d1_pips (strictly [d-60..d-1]), v_regime_d1, donchian_10d_high_prev (strictly [d-10..d-1]).
            - Exact Track A (TSMOM Breakout) AND Track B (TSMOM Pullback Resumption) triggers.
            - Exact planned_sl_pips across all 3 binding regimes (FLOOR_30P, SPREAD_20X, ATR14_D1_075X),
              CORE_SL_LE_80P vs EXCESS_SL_GT_80P, spread_to_sl_ratio, and 9-cell bins.
        """
        # Part A: Verify NY-Close boundary in winter EST (2020-01-13 Mon) and summer EDT (2020-06-08 Mon)
        # Winter: Sun 2020-01-12 17:00 EST = 22:00 UTC -> belongs to Mon 2020-01-13!
        #         Sun 2020-01-12 16:59 EST = 21:59 UTC -> belongs to Sunday (dropped as weekend!)
        # Summer: Sun 2020-06-07 17:00 EDT = 21:00 UTC -> belongs to Mon 2020-06-08!
        w_sun_drop = _utc_ms(2020, 1, 12, 21, 59, 0)
        w_mon_start = _utc_ms(2020, 1, 12, 22, 0, 0)
        s_mon_start = _utc_ms(2020, 6, 7, 21, 0, 0)
        tue_short_start = _utc_ms(2020, 6, 8, 21, 0, 0)

        rows_ny: List[Tuple[int, float, float, float, float]] = [
            (w_sun_drop, 50.0, 99.0, 1.0, 50.0),  # MUST be excluded as Sunday!
        ]
        # 600 bars on winter Monday 2020-01-13
        for k in range(600):
            rows_ny.append((w_mon_start + k * MS_PER_MIN, 100.0, 101.0, 99.0, 100.5))
        # 600 bars on summer Monday 2020-06-08
        for k in range(600):
            rows_ny.append((s_mon_start + k * MS_PER_MIN, 110.0, 111.0, 109.0, 110.5))
        # Only 599 bars on summer Tuesday 2020-06-09 -> MUST be excluded (<600)!
        for k in range(599):
            rows_ny.append((tue_short_start + k * MS_PER_MIN, 110.5, 111.5, 109.5, 111.0))

        arr_ny = pd.DataFrame(rows_ny, columns=["timestamp_ms", "open", "high", "low", "close"]).sort_values(
            "timestamp_ms"
        )
        d1_ny, st_ny = build_ny_close_d1_bars(
            arr_ny["timestamp_ms"].to_numpy(dtype=np.int64),
            arr_ny["open"].to_numpy(dtype=np.float64),
            arr_ny["high"].to_numpy(dtype=np.float64),
            arr_ny["low"].to_numpy(dtype=np.float64),
            arr_ny["close"].to_numpy(dtype=np.float64),
        )
        self.assertEqual(st_ny["weekend_m1_bars_dropped"], 1)
        self.assertEqual(st_ny["excl_d1_insufficient_m1_bars_lt_600"], 1)
        self.assertEqual(len(d1_ny), 2)
        self.assertEqual(d1_ny.iloc[0]["signal_d1_date"], date(2020, 1, 13))
        self.assertFalse(bool(d1_ny.iloc[0]["is_ny_dst"]))
        self.assertEqual(int(d1_ny.iloc[0]["d1_close_ts_ms"]), _utc_ms(2020, 1, 13, 22, 0, 0))
        self.assertEqual(d1_ny.iloc[1]["signal_d1_date"], date(2020, 6, 8))
        self.assertTrue(bool(d1_ny.iloc[1]["is_ny_dst"]))
        self.assertEqual(int(d1_ny.iloc[1]["d1_close_ts_ms"]), _utc_ms(2020, 6, 8, 21, 0, 0))

        # Part B: Hand-reconcile TSMOM features, Track A, Track B, and all 3 SL binding regimes + EXCESS_SL_GT_80P
        days = _generate_weekdays(date(2020, 1, 6), 69)
        pip_size = 0.01

        # Build 69 deterministic D1 bars:
        # - Days 0..59: steady uptrend with small alternation, TR = 30p (0.30) -> med_60d_atr14 = 30.0p
        # - Day 60: Track A BUY breakout (closes above prior 10d high, z_mom_20d > 0.5, z_mom_60d > 0.5),
        #           with small spread (0.40p) & ATR=30p -> 0.75*30=22.5 < 30 -> FLOOR_30P binds (SL=30.0p, CORE)!
        # - Day 61: Same uptrend, wide spread (2.00p -> 20*2.0=40.0p > 30p) -> SPREAD_20X binds (SL=40.0p, CORE)!
        # - Days 62..64: 3-day pullback so z_ret_5d drops <= -0.50 while z_mom_60d stays >= 0.50!
        # - Day 65: Strong bullish resumption candle (body_dir=+1, body_to_range >= 0.25) -> triggers Track B BUY!
        # - Days 66..68: Huge volatility expansion (TR = 150p) so ATR14_D1 rises -> 0.75*ATR14 > 30p (ATR14_D1_075X binds,
        #                and on Day 68 > 80p -> EXCESS_SL_GT_80P)!
        closes: List[float] = [100.00]
        opens: List[float] = [99.95]
        highs: List[float] = [100.15]
        lows: List[float] = [99.85]

        for idx in range(1, 69):
            prev_c = closes[-1]
            if idx <= 59:
                step = 0.12 if (idx % 2 == 0) else 0.04
                o_p = prev_c
                c_p = prev_c + step
                # Ensure exact TR = 0.30 (30 pips): H = prev_c + 0.20, L = prev_c - 0.10 (covers prev_c, o_p, c_p)
                h_p = prev_c + 0.20
                l_p = prev_c - 0.10
            elif idx == 60:
                # Track A BUY breakout above prior 10d high
                o_p = prev_c
                c_p = prev_c + 0.35
                h_p = c_p + 0.05
                l_p = prev_c - 0.05
            elif idx == 61:
                o_p = prev_c
                c_p = prev_c + 0.10
                h_p = prev_c + 0.20
                l_p = prev_c - 0.10
            elif idx in (62, 63, 64):
                # 3-day sharp pullback while 60d trend remains strongly positive
                o_p = prev_c
                c_p = prev_c - 0.28
                h_p = prev_c + 0.02
                l_p = c_p - 0.02
            elif idx == 65:
                # Bullish resumption candle after pullback (Track B BUY!)
                o_p = prev_c
                c_p = prev_c + 0.24
                h_p = c_p + 0.03
                l_p = o_p - 0.03
            else:
                # High volatility days 66..68 to push 0.75 * ATR14_D1 > 80p!
                o_p = prev_c
                c_p = prev_c + 0.10
                h_p = prev_c + 4.50
                l_p = prev_c - 4.50

            opens.append(o_p)
            highs.append(h_p)
            lows.append(l_p)
            closes.append(c_p)

        specs = [(days[i], opens[i], highs[i], lows[i], closes[i]) for i in range(69)]
        e61 = add_weekdays(days[61], 1)
        m1_df, ticks_by_yr = _build_synthetic_d1_m1_series(
            specs,
            bars_per_day=605,
            pip_size=pip_size,
            spread_pips_by_entry_date={e61: 2.00},
            default_spread_pips=0.40,
        )

        led, _ = build_fxswg_stage1_ledger_for_symbol(m1_df, ticks_by_yr, symbol="USDJPY", pip_size=pip_size)
        self.assertEqual(len(led), 9)  # indices 60..68

        # Hand-check Row 0 (index d=60)
        r60 = led.iloc[0]
        lr = np.log(np.array(closes[1:]) / np.array(closes[:-1]))
        exp_s20 = float(np.std(lr[40:60], ddof=1))  # lr[k] corresponds to d = k+1 -> d=41..60 is lr[40:60]
        exp_s60 = float(np.std(lr[0:60], ddof=1))
        exp_z20 = math.log(closes[60] / closes[40]) / (exp_s20 * math.sqrt(20.0))
        exp_z60 = math.log(closes[60] / closes[0]) / (exp_s60 * math.sqrt(60.0))
        exp_z5 = math.log(closes[60] / closes[55]) / (exp_s20 * math.sqrt(5.0))
        exp_don10_hi = max(highs[50:60])

        self.assertAlmostEqual(float(r60["sigma_20d"]), exp_s20, places=12)
        self.assertAlmostEqual(float(r60["sigma_60d"]), exp_s60, places=12)
        self.assertAlmostEqual(float(r60["z_mom_20d"]), exp_z20, places=12)
        self.assertAlmostEqual(float(r60["z_mom_60d"]), exp_z60, places=12)
        self.assertAlmostEqual(float(r60["z_ret_5d"]), exp_z5, places=12)
        self.assertAlmostEqual(float(r60["donchian_10d_high_prev"]), exp_don10_hi, places=12)
        # Prior 60d ATR14 median on d=60 uses d=13..59 (47 bars, all exactly 30.0p!)
        self.assertEqual(int(r60["atr14_d1_prior_bars_used"]), 47)
        self.assertAlmostEqual(float(r60["med_60d_atr14_d1_pips"]), 30.0, places=9)
        self.assertTrue(bool(r60["track_a_signal"]))
        self.assertEqual(str(r60["track_a_side"]), "BUY")
        self.assertEqual(str(r60["sl_binding_component"]), "FLOOR_30P")
        self.assertAlmostEqual(float(r60["planned_sl_pips"]), 30.0, places=9)
        self.assertAlmostEqual(float(r60["spread_to_sl_ratio"]), 0.40 / 30.0, places=9)
        self.assertEqual(str(r60["sl_cohort"]), "CORE_SL_LE_80P")
        self.assertEqual(str(r60["axis1_abs_z_mom_60d_bin"]), "[1.00, inf)")

        # Hand-check Row 1 (index d=61): SPREAD_20X binding (20 * 2.00 = 40.0p)
        r61 = led.iloc[1]
        self.assertEqual(str(r61["sl_binding_component"]), "SPREAD_20X")
        self.assertAlmostEqual(float(r61["planned_sl_pips"]), 40.0, places=9)
        self.assertAlmostEqual(float(r61["spread_to_sl_ratio"]), 2.00 / 40.0, places=9)

        # Hand-check Row 5 (index d=65): Track B Pullback Resumption BUY!
        r65 = led.iloc[5]
        self.assertTrue(bool(r65["track_b_signal"]))
        self.assertEqual(str(r65["track_b_side"]), "BUY")
        self.assertEqual(int(r65["d1_body_dir"]), 1)
        self.assertGreaterEqual(float(r65["d1_body_to_range"]), 0.25)

        # Hand-check Row 8 (index d=68): ATR14_D1_075X binding & EXCESS_SL_GT_80P!
        r68 = led.iloc[8]
        self.assertEqual(str(r68["sl_binding_component"]), "ATR14_D1_075X")
        self.assertGreater(float(r68["planned_sl_pips"]), 80.0)
        self.assertEqual(str(r68["sl_cohort"]), "EXCESS_SL_GT_80P")
        self.assertFalse(bool(r68["is_core_sl_le_80p"]))
        self.assertEqual(str(r68["axis2_v_regime_d1_bin"]), "[1.15, inf)")

    def test_5_population_conservation_non_overlap_and_rollover_swap_days(self) -> None:
        """
        (5) Verify:
            - Calendar-only rollover crossings (10), Wed 3x swap crossings (2), total swap-day equivalents (14),
              and weekend crossings (2) across ALL 5 entry weekdays (Mon..Fri), plus partial-week accuracy.
            - Right-censoring exclusion (is_end_horizon_truncated) after 2021-12-31T20:30:00Z and
              100% population conservation.
            - 10-weekday non-overlapping cooldown strictly eliminates overlapping holding windows.
            - 3-pair concurrent active positions & 50,000 JPY domestic 25x margin conservation.
        """
        # 1. All 5 entry weekdays (Mon..Fri) over 10-weekday holding window -> exact 10 rollovers, 2 Wed, 14 swap days, 2 weekends
        for sig_d in (
            date(2020, 6, 5),   # Fri -> Entry Mon 06-08 -> FC Mon 06-22
            date(2020, 6, 8),   # Mon -> Entry Tue 06-09 -> FC Tue 06-23
            date(2020, 6, 9),   # Tue -> Entry Wed 06-10 -> FC Wed 06-24
            date(2020, 6, 10),  # Wed -> Entry Thu 06-11 -> FC Thu 06-25
            date(2020, 6, 11),  # Thu -> Entry Fri 06-12 -> FC Fri 06-26
        ):
            sc = compute_multiday_schedule_for_d1_date(sig_d)
            self.assertEqual(sc["scheduled_rollover_crossings"], 10)
            self.assertEqual(sc["scheduled_wed_triple_swap_crossings"], 2)
            self.assertEqual(sc["scheduled_normal_rollover_crossings"], 8)
            self.assertEqual(sc["scheduled_swap_day_equivalents"], 14)
            self.assertEqual(sc["scheduled_weekend_crossings"], 2)

        # Partial-week check: Tue 2020-06-09 02:00Z -> Fri 2020-06-12 02:00Z (crosses Tue, Wed[3x], Thu = 3 rollovers, 5 swap days, 0 weekends)
        partial = compute_rollover_and_swap_schedule(
            _utc_ms(2020, 6, 9, 2, 0, 0),
            _utc_ms(2020, 6, 12, 2, 0, 0),
        )
        self.assertEqual(partial["scheduled_rollover_crossings"], 3)
        self.assertEqual(partial["scheduled_wed_triple_swap_crossings"], 1)
        self.assertEqual(partial["scheduled_swap_day_equivalents"], 5)
        self.assertEqual(partial["scheduled_weekend_crossings"], 0)

        # 2. Right-censoring exclusion & 100% population conservation near end of 2021
        #    72 weekdays ending on 2021-12-24 -> last ~5 days have forced_close > 2021-12-31T20:30:00Z!
        days_end = _generate_weekdays(date(2021, 9, 15), 72)
        specs_end = [
            (
                d,
                110.0 + i * 0.08,
                110.0 + i * 0.08 + 0.25,
                110.0 + i * 0.08 - 0.15,
                110.0 + i * 0.08 + (0.12 if i % 2 == 0 else 0.04),
            )
            for i, d in enumerate(days_end)
        ]
        m1_e, tk_e = _build_synthetic_d1_m1_series(specs_end, bars_per_day=605, pip_size=0.01, add_post_horizon_m1=False)
        led_u, prof_u = build_fxswg_stage1_ledger_for_symbol(m1_e, tk_e, symbol="USDJPY", pip_size=0.01)

        pf = prof_u["population_flow"]
        self.assertTrue(pf["conservation_verified"])
        self.assertGreater(pf["excluded_breakdown"]["is_end_horizon_truncated"], 0)
        self.assertEqual(pf["excluded_total"] + pf["final_d1_baseline_accepted"], pf["total_ny_weekday_dates"])
        self.assertEqual(sum(pf["excluded_breakdown"].values()), pf["excluded_total"])
        if len(led_u) > 0:
            self.assertLessEqual(int(led_u["forced_close_ts_ms"].max()), IS_HORIZON_CAP_MS)

        # 3. 10-weekday non-overlapping cooldown check
        e_arr = np.array(
            [
                _utc_ms(2020, 6, 8, 2, 0, 0),   # accepted -> fc 2020-06-22
                _utc_ms(2020, 6, 9, 2, 0, 0),   # overlaps -> rejected
                _utc_ms(2020, 6, 19, 2, 0, 0),  # overlaps -> rejected
                _utc_ms(2020, 6, 22, 2, 0, 0),  # exact boundary == fc -> accepted!
            ],
            dtype=np.int64,
        )
        f_arr = np.array(
            [
                _utc_ms(2020, 6, 22, 2, 0, 0),
                _utc_ms(2020, 6, 23, 2, 0, 0),
                _utc_ms(2020, 7, 3, 2, 0, 0),
                _utc_ms(2020, 7, 6, 2, 0, 0),
            ],
            dtype=np.int64,
        )
        no_flags = compute_10d_nonoverlap_flags(e_arr, f_arr, np.array([True, True, True, True], dtype=bool))
        self.assertEqual(no_flags.tolist(), [True, False, False, True])

        # 4. 3-pair simultaneous active positions & 50,000 JPY domestic 25x margin check
        #    Reuse identical 3-symbol schedule on days_end -> force track_a_nonoverlap_10d on first accepted row of all 3 pairs
        led_a, _ = build_fxswg_stage1_ledger_for_symbol(m1_e, tk_e, symbol="AUDJPY", pip_size=0.01)
        specs_eur = [
            (
                d,
                1.15 + i * 0.0008,
                1.15 + i * 0.0008 + 0.0025,
                1.15 + i * 0.0008 - 0.0015,
                1.15 + i * 0.0008 + (0.0012 if i % 2 == 0 else 0.0004),
            )
            for i, d in enumerate(days_end)
        ]
        m1_eur, tk_eur = _build_synthetic_d1_m1_series(specs_eur, bars_per_day=605, pip_size=0.0001, add_post_horizon_m1=False)
        led_eur, _ = build_fxswg_stage1_ledger_for_symbol(m1_eur, tk_eur, symbol="EURUSD", pip_size=0.0001)

        comb = pd.concat([led_a.iloc[:1], led_eur.iloc[:1], led_u.iloc[:1]], ignore_index=True)
        comb["track_a_core_pass"] = True
        comb["track_a_nonoverlap_10d"] = True
        mc = compute_3pair_multiday_concurrency_and_margin(comb)
        p_a = mc["portfolios"]["TRACK_A_NONOVERLAP_10D"]
        self.assertEqual(p_a["total_positions"], 3)
        self.assertEqual(p_a["same_day_3_sym"], 1)
        self.assertTrue(p_a["same_day_conservation_verified"])
        self.assertEqual(p_a["max_concurrent_open_positions"], 3)
        self.assertEqual(p_a["max_concurrent_distinct_symbols"], 3)
        # Expected 0.01 lot 25x margin sum across 3 pairs (~4,592 + ~4,592 + ~5,500 = ~14,700 JPY < 50,000 JPY)
        self.assertGreater(p_a["peak_simultaneous_margin_25x_jpy_001lot"], 10_000.0)
        self.assertLess(p_a["peak_simultaneous_margin_25x_jpy_001lot"], 25_000.0)
        self.assertGreater(p_a["min_margin_maintenance_ratio_pct_at_50k"], 200.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
