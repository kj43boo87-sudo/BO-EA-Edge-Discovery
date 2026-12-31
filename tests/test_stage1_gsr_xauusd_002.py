#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for GSR-2027W10 Stage 1 (GSR-XAUUSD-002 H1/H4 Pure Label-Free Profiler).
Order: GSR-2027W10-S1-XAUUSD-002 (5 mandatory falsification unit tests).
"""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w08.fetch_is_macro_gsr_2027w08 import available_at_utc_for_daily_obs
from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import FORBIDDEN_STAGE1_COLUMNS
from research.gsr_2027w10.stage1_profile_gsr_xauusd_002 import (
    MS_PER_H1,
    MS_PER_H4,
    TRACK_A_9CELL_LABELS,
    TRACK_B_9CELL_LABELS,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_utc_bars_from_m1,
    build_w10_stage1_ledger_from_dataframes,
    compute_forced_close_track_a,
    compute_forced_close_track_b,
    compute_track_2wall_economics,
    extract_track_a_h1_candidates,
    extract_track_b_h4_candidates,
)


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _make_synthetic_intraday_m1(
    start_d: date,
    n_weekdays: int,
    *,
    base_price: float = 1250.0,
    daily_drift: float = 1.2,
    bars_per_hour: int = 35,
) -> pd.DataFrame:
    """
    Generate synthetic IS M1 bars covering hours 00..19 UTC on Mon..Fri (>= 30 M1/H1, >= 120 M1/H4, >= 600 M1/D1)
    with clean Asia range (00..06 UTC), London breakout (08 UTC), and periodic H4 bullish EMA20 reclaims.
    """
    rows: List[Tuple[int, float, float, float, float]] = []
    cur = start_d
    made = 0
    while made < n_weekdays:
        if cur.weekday() < 5:
            p_day = base_price + daily_drift * made
            for hr in range(20):
                t0 = _utc_ms(cur.year, cur.month, cur.day, hr, 0, 0)
                if hr <= 6 or hr == 7:
                    # Asia range (00..06 UTC): [p_day - 1.5, p_day + 1.5]; hr=7 stays inside range
                    o = p_day
                    h = p_day + 1.5 if hr <= 6 else p_day + 1.0
                    l = p_day - 1.5 if hr <= 6 else p_day - 0.5
                    c = p_day + 0.1
                elif hr == 8:
                    # Clean London H1 breakout above asia_high (+2.5 USD <= 2*ATR)
                    o = p_day + 0.2
                    h = p_day + 3.2
                    l = p_day - 0.5
                    c = p_day + 2.5
                elif hr in (12, 13, 14, 15):
                    # H4 12:00..15:59 UTC bullish pullback-reclaim (dips below EMA20 then closes bullish above!)
                    o = p_day + 0.5
                    h = p_day + 3.5
                    l = p_day - 12.0 if hr == 12 else p_day
                    c = p_day + 3.0
                else:
                    o = p_day + 1.0
                    h = p_day + 2.8
                    l = p_day - 0.8
                    c = p_day + 1.8

                for m in range(bars_per_hour):
                    ts = t0 + m * 60_000
                    mo = o if m == 0 else (o + c) * 0.5
                    mh = h if m == 5 else max(mo, c) + 0.1
                    ml = l if m == 10 else min(mo, c) - 0.1
                    mc = c if m == bars_per_hour - 1 else (o + c) * 0.5
                    rows.append((ts, mo, mh, ml, mc))
            made += 1
        cur += timedelta(days=1)
    return pd.DataFrame(rows, columns=["timestamp_ms", "open", "high", "low", "close"])


def _make_synthetic_macro_w10(start_d: date, end_d: date) -> pd.DataFrame:
    dates: List[date] = []
    cur = start_d
    while cur <= end_d:
        if cur.weekday() < 5:
            dates.append(cur)
        cur += timedelta(days=1)
    recs: List[Dict[str, object]] = []
    for i, d_obj in enumerate(dates):
        avail_utc, avail_ms = available_at_utc_for_daily_obs(d_obj)
        # First 190 weekdays falling real yield (macro tailwind TRUE); then rising (macro tailwind FALSE for ablation!)
        if i <= 190:
            r10 = 0.80 - 0.008 * i
        else:
            r10 = 0.80 - 0.008 * 190 + 0.015 * (i - 190)
        for scol, val in (
            ("r_usd_10y_real_pct", r10),
            ("r_usd_2y_pct", 1.50),
            ("vix_close", 16.0 + 0.1 * (i % 5)),
            ("sp500_close", 2100.0 + i),
        ):
            recs.append({
                "series_col": scol,
                "obs_date": d_obj.isoformat(),
                "value": float(val),
                "available_at_utc": avail_utc,
                "available_at_ts_ms": int(avail_ms),
            })
    return pd.DataFrame(recs)


class TestStage1GsrXauusd002(unittest.TestCase):
    def test_1_zero_lookahead_h1_h4_bars_ticks_and_macro_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL XAUUSD M1 bars, USDJPY M1 bars, and ALL 4 macro series strictly AFTER
        cutoff decision timestamp T* must produce 100% bit-identical ledger features for rows <= T*.
        """
        xau_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 60, base_price=1200.0, daily_drift=1.5)
        jpy_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 60, base_price=118.0, daily_drift=0.02)
        macro_df = _make_synthetic_macro_w10(date(2014, 7, 1), date(2015, 6, 30))

        # Pre-count raw candidates to build deterministic spread override
        h1_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H1, min_m1_count=30, context="t1_h1")
        h4_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H4, min_m1_count=120, context="t1_h4")
        ta_r, _ = extract_track_a_h1_candidates(h1_c)
        tb_r, _ = extract_track_b_h4_candidates(h4_c)
        n_raw = len(ta_r) + len(tb_r)
        sp_ovr = (np.full(n_raw, 0.28, dtype=np.float64), np.full(n_raw, 10, dtype=np.int64))

        clean, _ = build_w10_stage1_ledger_from_dataframes(xau_m1, jpy_m1, macro_df, pre_entry_spread_usd_override=sp_ovr)
        self.assertGreater(len(clean), 20)

        cutoff_ts = int(clean["entry_ts_ms"].iloc[len(clean) // 2])
        # Corrupt strictly AFTER cutoff_ts (and keep timestamp array intact for continuity timestamps)
        xau_k = xau_m1.copy()
        xau_k.loc[xau_k["timestamp_ms"] >= cutoff_ts, ["open", "high", "low", "close"]] = 99999.0
        jpy_k = jpy_m1.copy()
        jpy_k.loc[jpy_k["timestamp_ms"] >= cutoff_ts, ["open", "high", "low", "close"]] = 777.0
        mac_k = macro_df.copy()
        mac_k.loc[mac_k["available_at_ts_ms"] > cutoff_ts, "value"] = 888.0

        h1_k, _ = build_utc_bars_from_m1(xau_k, bar_ms=MS_PER_H1, min_m1_count=30, context="t1_h1k")
        h4_k, _ = build_utc_bars_from_m1(xau_k, bar_ms=MS_PER_H4, min_m1_count=120, context="t1_h4k")
        n_raw_k = len(extract_track_a_h1_candidates(h1_k)[0]) + len(extract_track_b_h4_candidates(h4_k)[0])
        sp_ovr_k = (np.full(n_raw_k, 0.28, dtype=np.float64), np.full(n_raw_k, 10, dtype=np.int64))

        corrupt, _ = build_w10_stage1_ledger_from_dataframes(xau_k, jpy_k, mac_k, pre_entry_spread_usd_override=sp_ovr_k)

        c_pre = clean[clean["entry_ts_ms"] <= cutoff_ts].reset_index(drop=True)
        k_pre = corrupt[corrupt["entry_ts_ms"] <= cutoff_ts].reset_index(drop=True)
        self.assertGreater(len(c_pre), 10)
        pd.testing.assert_frame_equal(c_pre, k_pre, check_exact=True)

    def test_2_pure_label_free_22_forbidden_columns_and_oos_fail_closed(self) -> None:
        """
        (2) Verify all 22 forbidden outcome columns raise RuntimeError and any OOS timestamp
        (>= 1640995200000) fails closed immediately with RuntimeError.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        for bad in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(["entry_ts_ms", "planned_sl_usd", bad])

        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_w10_oos")

        bad_m1 = pd.DataFrame([{"timestamp_ms": OOS_START_MS, "open": 1800.0, "high": 1801.0, "low": 1799.0, "close": 1800.5}])
        with self.assertRaises(RuntimeError):
            build_utc_bars_from_m1(bad_m1, bar_ms=MS_PER_H1, min_m1_count=1, context="bad_h1")

    def test_3_asia_range_breakout_h4_ema20_reclaim_and_fri_weekend_cap_hand_reconciled(self) -> None:
        """
        (3) Hand-reconcile Track A Fri 20:30Z cap, Track B Thu/Fri 20:30Z cap (ZERO weekend crossing),
        Mon-Wed 48h horizon, and exact first-bar Asia breakout + H4 EMA20 bullish reclaim extraction.
        """
        # Track A: Thu 2020-01-09 10:00Z -> Fri 2020-01-10 10:00Z (not capped); Fri 10:00Z -> Fri 20:30Z (capped!)
        fc_thu_a, cap_thu_a = compute_forced_close_track_a(_utc_ms(2020, 1, 9, 10, 0))
        self.assertFalse(cap_thu_a)
        self.assertEqual(fc_thu_a, _utc_ms(2020, 1, 10, 10, 0))

        fc_fri_a, cap_fri_a = compute_forced_close_track_a(_utc_ms(2020, 1, 10, 10, 0))
        self.assertTrue(cap_fri_a)
        self.assertEqual(fc_fri_a, _utc_ms(2020, 1, 10, 20, 30))

        # Track B: Wed 2020-01-08 12:00Z -> Fri 2020-01-10 12:00Z (48h, not capped)
        #          Thu 2020-01-09 04:00Z -> Fri 2020-01-10 20:30Z (capped at Fri 20:30Z!)
        #          Fri 2020-01-10 08:00Z -> Fri 2020-01-10 20:30Z (capped at Fri 20:30Z!)
        fc_wed_b, cap_wed_b = compute_forced_close_track_b(_utc_ms(2020, 1, 8, 12, 0))
        self.assertFalse(cap_wed_b)
        self.assertEqual(fc_wed_b, _utc_ms(2020, 1, 10, 12, 0))

        fc_thu_b, cap_thu_b = compute_forced_close_track_b(_utc_ms(2020, 1, 9, 4, 0))
        self.assertTrue(cap_thu_b)
        self.assertEqual(fc_thu_b, _utc_ms(2020, 1, 10, 20, 30))

        fc_fri_b, cap_fri_b = compute_forced_close_track_b(_utc_ms(2020, 1, 10, 8, 0))
        self.assertTrue(cap_fri_b)
        self.assertEqual(fc_fri_b, _utc_ms(2020, 1, 10, 20, 30))

        # Extract from synthetic M1 and verify Track A first bar is 08:00->09:00Z & Track B excludes Fri 16:00/20:00Z
        xau_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 35, base_price=1250.0, daily_drift=1.0)
        h1_df, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H1, min_m1_count=30, context="t3_h1")
        h4_df, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H4, min_m1_count=120, context="t3_h4")
        ta_c, _ = extract_track_a_h1_candidates(h1_df)
        tb_c, _ = extract_track_b_h4_candidates(h4_df)
        self.assertGreater(len(ta_c), 10)
        # After day-0 14-bar H1 ATR warmup, every day triggers on hr=8 (entry_hour_utc==9)
        self.assertTrue(bool((ta_c.iloc[1:]["entry_hour_utc"] == 9).all()))
        self.assertGreater(len(tb_c), 5)
        # Ensure zero Fri 16:00/20:00 UTC H4 bars slipped into Track B
        fri_late = tb_c[(tb_c["entry_day_of_week"] == 4) & (tb_c["entry_hour_utc"].isin([20, 0]))]
        self.assertEqual(len(fri_late), 0)

    def test_4_macro_ablation_conservation_9cell_grid_and_sl_10usd_core_gate(self) -> None:
        """
        (4) Verify 100% population conservation, macro_tailwind_yes + no == eligible_ablation_total,
        exact 9-cell conservation, and SL > $10.00 CORE exclusion gate separation.
        """
        xau_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 90, base_price=1250.0, daily_drift=1.0)
        jpy_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 90, base_price=115.0, daily_drift=0.0)
        macro_df = _make_synthetic_macro_w10(date(2014, 7, 1), date(2015, 8, 31))

        h1_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H1, min_m1_count=30, context="t4_h1")
        h4_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H4, min_m1_count=120, context="t4_h4")
        n_raw = len(extract_track_a_h1_candidates(h1_c)[0]) + len(extract_track_b_h4_candidates(h4_c)[0])
        # Inject one row with spread = 0.80 USD (> $0.50 & 15x = $12 > $10 -> EXCL_BOTH_SPREAD_AND_SL)
        sp_arr = np.full(n_raw, 0.25, dtype=np.float64)
        sp_arr[-1] = 0.80
        sp_ovr = (sp_arr, np.full(n_raw, 10, dtype=np.int64))

        ledger, prof = build_w10_stage1_ledger_from_dataframes(xau_m1, jpy_m1, macro_df, pre_entry_spread_usd_override=sp_ovr)
        for tkey, grid_lbls in (("track_a", TRACK_A_9CELL_LABELS), ("track_b", TRACK_B_9CELL_LABELS)):
            tp = prof[tkey]
            self.assertEqual(tp["macro_tailwind_yes"] + tp["macro_tailwind_no"], tp["eligible_ablation_total"])
            self.assertGreater(tp["macro_tailwind_yes"], 0)
            self.assertGreater(tp["macro_tailwind_no"], 0)
            self.assertEqual(sum(v["macro_core"] for v in tp["grid_9cell"].values()), tp["official_m5bp_macro_core"])
            self.assertEqual(sum(v["macro_nonoverlap"] for v in tp["grid_9cell"].values()), tp["official_m5bp_nonoverlap"])
            self.assertEqual(len(tp["grid_9cell"]), len(grid_lbls))
        self.assertTrue(bool((ledger["core_gate_status"] == "EXCL_BOTH_SPREAD_AND_SL").any()))

    def test_5_50k_20x_cfd_1oz_risk_compression_spread_tax_and_short_funding(self) -> None:
        """
        (5) Hand-reconcile 50k JPY domestic 20x/25x 1oz margin, 1R JPY risk (% of 50k),
        spread tax (% R), and short-horizon funding cost (% R) on Track A & Track B rows.
        """
        xau_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 55, base_price=1250.0, daily_drift=1.0)
        jpy_m1 = _make_synthetic_intraday_m1(date(2015, 1, 2), 55, base_price=110.0, daily_drift=0.0)
        macro_df = _make_synthetic_macro_w10(date(2014, 7, 1), date(2015, 6, 30))

        h1_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H1, min_m1_count=30, context="t5_h1")
        h4_c, _ = build_utc_bars_from_m1(xau_m1, bar_ms=MS_PER_H4, min_m1_count=120, context="t5_h4")
        n_raw = len(extract_track_a_h1_candidates(h1_c)[0]) + len(extract_track_b_h4_candidates(h4_c)[0])
        sp_ovr = (np.full(n_raw, 0.25, dtype=np.float64), np.full(n_raw, 10, dtype=np.int64))

        ledger, _ = build_w10_stage1_ledger_from_dataframes(xau_m1, jpy_m1, macro_df, pre_entry_spread_usd_override=sp_ovr)
        ta_sub = ledger[(ledger["track_id"] == "TRACK_A_H1_BREAKOUT") & ledger["nonoverlap_macro_core"]]
        self.assertGreater(len(ta_sub), 5)
        r0 = ta_sub.iloc[0]

        exp_sl_jpy = float(r0["planned_sl_usd"]) * float(r0["usdjpy_causal"])
        self.assertAlmostEqual(float(r0["sl_risk_jpy_1oz"]), exp_sl_jpy, places=6)
        self.assertAlmostEqual(float(r0["sl_risk_pct_50k"]), 100.0 * exp_sl_jpy / 50000.0, places=6)
        self.assertAlmostEqual(float(r0["spread_tax_pct_r"]), 100.0 * 0.25 / float(r0["planned_sl_usd"]), places=6)

        exp_f150 = float(r0["bar_close_usd"]) * ((float(r0["r_usd_2y_pct"]) + 1.50) / 100.0) * (float(r0["planned_swap_days"]) / 365.0)
        self.assertAlmostEqual(float(r0["funding_usd_150bp"]), exp_f150, places=8)
        self.assertAlmostEqual(float(r0["funding_pct_r_150bp"]), 100.0 * exp_f150 / float(r0["planned_sl_usd"]), places=8)

        ec = compute_track_2wall_economics(ta_sub)
        self.assertLessEqual(ec["spread_tax_pct_r"]["p50"], 6.0)
        self.assertLess(ec["sl_risk_pct_50k"]["p50"], 2.5)
        self.assertEqual(ec["pct_1r_gt_5pct_2500jpy"], 0.0)


if __name__ == "__main__":
    unittest.main()
