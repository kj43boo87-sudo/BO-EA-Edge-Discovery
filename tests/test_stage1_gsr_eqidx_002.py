#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_eqidx_002.py

5 Mandatory Counterexample & Hand-Reconciliation Unit Tests for GSR-EQIDX-002 Stage 1
(Order GSR-2027W12-S1-EQIDX-002):
  1. Zero-lookahead future corruption bit-identical test (Open/High/Low/Close of d+1+,
     same-day d 22:00Z VIX for Track A, d+1+ macro & USDJPY).
  2. Pure Label-Free 23 forbidden columns fail-closed (RuntimeError), OOS timestamp
     >= 1640995200000 fail-closed (RuntimeError), and zero 2014 warmup rows in ledger.
  3. Track A overnight gap vol (atr_ovn_20_d) strict causality, US500 VIX strictly prior
     d-1 22:00Z (lag > 20h), and Fri->Mon = 3 calendar days hand reconciliation.
  4. Track B rv20_ann_pct_d, ret_20d_pct_d, 20d non-overlap cooldown, and 2021 year-end
     20-trading-day horizon truncation hand reconciliation.
  5. 100% population conservation, Track A & Track B 9-cell conservation, and MICRO 10x
     1R JPY risk / 1-night friction tax / 28-cal-day funding tax hand reconciliation.
"""

from __future__ import annotations

import math
import unittest
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w12.stage1_profile_gsr_eqidx_002 import (
    FORBIDDEN_STAGE1_COLUMNS,
    TRACK_A_9CELL_LABELS,
    TRACK_B_9CELL_LABELS,
    assert_pure_label_free_columns,
    assert_strict_is_ts,
    build_symbol_stage1_ledger,
    compute_index_causal_indicators,
    greedy_nonoverlap_by_index,
    prepare_macro_tables,
)


def _utc_ms(d: date, hh: int = 0, mm: int = 0) -> int:
    return int(round(datetime(d.year, d.month, d.day, hh, mm, 0, tzinfo=timezone.utc).timestamp() * 1000))


def _make_synthetic_us500_env(start_date: date = date(2014, 1, 2), n_weekdays: int = 420):
    """Build deterministic weekday US500 OHLC + W08 macro + USDJPY M1 spanning 2014..2015."""
    dates = []
    cur = start_date
    while len(dates) < n_weekdays:
        if cur.weekday() < 5:
            dates.append(cur)
        cur += timedelta(days=1)

    rng = np.random.default_rng(20271202)
    closes = 2000.0 + np.cumsum(rng.normal(0.8, 5.0, size=n_weekdays))
    opens = np.empty(n_weekdays, dtype=np.float64)
    opens[0] = closes[0] - 1.0
    opens[1:] = closes[:-1] + rng.normal(0.2, 3.0, size=n_weekdays - 1)
    highs = np.maximum(opens, closes) + np.abs(rng.normal(4.0, 2.0, size=n_weekdays)) + 0.5
    lows = np.minimum(opens, closes) - np.abs(rng.normal(4.0, 2.0, size=n_weekdays)) - 0.5

    idx_df = pd.DataFrame(
        {
            "trade_date": [d.isoformat() for d in dates],
            "open_ts_ms": [_utc_ms(d, 14, 30) for d in dates],
            "close_ts_ms": [_utc_ms(d, 21, 0) for d in dates],
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
        }
    )

    macro_rows = []
    for i, d in enumerate(dates):
        av = _utc_ms(d, 22, 0)
        macro_rows.append({"series_col": "vix_close", "obs_date": d.isoformat(), "available_at_ts_ms": av, "value": 15.0 + (i % 5) * 0.5})
        macro_rows.append({"series_col": "r_usd_2y_pct", "obs_date": d.isoformat(), "available_at_ts_ms": av, "value": 1.5})
        macro_rows.append({"series_col": "r_jpy_2y_pct", "obs_date": d.isoformat(), "available_at_ts_ms": av, "value": 0.0})
    macro_df = pd.DataFrame(macro_rows)

    # USDJPY M1 bars at 14:00Z and 20:30Z every weekday
    jpy_rows = []
    for d in dates:
        if d.year >= 2015:
            jpy_rows.append({"timestamp_ms": _utc_ms(d, 14, 0), "close": 110.0, "bar_close_ts_ms": _utc_ms(d, 14, 1)})
            jpy_rows.append({"timestamp_ms": _utc_ms(d, 20, 30), "close": 110.5, "bar_close_ts_ms": _utc_ms(d, 20, 31)})
    jpy_df = pd.DataFrame(jpy_rows)
    return idx_df, macro_df, jpy_df


class TestStage1GsrEqidx002(unittest.TestCase):
    def test_1_zero_lookahead_next_open_macro_and_usdjpy_corruption_bit_identical(self) -> None:
        idx_df, macro_df, jpy_df = _make_synthetic_us500_env(n_weekdays=420)
        prep_orig = prepare_macro_tables(macro_df)
        led_orig, _ = build_symbol_stage1_ledger(idx_df, symbol="US500", prepared_macro=prep_orig, usdjpy_m1_df=jpy_df)

        # Pick a target IS row d_target well inside 2015
        d_target = str(led_orig.iloc[40]["trade_date"])
        d_next = str(led_orig.iloc[40]["next_trade_date"])
        target_close_ts = int(led_orig.iloc[40]["close_ts_ms"])

        # Corrupt ALL index OHLC strictly AFTER d_target (including d+1 Open/High/Low/Close!)
        idx_corr = idx_df.copy()
        after_mask = idx_corr["trade_date"] > d_target
        idx_corr.loc[after_mask, ["open", "high", "low", "close"]] = 99999.0

        # Corrupt same-day d_target 22:00Z VIX/US2Y AND all future macro (> target_close_ts) for Track A test!
        macro_corr_a = macro_df.copy()
        macro_corr_a.loc[macro_corr_a["available_at_ts_ms"] >= target_close_ts, "value"] = 88.8

        # Corrupt USDJPY strictly >= target_close_ts for Track A test!
        jpy_corr_a = jpy_df.copy()
        jpy_corr_a.loc[jpy_corr_a["bar_close_ts_ms"] >= target_close_ts, "close"] = 333.3

        led_corr_a, _ = build_symbol_stage1_ledger(
            idx_corr, symbol="US500", prepared_macro=prepare_macro_tables(macro_corr_a), usdjpy_m1_df=jpy_corr_a
        )

        # Row d_target for Track A MUST be bit-identical despite d+1 OHLC + same-day d 22:00Z VIX + future USDJPY corruption!
        r0 = led_orig[led_orig["trade_date"] == d_target].iloc[0]
        r1 = led_corr_a[led_corr_a["trade_date"] == d_target].iloc[0]
        for col in (
            "sma200_d", "atr14_d", "atr_ovn_20_d", "ret_20d_pct_d", "rv20_ann_pct_d", "dist_sma200_pct_d",
            "vix_close_a", "r_usd_2y_pct_a", "fx_jpy_causal_a", "planned_r_pts_a",
            "track_a_vix_lt_25_official_flag", "ta_friction_tax_pct_r", "ta_1r_micro_jpy",
        ):
            self.assertEqual(r0[col], r1[col], f"Track A lookahead leak on column {col}")

        # Now test Track B: corrupt ONLY strictly >= next_open_ts_ms (d+1 14:30Z), leaving d 22:00Z intact
        next_open_ts = int(led_orig.iloc[40]["next_open_ts_ms"])
        macro_corr_b = macro_df.copy()
        macro_corr_b.loc[macro_corr_b["available_at_ts_ms"] >= next_open_ts, "value"] = 77.7
        jpy_corr_b = jpy_df.copy()
        jpy_corr_b.loc[jpy_corr_b["bar_close_ts_ms"] >= next_open_ts, "close"] = 444.4

        led_corr_b, _ = build_symbol_stage1_ledger(
            idx_corr, symbol="US500", prepared_macro=prepare_macro_tables(macro_corr_b), usdjpy_m1_df=jpy_corr_b
        )
        r2 = led_corr_b[led_corr_b["trade_date"] == d_target].iloc[0]
        for col in (
            "vix_close_b", "r_usd_2y_pct_b", "fx_jpy_causal_b", "planned_sl_pts_b",
            "track_b_rv_lt_20_official_flag", "tb_friction_tax_pct_sl", "tb_1r_micro_jpy",
        ):
            self.assertEqual(r0[col], r2[col], f"Track B lookahead leak on column {col} (d_next={d_next})")

    def test_2_pure_label_free_23_forbidden_columns_and_oos_fail_closed(self) -> None:
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 23)
        for bad_col in FORBIDDEN_STAGE1_COLUMNS:
            with self.assertRaises(RuntimeError):
                assert_pure_label_free_columns(["trade_date", "sma200_d", bad_col], context="unit_lf_test")

        # OOS timestamp contamination MUST raise RuntimeError
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 1, OOS_START_MS], dtype=np.int64), context="unit_oos")

        # Zero 2014 warmup rows in output ledger
        idx_df, macro_df, jpy_df = _make_synthetic_us500_env(n_weekdays=360)
        led, _ = build_symbol_stage1_ledger(idx_df, symbol="US500", prepared_macro=prepare_macro_tables(macro_df), usdjpy_m1_df=jpy_df)
        self.assertEqual(int((led["trade_date"] < "2015-01-01").sum()), 0)
        self.assertEqual(int((led["trade_date"] >= "2022-01-01").sum()), 0)

    def test_3_track_a_overnight_gap_vol_strict_causality_and_weekend_calendar_days_hand_reconciled(self) -> None:
        # Build 30 weekdays with EXACT known overnight gaps |Open[j] - Close[j-1]| = 4.0 for j=1..20,
        # and huge 500.0 gap ONLY on bar 21 (d+1) -> atr_ovn_20_d at d=20 MUST equal EXACTLY 4.0!
        dates = []
        cur = date(2015, 1, 5)  # Monday
        while len(dates) < 25:
            if cur.weekday() < 5:
                dates.append(cur)
            cur += timedelta(days=1)

        closes = np.full(25, 2000.0, dtype=np.float64)
        opens = np.full(25, 2004.0, dtype=np.float64)  # |2004 - 2000| = 4.0 on j=1..20
        opens[21] = 2500.0  # Extreme Open[d+1] gap on bar 21!
        highs = np.maximum(opens, closes) + 5.0
        lows = np.minimum(opens, closes) - 5.0

        df_raw = pd.DataFrame(
            {
                "trade_date": [d.isoformat() for d in dates],
                "open_ts_ms": [_utc_ms(d, 14, 30) for d in dates],
                "close_ts_ms": [_utc_ms(d, 21, 0) for d in dates],
                "open": opens,
                "high": highs,
                "low": lows,
                "close": closes,
            }
        )
        ind = compute_index_causal_indicators(df_raw)
        self.assertTrue(math.isnan(float(ind.at[19, "atr_ovn_20_d"])))
        self.assertAlmostEqual(float(ind.at[20, "atr_ovn_20_d"]), 4.0, places=9)

        # Friday 2015-01-09 (index 4) -> Monday 2015-01-12 (index 5) MUST be 3 calendar days & weekend hold True!
        self.assertEqual(ind.at[4, "trade_date"], "2015-01-09")
        self.assertEqual(ind.at[4, "next_trade_date"], "2015-01-12")
        self.assertEqual(int(ind.at[4, "calendar_days_to_next_open"]), 3)
        self.assertTrue(bool(ind.at[4, "is_weekend_or_holiday_hold"]))
        # Monday 2015-01-05 -> Tuesday 2015-01-06 = 1 calendar day & weekend hold False
        self.assertEqual(int(ind.at[0, "calendar_days_to_next_open"]), 1)
        self.assertFalse(bool(ind.at[0, "is_weekend_or_holiday_hold"]))

        # Verify US500 Track A VIX lag strictly > 20h (references prev_d 22:00Z, NOT same-day d 22:00Z)
        idx_df, macro_df, jpy_df = _make_synthetic_us500_env(n_weekdays=360)
        led, meta = build_symbol_stage1_ledger(idx_df, symbol="US500", prepared_macro=prepare_macro_tables(macro_df), usdjpy_m1_df=jpy_df)
        elig_a = led[led["track_a_uncond_eligible"]]
        self.assertGreater(float(elig_a["vix_lag_hours_a"].min()), 20.0)
        self.assertTrue(bool((elig_a["obs_date_vix_close_a"] < elig_a["trade_date"]).all()))
        self.assertGreater(float(meta["vix_lag_hours_a"]["min"]), 20.0)

    def test_4_track_b_rv20_ret20_20d_nonoverlap_and_is_end_20d_truncation_hand_reconciled(self) -> None:
        # Exact constant log-return series + alternating +/-0.01 log-returns to hand-reconcile ret_20d & rv20_ann!
        n = 45
        dates = []
        cur = date(2021, 10, 29)
        while len(dates) < n:
            if cur.weekday() < 5:
                dates.append(cur)
            cur += timedelta(days=1)
        # Keep only dates <= 2021-12-31 so we also test exact 20-trading-day IS-end truncation!
        dates = [d for d in dates if d <= date(2021, 12, 31)]
        n = len(dates)

        lrets = np.array([0.01 if (i % 2 == 0) else -0.005 for i in range(n - 1)], dtype=np.float64)
        closes = np.empty(n, dtype=np.float64)
        closes[0] = 1000.0
        for i in range(1, n):
            closes[i] = closes[i - 1] * math.exp(lrets[i - 1])
        df_raw = pd.DataFrame(
            {
                "trade_date": [d.isoformat() for d in dates],
                "open_ts_ms": [_utc_ms(d, 14, 30) for d in dates],
                "close_ts_ms": [_utc_ms(d, 21, 0) for d in dates],
                "open": closes,
                "high": closes + 5.0,
                "low": closes - 5.0,
                "close": closes,
            }
        )
        ind = compute_index_causal_indicators(df_raw)

        # Hand-check bar d=20
        exp_ret20 = (closes[20] / closes[0] - 1.0) * 100.0
        exp_rv20 = float(np.std(lrets[:20], ddof=1)) * math.sqrt(252.0) * 100.0
        self.assertAlmostEqual(float(ind.at[20, "ret_20d_pct_d"]), exp_ret20, places=9)
        self.assertAlmostEqual(float(ind.at[20, "rv20_ann_pct_d"]), exp_rv20, places=9)

        # Exact last 20 trading days of 2021 MUST have has_20d_horizon_is == False
        self.assertEqual(int((~ind["has_20d_horizon_is"]).sum()), 20)
        self.assertTrue(bool(ind.at[n - 21, "has_20d_horizon_is"]))
        self.assertFalse(bool(ind.at[n - 20, "has_20d_horizon_is"]))

        # 20d non-overlap cooldown test: signals at idx 0, 5, 19, 20, 21 -> accepts 0 and 20 ONLY (entry[20] > exit[0])!
        elig = np.zeros(25, dtype=bool)
        elig[[0, 5, 19, 20, 21]] = True
        e_ts = np.arange(25, dtype=np.int64) * 100 + 10
        x_ts = (np.arange(25, dtype=np.int64) + 19) * 100 + 50
        picked = greedy_nonoverlap_by_index(elig, e_ts, x_ts)
        self.assertEqual(np.flatnonzero(picked).tolist(), [0, 20])

    def test_5_population_conservation_9cell_and_micro10x_economics_hand_reconciled(self) -> None:
        idx_df, macro_df, jpy_df = _make_synthetic_us500_env(n_weekdays=420)
        led, meta = build_symbol_stage1_ledger(idx_df, symbol="US500", prepared_macro=prepare_macro_tables(macro_df), usdjpy_m1_df=jpy_df)

        # 1. 100% population conservation (Track A & Track B)
        for key in ("conservation_track_a", "conservation_track_b"):
            c = meta[key]
            total_parts = (
                c["excl_horizon_outside_is"]
                + c["excl_indicator_warmup_nan"]
                + c["excl_macro_missing_or_stale"]
                + c["excl_usdjpy_missing_or_stale"]
                + c["eligible_valid_rows"]
            )
            self.assertEqual(total_parts, c["total_is_2015_2021_rows"])

        # 2. 9-cell conservation for Track A & Track B
        ta = led[led["track_a_vix_lt_25_official_flag"]]
        tb = led[led["track_b_rv_lt_20_official_nonoverlap"]]
        self.assertEqual(int(ta["track_a_grid_9cell"].isin(TRACK_A_9CELL_LABELS).sum()), len(ta))
        self.assertEqual(int(tb["track_b_grid_9cell"].isin(TRACK_B_9CELL_LABELS).sum()), len(tb))

        # 3. Hand-reconcile MICRO 10x economics on first Track A & Track B row
        if len(ta) > 0:
            r = ta.iloc[0]
            exp_r_a = max(2.0 * float(r["atr_ovn_20_d"]), 0.0075 * float(r["bar_close_d"]))
            exp_1r_jpy = 0.1 * exp_r_a * float(r["fx_jpy_causal_a"])
            exp_fric_pct = (0.7 / exp_r_a) * 100.0
            self.assertAlmostEqual(float(r["planned_r_pts_a"]), exp_r_a, places=9)
            self.assertAlmostEqual(float(r["ta_1r_micro_jpy"]), exp_1r_jpy, places=9)
            self.assertAlmostEqual(float(r["ta_friction_tax_pct_r"]), exp_fric_pct, places=9)

        if len(tb) > 0:
            r = tb.iloc[0]
            exp_sl_b = max(2.0 * float(r["atr14_d"]), 0.020 * float(r["bar_close_d"]))
            exp_1r_jpy = 0.1 * exp_sl_b * float(r["fx_jpy_causal_b"])
            exp_fund28 = (((float(r["r_usd_2y_pct_b"]) + 2.0) / 100.0) * (float(r["bar_close_d"]) / 365.0) * 28.0 / exp_sl_b) * 100.0
            self.assertAlmostEqual(float(r["planned_sl_pts_b"]), exp_sl_b, places=9)
            self.assertAlmostEqual(float(r["tb_1r_micro_jpy"]), exp_1r_jpy, places=9)
            self.assertAlmostEqual(float(r["tb_funding_28d_tax_pct_sl"]), exp_fund28, places=9)


if __name__ == "__main__":
    unittest.main()
