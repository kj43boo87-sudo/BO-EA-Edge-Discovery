#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_eqidx_001.py

5 mandatory unit & counterexample tests for Order GSR-2027W11-S1-EQIDX-001:
  1. test_1_indices_fetcher_oos_2022_discarded_and_ohlc_integrity_fail_closed
  2. test_2_zero_lookahead_ohlc_vix_and_usdjpy_corruption_bit_identical
  3. test_3_pure_label_free_23_forbidden_columns_and_oos_fail_closed
  4. test_4_rsi2_sma200_tom_pure_calendar_rule_and_jp_us_tz_causality_hand_reconciled
  5. test_5_population_conservation_9cell_and_50k_10x_cfd_micro_vs_standard_economics
"""

from __future__ import annotations

import json
import math
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w11.fetch_is_equity_indices_gsr_2027w11 import (
    SERIES_SPECS,
    compute_session_timestamps,
    parse_stooq_daily_ohlc_csv,
    parse_yahoo_daily_ohlc_json,
)
from research.gsr_2027w11.stage1_profile_gsr_eqidx_001 import (
    ACCOUNT_INITIAL_JPY,
    CFD_LEVERAGE_STATUTORY,
    FORBIDDEN_STAGE1_COLUMNS,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_eqidx_stage1_ledger_from_dataframes,
    compute_causal_daily_indicators,
    compute_peak_concurrent_margin_sweep,
    compute_wilder_rsi2,
    prepare_w08_macro_tables,
)


def _make_weekdays(start: date, end: date) -> List[date]:
    days: List[date] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _make_synthetic_dataset(
    start: date = date(2014, 1, 2),
    end: date = date(2015, 6, 30),
) -> Tuple[Dict[str, pd.DataFrame], pd.DataFrame, pd.DataFrame]:
    """
    Build deterministic synthetic US500, JP225, W08 macro, and USDJPY M1 dataframes
    spanning 2014 warmup through mid-2015 IS, triggering BOTH Track A and Track B.
    """
    days = _make_weekdays(start, end)
    n = len(days)

    indices_dfs: Dict[str, pd.DataFrame] = {}
    for sym, base_p, amp in (("US500", 2000.0, 25.0), ("JP225", 16000.0, 220.0)):
        spec = SERIES_SPECS[sym]
        rows = []
        price = base_p
        for i, d_obj in enumerate(days):
            # Gentle structural uptrend (Close > SMA200 in 2015) with periodic sharp 2-day pullbacks (RSI2 <= 15)
            if i < 220:
                price = base_p * (1.0 + 0.0005 * i)
            else:
                # Base uptrend + sharp 2-day dip every 15 bars
                trend = base_p * (1.0 + 0.0006 * i)
                phase = i % 15
                if phase == 11:
                    price = trend - 1.2 * amp
                elif phase == 12:
                    price = trend - 2.4 * amp
                else:
                    price = trend + 0.2 * amp * math.sin(i * 0.3)
            o_p = price * 0.999
            h_p = price * 1.008
            l_p = price * 0.991
            c_p = price
            open_ms, open_utc, close_ms, close_utc = compute_session_timestamps(
                d_obj, spec["session_tz"], spec["cash_open_local"], spec["cash_close_local"]
            )
            rows.append(
                {
                    "symbol": sym,
                    "trade_date": d_obj.isoformat(),
                    "open_utc": open_utc,
                    "close_utc": close_utc,
                    "open_ts_ms": open_ms,
                    "close_ts_ms": close_ms,
                    "open": float(o_p),
                    "high": float(h_p),
                    "low": float(l_p),
                    "close": float(c_p),
                    "volume": 1_000_000.0,
                }
            )
        indices_dfs[sym] = pd.DataFrame(rows)

    # Synthetic W08 macro long table (available_at_utc = D 22:00:00Z)
    macro_rows = []
    for i, d_obj in enumerate(days):
        dt_avail = datetime(d_obj.year, d_obj.month, d_obj.day, 22, 0, 0, tzinfo=timezone.utc)
        av_ms = int(round(dt_avail.timestamp() * 1000))
        av_utc = dt_avail.strftime("%Y-%m-%dT%H:%M:%SZ")
        vix_v = 13.0 + (i % 14)  # ranges 13..26 (< 30 & < 35)
        us2y_v = 0.65 + 0.001 * (i % 50)
        jp2y_v = -0.05 + 0.0005 * (i % 20)
        for col_name, val in (("vix_close", vix_v), ("r_usd_2y_pct", us2y_v), ("r_jpy_2y_pct", jp2y_v)):
            macro_rows.append(
                {
                    "series_col": col_name,
                    "obs_date": d_obj.isoformat(),
                    "value": float(val),
                    "available_at_utc": av_utc,
                    "available_at_ts_ms": av_ms,
                }
            )
    macro_df = pd.DataFrame(macro_rows)

    # Synthetic USDJPY M1 bars (one bar at 12:00Z and 13:00Z each 2015 weekday -> strictly < US500 entry 13:30/14:30Z)
    jpy_rows = []
    for i, d_obj in enumerate(days):
        if d_obj < date(2015, 1, 1):
            continue
        for hh in (12, 13):
            dt_bar = datetime(d_obj.year, d_obj.month, d_obj.day, hh, 0, 0, tzinfo=timezone.utc)
            ts_ms = int(round(dt_bar.timestamp() * 1000))
            jpy_rows.append(
                {
                    "timestamp_ms": ts_ms,
                    "close": 118.0 + 0.02 * (i % 100) + 0.01 * hh,
                    "bar_close_ts_ms": ts_ms + 60_000,
                }
            )
    usdjpy_m1_df = pd.DataFrame(jpy_rows)
    return indices_dfs, macro_df, usdjpy_m1_df


class TestStage1GsrEqidx001(unittest.TestCase):
    def test_1_indices_fetcher_oos_2022_discarded_and_ohlc_integrity_fail_closed(self) -> None:
        # Yahoo v8 payload mixing pre-2014, 2014..2021 IS, holiday all-null, and >= 2022 OOS rows
        dates_in = [
            date(2013, 12, 31),  # pre-warmup -> discarded
            date(2014, 1, 2),
            date(2015, 1, 2),
            date(2018, 1, 1),    # all-null holiday -> dropped cleanly
            date(2021, 12, 31),  # last IS day -> kept
            date(2022, 1, 3),    # OOS -> IMMEDIATELY DISCARDED
            date(2022, 6, 15),   # OOS -> IMMEDIATELY DISCARDED
        ]
        ts_list = [
            int(datetime(d.year, d.month, d.day, 14, 30, 0, tzinfo=timezone.utc).timestamp())
            for d in dates_in
        ]
        opens = [1800.0, 1845.0, 2058.0, None, 4775.0, 4800.0, 3900.0]
        highs = [1810.0, 1850.0, 2072.0, None, 4786.0, 4820.0, 3950.0]
        lows = [1795.0, 1827.0, 2046.0, None, 4765.0, 4780.0, 3850.0]
        closes = [1805.0, 1831.0, 2058.2, None, 4766.18, 4796.56, 3900.86]
        payload = json.dumps(
            {
                "chart": {
                    "result": [
                        {
                            "timestamp": ts_list,
                            "indicators": {
                                "quote": [
                                    {
                                        "open": opens,
                                        "high": highs,
                                        "low": lows,
                                        "close": closes,
                                        "volume": [1000] * len(dates_in),
                                    }
                                ]
                            },
                        }
                    ],
                    "error": None,
                }
            }
        ).encode("utf-8")

        df_y, st_y = parse_yahoo_daily_ohlc_json(
            payload, symbol="US500", allow_short_test_span=True
        )
        self.assertEqual(st_y["pre_warmup_rows_discarded"], 1)
        self.assertEqual(st_y["oos_rows_discarded_ge_2022"], 2)
        self.assertEqual(st_y["oos_rows_saved"], 0)
        self.assertEqual(st_y["null_ohlc_rows_dropped_count"], 1)
        self.assertEqual(st_y["total_rows_saved"], 3)
        self.assertTrue((df_y["trade_date"] < "2022-01-01").all())
        self.assertLess(int(df_y["close_ts_ms"].max()), OOS_START_MS)

        # Stooq fallback CSV parser also discards >= 2022 immediately
        stooq_csv = (
            "Date,Open,High,Low,Close,Volume\n"
            "2013-12-30,16000,16200,15900,16100,100\n"
            "2014-01-06,16100,16150,15850,15908,100\n"
            "2021-12-30,28794,28904,28658,28791,100\n"
            "2022-01-04,29098,29323,28954,29301,100\n"
        ).encode("utf-8")
        df_s, st_s = parse_stooq_daily_ohlc_csv(
            stooq_csv, symbol="JP225", allow_short_test_span=True
        )
        self.assertEqual(st_s["oos_rows_discarded_ge_2022"], 1)
        self.assertEqual(st_s["oos_rows_saved"], 0)
        self.assertEqual(len(df_s), 2)
        self.assertLess(int(df_s["close_ts_ms"].max()), OOS_START_MS)

        # OHLC integrity Fail-Closed checks
        bad_cases = [
            # high < max(open, close)
            "Date,Open,High,Low,Close\n2015-01-05,2050,2040,2020,2030\n",
            # low > min(open, close)
            "Date,Open,High,Low,Close\n2015-01-05,2050,2060,2045,2030\n",
            # high < low
            "Date,Open,High,Low,Close\n2015-01-05,2050,2020,2060,2050\n",
            # non-positive price
            "Date,Open,High,Low,Close\n2015-01-05,2050,2060,2000,-10.0\n",
            # duplicate trading date
            "Date,Open,High,Low,Close\n2015-01-05,2050,2060,2020,2030\n2015-01-05,2050,2060,2020,2035\n",
        ]
        for bad_csv in bad_cases:
            with self.assertRaises(RuntimeError):
                parse_stooq_daily_ohlc_csv(
                    bad_csv.encode("utf-8"), symbol="US500", allow_short_test_span=True
                )

    def test_2_zero_lookahead_ohlc_vix_and_usdjpy_corruption_bit_identical(self) -> None:
        indices_dfs, macro_df, usdjpy_df = _make_synthetic_dataset(
            date(2014, 1, 2), date(2015, 5, 29)
        )
        base_ledger, _ = build_eqidx_stage1_ledger_from_dataframes(
            indices_dfs, macro_df, usdjpy_df
        )

        # Pick cutoff signal date d_cut = 2015-03-10
        d_cut = "2015-03-10"
        us_cut_entry_ms = int(
            base_ledger[(base_ledger["symbol"] == "US500") & (base_ledger["signal_date"] == d_cut)][
                "entry_ts_ms"
            ].iloc[0]
        )
        jp_cut_entry_ms = int(
            base_ledger[(base_ledger["symbol"] == "JP225") & (base_ledger["signal_date"] == d_cut)][
                "entry_ts_ms"
            ].iloc[0]
        )

        # Corrupt ALL future OHLC (> d_cut, including Open[d_cut+1]!), future VIX/rates (>= entry_ts_ms),
        # and future USDJPY M1 (bar_close_ts_ms > us_cut_entry_ms)
        corrupted_indices: Dict[str, pd.DataFrame] = {}
        for sym, df_s in indices_dfs.items():
            c_df = df_s.copy()
            fut = c_df["trade_date"] > d_cut
            c_df.loc[fut, "open"] = c_df.loc[fut, "open"] * 3.14159
            c_df.loc[fut, "high"] = c_df.loc[fut, "high"] * 3.5
            c_df.loc[fut, "low"] = c_df.loc[fut, "low"] * 0.25
            c_df.loc[fut, "close"] = c_df.loc[fut, "close"] * 2.71828
            corrupted_indices[sym] = c_df

        # Corrupt macro rows strictly >= max(jp_cut_entry_ms, us_cut_entry_ms) and test per symbol!
        # Specifically for JP225: corrupt macro >= jp_cut_entry_ms (2015-03-11 00:00Z).
        # For US500: 2015-03-11 13:30Z also only uses macro < 2015-03-11 13:30Z, which is <= 2015-03-10 22:00Z < jp_cut_entry_ms!
        corrupted_macro = macro_df.copy()
        fut_m = corrupted_macro["available_at_ts_ms"] >= min(jp_cut_entry_ms, us_cut_entry_ms)
        corrupted_macro.loc[fut_m, "value"] = 88.8888

        corrupted_usdjpy = usdjpy_df.copy()
        fut_jpy = corrupted_usdjpy["bar_close_ts_ms"] > us_cut_entry_ms
        corrupted_usdjpy.loc[fut_jpy, "close"] = 999.99

        corr_ledger, _ = build_eqidx_stage1_ledger_from_dataframes(
            corrupted_indices, corrupted_macro, corrupted_usdjpy
        )

        # Assert bit-identical values on EVERY column for signal_date <= d_cut
        sub_base = base_ledger[base_ledger["signal_date"] <= d_cut].reset_index(drop=True)
        sub_corr = corr_ledger[corr_ledger["signal_date"] <= d_cut].reset_index(drop=True)
        self.assertGreater(len(sub_base), 80)
        self.assertEqual(len(sub_base), len(sub_corr))
        pd.testing.assert_frame_equal(sub_base, sub_corr, check_exact=True)

    def test_3_pure_label_free_23_forbidden_columns_and_oos_fail_closed(self) -> None:
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 23)
        # Every single forbidden column must raise RuntimeError (including uppercase variants)
        for col in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(["symbol", "signal_date", col])
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(["symbol", "signal_date", col.upper()])

        # Clean columns pass
        assert_label_free_columns(["symbol", "signal_date", "rsi2", "sma200", "planned_sl_pts"])

        # OOS timestamp barrier Fail-Closed
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_oos")

        # OOS macro row Fail-Closed (provide all 3 required series, with OOS poison in vix_close)
        valid_is_ms = int(datetime(2021, 12, 31, 22, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        bad_macro = pd.DataFrame(
            [
                {
                    "series_col": "r_usd_2y_pct",
                    "obs_date": "2021-12-31",
                    "value": 0.73,
                    "available_at_utc": "2021-12-31T22:00:00Z",
                    "available_at_ts_ms": valid_is_ms,
                },
                {
                    "series_col": "r_jpy_2y_pct",
                    "obs_date": "2021-12-30",
                    "value": -0.09,
                    "available_at_utc": "2021-12-30T22:00:00Z",
                    "available_at_ts_ms": valid_is_ms - 86_400_000,
                },
                {
                    "series_col": "vix_close",
                    "obs_date": "2022-01-03",
                    "value": 16.6,
                    "available_at_utc": "2022-01-03T22:00:00Z",
                    "available_at_ts_ms": OOS_START_MS + 86_400_000 * 2 + 22 * 3_600_000,
                },
            ]
        )
        with self.assertRaises(RuntimeError):
            prepare_w08_macro_tables(bad_macro)

        # OOS index bar Fail-Closed
        bad_idx = pd.DataFrame(
            [
                {
                    "symbol": "US500",
                    "trade_date": "2022-01-03",
                    "open_utc": "2022-01-03T14:30:00Z",
                    "close_utc": "2022-01-03T21:00:00Z",
                    "open_ts_ms": OOS_START_MS + 2 * 86_400_000 + 14 * 3_600_000 + 1_800_000,
                    "close_ts_ms": OOS_START_MS + 2 * 86_400_000 + 21 * 3_600_000,
                    "open": 4766.0,
                    "high": 4796.0,
                    "low": 4758.0,
                    "close": 4796.0,
                    "volume": 100.0,
                }
            ]
        )
        with self.assertRaises(RuntimeError):
            compute_causal_daily_indicators(bad_idx)

    def test_4_rsi2_sma200_tom_pure_calendar_rule_and_jp_us_tz_causality_hand_reconciled(self) -> None:
        # 1) Hand-reconciled Wilder RSI(2)
        # Closes: [100, 102, 101, 99, 98, 100]
        # diffs:  [ -,  +2,  -1, -2, -1,  +2]
        # gains:  [ -,   2,   0,  0,  0,   2]
        # losses: [ -,   0,   1,  2,  1,   0]
        # i=2 seed: avg_g=(2+0)/2=1.0, avg_l=(0+1)/2=0.5 -> rs=2.0 -> rsi=100 - 100/3 = 66.6666666667
        # i=3: avg_g=(1.0+0)/2=0.5, avg_l=(0.5+2)/2=1.25 -> rs=0.4 -> rsi=100 - 100/1.4 = 28.5714285714
        # i=4: avg_g=(0.5+0)/2=0.25, avg_l=(1.25+1)/2=1.125 -> rs=2/9 -> rsi=100 - 100/(11/9) = 18.1818181818
        # i=5: avg_g=(0.25+2)/2=1.125, avg_l=(1.125+0)/2=0.5625 -> rs=2.0 -> rsi=66.6666666667
        closes = np.array([100.0, 102.0, 101.0, 99.0, 98.0, 100.0], dtype=np.float64)
        rsi = compute_wilder_rsi2(closes, period=2)
        self.assertTrue(np.isnan(rsi[0]) and np.isnan(rsi[1]))
        self.assertAlmostEqual(rsi[2], 100.0 - 100.0 / 3.0, places=10)
        self.assertAlmostEqual(rsi[3], 100.0 - 100.0 / 1.4, places=10)
        self.assertAlmostEqual(rsi[4], 100.0 - 100.0 / (11.0 / 9.0), places=10)
        self.assertAlmostEqual(rsi[5], 100.0 - 100.0 / 3.0, places=10)

        # Flat series -> 50.0; pure up -> 100.0; pure down -> 0.0
        self.assertAlmostEqual(compute_wilder_rsi2(np.array([10.0, 10.0, 10.0]))[2], 50.0, places=10)
        self.assertAlmostEqual(compute_wilder_rsi2(np.array([10.0, 11.0, 12.0]))[2], 100.0, places=10)
        self.assertAlmostEqual(compute_wilder_rsi2(np.array([12.0, 11.0, 10.0]))[2], 0.0, places=10)

        # 2) Pure calendar TOM rule across 31-day, 28-day (2015 Feb), 29-day (2016 Feb), and 30-day (Apr) months
        # Verify exact first trading day >= days_in_month - 3 and ZERO future-date peeking!
        cal_days = _make_weekdays(date(2015, 1, 2), date(2016, 4, 30))
        spec_us = SERIES_SPECS["US500"]
        rows = []
        for idx, d_obj in enumerate(cal_days):
            oms, outc, cms, cutc = compute_session_timestamps(
                d_obj, spec_us["session_tz"], spec_us["cash_open_local"], spec_us["cash_close_local"]
            )
            p = 2000.0 + idx * 1.0
            rows.append(
                {
                    "symbol": "US500",
                    "trade_date": d_obj.isoformat(),
                    "open_utc": outc,
                    "close_utc": cutc,
                    "open_ts_ms": oms,
                    "close_ts_ms": cms,
                    "open": p,
                    "high": p + 10.0,
                    "low": p - 10.0,
                    "close": p,
                    "volume": 1.0,
                }
            )
        df_cal = pd.DataFrame(rows)
        ind_full = compute_causal_daily_indicators(df_cal)

        # Hand-check SMA200 on bar 199: mean(2000..2199) = 2099.5
        self.assertTrue(np.isnan(ind_full["sma200"].iloc[198]))
        self.assertAlmostEqual(float(ind_full["sma200"].iloc[199]), 2099.5, places=10)
        # Hand-check ATR14 on bar 13: tr[0]=20, tr[1..13]=max(20, |p+10-(p-1)|=11, |p-10-(p-1)|=9)=20 -> atr14=20.0
        self.assertAlmostEqual(float(ind_full["atr14"].iloc[13]), 20.0, places=10)

        tom_dates = set(ind_full[ind_full["tom_calendar_trigger"]]["trade_date"].tolist())
        # Jan 2015 (31d -> >=28): 2015-01-28 is Wednesday -> fires 2015-01-28, NOT 29 or 30
        self.assertIn("2015-01-28", tom_dates)
        self.assertNotIn("2015-01-29", tom_dates)
        # Feb 2015 (28d -> >=25): 2015-02-25 is Wednesday -> fires 2015-02-25
        self.assertIn("2015-02-25", tom_dates)
        # Feb 2016 (leap 29d -> >=26): 2016-02-26 is Friday -> fires 2016-02-26 (NOT Feb 25!)
        self.assertNotIn("2016-02-25", tom_dates)
        self.assertIn("2016-02-26", tom_dates)
        # Apr 2015 (30d -> >=27): 2015-04-27 is Monday -> fires 2015-04-27
        self.assertIn("2015-04-27", tom_dates)
        # Zero future-date peeking: truncating immediately at 2015-02-25 produces identical trigger!
        ind_trunc = compute_causal_daily_indicators(df_cal[df_cal["trade_date"] <= "2015-02-25"])
        self.assertTrue(bool(ind_trunc.iloc[-1]["tom_calendar_trigger"]))

        # 3) US EDT vs EST & JP JST timezone causality hand check
        # Winter EST (2015-01-15): 09:30 NY = 14:30Z, 16:00 NY = 21:00Z
        oms_est, outc_est, cms_est, cutc_est = compute_session_timestamps(
            date(2015, 1, 15), "America/New_York", "09:30", "16:00"
        )
        self.assertEqual(outc_est, "2015-01-15T14:30:00Z")
        self.assertEqual(cutc_est, "2015-01-15T21:00:00Z")
        # Summer EDT (2015-07-15): 09:30 NY = 13:30Z, 16:00 NY = 20:00Z
        oms_edt, outc_edt, cms_edt, cutc_edt = compute_session_timestamps(
            date(2015, 7, 15), "America/New_York", "09:30", "16:00"
        )
        self.assertEqual(outc_edt, "2015-07-15T13:30:00Z")
        self.assertEqual(cutc_edt, "2015-07-15T20:00:00Z")
        # Tokyo JST (2015-07-15): 09:00 JST = 00:00Z, 15:00 JST = 06:00Z
        oms_jp, outc_jp, cms_jp, cutc_jp = compute_session_timestamps(
            date(2015, 7, 15), "Asia/Tokyo", "09:00", "15:00"
        )
        self.assertEqual(outc_jp, "2015-07-15T00:00:00Z")
        self.assertEqual(cutc_jp, "2015-07-15T06:00:00Z")
        # Previous day US VIX (2015-07-14 22:00:00Z) is 2.0h before JP225 2015-07-15 open & 15.5h before US500 open
        vix_prev_ms = int(datetime(2015, 7, 14, 22, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertAlmostEqual((oms_jp - vix_prev_ms) / 3_600_000.0, 2.0, places=10)
        self.assertAlmostEqual((oms_edt - vix_prev_ms) / 3_600_000.0, 15.5, places=10)

    def test_5_population_conservation_9cell_and_50k_10x_cfd_micro_vs_standard_economics(self) -> None:
        indices_dfs, macro_df, usdjpy_df = _make_synthetic_dataset(
            date(2014, 1, 2), date(2015, 6, 30)
        )
        ledger, profile = build_eqidx_stage1_ledger_from_dataframes(
            indices_dfs, macro_df, usdjpy_df
        )

        # Zero forbidden columns
        assert_label_free_columns(ledger.columns, context="test_5")

        # Verify 100% conservation & 9-cell sums for BOTH symbols
        for sym in ("US500", "JP225"):
            sp = profile["per_symbol"][sym]
            pc = sp["population_conservation"]
            self.assertEqual(
                pc["total_bars_2014_2021"],
                pc["warmup_2014_bars"] + pc["is_2015_2021_bars_total"],
            )
            self.assertEqual(
                pc["is_2015_2021_bars_total"],
                pc["is_days_with_next_entry"] + pc["excl_last_is_day_no_next_entry"],
            )
            self.assertEqual(
                pc["is_days_with_next_entry"],
                pc["excl_indicators_not_ready"]
                + pc["excl_macro_stale_or_missing"]
                + pc["excl_usdjpy_causal_missing"]
                + pc["common_causal_valid_days"],
            )
            self.assertEqual(
                pc["common_causal_valid_days"],
                pc["eligible_days_track_a"] + pc["excl_is_end_5d_horizon_track_a"],
            )
            self.assertEqual(
                pc["common_causal_valid_days"],
                pc["eligible_days_track_b"] + pc["excl_is_end_4d_horizon_track_b"],
            )
            self.assertGreater(sp["track_a"]["nonoverlap_5d"], 0)
            self.assertGreater(sp["track_b"]["nonoverlap_4d"], 0)
            self.assertEqual(
                sum(sp["track_a"]["grid_9cell_nonoverlap"].values()),
                sp["track_a"]["nonoverlap_5d"],
            )
            self.assertEqual(
                sum(sp["track_b"]["grid_9cell_nonoverlap"].values()),
                sp["track_b"]["nonoverlap_4d"],
            )

        # Hand-verify 50k/10x MICRO vs STANDARD economics on a US500 row and a JP225 row
        us_row = ledger[ledger["symbol"] == "US500"].iloc[10]
        exp_sl_us = max(1.5 * float(us_row["atr14"]), 0.015 * float(us_row["signal_d1_close"]))
        self.assertAlmostEqual(float(us_row["planned_sl_pts"]), exp_sl_us, places=10)
        self.assertAlmostEqual(float(us_row["friction_tax_pct_r"]), 100.0 * 1.0 / exp_sl_us, places=10)
        exp_not_us_micro = float(us_row["signal_d1_close"]) * 0.1 * float(us_row["fx_jpy_causal"])
        self.assertAlmostEqual(float(us_row["notional_micro_jpy"]), exp_not_us_micro, places=8)
        self.assertAlmostEqual(float(us_row["margin_10x_micro_jpy"]), exp_not_us_micro / 10.0, places=8)
        self.assertAlmostEqual(
            float(us_row["notional_standard_jpy"]), 10.0 * exp_not_us_micro, places=8
        )
        self.assertAlmostEqual(
            float(us_row["sl_risk_1r_micro_jpy"]),
            exp_sl_us * 0.1 * float(us_row["fx_jpy_causal"]),
            places=8,
        )
        self.assertAlmostEqual(
            float(us_row["sl_risk_1r_micro_pct_50k"]),
            100.0 * float(us_row["sl_risk_1r_micro_jpy"]) / ACCOUNT_INITIAL_JPY,
            places=8,
        )

        jp_row = ledger[ledger["symbol"] == "JP225"].iloc[10]
        self.assertEqual(float(jp_row["fx_jpy_causal"]), 1.0)
        exp_not_jp_micro = float(jp_row["signal_d1_close"]) * 1.0
        self.assertAlmostEqual(float(jp_row["notional_micro_jpy"]), exp_not_jp_micro, places=8)
        self.assertAlmostEqual(
            float(jp_row["margin_10x_standard_jpy"]),
            (exp_not_jp_micro * 10.0) / CFD_LEVERAGE_STATUTORY,
            places=8,
        )
        # Hand-check funding drag formula on JP225 7cal +200bp
        exp_fund_jp = (
            100.0
            * float(jp_row["signal_d1_close"])
            * ((float(jp_row["r_jpy_2y_pct_causal"]) + 2.0) / 100.0)
            * (7.0 / 365.0)
            / float(jp_row["planned_sl_pts"])
        )
        self.assertAlmostEqual(float(jp_row["funding_pct_r_7d_200bp"]), exp_fund_jp, places=10)

        # Hand-verify peak concurrent margin sweep with 2 overlapping indices + 1 non-overlapping exit tie
        sweep_df = pd.DataFrame(
            [
                {"entry_ts_ms": 100, "exit_ms": 300, "margin_10x_micro_jpy": 3000.0, "margin_10x_standard_jpy": 30000.0},
                {"entry_ts_ms": 200, "exit_ms": 400, "margin_10x_micro_jpy": 2000.0, "margin_10x_standard_jpy": 20000.0},
                {"entry_ts_ms": 300, "exit_ms": 500, "margin_10x_micro_jpy": 2500.0, "margin_10x_standard_jpy": 25000.0},
            ]
        )
        sw = compute_peak_concurrent_margin_sweep(sweep_df, exit_ts_col="exit_ms")
        self.assertEqual(sw["peak_concurrent_positions"], 2)
        self.assertAlmostEqual(sw["peak_concurrent_margin_10x_micro_jpy"], 5000.0, places=6)
        self.assertAlmostEqual(sw["min_concurrent_mmr_10x_micro_pct_50k"], 1000.0, places=6)
        self.assertAlmostEqual(sw["peak_concurrent_margin_10x_standard_jpy"], 50000.0, places=6)
        self.assertAlmostEqual(sw["min_concurrent_mmr_10x_standard_pct_50k"], 100.0, places=6)


if __name__ == "__main__":
    unittest.main()
