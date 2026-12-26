#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_evtopen_001.py

Mandatory 5-item falsification unit test suite for TASK_B (GSR-EVTOPEN-001 Stage 1 Pure Label-Free):
  1. Zero-lookahead falsification test (extreme corruption of M1 & ticks >= entry_ts_ms changes bar t by 0 bits)
  2. Pure Label-Free forbidden column guard (zero forbidden columns in output + raises RuntimeError on violation)
  3. 4 institutional event boundaries exact DST conversion (GMT/BST, CET/CEST, EST/EDT, JST) & 0 overlap with frozen bands
  4. OOS contamination Fail-Closed guard (ts_ms >= 1640995200000 raises RuntimeError)
  5. Population conservation law & tick_decel_last15s_ratio NaN boundary when ticks_first45s == 0
"""

from __future__ import annotations

import math
import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS, PIP_SIZES, series_to_epoch_ms
from research.gsr_2027w02.stage1_profile_gsr_evtopen_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    aggregate_targeted_ticks_for_evtopen,
    assert_label_free_columns,
    assert_strict_is_ts,
    assert_zero_overlap_with_frozen_bands,
    build_evtopen_stage1_ledger_for_symbol,
    identify_event_decision_bars,
)


def _ts_ms_list(iso_list: list[str]) -> np.ndarray:
    ser = pd.Series(pd.to_datetime(iso_list, utc=True))
    return series_to_epoch_ms(ser).to_numpy(dtype=np.int64)


class TestStage1GsrEvtopen001(unittest.TestCase):
    def _build_synthetic_day_m1_and_ticks(self, day_start_iso: str, n_bars: int = 90) -> tuple[pd.DataFrame, np.ndarray, np.ndarray, np.ndarray]:
        t0 = int(_ts_ms_list([day_start_iso])[0])
        ts = t0 + np.arange(n_bars, dtype=np.int64) * 60_000
        opens = 100.0 + np.linspace(0.0, 0.30, n_bars, dtype=np.float64)
        closes = opens + 0.015
        highs = closes + 0.01
        lows = opens - 0.01
        m1_df = pd.DataFrame({"timestamp_ms": ts, "open": opens, "high": highs, "low": lows, "close": closes})

        tk_ts, tk_bid, tk_ask = [], [], []
        for i, b_ts in enumerate(ts.tolist()):
            # 6 ticks in first 45s, 2 ticks in last 15s
            for j in range(6):
                tk_ts.append(b_ts + j * 6_000)
                tk_bid.append(float(opens[i]) + j * 0.001)
                tk_ask.append(float(opens[i]) + j * 0.001 + 0.006)
            for j in range(2):
                tk_ts.append(b_ts + 47_000 + j * 4_000)
                tk_bid.append(float(closes[i]) - 0.002)
                tk_ask.append(float(closes[i]) - 0.002 + 0.005)
        return m1_df, np.array(tk_ts, dtype=np.int64), np.array(tk_bid, dtype=np.float64), np.array(tk_ask, dtype=np.float64)

    def test_1_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL M1 OHLC and tick Bid/Ask at >= entry_ts_ms (09:00 JST = 00:00 UTC)
            must leave every Stage 1 feature and ledger row bit-identical.
        """
        # 2020-01-06 23:30 UTC -> bar at 23:59 UTC has entry 2020-01-07 00:00 UTC = 09:00 JST (TOKYO_EQUITY_OPEN)
        m1_clean, tk_ts, tk_bid_c, tk_ask_c = self._build_synthetic_day_m1_and_ticks("2020-01-06T23:30:00Z", n_bars=60)
        entry_t = int(_ts_ms_list(["2020-01-07T00:00:00Z"])[0])

        m1_poison = m1_clean.copy()
        m1_poison.loc[m1_poison["timestamp_ms"] >= entry_t, ["open", "high", "low", "close"]] = 999999.0

        tk_bid_p = tk_bid_c.copy()
        tk_ask_p = tk_ask_c.copy()
        tk_bid_p[tk_ts >= entry_t] = 999999.0
        tk_ask_p[tk_ts >= entry_t] = 999999.9

        tb_c = aggregate_targeted_ticks_for_evtopen(m1_clean["timestamp_ms"].to_numpy(), tk_ts, tk_bid_c, tk_ask_c, pip_size=PIP_SIZES["AUDJPY"])
        tb_p = aggregate_targeted_ticks_for_evtopen(m1_poison["timestamp_ms"].to_numpy(), tk_ts, tk_bid_p, tk_ask_p, pip_size=PIP_SIZES["AUDJPY"])

        led_c, _ = build_evtopen_stage1_ledger_for_symbol(m1_clean, tb_c, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])
        led_p, _ = build_evtopen_stage1_ledger_for_symbol(m1_poison, tb_p, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])

        self.assertEqual(len(led_c), 1)
        self.assertEqual(str(led_c.loc[0, "event_id"]), "TOKYO_EQUITY_OPEN")
        pd.testing.assert_frame_equal(led_c, led_p, check_exact=True)

    def test_2_pure_label_free_guard(self) -> None:
        """(2) Verify zero forbidden columns in ledger output and RuntimeError when any is injected."""
        m1, tk_ts, tk_bid, tk_ask = self._build_synthetic_day_m1_and_ticks("2020-01-06T23:30:00Z", n_bars=60)
        tb = aggregate_targeted_ticks_for_evtopen(m1["timestamp_ms"].to_numpy(), tk_ts, tk_bid, tk_ask, pip_size=PIP_SIZES["AUDJPY"])
        led, _ = build_evtopen_stage1_ledger_for_symbol(m1, tb, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])

        self.assertEqual(set(led.columns).intersection(FORBIDDEN_STAGE1_COLUMNS), set())
        with self.assertRaises(RuntimeError):
            assert_label_free_columns(list(led.columns) + ["raw_pips"])
        with self.assertRaises(RuntimeError):
            assert_label_free_columns(list(led.columns) + ["entry_open"])

    def test_3_four_event_boundaries_dst_exact_and_zero_frozen_overlap(self) -> None:
        """
        (3) Verify all 4 institutional event boundaries across winter (GMT/CET/EST) and summer (BST/CEST/EDT)
            and assert strictly 0 overlaps with permanently frozen/viewed bands (and violation raises RuntimeError).
        """
        # Decision bars t_ms = entry_ts_ms - 60,000 for winter (2020-01-15 Wed) and summer (2020-07-15 Wed)
        winter_and_summer_decision_bars = _ts_ms_list(
            [
                # Winter (2020-01-15): JST=UTC+9, London=UTC+0, Berlin=UTC+1, NY=UTC-5
                "2020-01-14T23:59:00Z",  # entry 00:00Z = 09:00 JST (TOKYO_EQUITY_OPEN, dst=False)
                "2020-01-15T07:59:00Z",  # entry 08:00Z = 08:00 GMT (EU_CASH_OPEN, dst=False)
                "2020-01-15T13:14:00Z",  # entry 13:15Z = 14:15 CET (ECB_REF_FIX, dst=False)
                "2020-01-15T14:29:00Z",  # entry 14:30Z = 09:30 EST (NY_EQUITY_OPEN, dst=False)
                # Summer (2020-07-15): JST=UTC+9, London=UTC+1, Berlin=UTC+2, NY=UTC-4
                "2020-07-14T23:59:00Z",  # entry 00:00Z = 09:00 JST (TOKYO_EQUITY_OPEN, dst=False)
                "2020-07-15T06:59:00Z",  # entry 07:00Z = 08:00 BST (EU_CASH_OPEN, dst=True)
                "2020-07-15T12:14:00Z",  # entry 12:15Z = 14:15 CEST (ECB_REF_FIX, dst=True)
                "2020-07-15T13:29:00Z",  # entry 13:30Z = 09:30 EDT (NY_EQUITY_OPEN, dst=True)
            ]
        )
        ev_df = identify_event_decision_bars(winter_and_summer_decision_bars)
        self.assertEqual(len(ev_df), 8)
        self.assertEqual(sorted(ev_df["event_id"].unique().tolist()), ["ECB_REF_FIX", "EU_CASH_OPEN", "NY_EQUITY_OPEN", "TOKYO_EQUITY_OPEN"])

        # Check exact DST flags
        summer_eu = ev_df.loc[(ev_df["event_id"] == "EU_CASH_OPEN") & (ev_df["entry_ts_ms"] > int(_ts_ms_list(["2020-06-01T00:00:00Z"])[0]))]
        self.assertTrue(bool(summer_eu["is_dst_active"].iloc[0]))
        winter_eu = ev_df.loc[(ev_df["event_id"] == "EU_CASH_OPEN") & (ev_df["entry_ts_ms"] < int(_ts_ms_list(["2020-03-01T00:00:00Z"])[0]))]
        self.assertFalse(bool(winter_eu["is_dst_active"].iloc[0]))

        # Zero overlap with all 4 frozen bands
        overlaps = assert_zero_overlap_with_frozen_bands(ev_df["entry_ts_ms"].to_numpy(dtype=np.int64))
        self.assertEqual(sum(overlaps.values()), 0)

        # Injecting Tokyo Fix 09:55 JST (= 00:55 UTC) must trigger anti-overlap RuntimeError!
        with self.assertRaises(RuntimeError):
            assert_zero_overlap_with_frozen_bands(_ts_ms_list(["2020-01-15T00:55:00Z"]))

    def test_4_oos_contamination_fail_closed(self) -> None:
        """(4) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately."""
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_oos")
        with self.assertRaises(RuntimeError):
            identify_event_decision_bars(np.array([OOS_START_MS], dtype=np.int64))

    def test_5_population_conservation_and_tick_decel_nan_when_first45s_zero(self) -> None:
        """
        (5) Verify exact population conservation law AND verify tick_decel_last15s_ratio is NaN
            (NOT a 1e9 spike!) when ticks_first45s == 0.
        """
        # Test NaN boundary directly in aggregate_targeted_ticks_for_evtopen
        b_ts = int(_ts_ms_list(["2020-01-15T07:59:00Z"])[0])
        # Only ticks in last 15s (offset 50s and 55s), zero ticks in first 45s
        tk_ts = np.array([b_ts + 50_000, b_ts + 55_000], dtype=np.int64)
        tk_bid = np.array([1.1100, 1.1101], dtype=np.float64)
        tk_ask = np.array([1.1102, 1.1103], dtype=np.float64)

        tb = aggregate_targeted_ticks_for_evtopen(
            np.array([b_ts], dtype=np.int64), tk_ts, tk_bid, tk_ask, pip_size=PIP_SIZES["EURUSD"]
        )
        self.assertEqual(int(tb.loc[0, "ticks_first45s"]), 0)
        self.assertEqual(int(tb.loc[0, "ticks_last15s"]), 2)
        self.assertTrue(math.isnan(float(tb.loc[0, "tick_decel_last15s_ratio"])))

        # Test population conservation with 1 valid event bar + 1 early event bar lacking 15m lookback
        m1_a, tk_ts_a, tk_b_a, tk_a_a = self._build_synthetic_day_m1_and_ticks("2020-01-06T23:55:00Z", n_bars=20)
        # Here bar 23:59 is at idx=4 (< 15 -> excluded_insufficient_lookback_15m == 1, accepted == 0)
        tb_a = aggregate_targeted_ticks_for_evtopen(m1_a["timestamp_ms"].to_numpy(), tk_ts_a, tk_b_a, tk_a_a, pip_size=PIP_SIZES["AUDJPY"])
        led_a, prof_a = build_evtopen_stage1_ledger_for_symbol(m1_a, tb_a, symbol="AUDJPY", pip_size=PIP_SIZES["AUDJPY"])
        pf = prof_a["population_flow"]
        self.assertEqual(pf["total_event_bars_detected"], 1)
        self.assertEqual(pf["excluded_total"], 1)
        self.assertEqual(pf["final_accepted"], 0)
        self.assertEqual(pf["excluded_total"] + pf["final_accepted"], pf["total_event_bars_detected"])
        self.assertEqual(len(led_a), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
