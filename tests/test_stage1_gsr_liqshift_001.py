#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_liqshift_001.py — Unit & Counterexample Tests for GSR-LIQSHIFT-001 Stage 1

Covers all 5 mandatory verification gates from Order GSR-2027W02-S1-LIQSHIFT-001:
1. Zero-Lookahead counterexample test (corrupting ALL M1/tick prices >= entry_ts_ms leaves
   bar t features, trigger acceptance, and continuity_pass_6m 100% bit-identical).
2. Pure Label-Free enforcement (zero forbidden_stage1_columns; guard raises on violation).
3. OOS contamination Fail-Closed test (ts_ms >= 1640995200000 immediately raises RuntimeError).
4. Mandatory 4 time exclusion windows (Tokyo fix, London 16:00 GMT & BST, NY cut EST & EDT,
   Daily rollover; both endpoints inclusive and 1-minute outside preserved).
5. Non-overlapping 5m cooldown (entry_ts_ms spacing >= 360,000 ms) & exact population conservation law.
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path
from typing import Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gsr_audit_core.contracts import series_to_epoch_ms
from research.gsr_2027w02.stage1_profile_gsr_liqshift_001 import (
    COOLDOWN_MS,
    FORBIDDEN_STAGE1_COLUMNS,
    MS_PER_MIN,
    aggregate_ticks_to_m1_features,
    assert_label_free_columns,
    compute_causal_features_and_ledger,
    compute_mandatory_exclusion_masks,
    run_stage1_profiling,
)


def _make_synthetic_market_for_signals(
    start_utc: str,
    n_bars: int,
    signal_bars: Sequence[int],
    pip_size: float = 0.01,
) -> tuple[pd.DataFrame, np.ndarray, np.ndarray, np.ndarray]:
    """
    Build deterministic synthetic IS M1 + tick data where specified bar indices cleanly
    trigger GSR-LIQSHIFT-001 (tick_count>=10, surge>=1.5, spread_compress<=0.95, abs_sweep/atr>=1.25).
    """
    start_ms = int(series_to_epoch_ms(pd.Series([pd.Timestamp(start_utc, tz="UTC")])).iloc[0])
    m1_ts = np.array([start_ms + i * MS_PER_MIN for i in range(n_bars)], dtype=np.int64)

    opens = np.full(n_bars, 100.00, dtype=np.float64)
    highs = np.full(n_bars, 100.05, dtype=np.float64)
    lows = np.full(n_bars, 99.95, dtype=np.float64)
    closes = np.full(n_bars, 100.00, dtype=np.float64)

    sig_set = set(signal_bars)
    for b in signal_bars:
        # Strong upward 15m sweep: Close[b] - Open[b-14] = +0.40 (40 pips vs ATR~10 pips -> ratio ~4.0 >= 1.25)
        closes[b] = 100.40
        highs[b] = 100.45
        lows[b] = 99.98

    m1_df = pd.DataFrame(
        {
            "timestamp_ms": m1_ts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": np.full(n_bars, 100.0, dtype=np.float64),
        }
    )

    # Ticks: baseline bars have 6 ticks with spread=2.0 pips; signal bars have 18 ticks (surge=3.0x)
    # with compressed spread=1.0 pip (compress=0.50 <= 0.95)
    t_ts_list = []
    t_bid_list = []
    t_ask_list = []
    for i in range(n_bars):
        base_t = int(m1_ts[i])
        if i in sig_set:
            cnt = 18
            spr = 1.0 * pip_size
        else:
            cnt = 6
            spr = 2.0 * pip_size
        for k in range(cnt):
            t_ts_list.append(base_t + k * 2_000)
            bid_val = 100.00 + k * 0.001
            t_bid_list.append(bid_val)
            t_ask_list.append(bid_val + spr)

    return (
        m1_df,
        np.array(t_ts_list, dtype=np.int64),
        np.array(t_bid_list, dtype=np.float64),
        np.array(t_ask_list, dtype=np.float64),
    )


class TestStage1GsrLiqshift001(unittest.TestCase):
    # =========================================================================
    # (1) Zero-Lookahead Counterexample Test
    # =========================================================================
    def test_01_zero_lookahead_future_price_corruption_leaves_bar_t_bit_identical(self) -> None:
        m1_orig, tk_ts, tk_bid, tk_ask = _make_synthetic_market_for_signals(
            start_utc="2019-03-04T04:00:00Z",  # TOKYO_MAIN (outside all 4 exclusion windows)
            n_bars=60,
            signal_bars=[40],
            pip_size=0.01,
        )
        bar_t_ms = int(m1_orig.loc[40, "timestamp_ms"])
        entry_ts_ms = bar_t_ms + MS_PER_MIN

        # Corrupt ALL M1 OHLC prices and ALL tick prices at >= entry_ts_ms to extreme values!
        m1_corrupt = m1_orig.copy()
        fut_m1_mask = m1_corrupt["timestamp_ms"] >= entry_ts_ms
        m1_corrupt.loc[fut_m1_mask, ["open", "high", "low", "close"]] = 99999.99

        tk_bid_corrupt = tk_bid.copy()
        tk_ask_corrupt = tk_ask.copy()
        fut_tk_mask = tk_ts >= entry_ts_ms
        tk_bid_corrupt[fut_tk_mask] = 0.0001
        tk_ask_corrupt[fut_tk_mask] = 88888.88

        agg_orig = aggregate_ticks_to_m1_features(tk_ts, tk_bid, tk_ask, pip_size=0.01)
        agg_corrupt = aggregate_ticks_to_m1_features(tk_ts, tk_bid_corrupt, tk_ask_corrupt, pip_size=0.01)

        led_orig, _ = compute_causal_features_and_ledger(m1_orig, agg_orig, symbol="AUDJPY", pip_size=0.01)
        led_corrupt, _ = compute_causal_features_and_ledger(m1_corrupt, agg_corrupt, symbol="AUDJPY", pip_size=0.01)

        row_orig = led_orig[led_orig["bar_t_ms"] == bar_t_ms].reset_index(drop=True)
        row_corrupt = led_corrupt[led_corrupt["bar_t_ms"] == bar_t_ms].reset_index(drop=True)

        self.assertEqual(len(row_orig), 1)
        self.assertEqual(len(row_corrupt), 1)
        self.assertTrue(bool(row_orig.loc[0, "continuity_pass_6m"]))
        pd.testing.assert_frame_equal(row_orig, row_corrupt, check_exact=True)

    # =========================================================================
    # (2) Pure Label-Free Guard Test
    # =========================================================================
    def test_02_pure_label_free_no_forbidden_columns(self) -> None:
        m1_df, tk_ts, tk_bid, tk_ask = _make_synthetic_market_for_signals(
            start_utc="2019-03-04T04:00:00Z",
            n_bars=60,
            signal_bars=[40],
            pip_size=0.01,
        )
        agg = aggregate_ticks_to_m1_features(tk_ts, tk_bid, tk_ask, pip_size=0.01)
        ledger_df, _ = compute_causal_features_and_ledger(m1_df, agg, symbol="AUDJPY", pip_size=0.01)

        self.assertEqual(len(ledger_df), 1)
        self.assertTrue(set(ledger_df.columns).isdisjoint(FORBIDDEN_STAGE1_COLUMNS))

        for bad_col in ("entry_open", "expiry_open", "win", "outcome", "ev", "pnl_jpy", "future_return"):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(["symbol", "bar_t_ms", bad_col])

    # =========================================================================
    # (3) OOS Contamination Fail-Closed Test
    # =========================================================================
    def test_03_oos_contamination_fail_closed_in_parquet_and_arrays(self) -> None:
        # Direct array check at exact OOS boundary 1640995200000
        with self.assertRaises(RuntimeError):
            aggregate_ticks_to_m1_features(
                np.array([1640995200000], dtype=np.int64),
                np.array([83.80], dtype=np.float64),
                np.array([83.81], dtype=np.float64),
                pip_size=0.01,
            )

        # End-to-end Parquet loading guard: inject a 2022-01-01 row into a synthetic Parquet
        with tempfile.TemporaryDirectory(prefix="gsr_w02_oos_") as td:
            root = Path(td)
            pq_root = root / "parquet_is"
            (pq_root / "raw_m1" / "AUDJPY").mkdir(parents=True)
            (pq_root / "ticks" / "AUDJPY").mkdir(parents=True)

            bad_m1 = pa.table(
                {
                    "timestamp_ms": pa.array([1640995200000], type=pa.int64()),
                    "open": pa.array([83.8], type=pa.float64()),
                    "high": pa.array([83.9], type=pa.float64()),
                    "low": pa.array([83.7], type=pa.float64()),
                    "close": pa.array([83.85], type=pa.float64()),
                    "volume": pa.array([10.0], type=pa.float64()),
                }
            )
            pq.write_table(bad_m1, pq_root / "raw_m1" / "AUDJPY" / "2021.parquet")

            ok_tk = pa.table(
                {
                    "timestamp_ms": pa.array([1609711200000], type=pa.int64()),
                    "bid": pa.array([83.8], type=pa.float64()),
                    "ask": pa.array([83.81], type=pa.float64()),
                    "volume": pa.array([1.0], type=pa.float64()),
                }
            )
            pq.write_table(ok_tk, pq_root / "ticks" / "AUDJPY" / "2021.parquet")

            with self.assertRaises(RuntimeError):
                run_stage1_profiling(
                    parquet_is_root=pq_root,
                    parquet_manifest_path=None,
                    expected_manifest_sha256=None,
                    local_ledger_dir=root / "ledgers",
                    repo_out_dir=root / "repo_out",
                    drive_stage1_dir=None,
                    symbols=("AUDJPY",),
                    years=(2021,),
                    max_workers=1,
                )

    # =========================================================================
    # (4) Mandatory 4 Time Exclusion Windows (including GMT/BST & EST/EDT DST)
    # =========================================================================
    def test_04_mandatory_4_time_exclusions_including_dst_boundaries(self) -> None:
        # Each tuple: (entry_utc_iso, expected_window_name_or_None)
        cases = [
            # TOKYO_FIX_EXCL: UTC 00:50 .. 01:05 inclusive
            ("2019-01-15T00:49:00Z", None),
            ("2019-01-15T00:50:00Z", "TOKYO_FIX_EXCL"),
            ("2019-01-15T01:05:00Z", "TOKYO_FIX_EXCL"),
            ("2019-01-15T01:06:00Z", None),
            # LONDON_FIX_EXCL in GMT (winter, UTC+0): 15:50 .. 16:10 UTC
            ("2019-01-15T15:49:00Z", None),
            ("2019-01-15T15:50:00Z", "LONDON_FIX_EXCL"),
            ("2019-01-15T16:10:00Z", "LONDON_FIX_EXCL"),
            ("2019-01-15T16:11:00Z", None),
            # LONDON_FIX_EXCL in BST (summer, UTC+1): 14:50 .. 15:10 UTC == 15:50 .. 16:10 Europe/London
            ("2019-07-15T14:49:00Z", None),
            ("2019-07-15T14:50:00Z", "LONDON_FIX_EXCL"),
            ("2019-07-15T15:10:00Z", "LONDON_FIX_EXCL"),
            ("2019-07-15T15:11:00Z", None),
            # NY_CUT_EXCL in EST (winter, UTC-5): 14:50 .. 15:10 UTC == 09:50 .. 10:10 America/New_York
            ("2019-01-15T14:49:00Z", None),
            ("2019-01-15T14:50:00Z", "NY_CUT_EXCL"),
            ("2019-01-15T15:10:00Z", "NY_CUT_EXCL"),
            ("2019-01-15T15:11:00Z", None),
            # NY_CUT_EXCL in EDT (summer, UTC-4): 13:50 .. 14:10 UTC == 09:50 .. 10:10 America/New_York
            ("2019-07-15T13:49:00Z", None),
            ("2019-07-15T13:50:00Z", "NY_CUT_EXCL"),
            ("2019-07-15T14:10:00Z", "NY_CUT_EXCL"),
            ("2019-07-15T14:11:00Z", None),
            # DAILY_ROLLOVER_EXCL: UTC 21:50 .. 22:15 inclusive
            ("2019-01-15T21:49:00Z", None),
            ("2019-01-15T21:50:00Z", "DAILY_ROLLOVER_EXCL"),
            ("2019-01-15T22:15:00Z", "DAILY_ROLLOVER_EXCL"),
            ("2019-01-15T22:16:00Z", None),
        ]

        ts_ms = series_to_epoch_ms(
            pd.Series([pd.Timestamp(s, tz="UTC") for s, _ in cases])
        ).to_numpy(dtype=np.int64)
        masks = compute_mandatory_exclusion_masks(ts_ms)
        for i, (iso_s, exp_win) in enumerate(cases):
            hit_wins = [w for w, m in masks.items() if bool(m[i])]
            if exp_win is None:
                self.assertEqual(hit_wins, [], f"{iso_s} should NOT be excluded, got {hit_wins}")
            else:
                self.assertEqual(hit_wins, [exp_win], f"{iso_s} expected [{exp_win}], got {hit_wins}")

    # =========================================================================
    # (5) Non-Overlapping Cooldown (>= 360,000 ms) & Population Conservation
    # =========================================================================
    def test_05_non_overlapping_cooldown_and_population_conservation(self) -> None:
        # Place qualifying signals on consecutive bars 40..47 (8 consecutive qualifying bars)
        # Expected: bar 40 accepted, bars 41..45 skipped by 5-bar cooldown, bar 46 accepted, bar 47 skipped!
        m1_df, tk_ts, tk_bid, tk_ask = _make_synthetic_market_for_signals(
            start_utc="2019-03-04T04:00:00Z",
            n_bars=70,
            signal_bars=[40, 41, 42, 43, 44, 45, 46, 47],
            pip_size=0.01,
        )
        agg = aggregate_ticks_to_m1_features(tk_ts, tk_bid, tk_ask, pip_size=0.01)
        ledger_df, prof = compute_causal_features_and_ledger(m1_df, agg, symbol="AUDJPY", pip_size=0.01)

        # Verify cooldown spacing >= 360,000 ms
        self.assertGreaterEqual(len(ledger_df), 2)
        entry_diffs = np.diff(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64))
        self.assertTrue(bool(np.all(entry_diffs >= COOLDOWN_MS)))
        # Exact bar 40 and bar 46 accepted
        bar40_ms = int(m1_df.loc[40, "timestamp_ms"])
        bar46_ms = int(m1_df.loc[46, "timestamp_ms"])
        self.assertEqual(int(ledger_df.loc[0, "bar_t_ms"]), bar40_ms)
        self.assertEqual(int(ledger_df.loc[1, "bar_t_ms"]), bar46_ms)
        self.assertEqual(int(ledger_df.loc[1, "entry_ts_ms"] - ledger_df.loc[0, "entry_ts_ms"]), 360_000)

        # Verify exact population conservation law
        pf = prof["population_flow"]
        self.assertTrue(pf["conservation_verified"])
        self.assertEqual(pf["total_m1_bars"], 70)
        self.assertEqual(
            pf["total_m1_bars"] - pf["excluded_history_or_continuity_total"],
            pf["history_and_continuity_ok"],
        )
        self.assertEqual(
            pf["history_and_continuity_ok"] - pf["excluded_mandatory_time_total"],
            pf["after_mandatory_time_exclusions"],
        )
        self.assertEqual(
            pf["after_mandatory_time_exclusions"] - pf["excluded_prefilter_total"],
            pf["prefilter_passed"],
        )
        self.assertEqual(
            pf["prefilter_passed"] - pf["excluded_cooldown"],
            pf["final_accepted_signals"],
        )
        self.assertEqual(pf["final_accepted_signals"], len(ledger_df))
        self.assertEqual(
            pf["continuity_pass_6m_true"] + pf["continuity_pass_6m_false"],
            pf["final_accepted_signals"],
        )
        self.assertEqual(
            sum(prof["plateau_64_cells"]["all_accepted"]["cell_counts"].values()),
            pf["final_accepted_signals"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
