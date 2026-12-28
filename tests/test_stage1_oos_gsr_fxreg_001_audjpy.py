"""
tests/test_stage1_oos_gsr_fxreg_001_audjpy.py

5 mandatory falsification unit tests for GSR-2027W05 Stage 1 (Pure Label-Free One-Shot OOS)
AUDJPY-only profiler:
  1. test_1_w04_2021_is_parity_exact_match
  2. test_2_zero_lookahead_future_corruption_bit_identical
  3. test_3_pure_label_free_22_forbidden_columns_fail_closed
  4. test_4_strict_audjpy_only_and_2021_warmup_exclusion_fail_closed
  5. test_5_population_conservation_dst_and_covariate_shift_schema
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w04.stage1_profile_gsr_fxreg_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    LEDGER_COLUMNS,
    assert_label_free_columns,
    compute_session_schedule_for_london_date,
)
from research.gsr_2027w05.stage1_profile_oos_gsr_fxreg_001_audjpy import (
    AUDJPY_PIP_SIZE,
    AUTHORIZED_SYMBOL,
    build_audjpy_stage1_ledger,
    compute_is_vs_oos_covariate_shift,
    stream_csv_to_oos_parquet_yearly,
    validate_audjpy_only_symbol,
    verify_w04_2021_is_parity,
)


def _make_synthetic_audjpy_warmup_and_oos(
    start_utc: datetime = datetime(2021, 11, 20, 0, 0, tzinfo=timezone.utc),
    n_days: int = 55,
) -> Tuple[pd.DataFrame, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]]:
    """
    Build deterministic synthetic M1 & pre-signal ticks spanning late 2021 (causal warmup)
    into early 2022 (OOS), with clean Asia range and London M30 upward breakout on 2022 weekdays.
    """
    rows = []
    tick_rows_by_year: Dict[int, list] = {2021: [], 2022: []}
    base_px = 82.00

    for day_idx in range(n_days):
        cur_dt = start_utc + timedelta(days=day_idx)
        if cur_dt.weekday() >= 5:
            continue
        # Gentle upward H4 drift + expanding H1 range in 2022
        day_base = base_px + 0.04 * day_idx
        is_2022 = cur_dt.year >= 2022
        bar_amp = 0.06 if is_2022 else 0.03

        for m in range(24 * 60):
            ts_dt = cur_dt + timedelta(minutes=m)
            ts_ms = int(round(ts_dt.timestamp() * 1000))
            hour = ts_dt.hour
            minute = ts_dt.minute

            # Tight Asia range [02:00, 08:00 UTC), clean breakout above Asia high during 08:00..08:29 UTC
            if 2 <= hour < 8:
                o = day_base + 0.01 * np.sin(m / 30.0)
                h = o + 0.02
                l = o - 0.02
                c = o + 0.005
            elif hour == 8 and minute < 30:
                # Breakout upward above Asia high
                o = day_base + 0.05 + 0.01 * minute
                h = o + bar_amp
                l = o - 0.01
                c = o + 0.015
            else:
                o = day_base + 0.02 * np.cos(m / 45.0)
                h = o + bar_amp
                l = o - bar_amp
                c = o + 0.005 * (1.0 if (m % 2 == 0) else -1.0)

            rows.append((ts_ms, float(o), float(h), float(l), float(c)))

            # Add pre-signal ticks in [08:29, 08:30) UTC for every weekday
            if hour == 8 and minute == 29:
                yr = ts_dt.year
                for sec in (5, 25, 45):
                    t_ms = ts_ms + sec * 1000
                    bid = float(c)
                    ask = float(c + 0.006)  # 0.6 pip spread
                    tick_rows_by_year.setdefault(yr, []).append((t_ms, bid, ask))

    m1_df = pd.DataFrame(rows, columns=["timestamp_ms", "open", "high", "low", "close"])
    ticks_by_year: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    for yr, tlist in tick_rows_by_year.items():
        if tlist:
            arr_ts = np.array([x[0] for x in tlist], dtype=np.int64)
            arr_b = np.array([x[1] for x in tlist], dtype=np.float64)
            arr_a = np.array([x[2] for x in tlist], dtype=np.float64)
            ticks_by_year[yr] = (arr_ts, arr_b, arr_a)
        else:
            ticks_by_year[yr] = (
                np.array([], dtype=np.int64),
                np.array([], dtype=np.float64),
                np.array([], dtype=np.float64),
            )
    return m1_df, ticks_by_year


class TestStage1OosGsrFxreg001Audjpy(unittest.TestCase):
    def test_1_w04_2021_is_parity_exact_match(self) -> None:
        """
        (1) Verify W05 engine reproduces W04 frozen 2021 IS AUDJPY opportunity ledger
        row-for-row and column-for-column across all 67 columns with float diff <= 1e-12.
        """
        res = verify_w04_2021_is_parity(tol=1e-12)
        self.assertTrue(res["passed"])
        self.assertGreaterEqual(res["rows_compared"], 150)
        self.assertEqual(res["columns_compared"], len(LEDGER_COLUMNS))
        self.assertLessEqual(res["max_abs_float_diff"], 1e-12)

    def test_2_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (2) Corrupting ALL M1 OHLC and Tick Bid/Ask at >= first OOS entry_ts_ms to extreme
        values must produce a 100% bit-identical first OOS row across all 67 columns.
        """
        m1_df, ticks_by_year = _make_synthetic_audjpy_warmup_and_oos()
        orig_df, _ = build_audjpy_stage1_ledger(
            m1_df, ticks_by_year, symbol=AUTHORIZED_SYMBOL, eval_start_ts_ms=OOS_START_MS
        )
        self.assertGreater(len(orig_df), 0)
        first_entry = int(orig_df.iloc[0]["entry_ts_ms"])

        m1_corrupt = m1_df.copy()
        fut_mask = m1_corrupt["timestamp_ms"] >= first_entry
        self.assertTrue(bool(fut_mask.any()))
        m1_corrupt.loc[fut_mask, ["open", "high", "low", "close"]] = 999_999.0

        ticks_corrupt = {}
        for yr, (t_ts, t_b, t_a) in ticks_by_year.items():
            b2 = t_b.copy()
            a2 = t_a.copy()
            f_tk = t_ts >= first_entry
            b2[f_tk] = 1.0
            a2[f_tk] = 999_999.0
            ticks_corrupt[yr] = (t_ts, b2, a2)

        corrupt_df, _ = build_audjpy_stage1_ledger(
            m1_corrupt, ticks_corrupt, symbol=AUTHORIZED_SYMBOL, eval_start_ts_ms=OOS_START_MS
        )
        self.assertGreater(len(corrupt_df), 0)
        row_orig = orig_df.iloc[0]
        row_corr = corrupt_df.iloc[0]
        for col in LEDGER_COLUMNS:
            v1, v2 = row_orig[col], row_corr[col]
            if isinstance(v1, (float, np.floating)):
                self.assertEqual(float(v1), float(v2), f"Lookahead leak in float col {col}")
            else:
                self.assertEqual(v1, v2, f"Lookahead leak in col {col}")

    def test_3_pure_label_free_22_forbidden_columns_fail_closed(self) -> None:
        """
        (3) Verify LEDGER_COLUMNS has zero overlap with all 22 FORBIDDEN_STAGE1_COLUMNS,
        and injecting ANY forbidden column raises RuntimeError immediately.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        assert_label_free_columns(LEDGER_COLUMNS, context="clean_test")
        for forbidden_col in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(list(LEDGER_COLUMNS) + [forbidden_col], context="poison_test")

    def test_4_strict_audjpy_only_and_2021_warmup_exclusion_fail_closed(self) -> None:
        """
        (4) Verify USDJPY/EURUSD raise ValueError immediately, and 2021 warmup history
        feeds 2022-01 causal indicators while emitting ZERO 2021 rows in the OOS ledger.
        """
        for bad_sym in ("USDJPY", "EURUSD", "GBPUSD", ""):
            with self.assertRaises(ValueError):
                validate_audjpy_only_symbol(bad_sym)

        m1_df, ticks_by_year = _make_synthetic_audjpy_warmup_and_oos()
        with self.assertRaises(ValueError):
            build_audjpy_stage1_ledger(m1_df, ticks_by_year, symbol="USDJPY", eval_start_ts_ms=OOS_START_MS)

        oos_df, prof = build_audjpy_stage1_ledger(
            m1_df, ticks_by_year, symbol=AUTHORIZED_SYMBOL, eval_start_ts_ms=OOS_START_MS
        )
        self.assertGreater(len(oos_df), 0)
        self.assertEqual(prof["warmup_2021_rows_in_ledger"], 0)
        self.assertEqual(int((oos_df["year_utc"] <= 2021).sum()), 0)
        self.assertGreaterEqual(int(oos_df["entry_ts_ms"].min()), OOS_START_MS)
        # First 2022 weekday (2022-01-03) succeeded thanks to 2021-12 causal warmup
        self.assertEqual(str(oos_df.iloc[0]["london_date"]), "2022-01-03")

    def test_5_population_conservation_dst_and_covariate_shift_schema(self) -> None:
        """
        (5) Verify population conservation, London/NY DST schedule (incl. mismatch week),
        OOS CSV->Parquet streaming bit-exact & monotonic reversal fail-closed, and
        IS-vs-OOS Label-Free covariate shift schema.
        """
        m1_df, ticks_by_year = _make_synthetic_audjpy_warmup_and_oos()
        oos_df, prof = build_audjpy_stage1_ledger(
            m1_df, ticks_by_year, symbol=AUTHORIZED_SYMBOL, eval_start_ts_ms=OOS_START_MS
        )
        pf = prof["population_flow"]
        self.assertTrue(pf["conservation_verified"])
        self.assertEqual(pf["final_accepted"] + pf["excluded_total"], pf["total_weekday_sessions"])

        # DST checks: winter, US/UK mismatch week (March 2022), summer
        s_winter = compute_session_schedule_for_london_date(date(2022, 1, 10))
        s_mismatch = compute_session_schedule_for_london_date(date(2022, 3, 16))
        s_summer = compute_session_schedule_for_london_date(date(2022, 7, 11))
        self.assertFalse(s_winter["is_london_dst"])
        self.assertFalse(s_winter["is_dst_mismatch_week"])
        self.assertFalse(s_mismatch["is_london_dst"])
        self.assertTrue(s_mismatch["is_ny_dst"])
        self.assertTrue(s_mismatch["is_dst_mismatch_week"])
        self.assertTrue(s_summer["is_london_dst"])
        self.assertFalse(s_summer["is_dst_mismatch_week"])

        # Covariate shift schema check (strictly Label-Free)
        cov = compute_is_vs_oos_covariate_shift(
            is_audjpy_df=oos_df, oos_audjpy_df=oos_df, is_span_years=1.0, oos_span_years=1.0
        )
        self.assertIn("excess_sl_gt_45p_comparison", cov)
        self.assertIn("BASE_CORE", cov["cohorts"])
        self.assertIn("PRIMARY_PASS", cov["cohorts"])

        # OOS CSV->Parquet bit-exact & monotonic reversal fail-closed check
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            csv_ok = td_p / "audjpy_m1.csv"
            csv_ok.write_text(
                "2021.12.31,23:59,83.100,83.120,83.090,83.110,10\n"
                "2022.01.03,00:00,83.110,83.150,83.100,83.140,12\n"
                "2022.01.03,00:01,83.140,83.160,83.130,83.155,15\n",
                encoding="utf-8",
            )
            res_ok = stream_csv_to_oos_parquet_yearly(
                csv_path=csv_ok,
                data_type="raw_m1",
                output_root=td_p / "pq_out",
                symbol=AUTHORIZED_SYMBOL,
                sample_verify_per_year=2,
            )
            self.assertEqual(res_ok["pre_oos_rows_skipped"], 1)
            self.assertEqual(res_ok["oos_rows_written"], 2)
            self.assertTrue(res_ok["files"][0]["bit_exact_passed"])

            csv_rev = td_p / "audjpy_m1_rev.csv"
            csv_rev.write_text(
                "2022.01.03,00:05,83.110,83.150,83.100,83.140,12\n"
                "2022.01.03,00:01,83.140,83.160,83.130,83.155,15\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                stream_csv_to_oos_parquet_yearly(
                    csv_path=csv_rev,
                    data_type="raw_m1",
                    output_root=td_p / "pq_out_rev",
                    symbol=AUTHORIZED_SYMBOL,
                )


if __name__ == "__main__":
    unittest.main()
