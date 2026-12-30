#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for GSR-2027W09 Stage 1 (XAUUSD IS Parquet builder, US 10Y Real Yield macro fetcher,
and Pure Label-Free XAUUSD profiler).
Order: GSR-2027W09-S1-XAUUSD-001 (5 mandatory falsification unit tests).
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w08.fetch_is_macro_gsr_2027w08 import available_at_utc_for_daily_obs
from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import FORBIDDEN_STAGE1_COLUMNS
from research.gsr_2027w09.build_xauusd_is_parquet_cache import build_xauusd_is_parquet_cache
from research.gsr_2027w09.fetch_is_real_yield_gsr_2027w09 import (
    parse_fred_dfii10_csv,
    parse_us_treasury_real_10y_csvs,
)
from research.gsr_2027w09.stage1_profile_gsr_xauusd_001 import (
    assert_label_free_columns,
    assert_strict_is_ts,
    build_ny_close_d1_from_m1_df,
    build_xauusd_stage1_ledger_from_dataframes,
    causal_join_macro_to_d1,
    compute_gold_cfd_50k_economics,
    prepare_w09_causal_macro_tables,
)


def _make_synthetic_m1_for_weekdays(
    start_d: date,
    n_weekdays: int,
    *,
    base_price: float,
    step_per_day: float = 1.0,
    bars_per_day: int = 620,
) -> pd.DataFrame:
    """Create synthetic IS M1 bars for n_weekdays Mon..Fri with >= 600 bars inside each NY session."""
    rows: List[Tuple[int, float, float, float, float]] = []
    cur = start_d
    made = 0
    while made < n_weekdays:
        if cur.weekday() < 5:
            # Place bars from 01:00 UTC to 11:20 UTC on weekday cur (safely inside NY session for cur)
            t0 = int(round(datetime(cur.year, cur.month, cur.day, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            p = base_price + step_per_day * made
            hi = p + 12.0
            lo = p - 6.0
            for k in range(bars_per_day):
                ts = t0 + k * 60_000
                o = p
                h = hi if k == 10 else p + 0.5
                l = lo if k == 20 else p - 0.5
                c = p + (0.2 if k == bars_per_day - 1 else 0.0)
                rows.append((ts, o, h, l, c))
            made += 1
        cur += timedelta(days=1)
    return pd.DataFrame(rows, columns=["timestamp_ms", "open", "high", "low", "close"])


def _make_synthetic_macro_long(start_d: date, end_d: date) -> pd.DataFrame:
    """Create synthetic daily 4-series W09 macro table strictly inside IS (< 2022-01-01)."""
    dates: List[date] = []
    cur = start_d
    while cur <= end_d:
        if cur.weekday() < 5:
            dates.append(cur)
        cur += timedelta(days=1)

    recs: List[Dict[str, object]] = []
    for i, d_obj in enumerate(dates):
        avail_utc, avail_ms = available_at_utc_for_daily_obs(d_obj)
        # Falling 10Y real yield from +0.80% down to +0.20% (-0.01% per day -> -20 bps over 20d)
        r10_real = 0.80 - 0.008 * i
        r2_nom = 1.50
        # Inject VIX spike on indices 190..195 (Mar 2015) and SP500 drop on indices 215..219 (Apr 2015)
        vix = 16.0 + 0.05 * (i % 5)
        if 190 <= i <= 195:
            vix = 28.0 + (i - 190) * 1.5
        sp5 = 3000.0 + 2.0 * i
        if 215 <= i <= 219:
            sp5 = sp5 * 0.96  # -4% 5d shock while VIX stays calm -> hits SP500_ONLY_OUTSIDE_VIX_GRID!

        for scol, val in (
            ("r_usd_10y_real_pct", r10_real),
            ("r_usd_2y_pct", r2_nom),
            ("vix_close", vix),
            ("sp500_close", sp5),
        ):
            recs.append(
                {
                    "series_col": scol,
                    "obs_date": d_obj.isoformat(),
                    "value": float(val),
                    "available_at_utc": avail_utc,
                    "available_at_ts_ms": int(avail_ms),
                }
            )
    return pd.DataFrame(recs)


class TestStage1GsrXauusd001(unittest.TestCase):
    def test_1_xauusd_builder_4stage_oos_poison_never_parsed_and_cr02_dedup(self) -> None:
        """
        (1) Verify XAUUSD IS Parquet builder stops at 2022-01-01 timestamp prefix without parsing
        non-numeric OOS poison prices, preserves genuine intra-file identical ticks, removes ONLY
        cross-file overlap duplicates (CR-02), and outputs flat XAUUSD_{raw_m1,ticks}_{year}.parquet.
        """
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            m1_csv = root / "xau_m1.csv"
            tk1_csv = root / "xau_tk1.csv"
            tk2_csv = root / "xau_tk2.csv"
            out_dir = root / "parquet_is_xauusd"
            man_path = root / "xauusd_manifest.json"

            m1_csv.write_bytes(
                (
                    "2014.12.31,23:59,1180.0,1181.0,1179.0,1180.5,10\n"
                    "2015.01.02,00:00,1184.10,1185.00,1183.50,1184.50,25\n"
                    "2015.01.02,00:01,1184.50,1185.20,1184.00,1185.00,30\n"
                    "2022.01.01,00:00,POISON_OOS_OPEN,POISON_H,POISON_L,POISON_C,POISON_V\n"
                ).encode("utf-8")
            )
            # Tick part 1: pre-IS + 2 genuine intra-file identical ticks + boundary tick
            tk1_csv.write_bytes(
                (
                    "DateTime,Bid,Ask,Volume\n"
                    "20141231 23:59:59.000,1180.00,1180.50,1.0\n"
                    "20150102 00:00:01.000,1184.10,1184.60,1.0\n"
                    "20150102 00:00:01.000,1184.10,1184.60,1.0\n"
                    "20150102 00:00:02.000,1184.20,1184.70,2.0\n"
                ).encode("utf-8")
            )
            # Tick part 2: cross-file overlap of 00:00:02.000 + new tick + OOS poison price
            tk2_csv.write_bytes(
                (
                    "DateTime,Bid,Ask,Volume\n"
                    "20150102 00:00:02.000,1184.20,1184.70,2.0\n"
                    "20150102 00:00:03.000,1184.30,1184.80,3.0\n"
                    "20220101 00:00:00.000,POISON_BID,POISON_ASK,POISON_VOL\n"
                ).encode("utf-8")
            )

            man = build_xauusd_is_parquet_cache(
                raw_m1_files=[str(m1_csv)],
                raw_tick_files=[str(tk1_csv), str(tk2_csv)],
                output_dir=out_dir,
                manifest_path=man_path,
                require_all_14_years=False,
                sample_verify_per_year=5,
            )

            oos_p = man["audit_proofs"]["oos_4stage_proof"]
            self.assertEqual(oos_p["oos_price_parse_attempted_count"], 0)
            self.assertEqual(oos_p["oos_rows_aggregated"], 0)
            self.assertTrue(oos_p["stopped_at_oos_boundary"])
            self.assertGreaterEqual(oos_p["oos_boundary_timestamp_lines_seen"], 2)
            self.assertTrue(man["audit_proofs"]["strict_monotonic_is_prefix_verified"])

            tk_ds = man["datasets"]["ticks"]
            self.assertEqual(tk_ds["cross_file_overlap_dedup_removed"], 1)
            self.assertEqual(tk_ds["intra_file_identical_ticks_preserved"], 1)
            self.assertEqual(tk_ds["final_rows"], 4)  # 2 identical + 1 overlap kept once + 1 new
            self.assertTrue((out_dir / "XAUUSD_raw_m1_2015.parquet").is_file())
            self.assertTrue((out_dir / "XAUUSD_ticks_2015.parquet").is_file())

    def test_2_zero_lookahead_xauusd_price_and_real_yield_macro_corruption_bit_identical(self) -> None:
        """
        (2) Corrupting ALL XAUUSD M1 bars, USDJPY M1 bars, and ALL 4 macro series strictly after
        a cutoff signal date d* must produce 100% bit-identical Stage 1 ledger features on rows <= d*.
        """
        xau_m1 = _make_synthetic_m1_for_weekdays(date(2015, 1, 2), 90, base_price=1200.0, step_per_day=1.5)
        jpy_m1 = _make_synthetic_m1_for_weekdays(date(2015, 1, 2), 90, base_price=118.0, step_per_day=0.05)
        macro_df = _make_synthetic_macro_long(date(2014, 7, 1), date(2015, 6, 30))

        d1_tmp, _, _ = build_ny_close_d1_from_m1_df(xau_m1)
        n_d1 = len(d1_tmp)
        sp_override = (np.full(n_d1, 0.35, dtype=np.float64), np.full(n_d1, 12, dtype=np.int64))

        clean_ledger, _ = build_xauusd_stage1_ledger_from_dataframes(
            xau_m1, jpy_m1, macro_df, pre_entry_spread_usd_override=sp_override
        )
        cutoff_date_str = str(clean_ledger["signal_d1_date"].iloc[30])
        cutoff_dt = date.fromisoformat(cutoff_date_str)
        cutoff_ms = int(round(datetime(cutoff_dt.year, cutoff_dt.month, cutoff_dt.day, 22, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))

        # Corrupt all XAUUSD M1, USDJPY M1, and all 4 macro series strictly AFTER cutoff_ms
        xau_corrupt = xau_m1.copy()
        m_x = xau_corrupt["timestamp_ms"] > cutoff_ms
        xau_corrupt.loc[m_x, ["open", "high", "low", "close"]] = 99999.0

        jpy_corrupt = jpy_m1.copy()
        m_j = jpy_corrupt["timestamp_ms"] > cutoff_ms
        jpy_corrupt.loc[m_j, ["open", "high", "low", "close"]] = 888.0

        macro_corrupt = macro_df.copy()
        m_m = macro_corrupt["available_at_ts_ms"] > cutoff_ms
        macro_corrupt.loc[m_m, "value"] = 777.0

        corrupt_ledger, _ = build_xauusd_stage1_ledger_from_dataframes(
            xau_corrupt, jpy_corrupt, macro_corrupt, pre_entry_spread_usd_override=sp_override
        )

        c_pre = clean_ledger[clean_ledger["signal_d1_date"] <= cutoff_date_str].reset_index(drop=True)
        k_pre = corrupt_ledger[corrupt_ledger["signal_d1_date"] <= cutoff_date_str].reset_index(drop=True)
        self.assertGreater(len(c_pre), 10)
        pd.testing.assert_frame_equal(c_pre, k_pre, check_exact=True)

    def test_3_pure_label_free_22_forbidden_columns_and_oos_fail_closed(self) -> None:
        """
        (3) Verify all 22 forbidden outcome columns raise RuntimeError and any OOS timestamp
        (>= 1640995200000) in price or macro data fails closed with RuntimeError.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        for bad_col in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(["signal_d1_date", "planned_sl_usd", bad_col])

        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS], dtype=np.int64), context="test_oos")

        bad_m1 = pd.DataFrame(
            [{"timestamp_ms": OOS_START_MS, "open": 1800.0, "high": 1801.0, "low": 1799.0, "close": 1800.5}]
        )
        with self.assertRaises(RuntimeError):
            build_ny_close_d1_from_m1_df(bad_m1)

        bad_macro = _make_synthetic_macro_long(date(2014, 7, 1), date(2015, 3, 1))
        bad_macro.loc[len(bad_macro)] = {
            "series_col": "r_usd_10y_real_pct",
            "obs_date": "2022-01-03",
            "value": -1.0,
            "available_at_utc": "2022-01-03T22:00:00Z",
            "available_at_ts_ms": OOS_START_MS + 86_400_000,
        }
        with self.assertRaises(RuntimeError):
            prepare_w09_causal_macro_tables(bad_macro)

    def test_4_real_yield_publication_lag_no_bfill_and_20d_chg_hand_reconciled(self) -> None:
        """
        (4) Verify Treasury & FRED DFII10 parsers discard >=2022 rows, exact hand-reconciled 20d
        real-yield change in bps, strict backward publication lag (zero bfill), and >5wd staleness cutoff.
        """
        # Build synthetic Treasury CSV covering 2014-07-01..2021-12-31 + 2022 OOS row
        ust_lines = ["Date,5 YR,7 YR,10 YR,20 YR,30 YR"]
        fred_lines = ["observation_date,DFII10"]
        cur = date(2014, 7, 1)
        idx = 0
        while cur <= date(2022, 1, 5):
            if cur.weekday() < 5:
                v = 0.50 + 0.0001 * idx
                ust_lines.append(f"{cur.strftime('%m/%d/%Y')},0.1,0.3,{v:.4f},0.8,1.0")
                fred_lines.append(f"{cur.isoformat()},{v:.4f}")
                idx += 1
            cur += timedelta(days=1)

        df_ust, st_ust = parse_us_treasury_real_10y_csvs({2021: ("\n".join(ust_lines)).encode("utf-8")})
        self.assertEqual(st_ust["oos_macro_rows_saved"], 0)
        self.assertGreaterEqual(st_ust["oos_rows_discarded_ge_2022"], 3)
        self.assertEqual(int((df_ust["obs_date"] >= "2022-01-01").sum()), 0)

        df_fred, st_fred = parse_fred_dfii10_csv(("\n".join(fred_lines)).encode("utf-8"))
        self.assertEqual(st_fred["oos_macro_rows_saved"], 0)
        self.assertGreaterEqual(st_fred["oos_rows_discarded_ge_2022"], 3)

        # Verify hand-reconciled 20d change & zero bfill / >5wd staleness rejection
        macro_df = _make_synthetic_macro_long(date(2015, 1, 2), date(2015, 4, 30))
        # Remove observations between 2015-03-10 and 2015-03-25 (> 5 weekdays gap!)
        gap_mask = (macro_df["series_col"] == "r_usd_10y_real_pct") & (macro_df["obs_date"] >= "2015-03-10") & (macro_df["obs_date"] <= "2015-03-25")
        macro_gapped = macro_df[~gap_mask].reset_index(drop=True)

        prep = prepare_w09_causal_macro_tables(macro_gapped)
        r10 = prep["r_usd_10y_real_pct"]
        # Hand-check k=20: (val[20] - val[0]) * 100.0
        expected_chg = (float(r10["value"].iloc[20]) - float(r10["value"].iloc[0])) * 100.0
        self.assertAlmostEqual(float(r10["r_usd_10y_real_chg_20d_bps"].iloc[20]), expected_chg, places=10)

        # Join onto D1 starting 2014-12-29 (before macro start -> must NOT bfill!)
        xau_m1 = _make_synthetic_m1_for_weekdays(date(2015, 1, 2), 65, base_price=1200.0)
        d1_df, _, _ = build_ny_close_d1_from_m1_df(xau_m1)
        # Drop first 5 days of macro so early D1 rows have no backward observation
        macro_late = macro_gapped[macro_gapped["obs_date"] >= "2015-01-12"].reset_index(drop=True)
        prep_late = prepare_w09_causal_macro_tables(macro_late)
        joined = causal_join_macro_to_d1(d1_df, prep_late, max_stale_weekdays=5)

        # Row 0 (2015-01-02) must NOT be backfilled from 2015-01-12
        self.assertFalse(bool(joined["macro_causal_valid"].iloc[0]))
        self.assertTrue(np.isnan(float(joined["r_usd_10y_real_pct"].iloc[0])))
        # Gap day 2015-03-24 (> 5 weekdays since 2015-03-09) must be flagged macro_causal_valid=False
        gap_row = joined[joined["signal_d1_date"] == date(2015, 3, 24)]
        self.assertEqual(len(gap_row), 1)
        self.assertFalse(bool(gap_row["macro_causal_valid"].iloc[0]))
        self.assertGreater(int(gap_row["macro_stale_weekdays_max"].iloc[0]), 5)

    def test_5_population_conservation_9cell_sp500_and_50k_20x_cfd_1oz_economics(self) -> None:
        """
        (5) Verify 100% population conservation, Track A 9-cell & Track B 9-cell+SP500 conservation,
        and exact hand-reconciled 50k JPY 20x/25x 1oz margin, 1R JPY risk, and 3-scenario funding drag.
        """
        xau_m1 = _make_synthetic_m1_for_weekdays(date(2015, 1, 2), 140, base_price=1500.0, step_per_day=1.2)
        jpy_m1 = _make_synthetic_m1_for_weekdays(date(2015, 1, 2), 140, base_price=110.0, step_per_day=0.0)
        macro_df = _make_synthetic_macro_long(date(2014, 7, 1), date(2015, 9, 30))

        d1_tmp, _, _ = build_ny_close_d1_from_m1_df(xau_m1)
        n_d1 = len(d1_tmp)
        sp_override = (np.full(n_d1, 0.40, dtype=np.float64), np.full(n_d1, 15, dtype=np.int64))

        ledger, prof = build_xauusd_stage1_ledger_from_dataframes(
            xau_m1, jpy_m1, macro_df, pre_entry_spread_usd_override=sp_override
        )
        cons = prof["population_conservation"]
        self.assertEqual(
            cons["excl_warmup_d_lt_20"]
            + cons["excl_is_end_10d_cap"]
            + cons["excl_tick_60s_missing"]
            + cons["excl_macro_stale_or_missing"]
            + cons["excl_usdjpy_causal_missing"]
            + cons["common_baseline_rows"],
            cons["valid_d1_bars"],
        )

        # Verify Track A 9-cell & Track B 9-cell + SP500 conservation
        ta_sum = sum(v["core"] for v in prof["grid_9cell_track_a"].values())
        self.assertEqual(ta_sum, prof["tracks_summary"]["track_a"]["core_pass"])
        self.assertGreater(ta_sum, 0)

        tb_sum = sum(v["core"] for v in prof["grid_9cell_plus_sp500_track_b"].values())
        self.assertEqual(tb_sum, prof["tracks_summary"]["track_b"]["core_pass"])
        self.assertGreater(prof["grid_9cell_plus_sp500_track_b"]["SP500_ONLY_OUTSIDE_VIX_GRID"]["core"], 0)

        # Hand-reconcile 50k JPY 20x/25x 1oz economics & 3-scenario funding on row 0
        r0 = ledger.iloc[0]
        exp_notional = float(r0["d1_close"]) * float(r0["usdjpy_close_causal"])
        self.assertAlmostEqual(float(r0["notional_jpy_1oz"]), exp_notional, places=6)
        self.assertAlmostEqual(float(r0["margin_20x_jpy_1oz"]), exp_notional / 20.0, places=6)
        self.assertAlmostEqual(float(r0["margin_25x_jpy_1oz"]), exp_notional / 25.0, places=6)
        self.assertAlmostEqual(float(r0["sl_risk_jpy_1oz"]), float(r0["planned_sl_usd"]) * float(r0["usdjpy_close_causal"]), places=6)
        self.assertAlmostEqual(float(r0["sl_risk_pct_50k"]), 100.0 * float(r0["sl_risk_jpy_1oz"]) / 50000.0, places=6)

        exp_fund_150_14d = float(r0["d1_close"]) * ((float(r0["r_usd_2y_pct"]) + 1.50) / 100.0) * (14.0 / 365.0)
        self.assertAlmostEqual(float(r0["funding_usd_14d_150bp"]), exp_fund_150_14d, places=8)
        self.assertAlmostEqual(float(r0["funding_pct_r_14d_150bp"]), 100.0 * exp_fund_150_14d / float(r0["planned_sl_usd"]), places=8)

        ec = compute_gold_cfd_50k_economics(ledger)
        self.assertEqual(ec["n"], len(ledger))
        self.assertGreater(ec["mmr_20x_pct_at_50k_1pos_min"], 100.0)


if __name__ == "__main__":
    unittest.main()
