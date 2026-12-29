#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_fxcarry_001.py

5 required counterexample unit tests for GSR-2027W08 Stage 1 (GSR-FXCARRY-001):
  1. test_1_zero_lookahead_macro_and_price_corruption_bit_identical
  2. test_2_pure_label_free_22_forbidden_columns_fail_closed
  3. test_3_oos_contamination_fail_closed_price_and_macro
  4. test_4_publication_lag_causality_no_bfill_and_carry_diff_hand_reconciled
  5. test_5_population_conservation_nonoverlap_cooldown_and_50k_25x_margin
"""

from __future__ import annotations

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
from research.gsr_2027w08.fetch_is_macro_gsr_2027w08 import (
    available_at_utc_for_daily_obs,
    parse_cboe_vix_csv,
)
from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    LEDGER_COLUMNS,
    MACRO_SERIES_SPECS,
    PIP_SIZES_W08,
    add_weekdays,
    assert_label_free_columns,
    build_ny_close_d1_bars,
    build_symbol_stage1_ledger,
    causal_asof_join_macro,
    compute_carry_economics_label_free,
    compute_peak_concurrent_margin,
    prepare_causal_macro_tables,
    summarize_stage1_ledger,
)


def _generate_synthetic_weekdays(start_d: date, n_weekdays: int) -> List[date]:
    days: List[date] = []
    cur = start_d
    while len(days) < n_weekdays:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _make_synthetic_m1_for_days(
    days: List[date],
    *,
    base_price: float = 85.0,
    daily_range: float = 0.80,
    bars_per_day: int = 620,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Build valid NY-Close M1 bars inside [00:00 UTC, 00:00 + bars_per_day min) for each weekday D."""
    ts_list: List[np.ndarray] = []
    o_list: List[np.ndarray] = []
    h_list: List[np.ndarray] = []
    l_list: List[np.ndarray] = []
    c_list: List[np.ndarray] = []

    for idx, d_obj in enumerate(days):
        # 00:00 UTC on weekday D is 19:00/20:00 NY on D-1 -> squarely inside NY trading day D [17:00 NY D-1, 17:00 NY D)
        t0 = int(round(datetime(d_obj.year, d_obj.month, d_obj.day, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
        ts_day = t0 + np.arange(bars_per_day, dtype=np.int64) * 60_000
        px = base_price + 0.05 * math.sin(idx * 0.2) + 0.01 * idx
        o_day = np.full(bars_per_day, px, dtype=np.float64)
        h_day = np.full(bars_per_day, px + 0.5 * daily_range, dtype=np.float64)
        l_day = np.full(bars_per_day, px - 0.5 * daily_range, dtype=np.float64)
        c_day = np.full(bars_per_day, px + 0.02, dtype=np.float64)
        ts_list.append(ts_day)
        o_list.append(o_day)
        h_list.append(h_day)
        l_list.append(l_day)
        c_list.append(c_day)

    return (
        np.concatenate(ts_list),
        np.concatenate(o_list),
        np.concatenate(h_list),
        np.concatenate(l_list),
        np.concatenate(c_list),
    )


def _make_synthetic_macro(
    start_d: date = date(2014, 7, 1),
    n_weekdays: int = 240,
    *,
    vix_spike_idx: int = 185,
    sp_crash_idx: int = 195,
) -> Dict[str, pd.DataFrame]:
    days = _generate_synthetic_weekdays(start_d, n_weekdays)
    avail_utc_list = []
    avail_ms_list = []
    for d_obj in days:
        u, ms = available_at_utc_for_daily_obs(d_obj)
        avail_utc_list.append(u)
        avail_ms_list.append(ms)

    idx_arr = np.arange(n_weekdays, dtype=np.float64)
    usd = 1.60 + 0.002 * idx_arr
    jpy = -0.10 + 0.0001 * np.sin(idx_arr)
    aud = 2.10 + 0.001 * np.cos(idx_arr)
    eur = -0.50 + 0.0002 * np.sin(idx_arr * 0.5)

    vix = 15.0 + 1.2 * np.sin(idx_arr * 0.3)
    if 0 <= vix_spike_idx < n_weekdays:
        vix[vix_spike_idx] = 28.0
    sp = 2100.0 + 0.5 * idx_arr
    if 5 <= sp_crash_idx < n_weekdays:
        sp[sp_crash_idx] = sp[sp_crash_idx - 5] * math.exp(-0.04)  # -4% 5d drop

    vals = {
        "r_usd_2y_pct": usd,
        "r_jpy_2y_pct": jpy,
        "r_aud_2y_pct": aud,
        "r_eur_2y_pct": eur,
        "vix_close": vix,
        "sp500_close": sp,
    }
    raw: Dict[str, pd.DataFrame] = {}
    for col, arr in vals.items():
        raw[col] = pd.DataFrame(
            {
                "obs_date": [d.isoformat() for d in days],
                "value": arr,
                "available_at_utc": avail_utc_list,
                "available_at_ts_ms": np.asarray(avail_ms_list, dtype=np.int64),
            }
        )
    return raw


def _make_spread_map(days: List[date], spread_pips: float = 0.8) -> Dict[int, Dict[str, float]]:
    out: Dict[int, Dict[str, float]] = {}
    for d_obj in days:
        ent_d = add_weekdays(d_obj, 1)
        ent_ms = int(round(datetime(ent_d.year, ent_d.month, ent_d.day, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
        out[ent_ms] = {
            "tick_count_60s": 25,
            "median_spread_60s_pips": float(spread_pips),
            "pre_signal_spread_pips": float(spread_pips),
        }
    return out


class TestStage1GsrFxcarry001(unittest.TestCase):
    def test_1_zero_lookahead_macro_and_price_corruption_bit_identical(self) -> None:
        """
        Modify ALL future price M1 bars AND ALL future macro observations strictly after cutoff_date,
        and verify every Stage 1 feature/signal row on or before cutoff_date is bit-for-bit identical.
        """
        fx_days = _generate_synthetic_weekdays(date(2015, 1, 5), 65)
        cutoff_idx = 40
        cutoff_date = fx_days[cutoff_idx]

        m1_ts, m1_o, m1_h, m1_l, m1_c = _make_synthetic_m1_for_days(fx_days, base_price=92.0, daily_range=0.80)
        uj_ts, uj_o, uj_h, uj_l, uj_c = _make_synthetic_m1_for_days(fx_days, base_price=118.0, daily_range=0.70)
        uj_d1, _ = build_ny_close_d1_bars(uj_ts, uj_o, uj_h, uj_l, uj_c)
        spread_map = _make_spread_map(fx_days, spread_pips=0.9)

        raw_macro_1 = _make_synthetic_macro(date(2014, 7, 1), 240)
        prep_macro_1 = prepare_causal_macro_tables(raw_macro_1)

        df_clean, _ = build_symbol_stage1_ledger(
            symbol="AUDJPY",
            m1_ts=m1_ts,
            m1_open=m1_o,
            m1_high=m1_h,
            m1_low=m1_l,
            m1_close=m1_c,
            pre_entry_spread_by_ts=spread_map,
            prepared_macro=prep_macro_1,
            usdjpy_close_lookup_df=uj_d1,
        )

        # Corrupt ALL future M1 prices strictly after cutoff_date
        cutoff_close_ms = int(
            round(datetime(cutoff_date.year, cutoff_date.month, cutoff_date.day, 23, 59, 0, tzinfo=timezone.utc).timestamp() * 1000)
        )
        m1_o_cor = m1_o.copy()
        m1_h_cor = m1_h.copy()
        m1_l_cor = m1_l.copy()
        m1_c_cor = m1_c.copy()
        fut_mask = m1_ts > cutoff_close_ms
        self.assertTrue(bool(np.any(fut_mask)))
        m1_o_cor[fut_mask] *= 1.50
        m1_h_cor[fut_mask] *= 1.80
        m1_l_cor[fut_mask] *= 0.60
        m1_c_cor[fut_mask] *= 1.40

        # Corrupt ALL future macro values strictly after cutoff_date
        raw_macro_2 = {k: v.copy() for k, v in raw_macro_1.items()}
        cut_iso = cutoff_date.isoformat()
        for col, mdf in raw_macro_2.items():
            fmask = mdf["obs_date"] > cut_iso
            self.assertTrue(bool(fmask.any()))
            if col == "vix_close":
                mdf.loc[fmask, "value"] = 79.5
            elif col == "sp500_close":
                mdf.loc[fmask, "value"] = 1200.0
            else:
                mdf.loc[fmask, "value"] = 9.99
        prep_macro_2 = prepare_causal_macro_tables(raw_macro_2)

        df_corrupt, _ = build_symbol_stage1_ledger(
            symbol="AUDJPY",
            m1_ts=m1_ts,
            m1_open=m1_o_cor,
            m1_high=m1_h_cor,
            m1_low=m1_l_cor,
            m1_close=m1_c_cor,
            pre_entry_spread_by_ts=spread_map,
            prepared_macro=prep_macro_2,
            usdjpy_close_lookup_df=uj_d1,
        )

        p1 = df_clean[df_clean["signal_d1_date"] <= cut_iso].reset_index(drop=True)
        p2 = df_corrupt[df_corrupt["signal_d1_date"] <= cut_iso].reset_index(drop=True)
        self.assertGreater(len(p1), 15)
        pd.testing.assert_frame_equal(p1, p2, check_exact=True)

    def test_2_pure_label_free_22_forbidden_columns_fail_closed(self) -> None:
        """
        Verify all 22 forbidden outcome/future-price columns are absent from LEDGER_COLUMNS
        and each one individually triggers RuntimeError via assert_label_free_columns.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        assert_label_free_columns(LEDGER_COLUMNS, context="unit_test_clean")
        for forbidden in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(list(LEDGER_COLUMNS) + [forbidden], context=f"probe_{forbidden}")

    def test_3_oos_contamination_fail_closed_price_and_macro(self) -> None:
        """
        Verify OOS contamination (>= 2022-01-01 / >= 1640995200000) triggers immediate RuntimeError
        on BOTH price arrays AND macro tables, and parser immediately discards >= 2022 rows.
        """
        # 3A: Price OOS timestamp blocked
        fx_days = _generate_synthetic_weekdays(date(2015, 1, 5), 25)
        m1_ts, m1_o, m1_h, m1_l, m1_c = _make_synthetic_m1_for_days(fx_days)
        uj_d1, _ = build_ny_close_d1_bars(m1_ts, m1_o, m1_h, m1_l, m1_c)
        prep_macro = prepare_causal_macro_tables(_make_synthetic_macro(date(2014, 7, 1), 200))

        m1_ts_oos = m1_ts.copy()
        m1_ts_oos[-1] = OOS_START_MS  # exact 2022-01-01T00:00:00Z
        with self.assertRaises(RuntimeError):
            build_symbol_stage1_ledger(
                symbol="USDJPY",
                m1_ts=m1_ts_oos,
                m1_open=m1_o,
                m1_high=m1_h,
                m1_low=m1_l,
                m1_close=m1_c,
                pre_entry_spread_by_ts=_make_spread_map(fx_days),
                prepared_macro=prep_macro,
                usdjpy_close_lookup_df=uj_d1,
            )

        # 3B: Macro OOS row blocked inside prepare_causal_macro_tables
        raw_macro_oos = _make_synthetic_macro(date(2014, 7, 1), 200)
        bad_row = pd.DataFrame(
            [
                {
                    "obs_date": "2022-01-03",
                    "value": 18.5,
                    "available_at_utc": "2022-01-03T22:00:00Z",
                    "available_at_ts_ms": int(OOS_START_MS + 2 * 86_400_000 + 22 * 3_600_000),
                }
            ]
        )
        raw_macro_oos["vix_close"] = pd.concat([raw_macro_oos["vix_close"], bad_row], ignore_index=True)
        with self.assertRaises(RuntimeError):
            prepare_causal_macro_tables(raw_macro_oos)

        # 3C: Fetch parser discards >= 2022-01-01 rows completely (oos_macro_rows_saved == 0)
        lines = ["DATE,OPEN,HIGH,LOW,CLOSE"]
        for d_obj in _generate_synthetic_weekdays(date(2014, 7, 1), 1960):
            if d_obj > date(2022, 1, 10):
                break
            lines.append(f"{d_obj.strftime('%m/%d/%Y')},15.0,16.0,14.0,15.5")
        df_parsed, st = parse_cboe_vix_csv("\n".join(lines).encode("utf-8"))
        self.assertEqual(st["oos_macro_rows_saved"], 0)
        self.assertGreater(st["oos_rows_discarded_ge_2022"], 0)
        self.assertLess(st["max_available_at_ts_ms"], OOS_START_MS)
        self.assertEqual(int((df_parsed["obs_date"] >= "2022-01-01").sum()), 0)

    def test_4_publication_lag_causality_no_bfill_and_carry_diff_hand_reconciled(self) -> None:
        """
        Verify:
          (a) Same-day macro observation D (22:00 UTC) NEVER leaks into entry on day D (02:00 UTC);
          (b) Missing early macro causes NaN (NO bfill ever);
          (c) Staleness > 5 weekdays sets macro_is_complete_and_fresh == False;
          (d) Hand-reconciled carry_diff_bps & 14-swap-day theoretical carry-to-SL math.
        """
        # Build macro starting ONLY on 2015-01-06 (so entry on 2015-01-06 02:00 UTC MUST NOT see 2015-01-06 22:00 UTC!)
        raw_m = _make_synthetic_macro(date(2014, 7, 1), 220)
        # Drop 2015-01-02..2015-01-13 in r_jpy_2y_pct to create a >5-weekday staleness hole!
        jp_df = raw_m["r_jpy_2y_pct"]
        raw_m["r_jpy_2y_pct"] = jp_df[
            (jp_df["obs_date"] < "2015-01-02") | (jp_df["obs_date"] >= "2015-01-14")
        ].reset_index(drop=True)
        # Put a distinct jump on 2015-01-16 (Fri) in r_usd_2y_pct = 3.25%
        us_df = raw_m["r_usd_2y_pct"]
        us_df.loc[us_df["obs_date"] == "2015-01-16", "value"] = 3.25
        us_df.loc[us_df["obs_date"] == "2015-01-15", "value"] = 1.10
        prep = prepare_causal_macro_tables(raw_m)

        # Entry on 2015-01-16 02:00 UTC (signal_d1_date = 2015-01-15) MUST see 2015-01-15 (1.10%), NOT 2015-01-16 (3.25%)!
        # Entry on 2015-01-13 02:00 UTC (signal_d1_date = 2015-01-12) has JP obs 2015-01-01 -> stale 7 weekdays > 5 -> False!
        probe = pd.DataFrame(
            [
                {
                    "signal_d1_date": date(2014, 6, 30),  # strictly before macro start -> NO bfill!
                    "entry_ts_ms": int(round(datetime(2014, 7, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)),
                },
                {
                    "signal_d1_date": date(2015, 1, 12),
                    "entry_ts_ms": int(round(datetime(2015, 1, 13, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)),
                },
                {
                    "signal_d1_date": date(2015, 1, 15),
                    "entry_ts_ms": int(round(datetime(2015, 1, 16, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)),
                },
                {
                    "signal_d1_date": date(2015, 1, 16),
                    "entry_ts_ms": int(round(datetime(2015, 1, 19, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)),
                },
            ]
        )
        joined = causal_asof_join_macro(probe, prep, max_stale_weekdays=5)

        # Row 0: before macro start -> NaN (NO bfill!) and incomplete
        self.assertTrue(pd.isna(joined.loc[0, "r_usd_2y_pct"]))
        self.assertFalse(bool(joined.loc[0, "macro_is_complete_and_fresh"]))

        # Row 1: JP stale > 5 weekdays -> flagged False
        self.assertGreater(int(joined.loc[1, "macro_stale_weekdays_max"]), 5)
        self.assertFalse(bool(joined.loc[1, "macro_is_complete_and_fresh"]))

        # Row 2: 2015-01-16 02:00 UTC entry sees 2015-01-15 (1.10%), NOT same-day 2015-01-16 (3.25%)
        self.assertAlmostEqual(float(joined.loc[2, "r_usd_2y_pct"]), 1.10, places=9)
        self.assertEqual(str(joined.loc[2, "macro_obs_date_usd"]), "2015-01-15")
        self.assertTrue(bool(joined.loc[2, "macro_is_complete_and_fresh"]))

        # Row 3: Next weekday 2015-01-19 02:00 UTC cleanly sees 2015-01-16 (3.25%)
        self.assertAlmostEqual(float(joined.loc[3, "r_usd_2y_pct"]), 3.25, places=9)

        # Hand-reconciled carry economics:
        # AUDJPY: r_AUD=2.25%, r_JPY=-0.15% => carry_diff_bps = +240.0 bps
        # At 50 bp markup => eff_carry_annual_pct = 1.90%; d1_close = 85.00; pip_size = 0.01; SL = 80.0p
        # theoretical_carry_14d_pips = (1.90 / 100) * 85.00 * (14 / 365) / 0.01 = 6.1931506849 pips
        # carry_to_sl_pct_r = 6.1931506849 / 80.0 * 100 = 7.7414383562 % R
        econ = compute_carry_economics_label_free(240.0, 85.00, PIP_SIZES_W08["AUDJPY"], 80.0)
        exp_pips_50 = (1.90 / 100.0) * 85.00 * (14.0 / 365.0) / 0.01
        exp_pct_50 = (exp_pips_50 / 80.0) * 100.0
        self.assertAlmostEqual(econ["eff_carry_annual_pct_50bp"], 1.90, places=9)
        self.assertAlmostEqual(econ["theoretical_carry_14d_pips_50bp"], exp_pips_50, places=9)
        self.assertAlmostEqual(econ["carry_to_sl_pct_r_50bp"], exp_pct_50, places=9)

    def test_5_population_conservation_nonoverlap_cooldown_and_50k_25x_margin(self) -> None:
        """
        Verify 100% population conservation, exact 10d/5d non-overlap cooldown enforcement,
        EURUSD exclusion from Track B, 9-cell + SP500 conservation, and 50,000 JPY domestic 25x margin math.
        """
        fx_days = _generate_synthetic_weekdays(date(2015, 1, 5), 75)
        raw_macro = _make_synthetic_macro(date(2014, 7, 1), 260, vix_spike_idx=170, sp_crash_idx=182)
        prep_macro = prepare_causal_macro_tables(raw_macro)
        spread_map = _make_spread_map(fx_days, spread_pips=0.6)

        m1_by_sym = {
            "AUDJPY": _make_synthetic_m1_for_days(fx_days, base_price=90.0, daily_range=0.60),
            "USDJPY": _make_synthetic_m1_for_days(fx_days, base_price=120.0, daily_range=0.65),
            "EURUSD": _make_synthetic_m1_for_days(fx_days, base_price=1.12, daily_range=0.0080),
        }
        uj_d1, _ = build_ny_close_d1_bars(*m1_by_sym["USDJPY"])

        ledgers = []
        cons_map = {}
        for sym in ("AUDJPY", "USDJPY", "EURUSD"):
            ts, o, h, l, c = m1_by_sym[sym]
            sdf, cons = build_symbol_stage1_ledger(
                symbol=sym,
                m1_ts=ts,
                m1_open=o,
                m1_high=h,
                m1_low=l,
                m1_close=c,
                pre_entry_spread_by_ts=spread_map,
                prepared_macro=prep_macro,
                usdjpy_close_lookup_df=uj_d1,
            )
            self.assertTrue(cons["conservation_exact"])
            self.assertEqual(
                cons["excl_warmup"]
                + cons["excl_is_end_horizon"]
                + cons["excl_missing_pre_entry_tick"]
                + cons["excl_stale_or_missing_macro"]
                + cons["baseline_rows"],
                cons["valid_d1_bars"],
            )
            # Non-overlap 10d cooldown invariant for Track A
            ta_no = sdf[sdf["track_a_nonoverlap_10d"]].reset_index(drop=True)
            for k in range(1, len(ta_no)):
                self.assertGreaterEqual(int(ta_no.loc[k, "entry_ts_ms"]), int(ta_no.loc[k - 1, "forced_close_ts_ms_a"]))
            # Non-overlap 5d cooldown invariant for Track B
            tb_no = sdf[sdf["track_b_nonoverlap_5d"]].reset_index(drop=True)
            for k in range(1, len(tb_no)):
                self.assertGreaterEqual(int(tb_no.loc[k, "entry_ts_ms"]), int(tb_no.loc[k - 1, "forced_close_ts_ms_b"]))
            ledgers.append(sdf)
            cons_map[sym] = cons

        full_df = pd.concat(ledgers, ignore_index=True)
        # EURUSD strictly excluded from Track B
        self.assertEqual(int(full_df[full_df["symbol"] == "EURUSD"]["track_b_signal"].sum()), 0)

        # Summarize verifies 100% 9-cell conservation assertions
        summary = summarize_stage1_ledger(full_df, cons_map)
        self.assertGreater(summary["track_a_3pair"]["nonoverlap_10d"], 0)
        self.assertGreater(summary["track_b_jpy_hedge"]["nonoverlap_5d"], 0)

        # 50,000 JPY domestic 25x peak margin exact reconciliation:
        # 3 simultaneous 0.01-lot positions: AUDJPY ~90 -> 3,600 JPY, USDJPY ~120 -> 4,800 JPY, EURUSD ~1.12*120 -> 5,376 JPY
        # Peak margin ~ 13,776 JPY -> min MMR ~ 363%
        m3 = compute_peak_concurrent_margin(
            full_df[full_df["track_a_nonoverlap_10d"]],
            entry_col="entry_ts_ms",
            fc_col="forced_close_ts_ms_a",
        )
        self.assertLessEqual(m3["peak_concurrent_positions"], 3)
        self.assertGreater(m3["peak_margin_jpy"], 10_000.0)
        self.assertLess(m3["peak_margin_jpy"], 18_000.0)
        self.assertAlmostEqual(m3["min_mmr_pct_at_50k"], 50_000.0 / m3["peak_margin_jpy"] * 100.0, places=6)


if __name__ == "__main__":
    unittest.main()
