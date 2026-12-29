#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage1_gsr_fxcs_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W07-S1-FXCS-001 (Pure Label-Free):
  1. test_1_zero_lookahead_future_corruption_bit_identical
  2. test_2_pure_label_free_22_forbidden_columns_fail_closed
  3. test_3_oos_contamination_fail_closed
  4. test_4_4ccy_orthogonal_factor_identities_and_variance_reduction_hand_reconciled
  5. test_5_common_calendar_conservation_5d_nonoverlap_and_2leg_margin_swap_days
"""

from __future__ import annotations

import math
import sys
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.contracts import OOS_START_MS
from research.gsr_2027w07.stage1_profile_gsr_fxcs_001 import (
    DOMESTIC_LEVERAGE,
    FORBIDDEN_STAGE1_COLUMNS,
    FXCS_PIP_SIZES,
    IS_HORIZON_CAP_MS,
    MIN_LOT_UNITS,
    MS_PER_MIN,
    _ny_1700_utc_ms,
    _utc_ms,
    add_weekdays,
    assert_label_free_columns,
    assert_strict_is_ts,
    build_fxcs_stage1_ledger_from_3pair_data,
    compute_4ccy_orthogonal_strengths,
    compute_5d_nonoverlap_flags,
    compute_5d_schedule_for_d1_date,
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


def _build_synthetic_symbol_series(
    d1_specs: List[Tuple[date, float, float, float, float]],
    *,
    pip_size: float,
    bars_per_day: int = 605,
    spread_pips_by_entry_date: Optional[Dict[date, float]] = None,
    skip_tick_entry_dates: Optional[set[date]] = None,
    default_spread_pips: float = 0.50,
    add_post_horizon_m1: bool = True,
) -> Tuple[pd.DataFrame, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]]:
    m1_rows: List[Tuple[int, float, float, float, float]] = []
    tk_by_yr_lists: Dict[int, Tuple[List[int], List[float], List[float]]] = {}

    for d_obj, o_p, h_p, l_p, c_p in d1_specs:
        start_ms, _ = _ny_1700_utc_ms(d_obj - timedelta(days=1))
        close_ms, _ = _ny_1700_utc_ms(d_obj)
        assert bars_per_day >= 4 and start_ms + (bars_per_day - 1) * MS_PER_MIN < close_ms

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

        e_date = add_weekdays(d_obj, 1)
        if skip_tick_entry_dates is not None and e_date in skip_tick_entry_dates:
            continue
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

    if add_post_horizon_m1 and d1_specs:
        last_d, _, _, _, last_c = d1_specs[-1]
        sched = compute_5d_schedule_for_d1_date(last_d)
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


def _build_3pair_factor_series(
    days: List[date],
    *,
    shock_day_idx: Optional[int] = None,
    high_vol_start_idx: Optional[int] = None,
) -> Dict[str, List[Tuple[date, float, float, float, float]]]:
    """
    Construct deterministic 3-pair (AUDJPY, EURUSD, USDJPY) prices driven by explicit
    common JPY and USD factors plus pair-specific trends so that:
      - corr(r_AJ, r_UJ) > 0  -> SYN_AUDUSD VRR < 1.0 (JPY factor cancelled!)
      - corr(r_EU, r_UJ) < 0  -> SYN_EURJPY VRR < 1.0 (USD factor cancelled!)
    """
    n = len(days)
    c_aj = 80.0
    c_eu = 1.12
    c_uj = 110.0

    specs: Dict[str, List[Tuple[date, float, float, float, float]]] = {
        "AUDJPY": [],
        "EURUSD": [],
        "USDJPY": [],
    }
    for i, d_obj in enumerate(days):
        if i == 0:
            r_aj = r_eu = r_uj = 0.0
        else:
            # Explicit shared macro factors:
            # f_jpy moves AUDJPY & USDJPY in the SAME direction -> positive corr(r_AJ, r_UJ)
            # f_usd moves USDJPY (+) and EURUSD (-) in OPPOSITE directions -> negative corr(r_EU, r_UJ)
            f_jpy = 0.0045 * math.sin(i * 0.7)
            f_usd = 0.0040 * math.cos(i * 0.5)
            # Steady positive AUD vs USD drift so Track A LONG SYN_AUDUSD fires cleanly
            aud_idio = 0.0012 + (0.0005 if i % 2 == 0 else -0.0002)
            eur_idio = 0.0003 * math.sin(i * 1.1)

            if shock_day_idx is not None and i == shock_day_idx:
                aud_idio += 0.0140  # large 1-day jump -> triggers Track B FADE (|z5| >= 1.25) AND Track A
            if high_vol_start_idx is not None and i >= high_vol_start_idx:
                # Amplify idiosyncratic AUD vs USD oscillations so 1.25 * sigma_20d > 150bp (EXCESS_SL_GT_150BP)
                aud_idio += 0.022 * (1.0 if i % 2 == 0 else -1.0)

            r_aj = f_jpy + aud_idio
            r_uj = f_jpy + f_usd
            r_eu = -f_usd + eur_idio

            c_aj *= math.exp(r_aj)
            c_uj *= math.exp(r_uj)
            c_eu *= math.exp(r_eu)

        for sym, c_val, pip in (("AUDJPY", c_aj, 0.01), ("EURUSD", c_eu, 0.0001), ("USDJPY", c_uj, 0.01)):
            o_val = c_val / math.exp(r_aj if sym == "AUDJPY" else (r_eu if sym == "EURUSD" else r_uj)) if i > 0 else c_val
            hi_val = max(o_val, c_val) + 15.0 * pip
            lo_val = min(o_val, c_val) - 15.0 * pip
            specs[sym].append((d_obj, o_val, hi_val, lo_val, c_val))
    return specs


class TestStage1GsrFxcs001(unittest.TestCase):
    def test_1_zero_lookahead_future_corruption_bit_identical(self) -> None:
        """
        (1) Corrupting ALL M1 OHLC at >= d1_close_ts_ms AND ALL Tick Bid/Ask at >= entry_ts_ms
            across ALL 3 symbols to extreme values (999999.0) must leave EVERY Stage 1 column,
            4-currency strength, VRR, Track A/B signal, SL, spread tax, and 9-cell bin through
            the target day BIT-IDENTICAL.
        """
        days = _generate_weekdays(date(2020, 1, 6), 68)
        specs = _build_3pair_factor_series(days, shock_day_idx=62)

        m1_clean: Dict[str, pd.DataFrame] = {}
        tk_clean: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}
        for sym in ("AUDJPY", "EURUSD", "USDJPY"):
            m1_clean[sym], tk_clean[sym] = _build_synthetic_symbol_series(
                specs[sym], pip_size=FXCS_PIP_SIZES[sym], default_spread_pips=0.60
            )

        target_d = days[62]
        sched = compute_5d_schedule_for_d1_date(target_d)
        target_close_ms = sched["d1_close_ts_ms"]
        target_entry_ms = sched["entry_ts_ms"]

        m1_poison: Dict[str, pd.DataFrame] = {}
        tk_poison: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}
        for sym in ("AUDJPY", "EURUSD", "USDJPY"):
            mp = m1_clean[sym].copy()
            mp.loc[mp["timestamp_ms"] >= target_close_ms, ["open", "high", "low", "close"]] = 999999.0
            m1_poison[sym] = mp

            tp: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
            for yr, (t_ts, t_b, t_a) in tk_clean[sym].items():
                b_p = t_b.copy()
                a_p = t_a.copy()
                mask = t_ts >= target_entry_ms
                b_p[mask] = 999999.0
                a_p[mask] = 999999.9
                tp[yr] = (t_ts, b_p, a_p)
            tk_poison[sym] = tp

        led_c, _ = build_fxcs_stage1_ledger_from_3pair_data(m1_clean, tk_clean)
        led_p, _ = build_fxcs_stage1_ledger_from_3pair_data(m1_poison, tk_poison)

        sub_c = led_c[led_c["signal_d1_date"] <= target_d.isoformat()].reset_index(drop=True)
        sub_p = led_p[led_p["signal_d1_date"] <= target_d.isoformat()].reset_index(drop=True)

        self.assertEqual(len(sub_c), 3)  # indices 60, 61, 62
        self.assertTrue(bool(sub_c.iloc[-1]["track_a_signal"]))
        self.assertTrue(bool(sub_c.iloc[-1]["track_b_signal"]))
        pd.testing.assert_frame_equal(sub_c, sub_p, check_exact=True)

    def test_2_pure_label_free_22_forbidden_columns_fail_closed(self) -> None:
        """
        (2) Verify exact 22 forbidden_stage1_columns are absent from output ledger,
            and injecting ANY of the 22 forbidden columns fails closed with RuntimeError.
        """
        self.assertEqual(len(FORBIDDEN_STAGE1_COLUMNS), 22)
        days = _generate_weekdays(date(2020, 1, 6), 63)
        specs = _build_3pair_factor_series(days)
        m1_map: Dict[str, pd.DataFrame] = {}
        tk_map: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}
        for sym in ("AUDJPY", "EURUSD", "USDJPY"):
            m1_map[sym], tk_map[sym] = _build_synthetic_symbol_series(
                specs[sym], pip_size=FXCS_PIP_SIZES[sym], default_spread_pips=0.50
            )
        led, _ = build_fxcs_stage1_ledger_from_3pair_data(m1_map, tk_map)
        self.assertGreaterEqual(len(led), 1)
        self.assertEqual(set(led.columns).intersection(FORBIDDEN_STAGE1_COLUMNS), set())

        for bad_col in sorted(FORBIDDEN_STAGE1_COLUMNS):
            with self.assertRaises(RuntimeError):
                assert_label_free_columns(list(led.columns) + [bad_col])

    def test_3_oos_contamination_fail_closed(self) -> None:
        """
        (3) Verify OOS timestamp (>= 1640995200000) raises RuntimeError immediately in:
            - assert_strict_is_ts
            - read_is_parquet_checked on a synthetic OOS-contaminated Parquet file
            - build_fxcs_stage1_ledger_from_3pair_data on contaminated M1 or Tick arrays
        """
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_ts")

        bad_df = pd.DataFrame(
            {
                "timestamp_ms": np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64),
                "open": [80.0, 80.1],
                "high": [80.2, 80.3],
                "low": [79.9, 80.0],
                "close": [80.1, 80.2],
            }
        )
        ok_df = pd.DataFrame(
            {
                "timestamp_ms": np.array([OOS_START_MS - 120_000, OOS_START_MS - 60_000], dtype=np.int64),
                "open": [1.10, 1.11],
                "high": [1.12, 1.13],
                "low": [1.09, 1.10],
                "close": [1.11, 1.12],
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "oos_poison.parquet"
            pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), bad_pq)
            with self.assertRaises(RuntimeError):
                read_is_parquet_checked(bad_pq, ["timestamp_ms", "open"], context="unit_pq")

        with self.assertRaises(RuntimeError):
            build_fxcs_stage1_ledger_from_3pair_data(
                {"AUDJPY": bad_df, "EURUSD": ok_df, "USDJPY": ok_df},
                {"AUDJPY": {}, "EURUSD": {}, "USDJPY": {}},
            )

        # Also test OOS tick contamination while M1 is clean
        with self.assertRaises(RuntimeError):
            build_fxcs_stage1_ledger_from_3pair_data(
                {"AUDJPY": ok_df, "EURUSD": ok_df, "USDJPY": ok_df},
                {
                    "AUDJPY": {},
                    "EURUSD": {
                        2022: (
                            np.array([OOS_START_MS], dtype=np.int64),
                            np.array([1.10], dtype=np.float64),
                            np.array([1.1001], dtype=np.float64),
                        )
                    },
                    "USDJPY": {},
                },
            )

    def test_4_4ccy_orthogonal_factor_identities_and_variance_reduction_hand_reconciled(self) -> None:
        """
        (4) Hand-reconcile:
            - Exact closed-form 4-currency orthogonal strengths (s_AUD, s_EUR, s_USD, s_JPY; sum==0)
              and all 5 pairwise identities (R_AJ, R_UJ, R_EU, SYN_AUDUSD, SYN_EURJPY).
            - Exact rolling 20d leg-pair correlation & Variance Reduction Ratio (< 1.0 for BOTH
              SYN_AUDUSD JPY-cancellation and SYN_EURJPY USD-cancellation).
            - Exact cs_disp_20d, z_5d, z_20d, z_60d, v_regime, Track A (FOLLOW) & Track B (FADE)
              triggers, synthetic SL (FLOOR_50BP vs SIGMA_20D_125X vs EXCESS_SL_GT_150BP), and
              2-leg combined spread cost & spread tax ratio.
        """
        # Part A: Exact algebraic check on arbitrary returns
        r_aj_t, r_uj_t, r_eu_t = 0.018, 0.006, -0.010
        st = compute_4ccy_orthogonal_strengths(r_aj_t, r_uj_t, r_eu_t, verify_identities=True)
        self.assertAlmostEqual(st["s_jpy"], -(0.018 + 0.012 - 0.010) / 4.0, places=14)
        self.assertAlmostEqual(st["s_aud"], (0.054 - 0.012 + 0.010) / 4.0, places=14)
        self.assertAlmostEqual(st["s_usd"], (-0.018 + 0.012 + 0.010) / 4.0, places=14)
        self.assertAlmostEqual(st["s_eur"], (-0.018 + 0.012 - 0.030) / 4.0, places=14)
        self.assertAlmostEqual(st["s_aud"] + st["s_eur"] + st["s_usd"] + st["s_jpy"], 0.0, places=14)
        self.assertAlmostEqual(st["s_aud"] - st["s_usd"], r_aj_t - r_uj_t, places=14)
        self.assertAlmostEqual(st["s_eur"] - st["s_jpy"], r_eu_t + r_uj_t, places=14)

        # Part B: Full 3-pair pipeline hand-reconciliation (76 weekdays: shock on 62, high-vol starting 64)
        days = _generate_weekdays(date(2020, 1, 6), 76)
        specs = _build_3pair_factor_series(days, shock_day_idx=62, high_vol_start_idx=64)

        m1_map: Dict[str, pd.DataFrame] = {}
        tk_map: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}
        spread_cfg = {"AUDJPY": 0.80, "EURUSD": 0.40, "USDJPY": 0.50}
        for sym in ("AUDJPY", "EURUSD", "USDJPY"):
            m1_map[sym], tk_map[sym] = _build_synthetic_symbol_series(
                specs[sym], pip_size=FXCS_PIP_SIZES[sym], default_spread_pips=spread_cfg[sym]
            )

        led, prof = build_fxcs_stage1_ledger_from_3pair_data(m1_map, tk_map)
        self.assertEqual(len(led), 16)  # indices 60..75

        # Extract exact daily closes & returns for hand reconciliation on index d=62 (ledger row 2)
        c_aj_all = np.array([x[4] for x in specs["AUDJPY"]], dtype=np.float64)
        c_eu_all = np.array([x[4] for x in specs["EURUSD"]], dtype=np.float64)
        c_uj_all = np.array([x[4] for x in specs["USDJPY"]], dtype=np.float64)

        r_aj_all = np.log(c_aj_all[1:] / c_aj_all[:-1])
        r_eu_all = np.log(c_eu_all[1:] / c_eu_all[:-1])
        r_uj_all = np.log(c_uj_all[1:] / c_uj_all[:-1])

        d = 62
        row = led.iloc[d - 60]
        # Window [d-19..d] corresponds to r_all[d-20 : d] because r_all[k] = r[k+1]
        w_aj = r_aj_all[d - 20 : d]
        w_eu = r_eu_all[d - 20 : d]
        w_uj = r_uj_all[d - 20 : d]
        w_dy_au = w_aj - w_uj
        w_dy_ej = w_eu + w_uj

        exp_vrr_au = float(np.var(w_dy_au, ddof=1) / (np.var(w_aj, ddof=1) + np.var(w_uj, ddof=1)))
        exp_vrr_ej = float(np.var(w_dy_ej, ddof=1) / (np.var(w_eu, ddof=1) + np.var(w_uj, ddof=1)))
        exp_corr_au = float(np.corrcoef(w_aj, w_uj)[0, 1])
        exp_corr_ej = float(np.corrcoef(w_eu, w_uj)[0, 1])

        # Verify structural noise cancellation (VRR < 1.0 for BOTH spreads!)
        self.assertGreater(exp_corr_au, 0.0)
        self.assertLess(exp_vrr_au, 1.0)
        self.assertLess(exp_corr_ej, 0.0)
        self.assertLess(exp_vrr_ej, 1.0)

        self.assertAlmostEqual(float(row["var_red_ratio_20d_syn_audusd"]), exp_vrr_au, places=12)
        self.assertAlmostEqual(float(row["leg_pair_corr_20d_syn_audusd"]), exp_corr_au, places=12)
        self.assertAlmostEqual(float(row["var_red_ratio_20d_syn_eurjpy"]), exp_vrr_ej, places=12)
        self.assertAlmostEqual(float(row["leg_pair_corr_20d_syn_eurjpy"]), exp_corr_ej, places=12)

        # Verify 4-ccy 20d dispersion & spread z-scores
        R_aj20 = math.log(c_aj_all[d] / c_aj_all[d - 20])
        R_uj20 = math.log(c_uj_all[d] / c_uj_all[d - 20])
        R_eu20 = math.log(c_eu_all[d] / c_eu_all[d - 20])
        s20_ccy = compute_4ccy_orthogonal_strengths(R_aj20, R_uj20, R_eu20)
        exp_disp = float(np.std([s20_ccy["s_aud"], s20_ccy["s_eur"], s20_ccy["s_usd"], s20_ccy["s_jpy"]], ddof=0))
        self.assertAlmostEqual(float(row["cs_disp_20d"]), exp_disp, places=12)

        exp_sig20_au = float(np.std(w_dy_au, ddof=1))
        exp_y20_au = R_aj20 - R_uj20
        exp_y5_au = math.log(c_aj_all[d] / c_aj_all[d - 5]) - math.log(c_uj_all[d] / c_uj_all[d - 5])
        exp_z20_au = exp_y20_au / (exp_sig20_au * math.sqrt(20.0))
        exp_z5_au = exp_y5_au / (exp_sig20_au * math.sqrt(5.0))
        self.assertAlmostEqual(float(row["z_20d_syn_audusd"]), exp_z20_au, places=12)
        self.assertAlmostEqual(float(row["z_5d_syn_audusd"]), exp_z5_au, places=12)

        # On shock day d=62: SYN_AUDUSD jumped strongly -> Track A LONG (FOLLOW), Track B SHORT (FADE)!
        self.assertEqual(str(row["track_a_selected_spread"]), "SYN_AUDUSD")
        self.assertTrue(bool(row["track_a_signal"]))
        self.assertEqual(int(row["track_a_dir"]), 1)
        self.assertEqual(str(row["track_a_side"]), "LONG")

        self.assertEqual(str(row["track_b_selected_spread"]), "SYN_AUDUSD")
        self.assertTrue(bool(row["track_b_signal"]))
        self.assertEqual(int(row["track_b_dir"]), -1)
        self.assertEqual(str(row["track_b_side"]), "SHORT")
        self.assertTrue(bool(row["both_tracks_opposite_dir"]))

        # Hand-check 2-leg combined spread cost & spread tax ratio on d=62
        exp_cost_au = (0.80 * 0.01 / c_aj_all[d]) + (0.50 * 0.01 / c_uj_all[d])
        exp_sl_au = max(0.0050, 1.25 * exp_sig20_au)
        self.assertAlmostEqual(float(row["combined_spread_cost_logret_syn_audusd"]), exp_cost_au, places=12)
        self.assertAlmostEqual(float(row["planned_sl_logret_syn_audusd"]), exp_sl_au, places=12)
        self.assertAlmostEqual(float(row["combined_spread_tax_ratio_syn_audusd"]), exp_cost_au / exp_sl_au, places=12)

        # Verify FLOOR_50BP binds on calm day d=60, and EXCESS_SL_GT_150BP triggers on late high-vol days (d=75)
        self.assertEqual(str(led.iloc[0]["sl_binding_syn_audusd"]), "FLOOR_50BP")
        self.assertAlmostEqual(float(led.iloc[0]["planned_sl_logret_syn_audusd"]), 0.0050, places=12)
        self.assertEqual(str(led.iloc[-1]["sl_binding_syn_audusd"]), "SIGMA_20D_125X")
        self.assertGreater(float(led.iloc[-1]["planned_sl_logret_syn_audusd"]), 0.0150)
        self.assertFalse(bool(led.iloc[-1]["is_core_sl_syn_audusd"]))

        # Verify full-sample VRR summary < 1.0 for both spreads
        vrr_s = prof["variance_reduction_and_4ccy_factor_proof"]
        self.assertLess(vrr_s["SYN_AUDUSD_JPY_NEUTRAL"]["full_sample_var_red_ratio"], 1.0)
        self.assertLess(vrr_s["SYN_EURJPY_USD_NEUTRAL"]["full_sample_var_red_ratio"], 1.0)

    def test_5_common_calendar_conservation_5d_nonoverlap_and_2leg_margin_swap_days(self) -> None:
        """
        (5) Verify:
            - Calendar-only 5-weekday holding schedule across ALL 5 entry weekdays (Mon..Fri):
              exact 5 rollovers, 1 Wed 3x swap, 7 swap-day equivalents, 1 weekend crossing.
            - Strict 3-symbol intersection (zero forward-fill) + right-censoring exclusion
              after 2021-12-31T20:30:00Z + missing any-symbol 60s pre-entry tick exclusion +
              100% population conservation.
            - 5-weekday non-overlap cooldown exact boundary acceptance.
            - Exact 2-leg domestic 25x required margin & 50,000 JPY MMR reconciliation.
        """
        # 1. All 5 entry weekdays over 5-weekday holding -> 5 rollovers, 1 Wed 3x, 7 swap days, 1 weekend
        for sig_d in (
            date(2020, 6, 5),   # Fri -> Entry Mon 06-08 -> FC Mon 06-15
            date(2020, 6, 8),   # Mon -> Entry Tue 06-09 -> FC Tue 06-16
            date(2020, 6, 9),   # Tue -> Entry Wed 06-10 -> FC Wed 06-17
            date(2020, 6, 10),  # Wed -> Entry Thu 06-11 -> FC Thu 06-18
            date(2020, 6, 11),  # Thu -> Entry Fri 06-12 -> FC Fri 06-19
        ):
            sc = compute_5d_schedule_for_d1_date(sig_d)
            self.assertEqual(sc["scheduled_rollover_crossings"], 5)
            self.assertEqual(sc["scheduled_normal_rollover_crossings"], 4)
            self.assertEqual(sc["scheduled_wed_triple_swap_crossings"], 1)
            self.assertEqual(sc["scheduled_swap_day_equivalents"], 7)
            self.assertEqual(sc["scheduled_weekend_crossings"], 1)

        # Partial check: Tue 02:00Z -> Thu 02:00Z (Tue normal + Wed 3x = 2 rollovers, 4 swap days, 0 weekends)
        part = compute_rollover_and_swap_schedule(
            _utc_ms(2020, 6, 9, 2, 0, 0),
            _utc_ms(2020, 6, 11, 2, 0, 0),
        )
        self.assertEqual(part["scheduled_rollover_crossings"], 2)
        self.assertEqual(part["scheduled_wed_triple_swap_crossings"], 1)
        self.assertEqual(part["scheduled_swap_day_equivalents"], 4)
        self.assertEqual(part["scheduled_weekend_crossings"], 0)

        # 2. Strict 3-symbol intersection (zero forward-fill) + right-censoring + missing tick + conservation
        #    76 weekdays starting 2021-09-15 -> ends late Dec 2021 so last ~5 days exceed IS_HORIZON_CAP_MS
        days_end = _generate_weekdays(date(2021, 9, 15), 76)
        specs_end = _build_3pair_factor_series(days_end)

        # Remove day index 10 from AUDJPY and day index 20 from EURUSD -> 2 non-common dates dropped!
        specs_aj = [s for idx, s in enumerate(specs_end["AUDJPY"]) if idx != 10]
        specs_eu = [s for idx, s in enumerate(specs_end["EURUSD"]) if idx != 20]
        specs_uj = specs_end["USDJPY"]

        # Skip 60s pre-entry ticks on USDJPY for one post-warmup non-truncated entry date
        # With 74 common dates, index 63 in common_dates is safely post-warmup and before end-of-Dec truncation
        common_expected = sorted({s[0] for s in specs_aj} & {s[0] for s in specs_eu} & {s[0] for s in specs_uj})
        self.assertEqual(len(common_expected), 74)
        skip_d = add_weekdays(common_expected[63], 1)

        m1_e: Dict[str, pd.DataFrame] = {}
        tk_e: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}
        m1_e["AUDJPY"], tk_e["AUDJPY"] = _build_synthetic_symbol_series(
            specs_aj, pip_size=0.01, add_post_horizon_m1=False
        )
        m1_e["EURUSD"], tk_e["EURUSD"] = _build_synthetic_symbol_series(
            specs_eu, pip_size=0.0001, add_post_horizon_m1=False
        )
        m1_e["USDJPY"], tk_e["USDJPY"] = _build_synthetic_symbol_series(
            specs_uj, pip_size=0.01, skip_tick_entry_dates={skip_d}, add_post_horizon_m1=False
        )

        led_e, prof_e = build_fxcs_stage1_ledger_from_3pair_data(m1_e, tk_e)
        ca = prof_e["common_calendar_alignment"]
        pf = prof_e["population_flow"]
        eb = pf["excluded_breakdown"]

        self.assertEqual(ca["union_valid_d1_dates"], 76)
        self.assertEqual(ca["strict_3pair_common_d1_dates"], 74)
        self.assertEqual(ca["non_common_dates_dropped"], 2)
        self.assertTrue(ca["zero_forward_fill_verified"])
        self.assertTrue(pf["conservation_verified"])
        self.assertEqual(eb["feature_warmup_60d"], 60)
        self.assertGreater(eb["is_end_horizon_truncated"], 0)
        self.assertEqual(eb["missing_any_symbol_pre_entry_60s_ticks"], 1)
        self.assertEqual(pf["excluded_total"] + pf["final_common_baseline_accepted"], 74)
        if len(led_e) > 0:
            self.assertLessEqual(int(led_e["forced_close_ts_ms"].max()), IS_HORIZON_CAP_MS)

            # 3. Hand-reconcile exact 2-leg domestic 25x required margin on first ledger row
            r0 = led_e.iloc[0]
            ca0 = float(r0["d1_close_audjpy"])
            ce0 = float(r0["d1_close_eurusd"])
            cu0 = float(r0["d1_close_usdjpy"])
            exp_marg_au = (MIN_LOT_UNITS * ca0 + MIN_LOT_UNITS * cu0) / DOMESTIC_LEVERAGE
            exp_marg_ej = (MIN_LOT_UNITS * ce0 * cu0 + MIN_LOT_UNITS * cu0) / DOMESTIC_LEVERAGE
            self.assertAlmostEqual(float(r0["margin_25x_jpy_001lot_syn_audusd"]), exp_marg_au, places=9)
            self.assertAlmostEqual(float(r0["margin_25x_jpy_001lot_syn_eurjpy"]), exp_marg_ej, places=9)

        # 4. 5-weekday non-overlap cooldown exact boundary check
        e_arr = np.array(
            [
                _utc_ms(2020, 6, 8, 2, 0, 0),   # accepted -> fc 2020-06-15
                _utc_ms(2020, 6, 9, 2, 0, 0),   # overlaps -> rejected
                _utc_ms(2020, 6, 12, 2, 0, 0),  # overlaps -> rejected
                _utc_ms(2020, 6, 15, 2, 0, 0),  # exact boundary == fc -> accepted!
            ],
            dtype=np.int64,
        )
        f_arr = np.array(
            [
                _utc_ms(2020, 6, 15, 2, 0, 0),
                _utc_ms(2020, 6, 16, 2, 0, 0),
                _utc_ms(2020, 6, 19, 2, 0, 0),
                _utc_ms(2020, 6, 22, 2, 0, 0),
            ],
            dtype=np.int64,
        )
        no5 = compute_5d_nonoverlap_flags(e_arr, f_arr, np.array([True, True, True, True], dtype=bool))
        self.assertEqual(no5.tolist(), [True, False, False, True])


if __name__ == "__main__":
    unittest.main(verbosity=2)
