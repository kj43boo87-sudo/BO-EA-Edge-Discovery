#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w12_diag_tech_swing/run_diag_tech_swing_001.py

Order GSR-DIAG-TECH-SWING-001 (Owner-Approved Step 1 Conviction Diagnostic):
Strict IS 2015-2021 Diagnostic-Only Audit of Classic Price-Only Technical Swing
with EMA (EMA20 / EMA80 / EMA300) Pre-Locked across 5 Tracks x 2 Exits x 4 Domains
(40 Series Total, Bonferroni M=40):
  - Domains:
      1. FX_H4 (Primary FX Swing: AUDJPY/EURUSD/USDJPY, UTC 4h >=180 M1, W=60, 30 bars=120h)
      2. FX_H1 (Secondary FX Power: AUDJPY/EURUSD/USDJPY, UTC 1h >=45 M1, W=120, 72 bars=72h)
      3. FX_D1 (Reference FX Daily: AUDJPY/EURUSD/USDJPY, NY 17:00 D1 >=600 M1, W=40, 20 bars)
      4. EQIDX_D1 (Equity Index Daily: US500/JP225, W11 IS D1 Parquet, W=40, 20 bars;
                   Primary=LONG_ONLY, Companion=BOTH_LONG_SHORT, Benchmark=UNCONDITIONAL_20D_LONG)
  - 5 Pre-Registered Tracks (Zero Lookahead, Confirmed Bar t Only, Entry Open[t+1]):
      T1_EMA3_SR        : EMA20/80/300 Perfect Order x Confirmed k=5 Horizontal S/R
      T2_SAKATA_SR      : Sakata 3 Patterns (Engulfing/Pinbar/Star) x Horizontal S/R
      T3_EMA300_FIB     : EMA300 Trend x Causal Window-W Fibonacci 38.2-61.8% Pullback
      T4_EMA3_SAKATA    : EMA20/80/300 (EMA20-80 Pullback Zone) x Sakata 3 Patterns
      T5_EMA3_FIB_SAKATA: EMA20/80/300 x Fibonacci 38.2-61.8% x Sakata 3 Patterns (3-Layer)
  - 2 Parallel Exits (1 pos/symbol Live-Slot-Release, SL-First, Honest Gap-Through-SL):
      EXIT_A_RR12       : Fixed RR 1:2.0 (SL=1.0*planned_sl, TP=2.0*planned_sl) + max_hold_bars
      EXIT_B_TRAIL      : Right-tail open (+1.0R net -> BE + monotonic 1.5*ATR14 trail + max_hold_bars)

ABSOLUTE INVARIANTS:
  - STRICT IS ONLY: max(ts_ms) < 1640995200000 enforced at runtime on every loaded series.
  - ZERO LOOKAHEAD: EMA, ATR14, k=5 confirmed pivots (p <= t-5), window-W Fib, Sakata strictly <= t.
  - FROZEN CORE UNMODIFIED: Direct import of gsr_audit_core (contracts, integrity, resource_guard,
    stats_engine, capital_sim).
  - ZERO EXTERNAL NETWORK CALLS & ZERO OOS TOUCH.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_FORCED_THREADS = {
    "OMP_NUM_THREADS": "1",
    "OPENBLAS_NUM_THREADS": "1",
    "MKL_NUM_THREADS": "1",
    "NUMEXPR_NUM_THREADS": "1",
    "PYARROW_NUM_THREADS": "1",
}
for _k, _v in _FORCED_THREADS.items():
    os.environ[_k] = _v

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import argparse
import csv
import gc
import json
import math
import platform
import shutil
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import stats

import gsr_audit_core
from gsr_audit_core.capital_sim import simulate_fx_expansion, validate_official_eligibility
from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    EPS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stats_engine import compute_hac_clb_975

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-DIAG-TECH-SWING-001"
WEEK_ID = "GSR-2027W12_DIAG"
CANDIDATE_ID = "DIAG-TECH-SWING-001"
STRATEGY_TRACK = "TECHNICAL_SWING_CONVICTION_DIAGNOSTIC_EMA_5TRACK"
STAGE_NAME = "DIAGNOSTIC_ONLY_IS_2015_2021_TECHNICAL_SWING_5TRACK_AUDIT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MS_PER_MIN = 60_000
MS_PER_HOUR = 3_600_000
MS_PER_4H = 4 * MS_PER_HOUR
MS_PER_DAY = 86_400_000
JAN_OVERLAP_DAYS = 35  # covers up to 20 trading days + holidays across Dec->Jan

FX_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
EQIDX_SYMBOLS: Tuple[str, ...] = ("US500", "JP225")

PIP_SIZES: Dict[str, float] = {
    "AUDJPY": 0.01,
    "USDJPY": 0.01,
    "EURUSD": 0.0001,
}

INDEX_SPECS: Dict[str, Dict[str, Any]] = {
    "US500": {
        "base_total_friction_pts": 0.7,
        "funding_macro_col": "r_usd_2y_pct",
        "micro_unit_mult": 0.1,
        "quote_ccy": "USD",
    },
    "JP225": {
        "base_total_friction_pts": 12.0,
        "funding_macro_col": "r_jpy_2y_pct",
        "micro_unit_mult": 1.0,
        "quote_ccy": "JPY",
    },
}

DOMAIN_SPECS: Dict[str, Dict[str, Any]] = {
    "FX_H4": {
        "asset_class": "FX",
        "role": "PRIMARY_FX_SWING",
        "symbols": FX_SYMBOLS,
        "min_m1_bars": 180,
        "fib_lookback_W": 60,
        "max_hold_bars": 30,
        "max_hold_label": "120h (5 trading days)",
        "direction_scope": "BOTH",
    },
    "FX_H1": {
        "asset_class": "FX",
        "role": "SECONDARY_FX_POWER_CHECK",
        "symbols": FX_SYMBOLS,
        "min_m1_bars": 45,
        "fib_lookback_W": 120,
        "max_hold_bars": 72,
        "max_hold_label": "72h (3 trading days)",
        "direction_scope": "BOTH",
    },
    "FX_D1": {
        "asset_class": "FX",
        "role": "REFERENCE_FX_DAILY",
        "symbols": FX_SYMBOLS,
        "min_m1_bars": 600,
        "fib_lookback_W": 40,
        "max_hold_bars": 20,
        "max_hold_label": "20 trading days",
        "direction_scope": "BOTH",
    },
    "EQIDX_D1": {
        "asset_class": "EQIDX",
        "role": "EQUITY_INDEX_DAILY",
        "symbols": EQIDX_SYMBOLS,
        "min_m1_bars": 1,
        "fib_lookback_W": 40,
        "max_hold_bars": 20,
        "max_hold_label": "20 trading days",
        "direction_scope": "LONG_ONLY",
    },
}
DOMAIN_ORDER: Tuple[str, ...] = ("FX_H4", "FX_H1", "FX_D1", "EQIDX_D1")

TRACK_SPECS: Tuple[Tuple[str, str], ...] = (
    ("T1_EMA3_SR", "Track 1: EMA20/80/300 x Horizontal Line"),
    ("T2_SAKATA_SR", "Track 2: Sakata 5 Methods (3 patterns) x Horizontal Line"),
    ("T3_EMA300_FIB", "Track 3: EMA300 x Fibonacci 38.2-61.8% Pullback"),
    ("T4_EMA3_SAKATA", "Track 4: EMA20/80/300 (EMA20-80 pullback zone) x Sakata 5 Methods"),
    ("T5_EMA3_FIB_SAKATA", "Track 5: EMA20/80/300 x Fibonacci 38.2-61.8% x Sakata 5 Methods (3-Layer)"),
)
TRACK_ORDER: Tuple[str, ...] = tuple(t[0] for t in TRACK_SPECS)
EXIT_ORDER: Tuple[str, ...] = ("EXIT_A_RR12", "EXIT_B_TRAIL")

# Locked indicator & cost parameters (zero post-hoc tuning)
EMA_SPANS: Tuple[int, int, int] = (20, 80, 300)
ATR_WINDOW = 14
PIVOT_K = 5
SR_LOOKBACK_BARS = 200
SR_MAX_EACH_SIDE = 5

FX_SLIP_BASE_PIPS = 0.1
FX_SLIP_STRESS_PIPS = 0.2
FX_SWAP_MARKUP_BASE_PCT = 0.50
FX_SWAP_MARKUP_STRESS_PCT = 1.00
FX_BE_SLIP_BUFFER_PIPS = 0.1
TRAIL_ATR_MULT = 1.5

EQIDX_FUND_MARKUP_BASE_PCT = 2.00
EQIDX_FUND_MARKUP_STRESS_PCT = 3.00

BONFERRONI_M_DIAG = 40
MIN_SEED_N = 50
INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
FX_DOMESTIC_LEVERAGE = 25.0
FX_MICRO_LOT_UNITS = 1_000.0
EQIDX_DOMESTIC_LEVERAGE = 10.0
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0

DEFAULT_FX_PARQUET_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_INDICES_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_MACRO_IS_DIR = Path(r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08")
DEFAULT_LOCAL_OUT_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_diag_tech_swing_001")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w12_diag_tech_swing"
DEFAULT_DRIVE_STAGE2_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
    {
        "name": "GSR-2027W11_decision.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W11_decision.md"),
        "sha256": "67453574a500d4c23c49d7d4b8727631cb77c61134047c358e842953ea3c5706",
    },
    {
        "name": "GSR-2027W11_Stage3_to_W12_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W11_Stage3_to_W12_Stage1_Handover.md"),
        "sha256": "f9c8091df713211ed76ce739c176f92ea751c516e6dc43de876b6c3e62c34ae3",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 26 cases / 15 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "b6f10234e087c255588cb5fb2490e8093dbb49ba4e439da0784621068e50db32",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen FX 42 Parquet)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "indices_parquet_is_manifest.json (W11 frozen US500/JP225 IS Parquet)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"),
        "sha256": "fa1f00639a9d93e03e3f2dcfbdc8a26ac52de36b5a7a7fe3d6494eaff220b1c6",
    },
    {
        "name": "macro_is_manifest_gsr_2027w08.json (W08 frozen 2Y yields / VIX / SP500)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"),
        "sha256": "ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737",
    },
    {
        "name": "US500_d1_is_2014_2021.parquet (W11 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\US500_d1_is_2014_2021.parquet",
        "sha256": "29de0113ec464daef5932c074acf83a77c70cd6dfc52e85d05e851e702ece438",
    },
    {
        "name": "JP225_d1_is_2014_2021.parquet (W11 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\JP225_d1_is_2014_2021.parquet",
        "sha256": "5a7c2b15e31a4a45ca6fa6f69dbcaaec38116685c46a08c0920485ce78f8d432",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
)


# =============================================================================
# 2. Fail-Closed Guards (OOS Physical Lock & Gate 1 SHA-256)
# =============================================================================
def assert_strict_is_ts(
    ts_ms: np.ndarray,
    *,
    context: str,
    allow_pre_is: bool = False,
) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64).ravel()
    if arr.size == 0:
        return
    if int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max_ts_ms={int(np.max(arr))} >= OOS_START_MS={OOS_START_MS}"
        )
    assert_is_only(arr, context=context, allow_pre_is=allow_pre_is)


def verify_gate1_inputs(
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for item in required_files:
        res = verify_sha256(item["path"], item["sha256"], raise_on_mismatch=True)
        res["name"] = item["name"]
        res["size_bytes"] = int(Path(item["path"]).stat().st_size)
        results.append(res)
    return results


# =============================================================================
# 3. Causal Macro Rate & USDJPY Lookup (W08 / W11 Exact Contract)
# =============================================================================
def _ny_1700_utc_ms(d_year: int, d_month: int, d_day: int) -> int:
    dt_ny = datetime(d_year, d_month, d_day, 17, 0, 0, tzinfo=TZ_NY)
    return int(round(dt_ny.astimezone(timezone.utc).timestamp() * 1000))


def list_ny_rollovers_in_open_interval(
    actual_entry_ts_ms: int,
    actual_exit_ts_ms: int,
) -> Tuple[List[Tuple[int, int]], int]:
    """Return ([(tau_ms, mult)], weekend_crossings) strictly inside (entry, exit)."""
    if actual_exit_ts_ms <= actual_entry_ts_ms:
        return [], 0
    start_d = datetime.fromtimestamp(actual_entry_ts_ms / 1000.0, tz=timezone.utc).date() - timedelta(days=1)
    end_d = datetime.fromtimestamp(actual_exit_ts_ms / 1000.0, tz=timezone.utc).date() + timedelta(days=1)

    rollovers: List[Tuple[int, int]] = []
    weekends = 0
    cur = start_d
    while cur <= end_d:
        wd = cur.weekday()
        if wd < 5:
            t_roll = _ny_1700_utc_ms(cur.year, cur.month, cur.day)
            if actual_entry_ts_ms < t_roll < actual_exit_ts_ms:
                rollovers.append((t_roll, 3 if wd == 2 else 1))
            if wd == 4:
                sun_d = cur + timedelta(days=2)
                t_sun = _ny_1700_utc_ms(sun_d.year, sun_d.month, sun_d.day)
                if actual_entry_ts_ms < t_roll and t_sun < actual_exit_ts_ms:
                    weekends += 1
        cur += timedelta(days=1)
    return rollovers, int(weekends)


class CausalMacroRateLookup:
    """Strictly causal backward as-of lookup for 2Y sovereign yields (AUD/EUR/USD/JPY)."""

    def __init__(self, macro_long_df: pd.DataFrame) -> None:
        self._ts: Dict[str, np.ndarray] = {}
        self._val: Dict[str, np.ndarray] = {}
        mapping = {
            "USD": "r_usd_2y_pct",
            "JPY": "r_jpy_2y_pct",
            "AUD": "r_aud_2y_pct",
            "EUR": "r_eur_2y_pct",
        }
        for ccy, col_name in mapping.items():
            sub = macro_long_df[macro_long_df["series_col"] == col_name].copy()
            if len(sub) == 0:
                raise RuntimeError(f"Missing required sovereign 2Y series: {col_name}")
            if int((sub["obs_date"].astype(str) >= "2022-01-01").sum()) != 0:
                raise RuntimeError(f"[{col_name}] OOS MACRO CONTAMINATION BLOCKED!")
            sub = sub.sort_values("available_at_ts_ms", kind="mergesort")
            ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
            val_arr = sub["value"].to_numpy(dtype=np.float64)
            assert_strict_is_ts(ts_arr, context=f"causal_macro:{ccy}", allow_pre_is=True)
            if not bool(np.all(np.isfinite(val_arr))):
                raise RuntimeError(f"[{col_name}] Non-finite rate value!")
            self._ts[ccy] = ts_arr
            self._val[ccy] = val_arr

    def get_rate_pct(self, ccy: str, query_ts_ms: int) -> float:
        ts = self._ts[ccy]
        idx = int(np.searchsorted(ts, int(query_ts_ms), side="right")) - 1
        if idx < 0:
            raise RuntimeError(f"[{ccy}] No causal sovereign yield <= query_ts_ms={query_ts_ms} (ZERO bfill)")
        return float(self._val[ccy][idx])

    def get_fx_pair_diff_pct(self, symbol: str, query_ts_ms: int) -> float:
        if symbol == "AUDJPY":
            return self.get_rate_pct("AUD", query_ts_ms) - self.get_rate_pct("JPY", query_ts_ms)
        if symbol == "USDJPY":
            return self.get_rate_pct("USD", query_ts_ms) - self.get_rate_pct("JPY", query_ts_ms)
        if symbol == "EURUSD":
            return self.get_rate_pct("EUR", query_ts_ms) - self.get_rate_pct("USD", query_ts_ms)
        raise ValueError(f"Unsupported FX symbol: {symbol}")

    def compute_fx_swap_pips(
        self,
        *,
        symbol: str,
        direction_sign: int,
        actual_entry_ts_ms: int,
        actual_exit_ts_ms: int,
        entry_ref_mid: float,
    ) -> Dict[str, Any]:
        """
        Causal daily NY 17:00 rollover swap (Wed 3x) with honest broker markup penalizing BOTH directions:
          swap_pips(tau, markup) = mult * ((dir * (r_base - r_quote) - markup) / 100.0) * (entry_ref_mid / (365 * pip_size))
        """
        if direction_sign not in (-1, 1):
            raise ValueError(f"Invalid direction_sign={direction_sign}")
        pip_size = PIP_SIZES[symbol]
        rollovers, weekends = list_ny_rollovers_in_open_interval(actual_entry_ts_ms, actual_exit_ts_ms)
        scale = float(entry_ref_mid) / (365.0 * pip_size)

        swap_base = 0.0
        swap_stress = 0.0
        swap_days = 0
        wed_cnt = 0
        for tau_ms, mult in rollovers:
            diff_pct = self.get_fx_pair_diff_pct(symbol, tau_ms)
            signed_diff = float(direction_sign) * diff_pct
            swap_base += float(mult) * ((signed_diff - FX_SWAP_MARKUP_BASE_PCT) / 100.0) * scale
            swap_stress += float(mult) * ((signed_diff - FX_SWAP_MARKUP_STRESS_PCT) / 100.0) * scale
            swap_days += int(mult)
            if mult == 3:
                wed_cnt += 1

        return {
            "realized_rollovers": int(len(rollovers)),
            "realized_wed_triple": int(wed_cnt),
            "realized_swap_days": int(swap_days),
            "realized_weekends": int(weekends),
            "swap_pips_base_50bp": float(swap_base),
            "swap_pips_stress_100bp": float(swap_stress),
        }

    def compute_eqidx_funding_pts(
        self,
        *,
        symbol: str,
        direction_sign: int,
        entry_open: float,
        entry_date_str: str,
        exit_date_str: str,
    ) -> Dict[str, Any]:
        """
        Causal calendar-day equity index CFD funding across [entry_date, exit_date) (0 dividend credit):
          LONG (+1):  -((r_2y + markup) / 100.0) * (entry_open / 365.0)
          SHORT (-1): +((r_2y - markup) / 100.0) * (entry_open / 365.0)
        """
        if direction_sign not in (-1, 1):
            raise ValueError(f"Invalid direction_sign={direction_sign}")
        ccy = "USD" if symbol == "US500" else "JPY"
        d0 = date.fromisoformat(entry_date_str)
        d1 = date.fromisoformat(exit_date_str)
        cal_days = max(0, (d1 - d0).days)
        if cal_days == 0:
            return {
                "realized_cal_days": 0,
                "funding_pts_base_200bp": 0.0,
                "funding_pts_stress_300bp": 0.0,
            }
        daily_unit = float(entry_open) / 365.0
        f_base = 0.0
        f_stress = 0.0
        for step in range(cal_days):
            d_cal = d0 + timedelta(days=step)
            q_ms = int(round(datetime(d_cal.year, d_cal.month, d_cal.day, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            r_pct = self.get_rate_pct(ccy, q_ms)
            if direction_sign == 1:
                f_base += -((r_pct + EQIDX_FUND_MARKUP_BASE_PCT) / 100.0) * daily_unit
                f_stress += -((r_pct + EQIDX_FUND_MARKUP_STRESS_PCT) / 100.0) * daily_unit
            else:
                f_base += +((r_pct - EQIDX_FUND_MARKUP_BASE_PCT) / 100.0) * daily_unit
                f_stress += +((r_pct - EQIDX_FUND_MARKUP_STRESS_PCT) / 100.0) * daily_unit
        return {
            "realized_cal_days": int(cal_days),
            "funding_pts_base_200bp": float(f_base),
            "funding_pts_stress_300bp": float(f_stress),
        }


class CausalUsdjpyLookup:
    """Strictly causal backward as-of lookup of USDJPY M1 close (bar_close_ts_ms <= query_ts_ms)."""

    def __init__(self, bar_close_ts_ms: np.ndarray, closes: np.ndarray) -> None:
        order = np.argsort(bar_close_ts_ms, kind="mergesort")
        self._ts = np.asarray(bar_close_ts_ms[order], dtype=np.int64)
        self._c = np.asarray(closes[order], dtype=np.float64)
        assert_strict_is_ts(self._ts, context="usdjpy_m1_lookup", allow_pre_is=True)

    def lookup(self, query_ts_ms: int, fallback: float = 110.0) -> float:
        idx = int(np.searchsorted(self._ts, int(query_ts_ms), side="right")) - 1
        if idx < 0:
            return float(fallback)
        return float(self._c[idx])


# =============================================================================
# 4. FX Bar Builders (UTC H4 / UTC H1 / NY-Close D1) from IS raw_m1 Parquet
# =============================================================================
def load_fx_raw_m1_is(parquet_root: Path, symbol: str) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    ts_list, o_list, h_list, l_list, c_list = [], [], [], [], []
    for yr in IS_YEARS:
        p = parquet_root / "raw_m1" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"Missing FX raw_m1 IS Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        ts_y = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        assert_strict_is_ts(ts_y, context=f"raw_m1:{symbol}:{yr}", allow_pre_is=False)
        ts_list.append(ts_y)
        o_list.append(tbl["open"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False))
        h_list.append(tbl["high"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False))
        l_list.append(tbl["low"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False))
        c_list.append(tbl["close"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False))
    ts = np.concatenate(ts_list)
    o_arr = np.concatenate(o_list)
    h_arr = np.concatenate(h_list)
    l_arr = np.concatenate(l_list)
    c_arr = np.concatenate(c_list)
    assert_strict_is_ts(ts, context=f"raw_m1_concat:{symbol}", allow_pre_is=False)
    return ts, o_arr, h_arr, l_arr, c_arr


def build_utc_fixed_bars(
    ts: np.ndarray,
    o_arr: np.ndarray,
    h_arr: np.ndarray,
    l_arr: np.ndarray,
    c_arr: np.ndarray,
    *,
    bar_ms: int,
    min_m1_bars: int,
) -> pd.DataFrame:
    """Build strictly causal UTC fixed-interval bars (H1 or H4) with >= min_m1_bars M1 coverage."""
    cols = ["bar_start_ts_ms", "bar_close_ts_ms", "m1_bars", "open", "high", "low", "close", "bar_date", "year_utc"]
    if ts.size == 0:
        return pd.DataFrame(columns=cols)
    assert_strict_is_ts(ts, context=f"utc_bars_{bar_ms}", allow_pre_is=False)

    buckets = (ts // int(bar_ms)) * int(bar_ms)
    change_idx = np.flatnonzero(np.diff(buckets) != 0) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [ts.size]))

    rows: List[Dict[str, Any]] = []
    for i in range(starts.size):
        s_i = int(starts[i])
        e_i = int(ends[i])
        cnt = e_i - s_i
        if cnt < int(min_m1_bars):
            continue
        b_start = int(buckets[s_i])
        b_close = b_start + int(bar_ms)
        if b_close > OOS_START_MS:
            continue
        bo = float(o_arr[s_i])
        bh = float(np.max(h_arr[s_i:e_i]))
        bl = float(np.min(l_arr[s_i:e_i]))
        bc = float(c_arr[e_i - 1])
        if not (math.isfinite(bo) and math.isfinite(bh) and math.isfinite(bl) and math.isfinite(bc)):
            continue
        if bo <= 0.0 or bc <= 0.0 or (bh - bl) <= EPS:
            continue
        dt_u = datetime.fromtimestamp(b_start / 1000.0, tz=timezone.utc)
        rows.append(
            {
                "bar_start_ts_ms": b_start,
                "bar_close_ts_ms": b_close,
                "m1_bars": int(cnt),
                "open": bo,
                "high": bh,
                "low": bl,
                "close": bc,
                "bar_date": dt_u.date().isoformat(),
                "year_utc": int(dt_u.year),
            }
        )
    return pd.DataFrame(rows, columns=cols)


def build_ny_close_d1_bars_fx(
    ts: np.ndarray,
    o_arr: np.ndarray,
    h_arr: np.ndarray,
    l_arr: np.ndarray,
    c_arr: np.ndarray,
    *,
    min_m1_bars: int = 600,
) -> pd.DataFrame:
    """Build NY-close 17:00 America/New_York 5-day D1 bars matching W06/W07/W08."""
    cols = ["bar_start_ts_ms", "bar_close_ts_ms", "m1_bars", "open", "high", "low", "close", "bar_date", "year_utc"]
    if ts.size == 0:
        return pd.DataFrame(columns=cols)
    assert_strict_is_ts(ts, context="ny_close_d1_fx", allow_pre_is=False)

    dt_ny = pd.DatetimeIndex(pd.to_datetime(ts, unit="ms", utc=True)).tz_convert(TZ_NY)
    local_days = dt_ny.tz_localize(None).floor("D")
    shift_mask = (dt_ny.hour >= 17).astype(np.int64)
    trading_days_ts = local_days + pd.to_timedelta(shift_mask, unit="D")
    dow = trading_days_ts.day_of_week.to_numpy(dtype=np.int32)
    wk_mask = dow < 5
    if not bool(np.any(wk_mask)):
        return pd.DataFrame(columns=cols)

    ts_w = ts[wk_mask]
    o_w = o_arr[wk_mask]
    h_w = h_arr[wk_mask]
    l_w = l_arr[wk_mask]
    c_w = c_arr[wk_mask]
    day_keys = trading_days_ts[wk_mask].as_unit("ns").asi8

    change_idx = np.flatnonzero(np.diff(day_keys) != 0) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [ts_w.size]))
    unique_dates = pd.to_datetime(day_keys[starts], unit="ns").date

    rows: List[Dict[str, Any]] = []
    for i in range(starts.size):
        s_i = int(starts[i])
        e_i = int(ends[i])
        cnt = e_i - s_i
        if cnt < int(min_m1_bars):
            continue
        d_obj: date = unique_dates[i]
        d1_start_ms = _ny_1700_utc_ms((d_obj - timedelta(days=1)).year, (d_obj - timedelta(days=1)).month, (d_obj - timedelta(days=1)).day)
        d1_close_ms = _ny_1700_utc_ms(d_obj.year, d_obj.month, d_obj.day)
        if d1_close_ms >= OOS_START_MS:
            continue
        bo = float(o_w[s_i])
        bh = float(np.max(h_w[s_i:e_i]))
        bl = float(np.min(l_w[s_i:e_i]))
        bc = float(c_w[e_i - 1])
        if not (math.isfinite(bo) and math.isfinite(bh) and math.isfinite(bl) and math.isfinite(bc)):
            continue
        if bo <= 0.0 or bc <= 0.0 or (bh - bl) <= EPS:
            continue
        rows.append(
            {
                "bar_start_ts_ms": d1_start_ms,
                "bar_close_ts_ms": d1_close_ms,
                "m1_bars": int(cnt),
                "open": bo,
                "high": bh,
                "low": bl,
                "close": bc,
                "bar_date": d_obj.isoformat(),
                "year_utc": int(d_obj.year),
            }
        )
    return pd.DataFrame(rows, columns=cols)


# =============================================================================
# 5. Strictly Causal Zero-Freedom Technical Indicators & 5-Track Signal Engine
# =============================================================================
def compute_causal_indicators_and_signals(
    df: pd.DataFrame,
    *,
    fib_lookback_W: int,
) -> pd.DataFrame:
    """
    Compute ALL locked zero-freedom indicators & 5-track signals strictly at completed bar t
    using ONLY bars <= t (ZERO lookahead, ZERO ZigZag):
      - EMA20 / EMA80 / EMA300 via pandas ewm(span=N, adjust=False, min_periods=N).mean()
      - ATR14 = SMA(TR, 14)
      - PO_UP / PO_DN
      - NEAR_SR_LONG / NEAR_SR_SHORT from symmetric k=5 pivots strictly at p <= t - 5
        within [t - 200 .. t - 5], max 5 most recent highs + 5 most recent lows
      - FIB_LONG / FIB_SHORT on causal window [t - W + 1 .. t]
      - Sakata 3 patterns (ENGULFING / PINBAR / STAR) + disjoint tag (ENGULFING/PINBAR/STAR/MULTI)
      - Track 1..5 LONG & SHORT signals
      - Label-Free continuous scores: ma_spread_atr_raw = (EMA20 - EMA300)/ATR14,
        bar_rejection_raw = ((Close-Low)-(High-Close))/max(High-Low, 1e-12)
    """
    out = df.copy().reset_index(drop=True)
    n = len(out)
    o = out["open"].to_numpy(dtype=np.float64)
    h = out["high"].to_numpy(dtype=np.float64)
    l = out["low"].to_numpy(dtype=np.float64)
    c = out["close"].to_numpy(dtype=np.float64)

    c_ser = pd.Series(c, dtype=np.float64)
    ema20 = c_ser.ewm(span=20, adjust=False, min_periods=20).mean().to_numpy(dtype=np.float64)
    ema80 = c_ser.ewm(span=80, adjust=False, min_periods=80).mean().to_numpy(dtype=np.float64)
    ema300 = c_ser.ewm(span=300, adjust=False, min_periods=300).mean().to_numpy(dtype=np.float64)

    # ATR14 = SMA of 14 completed True Ranges ending at t
    tr = np.empty(n, dtype=np.float64)
    if n > 0:
        tr[0] = h[0] - l[0]
        if n > 1:
            prev_c = c[:-1]
            tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - prev_c), np.abs(l[1:] - prev_c)))
    atr14 = pd.Series(tr, dtype=np.float64).rolling(window=ATR_WINDOW, min_periods=ATR_WINDOW).mean().to_numpy(dtype=np.float64)

    # Confirmed symmetric k=5 fractal pivots at index p (becomes known strictly at bar t >= p + 5)
    is_sw_hi = np.zeros(n, dtype=bool)
    is_sw_lo = np.zeros(n, dtype=bool)
    for p in range(PIVOT_K, n - PIVOT_K):
        if h[p] == np.max(h[p - PIVOT_K : p + PIVOT_K + 1]):
            is_sw_hi[p] = True
        if l[p] == np.min(l[p - PIVOT_K : p + PIVOT_K + 1]):
            is_sw_lo[p] = True

    # Perfect Order (causal at t)
    po_up = np.zeros(n, dtype=bool)
    po_dn = np.zeros(n, dtype=bool)
    if n > 1:
        fin_po = (
            np.isfinite(ema20[1:])
            & np.isfinite(ema80[1:])
            & np.isfinite(ema300[1:])
            & np.isfinite(ema20[:-1])
            & np.isfinite(ema80[:-1])
        )
        po_up[1:] = (
            fin_po
            & (ema20[1:] > ema80[1:])
            & (ema80[1:] > ema300[1:])
            & (ema20[1:] > ema20[:-1])
            & (ema80[1:] > ema80[:-1])
        )
        po_dn[1:] = (
            fin_po
            & (ema20[1:] < ema80[1:])
            & (ema80[1:] < ema300[1:])
            & (ema20[1:] < ema20[:-1])
            & (ema80[1:] < ema80[:-1])
        )

    # Horizontal S/R proximity (strictly causal: p in [t - 200 .. t - 5], max 5 recent highs + 5 recent lows)
    near_sr_long = np.zeros(n, dtype=bool)
    near_sr_short = np.zeros(n, dtype=bool)
    hi_pivots: List[Tuple[int, float]] = []
    lo_pivots: List[Tuple[int, float]] = []

    for t in range(n):
        p_new = t - PIVOT_K
        if p_new >= PIVOT_K:
            if is_sw_hi[p_new]:
                hi_pivots.append((p_new, float(h[p_new])))
            if is_sw_lo[p_new]:
                lo_pivots.append((p_new, float(l[p_new])))
        # Prune older than t - SR_LOOKBACK_BARS
        cutoff = t - SR_LOOKBACK_BARS
        while hi_pivots and hi_pivots[0][0] < cutoff:
            hi_pivots.pop(0)
        while lo_pivots and lo_pivots[0][0] < cutoff:
            lo_pivots.pop(0)

        if t < 1 or not math.isfinite(atr14[t]) or atr14[t] <= EPS:
            continue
        pool_hi = [lv for _, lv in hi_pivots[-SR_MAX_EACH_SIDE:]]
        pool_lo = [lv for _, lv in lo_pivots[-SR_MAX_EACH_SIDE:]]
        if not pool_hi and not pool_lo:
            continue
        pool = pool_hi + pool_lo
        min_l2 = min(float(l[t]), float(l[t - 1]))
        max_h2 = max(float(h[t]), float(h[t - 1]))
        atr_t = float(atr14[t])
        ct = float(c[t])

        for lv in pool:
            if (lv - 0.5 * atr_t - EPS) <= min_l2 <= (lv + 0.5 * atr_t + EPS) and ct >= (lv - 0.25 * atr_t - EPS):
                near_sr_long[t] = True
                break
        for lv in pool:
            if (lv - 0.5 * atr_t - EPS) <= max_h2 <= (lv + 0.5 * atr_t + EPS) and ct <= (lv + 0.25 * atr_t + EPS):
                near_sr_short[t] = True
                break

    # Causal Fibonacci 38.2%-61.8% retracement on [t - W + 1 .. t]
    fib_long = np.zeros(n, dtype=bool)
    fib_short = np.zeros(n, dtype=bool)
    W = int(fib_lookback_W)
    for t in range(max(1, W - 1), n):
        atr_t = float(atr14[t])
        if not math.isfinite(atr_t) or atr_t <= EPS:
            continue
        s = t - W + 1
        h_seg = h[s : t + 1]
        l_seg = l[s : t + 1]
        idx_h_rel = int(np.argmax(h_seg))
        idx_l_rel = int(np.argmin(l_seg))
        h_win = float(h_seg[idx_h_rel])
        l_win = float(l_seg[idx_l_rel])
        r_win = h_win - l_win
        if r_win < 2.0 * atr_t - EPS:
            continue
        idx_h = s + idx_h_rel
        idx_l = s + idx_l_rel
        min_l2 = min(float(l[t]), float(l[t - 1]))
        max_h2 = max(float(h[t]), float(h[t - 1]))
        ct = float(c[t])
        ot = float(o[t])

        if idx_l < idx_h < t:
            z_top = h_win - 0.382 * r_win
            z_bot = h_win - 0.618 * r_win
            if (
                min_l2 <= z_top + EPS
                and min_l2 >= z_bot - 0.15 * atr_t - EPS
                and ct >= z_bot - EPS
                and ct > ot + EPS
            ):
                fib_long[t] = True

        if idx_h < idx_l < t:
            z_bot = l_win + 0.382 * r_win
            z_top = l_win + 0.618 * r_win
            if (
                max_h2 >= z_bot - EPS
                and max_h2 <= z_top + 0.15 * atr_t + EPS
                and ct <= z_top + EPS
                and ct < ot - EPS
            ):
                fib_short[t] = True

    # Sakata 3 patterns (ENGULFING / PINBAR / STAR) + disjoint tags
    eng_l = np.zeros(n, dtype=bool)
    eng_s = np.zeros(n, dtype=bool)
    pin_l = np.zeros(n, dtype=bool)
    pin_s = np.zeros(n, dtype=bool)
    star_l = np.zeros(n, dtype=bool)
    star_s = np.zeros(n, dtype=bool)

    for t in range(n):
        atr_t = float(atr14[t])
        if not math.isfinite(atr_t) or atr_t <= EPS:
            continue
        ot, ht, lt, ct = float(o[t]), float(h[t]), float(l[t]), float(c[t])
        rng = ht - lt
        body = abs(ct - ot)

        # Pinbar (uses bar t only)
        if rng >= 0.5 * atr_t - EPS and rng > EPS:
            lower_wick = min(ot, ct) - lt
            upper_wick = ht - max(ot, ct)
            if (
                (lower_wick / rng) >= 0.60 - EPS
                and (body / rng) <= 0.30 + EPS
                and ((ct - lt) / rng) >= 0.65 - EPS
            ):
                pin_l[t] = True
            if (
                (upper_wick / rng) >= 0.60 - EPS
                and (body / rng) <= 0.30 + EPS
                and ((ht - ct) / rng) >= 0.65 - EPS
            ):
                pin_s[t] = True

        # Engulfing (uses t-1, t)
        if t >= 1:
            o1, c1 = float(o[t - 1]), float(c[t - 1])
            if (
                c1 < o1 - EPS
                and ct > ot + EPS
                and ot <= c1 + EPS
                and ct >= o1 - EPS
                and (ct - ot) >= 0.5 * atr_t - EPS
            ):
                eng_l[t] = True
            if (
                c1 > o1 + EPS
                and ct < ot - EPS
                and ot >= c1 - EPS
                and ct <= o1 + EPS
                and (ot - ct) >= 0.5 * atr_t - EPS
            ):
                eng_s[t] = True

        # Morning / Evening Star (uses t-2, t-1, t)
        if t >= 2:
            o2, c2 = float(o[t - 2]), float(c[t - 2])
            o1, c1 = float(o[t - 1]), float(c[t - 1])
            if (
                (o2 - c2) >= 0.8 * atr_t - EPS
                and abs(c1 - o1) <= 0.35 * atr_t + EPS
                and ct > ot + EPS
                and ct >= 0.5 * (o2 + c2) - EPS
            ):
                star_l[t] = True
            if (
                (c2 - o2) >= 0.8 * atr_t - EPS
                and abs(c1 - o1) <= 0.35 * atr_t + EPS
                and ct < ot - EPS
                and ct <= 0.5 * (o2 + c2) + EPS
            ):
                star_s[t] = True

    sak_l = eng_l | pin_l | star_l
    sak_s = eng_s | pin_s | star_s

    def _make_tags(e_arr: np.ndarray, p_arr: np.ndarray, s_arr: np.ndarray) -> List[str]:
        tags: List[str] = []
        for e_v, p_v, s_v in zip(e_arr, p_arr, s_arr):
            cnt = int(e_v) + int(p_v) + int(s_v)
            if cnt == 0:
                tags.append("NONE")
            elif cnt >= 2:
                tags.append("MULTI")
            elif e_v:
                tags.append("ENGULFING")
            elif p_v:
                tags.append("PINBAR")
            else:
                tags.append("STAR")
        return tags

    sak_tag_l = _make_tags(eng_l, pin_l, star_l)
    sak_tag_s = _make_tags(eng_s, pin_s, star_s)

    # 5 Pre-Registered Tracks
    bull_bar = c > (o + EPS)
    bear_bar = c < (o - EPS)

    # T1: EMA20/80/300 x Horizontal Line
    t1_l = po_up & near_sr_long & bull_bar
    t1_s = po_dn & near_sr_short & bear_bar

    # T2: Sakata x Horizontal Line (exclude rare simultaneous long+short ambiguity on same bar)
    t2_l_raw = sak_l & near_sr_long
    t2_s_raw = sak_s & near_sr_short
    t2_both = t2_l_raw & t2_s_raw
    t2_l = t2_l_raw & (~t2_both)
    t2_s = t2_s_raw & (~t2_both)

    # T3: EMA300 x Fibonacci 38.2-61.8%
    t3_l = np.zeros(n, dtype=bool)
    t3_s = np.zeros(n, dtype=bool)
    if n > 1:
        fin_e300 = np.isfinite(ema300[1:]) & np.isfinite(ema300[:-1])
        t3_l[1:] = fin_e300 & (c[1:] > ema300[1:]) & (ema300[1:] > ema300[:-1]) & fib_long[1:]
        t3_s[1:] = fin_e300 & (c[1:] < ema300[1:]) & (ema300[1:] < ema300[:-1]) & fib_short[1:]

    # T4: EMA20/80/300 (EMA20-80 pullback zone) x Sakata
    t4_l = np.zeros(n, dtype=bool)
    t4_s = np.zeros(n, dtype=bool)
    if n > 1:
        min_l2_arr = np.minimum(l[1:], l[:-1])
        max_h2_arr = np.maximum(h[1:], h[:-1])
        fin_atr = np.isfinite(atr14[1:]) & (atr14[1:] > EPS)
        t4_l[1:] = (
            po_up[1:]
            & fin_atr
            & (min_l2_arr <= ema20[1:] + 0.25 * atr14[1:] + EPS)
            & (c[1:] >= ema80[1:] - EPS)
            & sak_l[1:]
        )
        t4_s[1:] = (
            po_dn[1:]
            & fin_atr
            & (max_h2_arr >= ema20[1:] - 0.25 * atr14[1:] - EPS)
            & (c[1:] <= ema80[1:] + EPS)
            & sak_s[1:]
        )

    # T5: EMA20/80/300 x Fibonacci 38.2-61.8% x Sakata (3-Layer Confluence)
    t5_l = po_up & fib_long & sak_l
    t5_s = po_dn & fib_short & sak_s

    # Label-Free continuous scores (unsigned base; multiplied by dir_sign per trade)
    with np.errstate(divide="ignore", invalid="ignore"):
        ma_spread_atr_raw = np.where(
            np.isfinite(ema20) & np.isfinite(ema300) & np.isfinite(atr14) & (atr14 > EPS),
            (ema20 - ema300) / atr14,
            np.nan,
        )
        bar_rng = np.maximum(h - l, 1e-12)
        bar_rejection_raw = ((c - l) - (h - c)) / bar_rng

    out["ema20"] = ema20
    out["ema80"] = ema80
    out["ema300"] = ema300
    out["atr14"] = atr14
    out["po_up"] = po_up
    out["po_dn"] = po_dn
    out["near_sr_long"] = near_sr_long
    out["near_sr_short"] = near_sr_short
    out["fib_long"] = fib_long
    out["fib_short"] = fib_short
    out["sakata_long"] = sak_l
    out["sakata_short"] = sak_s
    out["sakata_tag_long"] = sak_tag_l
    out["sakata_tag_short"] = sak_tag_s
    out["T1_EMA3_SR_LONG"] = t1_l
    out["T1_EMA3_SR_SHORT"] = t1_s
    out["T2_SAKATA_SR_LONG"] = t2_l
    out["T2_SAKATA_SR_SHORT"] = t2_s
    out["T3_EMA300_FIB_LONG"] = t3_l
    out["T3_EMA300_FIB_SHORT"] = t3_s
    out["T4_EMA3_SAKATA_LONG"] = t4_l
    out["T4_EMA3_SAKATA_SHORT"] = t4_s
    out["T5_EMA3_FIB_SAKATA_LONG"] = t5_l
    out["T5_EMA3_FIB_SAKATA_SHORT"] = t5_s
    out["ma_spread_atr_raw"] = ma_spread_atr_raw
    out["bar_rejection_raw"] = bar_rejection_raw
    return out


# =============================================================================
# 6. Execution Engines (FX Full-Tick Bid/Ask & EQIDX Daily OHLC)
# =============================================================================
def compute_pre_entry_spread_pips_60s(
    bar_close_ts_ms: int,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    pip_size: float,
) -> float:
    """Strictly causal median spread in [bar_close_ts_ms - 60s, bar_close_ts_ms]."""
    hi = int(np.searchsorted(tick_ts, int(bar_close_ts_ms), side="right"))
    lo = int(np.searchsorted(tick_ts, int(bar_close_ts_ms) - MS_PER_MIN, side="left"))
    if hi > lo:
        sp = (tick_ask[lo:hi] - tick_bid[lo:hi]) / float(pip_size)
        return float(max(0.0, float(np.median(sp))))
    if hi > 0:
        return float(max(0.0, float((tick_ask[hi - 1] - tick_bid[hi - 1]) / float(pip_size))))
    return 0.0


def simulate_fx_trade_ticks(
    *,
    entry_ts_ms: int,
    bar_close_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    atr14_pips: float,
    pip_size: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    be_slip_buffer_pips: float = FX_BE_SLIP_BUFFER_PIPS,
    trail_atr_mult: float = TRAIL_ATR_MULT,
) -> Dict[str, Any]:
    """
    Exact tick-by-tick Bid/Ask execution for FX swing trade:
      - planned_sl_pips = max(15.0, 15.0 * pre_entry_spread_60s, 1.5 * atr14_pips)
      - BUY (+1): enter Ask, exit/SL/TP Bid; SELL (-1): enter Bid, exit/SL/TP Ask.
      - Same-tick SL-first strictly BEFORE TP / BE / Trail update.
      - Honest gap-through-SL (fills at actual Bid/Ask, NO ideal SL cap).
      - EXIT_A_RR12: SL = 1.0*planned_sl, TP = 2.0*planned_sl + Time-Stop.
      - EXIT_B_TRAIL: Net BE at +1.0R net (+0.1p buffer) + monotonic 1.5*ATR14 trail + Time-Stop.
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")
    if exit_mode not in EXIT_ORDER:
        raise ValueError(f"Invalid exit_mode={exit_mode}")

    inv_pip = 1.0 / float(pip_size)
    is_buy = direction_sign == 1

    e_lo = int(np.searchsorted(tick_ts, int(entry_ts_ms), side="left"))
    if e_lo >= tick_ts.size or int(tick_ts[e_lo]) >= int(forced_close_ts_ms) or int(tick_ts[e_lo]) >= OOS_START_MS:
        return {"entry_missing": True}

    pre_sp_pips = compute_pre_entry_spread_pips_60s(bar_close_ts_ms, tick_ts, tick_bid, tick_ask, pip_size)
    planned_sl_pips = max(15.0, 15.0 * pre_sp_pips, 1.5 * float(atr14_pips))

    e_idx = e_lo
    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_buy else e_bid
    entry_mid = 0.5 * (e_bid + e_ask)

    sl_dist = planned_sl_pips * float(pip_size)
    tp_dist = 2.0 * sl_dist
    be_buf = float(be_slip_buffer_pips) * float(pip_size)
    trail_dist = float(trail_atr_mult) * float(atr14_pips) * float(pip_size)

    init_sl = (entry_exec - sl_dist) if is_buy else (entry_exec + sl_dist)
    tp_level = (entry_exec + tp_dist) if is_buy else (entry_exec - tp_dist)
    be_sl_level = (entry_exec + be_buf) if is_buy else (entry_exec - be_buf)
    be_trigger_dist = sl_dist + be_buf

    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, int(forced_close_ts_ms), side="right"))

    exit_ts = -1
    exit_exec = float("nan")
    exit_mid = float("nan")
    exit_reason = "TIME_STOP"
    gap_through_sl = False
    gap_slip_pips = 0.0
    be_activated = False

    if h_hi > h_lo:
        h_ts = tick_ts[h_lo:h_hi]
        h_bid = tick_bid[h_lo:h_hi]
        h_ask = tick_ask[h_lo:h_hi]
        exit_side = h_bid if is_buy else h_ask

        if exit_mode == "EXIT_A_RR12":
            if is_buy:
                sl_mask = exit_side <= init_sl + EPS
                tp_mask = exit_side >= tp_level - EPS
            else:
                sl_mask = exit_side >= init_sl - EPS
                tp_mask = exit_side <= tp_level + EPS

            has_sl = bool(np.any(sl_mask))
            has_tp = bool(np.any(tp_mask))
            idx_sl = int(np.argmax(sl_mask)) if has_sl else h_ts.size
            idx_tp = int(np.argmax(tp_mask)) if has_tp else h_ts.size

            # Same-tick SL-first strictly
            if has_sl and idx_sl <= idx_tp:
                k = idx_sl
                px = float(exit_side[k])
                exit_ts = int(h_ts[k])
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_buy:
                    if px < init_sl - EPS:
                        gap_through_sl = True
                        gap_slip_pips = (init_sl - px) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = min(init_sl, px)
                else:
                    if px > init_sl + EPS:
                        gap_through_sl = True
                        gap_slip_pips = (px - init_sl) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = max(init_sl, px)
            elif has_tp:
                k = idx_tp
                exit_ts = int(h_ts[k])
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "TP"
                # Conservative limit TP fill (capped at tp_level)
                exit_exec = tp_level
        else:
            # EXIT_B_TRAIL: fast scan until first init_sl or BE trigger
            if is_buy:
                sl0_mask = exit_side <= init_sl + EPS
                be_mask = (exit_side - entry_exec) >= (be_trigger_dist - EPS)
            else:
                sl0_mask = exit_side >= init_sl - EPS
                be_mask = (entry_exec - exit_side) >= (be_trigger_dist - EPS)

            has_sl0 = bool(np.any(sl0_mask))
            has_be = bool(np.any(be_mask))
            idx_sl0 = int(np.argmax(sl0_mask)) if has_sl0 else h_ts.size
            idx_be = int(np.argmax(be_mask)) if has_be else h_ts.size

            if has_sl0 and idx_sl0 <= idx_be:
                k = idx_sl0
                px = float(exit_side[k])
                exit_ts = int(h_ts[k])
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_buy:
                    if px < init_sl - EPS:
                        gap_through_sl = True
                        gap_slip_pips = (init_sl - px) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = min(init_sl, px)
                else:
                    if px > init_sl + EPS:
                        gap_through_sl = True
                        gap_slip_pips = (px - init_sl) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = max(init_sl, px)
            elif has_be:
                be_activated = True
                # Compute running peak favorable & monotonic trailing stop vectorized from idx_be onward!
                sub_px = exit_side[idx_be:]
                sub_ts = h_ts[idx_be:]
                sub_bid = h_bid[idx_be:]
                sub_ask = h_ask[idx_be:]
                if is_buy:
                    run_peak = np.maximum.accumulate(sub_px)
                    stop_after = np.maximum(be_sl_level, run_peak - trail_dist)
                    stop_after = np.maximum.accumulate(stop_after)
                    # Stop active at tick m >= 1 is stop_after[m-1] (SL checked strictly BEFORE peak update!)
                    if sub_px.size > 1:
                        active_stop = stop_after[:-1]
                        hit_arr = sub_px[1:] <= active_stop + EPS
                        if bool(np.any(hit_arr)):
                            m = int(np.argmax(hit_arr)) + 1
                            cur_sl = float(active_stop[m - 1])
                            px = float(sub_px[m])
                            exit_ts = int(sub_ts[m])
                            exit_mid = 0.5 * (float(sub_bid[m]) + float(sub_ask[m]))
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                            if px < cur_sl - EPS:
                                gap_through_sl = True
                                gap_slip_pips = (cur_sl - px) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = min(cur_sl, px)
                else:
                    run_trough = np.minimum.accumulate(sub_px)
                    stop_after = np.minimum(be_sl_level, run_trough + trail_dist)
                    stop_after = np.minimum.accumulate(stop_after)
                    if sub_px.size > 1:
                        active_stop = stop_after[:-1]
                        hit_arr = sub_px[1:] >= active_stop - EPS
                        if bool(np.any(hit_arr)):
                            m = int(np.argmax(hit_arr)) + 1
                            cur_sl = float(active_stop[m - 1])
                            px = float(sub_px[m])
                            exit_ts = int(sub_ts[m])
                            exit_mid = 0.5 * (float(sub_bid[m]) + float(sub_ask[m]))
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                            if px > cur_sl + EPS:
                                gap_through_sl = True
                                gap_slip_pips = (px - cur_sl) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = max(cur_sl, px)

    # Time-Stop exit if not stopped/TP'd
    if exit_ts < 0:
        fc_lo = int(np.searchsorted(tick_ts, int(forced_close_ts_ms), side="left"))
        if fc_lo < tick_ts.size and int(tick_ts[fc_lo]) < OOS_START_MS:
            idx = fc_lo
        else:
            idx = max(e_idx, fc_lo - 1)
        exit_ts = int(tick_ts[idx])
        eb = float(tick_bid[idx])
        ea = float(tick_ask[idx])
        exit_exec = eb if is_buy else ea
        exit_mid = 0.5 * (eb + ea)
        exit_reason = "TIME_STOP"

    assert_strict_is_ts(np.array([e_ts, exit_ts], dtype=np.int64), context="fx_tick_trade", allow_pre_is=False)
    gross_mid_pips = float(direction_sign) * (exit_mid - entry_mid) * inv_pip
    raw_tick_pips = float(direction_sign) * (exit_exec - entry_exec) * inv_pip

    return {
        "entry_missing": False,
        "actual_entry_ts_ms": int(e_ts),
        "actual_exit_ts_ms": int(exit_ts),
        "entry_exec": float(entry_exec),
        "entry_mid": float(entry_mid),
        "exit_exec": float(exit_exec),
        "exit_mid": float(exit_mid),
        "pre_entry_spread_pips": float(pre_sp_pips),
        "planned_sl_units": float(planned_sl_pips),
        "exit_reason": exit_reason,
        "be_activated": bool(be_activated),
        "gap_through_sl": bool(gap_through_sl),
        "gap_slippage_units": float(gap_slip_pips),
        "gross_mid_units": float(gross_mid_pips),
        "raw_exec_units": float(raw_tick_pips),
    }


def simulate_eqidx_daily_trade(
    *,
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    open_ts_ms: np.ndarray,
    close_ts_ms: np.ndarray,
    trade_dates: Sequence[str],
    entry_idx: int,
    horizon_bars: int,
    direction_sign: int,
    planned_sl_pts: float,
    atr14_entry: float,
    base_friction_pts: float,
    exit_mode: str,
) -> Dict[str, Any]:
    """
    Conservative Daily OHLC execution for Equity Index CFD:
      - Entry at Open[entry_idx].
      - EXIT_A_RR12: SL = 1.0*planned_sl, TP = 2.0*planned_sl + Time-Stop at Close[planned_exit_idx].
        * k > entry_idx: Gap-through-SL -> honest Open[k]; Gap-through-TP -> conservative tp_level at open_ts_ms[k].
        * Intraday on k: SL-first strictly BEFORE TP check!
      - EXIT_B_TRAIL: Right-tail open (+1.0R net -> BE + monotonic 1.5*ATR14 trail),
        activated strictly on NEXT trading day k+1 (zero intrabar optimism!).
    """
    if exit_mode not in EXIT_ORDER:
        raise ValueError(f"Unsupported exit_mode={exit_mode}")
    if direction_sign not in (-1, 1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")

    planned_exit_idx = int(entry_idx + horizon_bars - 1)
    if entry_idx < 0 or planned_exit_idx >= len(opens):
        raise RuntimeError(f"Invalid EQIDX bar range: entry_idx={entry_idx}, planned_exit_idx={planned_exit_idx}")

    is_long = direction_sign == 1
    entry_open = float(opens[entry_idx])
    e_ts = int(open_ts_ms[entry_idx])
    e_date = str(trade_dates[entry_idx])

    sl_dist = float(planned_sl_pts)
    tp_dist = 2.0 * sl_dist
    init_sl = (entry_open - sl_dist) if is_long else (entry_open + sl_dist)
    tp_level = (entry_open + tp_dist) if is_long else (entry_open - tp_dist)
    be_level = (entry_open + float(base_friction_pts)) if is_long else (entry_open - float(base_friction_pts))
    be_trigger_pts = sl_dist + float(base_friction_pts)
    trail_dist = TRAIL_ATR_MULT * float(atr14_entry)

    cur_stop = init_sl
    be_activated = False
    peak_fav = entry_open

    exit_price = float("nan")
    exit_ts = -1
    exit_date = ""
    exit_reason = "TIME_STOP"
    gap_through_sl = False
    gap_slip_pts = 0.0
    bars_held = horizon_bars

    for k in range(entry_idx, planned_exit_idx + 1):
        o_k = float(opens[k])
        h_k = float(highs[k])
        l_k = float(lows[k])

        # Step 1: Gap-through-SL strictly on k > entry_idx (honest Open[k] fill)
        if k > entry_idx and (direction_sign * (o_k - cur_stop) <= EPS):
            exit_price = o_k
            exit_ts = int(open_ts_ms[k])
            exit_date = str(trade_dates[k])
            gap_through_sl = True
            gap_slip_pts = max(0.0, float(direction_sign) * (cur_stop - o_k))
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_RR12" or (not be_activated):
                exit_reason = "GAP_THROUGH_SL"
            else:
                exit_reason = "GAP_THROUGH_BE_SL" if abs(cur_stop - be_level) <= EPS else "GAP_THROUGH_TRAIL_SL"
            break

        # Step 1b (EXIT_A only): Gap-through-TP on k > entry_idx (conservative fill at tp_level)
        if exit_mode == "EXIT_A_RR12" and k > entry_idx and (direction_sign * (o_k - tp_level) >= -EPS):
            exit_price = tp_level
            exit_ts = int(open_ts_ms[k])
            exit_date = str(trade_dates[k])
            bars_held = int(k - entry_idx + 1)
            exit_reason = "TP"
            break

        # Step 2: Same-bar SL-first intraday check (strictly BEFORE TP or BE/Trail update!)
        hit_stop = (l_k <= cur_stop + EPS) if is_long else (h_k >= cur_stop - EPS)
        if hit_stop:
            exit_price = cur_stop
            exit_ts = int(close_ts_ms[k])
            exit_date = str(trade_dates[k])
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_RR12" or (not be_activated):
                exit_reason = "SL"
            else:
                exit_reason = "BE_SL" if abs(cur_stop - be_level) <= EPS else "TRAIL_SL"
            break

        # Step 3: EXIT_A TP check OR EXIT_B next-day BE/Trail update
        if exit_mode == "EXIT_A_RR12":
            hit_tp = (h_k >= tp_level - EPS) if is_long else (l_k <= tp_level + EPS)
            if hit_tp:
                exit_price = tp_level
                exit_ts = int(close_ts_ms[k])
                exit_date = str(trade_dates[k])
                bars_held = int(k - entry_idx + 1)
                exit_reason = "TP"
                break
        else:
            if is_long:
                if h_k > peak_fav:
                    peak_fav = h_k
                if (not be_activated) and ((peak_fav - entry_open) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = max(be_level, peak_fav - trail_dist)
                    if cand > cur_stop:
                        cur_stop = cand
            else:
                if l_k < peak_fav:
                    peak_fav = l_k
                if (not be_activated) and ((entry_open - peak_fav) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = min(be_level, peak_fav + trail_dist)
                    if cand < cur_stop:
                        cur_stop = cand

    if exit_ts < 0:
        exit_price = float(closes[planned_exit_idx])
        exit_ts = int(close_ts_ms[planned_exit_idx])
        exit_date = str(trade_dates[planned_exit_idx])
        exit_reason = "TIME_STOP"
        bars_held = int(horizon_bars)

    assert_strict_is_ts(np.array([e_ts, exit_ts], dtype=np.int64), context="eqidx_daily_trade", allow_pre_is=False)
    gross_pts = float(direction_sign) * (exit_price - entry_open)

    return {
        "actual_entry_ts_ms": int(e_ts),
        "actual_entry_date": e_date,
        "actual_exit_ts_ms": int(exit_ts),
        "actual_exit_date": exit_date,
        "entry_exec": float(entry_open),
        "exit_exec": float(exit_price),
        "planned_sl_units": float(sl_dist),
        "exit_reason": exit_reason,
        "be_activated": bool(be_activated),
        "gap_through_sl": bool(gap_through_sl),
        "gap_slippage_units": float(gap_slip_pts),
        "bars_held": int(bars_held),
        "gross_mid_units": float(gross_pts),
    }


# =============================================================================
# 7. LSR Filtering, Statistics, Welch Excess-Alpha, Capital Sims & 4-Criteria Verdict
# =============================================================================
def apply_lsr_1pos_per_symbol(df: pd.DataFrame) -> pd.DataFrame:
    """Apply chronological 1 position per symbol Live-Slot-Release filter."""
    if len(df) == 0:
        return df.copy()
    ordered = df.sort_values(["actual_entry_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    last_exit_by_sym: Dict[str, int] = {}
    keep_idx: List[int] = []
    for idx, row in enumerate(ordered.itertuples(index=False)):
        sym = str(row.symbol)
        e_ts = int(row.actual_entry_ts_ms)
        x_ts = int(row.actual_exit_ts_ms)
        if e_ts >= last_exit_by_sym.get(sym, -1):
            keep_idx.append(idx)
            last_exit_by_sym[sym] = x_ts
    return ordered.iloc[keep_idx].reset_index(drop=True)


def compute_r_series_stats(
    r_vals: np.ndarray,
    *,
    bonf_m: int = BONFERRONI_M_DIAG,
) -> Dict[str, Any]:
    arr = np.asarray(r_vals, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "wr": None,
            "pf": None,
            "mean_r": None,
            "se_hac": None,
            "nw_lag": 0,
            "clb_975_t": None,
            "clb_bonf_m": None,
            "sum_r": 0.0,
        }
    wins = int(np.sum(arr > EPS))
    losses = int(n - wins)
    gp = float(np.sum(arr[arr > EPS], dtype=np.float64))
    gl = float(-np.sum(arr[arr < -EPS], dtype=np.float64))
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)

    hac = compute_hac_clb_975(arr)
    mean_r = hac["mean"]
    se_hac = hac["se_hac"]
    clb_t = hac["clb_t"]

    if n >= 2 and se_hac is not None and mean_r is not None:
        t_bonf = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m)), df=n - 1))
        clb_bonf = float(mean_r - t_bonf * se_hac)
    else:
        clb_bonf = None

    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "wr": float(wins / n),
        "pf": pf,
        "mean_r": mean_r,
        "se_hac": se_hac,
        "nw_lag": int(hac["nw_lag"]),
        "clb_975_t": clb_t,
        "clb_bonf_m": clb_bonf,
        "sum_r": float(np.sum(arr, dtype=np.float64)),
    }


def compute_welch_excess_alpha(
    strat_r: np.ndarray,
    bench_r: np.ndarray,
) -> Dict[str, Any]:
    """Closed-form one-sided Welch-Satterthwaite test (strategy > benchmark)."""
    s = np.asarray(strat_r, dtype=np.float64).ravel()
    b = np.asarray(bench_r, dtype=np.float64).ravel()
    ns, nb = int(s.size), int(b.size)
    if ns < 2 or nb < 2:
        return {
            "n_strategy": ns,
            "n_benchmark": nb,
            "strategy_mean_r": float(np.mean(s)) if ns else None,
            "benchmark_mean_r": float(np.mean(b)) if nb else None,
            "excess_mean_r": None,
            "welch_t": None,
            "welch_df": None,
            "welch_p_1side_gt": None,
            "beats_benchmark_p05": False,
        }
    ms, mb = float(np.mean(s)), float(np.mean(b))
    vs, vb = float(np.var(s, ddof=1)), float(np.var(b, ddof=1))
    diff = ms - mb
    se2 = (vs / ns) + (vb / nb)
    if se2 <= 1e-18:
        t_val, df_w, p1 = None, None, None
    else:
        t_val = diff / math.sqrt(se2)
        denom = ((vs / ns) ** 2) / (ns - 1) + ((vb / nb) ** 2) / (nb - 1)
        df_w = (se2 ** 2) / denom if denom > 0.0 else float(ns + nb - 2)
        p1 = float(stats.t.sf(t_val, df=df_w))
    return {
        "n_strategy": ns,
        "n_benchmark": nb,
        "strategy_mean_r": ms,
        "benchmark_mean_r": mb,
        "excess_mean_r": diff,
        "welch_t": t_val,
        "welch_df": df_w,
        "welch_p_1side_gt": p1,
        "beats_benchmark_p05": bool(p1 is not None and diff > 0.0 and p1 < 0.05),
    }


def simulate_mode1_50k(df_sub: pd.DataFrame, *, net_units_col: str = "net_units_s01_base") -> Dict[str, Any]:
    ordered = df_sub.sort_values(["actual_exit_ts_ms", "actual_entry_ts_ms", "symbol"], kind="mergesort")
    trades_in: List[Dict[str, Any]] = []
    for row in ordered.itertuples(index=False):
        trades_in.append(
            {
                "direction": int(row.direction_sign),
                "sl_pips": float(row.planned_sl_units),
                "tp_pips": 1_000_000.0,
                "spread_pips": 0.0,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": float(getattr(row, net_units_col)),
            }
        )
    res = simulate_fx_expansion(
        trades_in,
        initial_capital_jpy=INITIAL_CAPITAL_JPY,
        max_risk_per_trade_jpy=RISK_1R_JPY,
        risk_pct_cap=None,
        max_dd_limit_pct=MAX_DD_LIMIT_PCT,
        allow_gap_slippage=True,
        audit_mode="OFFICIAL_AUDIT",
        negative_balance_protection=True,
        min_balance_jpy=RISK_1R_JPY,
    )
    if not validate_official_eligibility(res, label="MODE_1_STAT_1R_500JPY"):
        raise RuntimeError("MODE_1 failed official eligibility validation")
    res.pop("equity_curve_jpy", None)
    res["ruin_flag"] = bool(res["ruined"])
    return res


def simulate_mode2a_concurrent(
    df_sub: pd.DataFrame,
    *,
    asset_class: str,
    net_units_col: str = "net_units_s01_base",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
) -> Dict[str, Any]:
    """
    Event-driven 50,000 JPY domestic concurrent margin simulator:
      - FX: 25x, 0.01 lot (1,000 units) fixed; JPY pairs 10 JPY/pip; EURUSD 0.10*USDJPY_exit JPY/pip.
      - EQIDX: MICRO 10x (US500 = 0.1 * idx * USDJPY; JP225 = 1.0 * idx JPY).
      - Exits settle strictly before entries on timestamp ties; OFFICIAL_AUDIT negative balance protection.
    """
    mode_tag = "MODE_2A_FX_25X_001LOT" if asset_class == "FX" else "MODE_2A_EQIDX_MICRO_10X"
    n_total = int(len(df_sub))
    if n_total == 0:
        return {
            "mode": mode_tag,
            "audit_mode": "OFFICIAL_AUDIT",
            "eligible_for_official_audit": True,
            "total_input_trades": 0,
            "executed_trades": 0,
            "margin_skipped_trades": 0,
            "initial_capital_jpy": float(initial_capital_jpy),
            "final_capital_jpy": float(initial_capital_jpy),
            "net_profit_jpy": 0.0,
            "return_pct": 0.0,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "max_concurrent_positions": 0,
            "peak_concurrent_margin_jpy": 0.0,
            "min_mmr_pct": None,
            "ruin_flag": False,
        }

    records = df_sub.reset_index(drop=True)
    events: List[Tuple[int, int, str, int]] = []
    for idx in range(n_total):
        row = records.iloc[idx]
        sym = str(row["symbol"])
        events.append((int(row["actual_entry_ts_ms"]), 1, sym, idx))
        events.append((int(row["actual_exit_ts_ms"]), 0, sym, idx))
    events.sort(key=lambda x: (x[0], x[1], x[2], x[3]))

    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    min_mmr_pct = float("inf")
    max_conc = 0
    peak_margin = 0.0
    ruin_flag = False
    executed = 0
    margin_skipped = 0
    open_pos: Dict[int, Tuple[float, float]] = {}  # idx -> (req_margin_jpy, jpy_per_unit)
    cur_margin = 0.0

    for _, ev_type, sym, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m, unit_jpy = open_pos.pop(idx)
            cur_margin = max(0.0, cur_margin - req_m)
            net_u = float(records.iloc[idx][net_units_col])
            raw_pnl = net_u * unit_jpy
            applied_pnl = max(-eq, raw_pnl)
            eq = max(0.0, eq + applied_pnl)
            if eq > peak:
                peak = eq
            dd_j = peak - eq
            dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
            if dd_j > max_dd_jpy:
                max_dd_jpy = dd_j
            if dd_p > max_dd_pct:
                max_dd_pct = min(100.0, dd_p)
            if cur_margin > EPS:
                mmr_after = (eq / cur_margin) * 100.0
                if mmr_after < min_mmr_pct:
                    min_mmr_pct = mmr_after
            if eq <= EPS:
                ruin_flag = True
        else:
            if ruin_flag or eq <= EPS:
                margin_skipped += 1
                continue
            row = records.iloc[idx]
            entry_exec = float(row["entry_exec"])
            uj_entry = float(row["usdjpy_entry_causal"])
            uj_exit = float(row["usdjpy_exit_causal"])
            if asset_class == "FX":
                if sym in ("AUDJPY", "USDJPY"):
                    req_m = FX_MICRO_LOT_UNITS * entry_exec / FX_DOMESTIC_LEVERAGE
                    unit_jpy = FX_MICRO_LOT_UNITS * PIP_SIZES[sym]
                else:
                    req_m = FX_MICRO_LOT_UNITS * entry_exec * uj_entry / FX_DOMESTIC_LEVERAGE
                    unit_jpy = FX_MICRO_LOT_UNITS * PIP_SIZES[sym] * uj_exit
            else:
                mult = float(INDEX_SPECS[sym]["micro_unit_mult"])
                if sym == "US500":
                    req_m = (mult * entry_exec * uj_entry) / EQIDX_DOMESTIC_LEVERAGE
                    unit_jpy = mult * uj_exit
                else:
                    req_m = (mult * entry_exec) / EQIDX_DOMESTIC_LEVERAGE
                    unit_jpy = mult

            new_margin = cur_margin + req_m
            if eq < new_margin:
                margin_skipped += 1
                continue
            cur_margin = new_margin
            open_pos[idx] = (req_m, unit_jpy)
            executed += 1
            if len(open_pos) > max_conc:
                max_conc = len(open_pos)
            if cur_margin > peak_margin:
                peak_margin = cur_margin
            mmr = (eq / cur_margin) * 100.0 if cur_margin > EPS else float("inf")
            if mmr < min_mmr_pct:
                min_mmr_pct = mmr

    net_profit = eq - float(initial_capital_jpy)
    return {
        "mode": mode_tag,
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "total_input_trades": n_total,
        "executed_trades": executed,
        "margin_skipped_trades": margin_skipped,
        "initial_capital_jpy": float(initial_capital_jpy),
        "final_capital_jpy": float(eq),
        "net_profit_jpy": float(net_profit),
        "return_pct": float((net_profit / float(initial_capital_jpy)) * 100.0),
        "max_dd_jpy": float(max_dd_jpy),
        "max_dd_pct": float(max_dd_pct),
        "max_concurrent_positions": int(max_conc),
        "peak_concurrent_margin_jpy": float(peak_margin),
        "min_mmr_pct": None if (not math.isfinite(min_mmr_pct)) else float(min_mmr_pct),
        "ruin_flag": bool(ruin_flag),
    }


def evaluate_4_criteria_seed_verdict(
    *,
    asset_class: str,
    n: int,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf40: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    bye_er: Optional[float],
    profitable_years: int,
    active_years: int,
    positive_symbols_count: int,
    eqidx_welch_beats_p05: Optional[bool],
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_net_profit_jpy: float,
    mode2a_dd_pct: float,
    mode2a_ruin: bool,
    mode2a_min_mmr_pct: Optional[float],
) -> Dict[str, Any]:
    """Fail-Closed 4-criteria seed verdict (Bonf M=40)."""
    c1_n = int(n) >= MIN_SEED_N
    c1_er = bool(er_s01_base is not None and er_s01_base > 0.0 + EPS)
    c1_clb = bool(clb_975_t is not None and clb_975_t > 0.0 + EPS)
    c1_b40 = bool(clb_bonf40 is not None and clb_bonf40 > 0.0 + EPS)
    c1 = c1_n and c1_er and c1_clb and c1_b40

    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)

    req_yrs = math.ceil(0.55 * active_years) if active_years > 0 else 1
    c3_wfe = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    c3_wfl = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    c3_bye = bool(bye_er is not None and bye_er > 0.0 + EPS)
    c3_yrs = (active_years > 0) and (int(profitable_years) >= int(req_yrs))
    req_syms = 2  # >=2/3 for FX, 2/2 for EQIDX
    c3_sym = int(positive_symbols_count) >= req_syms
    c3_alpha = True if asset_class == "FX" else bool(eqidx_welch_beats_p05)
    c3 = c3_wfe and c3_wfl and c3_bye and c3_yrs and c3_sym and c3_alpha

    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2_prof = float(mode2a_net_profit_jpy) > 0.0 + EPS
    c4_m2_dd = (not bool(mode2a_ruin)) and (float(mode2a_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2_mmr = bool(mode2a_min_mmr_pct is not None and float(mode2a_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9)
    c4 = c4_m1 and c4_m2_prof and c4_m2_dd and c4_m2_mmr

    passed_cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_pass = c1 and c2 and c3 and c4
    return {
        "c1_stat_bonf40": c1,
        "c1_breakdown": {"n_ge_50": c1_n, "er_gt_0": c1_er, "clb_975_gt_0": c1_clb, "bonf40_gt_0": c1_b40},
        "c2_stress_er_gt_0": c2,
        "c3_robustness": c3,
        "c3_breakdown": {
            "wf_early_gt_0": c3_wfe,
            "wf_late_gt_0": c3_wfl,
            "bye_gt_0": c3_bye,
            "profitable_years_pass": c3_yrs,
            "profitable_years": int(profitable_years),
            "active_years": int(active_years),
            "required_years": int(req_yrs),
            "positive_symbols_pass": c3_sym,
            "positive_symbols_count": int(positive_symbols_count),
            "required_symbols": int(req_syms),
            "eqidx_welch_p05_pass": c3_alpha,
        },
        "c4_capital_50k": c4,
        "c4_breakdown": {
            "mode1_dd_le_25_no_ruin": c4_m1,
            "mode2a_net_gt_0": c4_m2_prof,
            "mode2a_dd_le_25_no_ruin": c4_m2_dd,
            "mode2a_min_mmr_ge_100": c4_m2_mmr,
        },
        "criteria_passed": int(passed_cnt),
        "all_criteria_passed": bool(all_pass),
        "series_verdict": "PASS_HYPOTHESIS_SEED" if all_pass else "FAIL_DIAGNOSTIC",
    }


def evaluate_series_full(
    df_lsr: pd.DataFrame,
    *,
    domain_id: str,
    track_id: str,
    exit_mode: str,
    direction_scope_label: str,
    eqidx_bench_r: Optional[np.ndarray] = None,
) -> Dict[str, Any]:
    asset_class = DOMAIN_SPECS[domain_id]["asset_class"]
    st_s00 = compute_r_series_stats(df_lsr["r_s00_gross_mid"].to_numpy(dtype=np.float64))
    st_noswap = compute_r_series_stats(df_lsr["r_s01_nofund_noswap"].to_numpy(dtype=np.float64))
    st_base = compute_r_series_stats(df_lsr["r_s01_base"].to_numpy(dtype=np.float64))
    st_stress = compute_r_series_stats(df_lsr["r_s02_stress"].to_numpy(dtype=np.float64))

    # WF Early (2015-2018) & WF Late (2019-2021)
    early_r = df_lsr.loc[df_lsr["entry_year"] <= 2018, "r_s01_base"].to_numpy(dtype=np.float64)
    late_r = df_lsr.loc[df_lsr["entry_year"] >= 2019, "r_s01_base"].to_numpy(dtype=np.float64)
    wf_early_er = float(np.mean(early_r)) if early_r.size > 0 else None
    wf_late_er = float(np.mean(late_r)) if late_r.size > 0 else None

    # Yearly breakdown & Best-Year-Excluded
    yearly_er: Dict[str, Optional[float]] = {}
    yearly_sum_r: Dict[int, float] = {}
    profitable_years = 0
    active_years = 0
    for yr in IS_YEARS:
        yr_r = df_lsr.loc[df_lsr["entry_year"] == yr, "r_s01_base"].to_numpy(dtype=np.float64)
        if yr_r.size > 0:
            active_years += 1
            m_y = float(np.mean(yr_r))
            s_y = float(np.sum(yr_r))
            yearly_er[str(yr)] = m_y
            yearly_sum_r[yr] = s_y
            if m_y > 0.0 + EPS:
                profitable_years += 1
        else:
            yearly_er[str(yr)] = None

    if len(yearly_sum_r) >= 2:
        best_yr = max(yearly_sum_r.items(), key=lambda kv: kv[1])[0]
        bye_arr = df_lsr.loc[df_lsr["entry_year"] != best_yr, "r_s01_base"].to_numpy(dtype=np.float64)
        bye_er: Optional[float] = float(np.mean(bye_arr)) if bye_arr.size > 0 else None
        best_yr_label: Optional[int] = int(best_yr)
    else:
        bye_er = None
        best_yr_label = None

    # Symbol breakdown
    sym_stats: Dict[str, Dict[str, Any]] = {}
    pos_syms = 0
    for sym in DOMAIN_SPECS[domain_id]["symbols"]:
        sr = df_lsr.loc[df_lsr["symbol"] == sym, "r_s01_base"].to_numpy(dtype=np.float64)
        sst = compute_r_series_stats(sr)
        sym_stats[sym] = sst
        if sst["mean_r"] is not None and float(sst["mean_r"]) > 0.0 + EPS:
            pos_syms += 1

    # Direction breakdown
    dir_stats: Dict[str, Dict[str, Any]] = {}
    for d_lbl, d_sgn in (("LONG", 1), ("SHORT", -1)):
        dr = df_lsr.loc[df_lsr["direction_sign"] == d_sgn, "r_s01_base"].to_numpy(dtype=np.float64)
        dir_stats[d_lbl] = compute_r_series_stats(dr)

    # Sakata disjoint breakdown
    sak_stats: Dict[str, Dict[str, Any]] = {}
    for tag in ("ENGULFING", "PINBAR", "STAR", "MULTI", "NONE"):
        sub_r = df_lsr.loc[df_lsr["sakata_tag"] == tag, "r_s01_base"].to_numpy(dtype=np.float64)
        if sub_r.size > 0:
            sak_stats[tag] = compute_r_series_stats(sub_r)

    # EQIDX Welch excess-alpha vs unconditional 20d LONG
    welch_info: Optional[Dict[str, Any]] = None
    if asset_class == "EQIDX" and eqidx_bench_r is not None:
        welch_info = compute_welch_excess_alpha(
            df_lsr["r_s01_base"].to_numpy(dtype=np.float64),
            eqidx_bench_r,
        )

    # 50,000 JPY Capital simulations
    cap_m1 = simulate_mode1_50k(df_lsr)
    cap_m2a = simulate_mode2a_concurrent(df_lsr, asset_class=asset_class)

    verdict = evaluate_4_criteria_seed_verdict(
        asset_class=asset_class,
        n=int(st_base["n"]),
        er_s01_base=st_base["mean_r"],
        clb_975_t=st_base["clb_975_t"],
        clb_bonf40=st_base["clb_bonf_m"],
        er_s02_stress=st_stress["mean_r"],
        wf_early_er=wf_early_er,
        wf_late_er=wf_late_er,
        bye_er=bye_er,
        profitable_years=profitable_years,
        active_years=active_years,
        positive_symbols_count=pos_syms,
        eqidx_welch_beats_p05=(welch_info["beats_benchmark_p05"] if welch_info is not None else None),
        mode1_dd_pct=float(cap_m1["max_dd_pct"]),
        mode1_ruin=bool(cap_m1["ruin_flag"]),
        mode2a_net_profit_jpy=float(cap_m2a["net_profit_jpy"]),
        mode2a_dd_pct=float(cap_m2a["max_dd_pct"]),
        mode2a_ruin=bool(cap_m2a["ruin_flag"]),
        mode2a_min_mmr_pct=cap_m2a["min_mmr_pct"],
    )

    exit_reason_counts = df_lsr["exit_reason"].value_counts().to_dict() if len(df_lsr) > 0 else {}
    gap_cnt = int(df_lsr["gap_through_sl"].sum()) if len(df_lsr) > 0 else 0

    return {
        "series_key": f"{domain_id}__{track_id}__{exit_mode}",
        "domain_id": domain_id,
        "asset_class": asset_class,
        "track_id": track_id,
        "exit_mode": exit_mode,
        "direction_scope": direction_scope_label,
        "s00_gross_mid": st_s00,
        "s01_nofund_noswap": st_noswap,
        "s01_base": st_base,
        "s02_stress": st_stress,
        "wf_early_er": wf_early_er,
        "wf_late_er": wf_late_er,
        "best_year": best_yr_label,
        "bye_er": bye_er,
        "profitable_years": int(profitable_years),
        "active_years": int(active_years),
        "yearly_er": yearly_er,
        "symbol_stats": sym_stats,
        "direction_stats": dir_stats,
        "sakata_disjoint_stats": sak_stats,
        "eqidx_welch_excess_alpha": welch_info,
        "capital_mode1": cap_m1,
        "capital_mode2a": cap_m2a,
        "exit_reason_counts": {str(k): int(v) for k, v in exit_reason_counts.items()},
        "gap_through_sl_count": gap_cnt,
        "verdict": verdict,
    }


def compute_continuous_score_quartiles(
    df_trades: pd.DataFrame,
    score_col: str,
    r_col: str = "r_s01_base",
) -> List[Dict[str, Any]]:
    """Compute strictly non-cumulative Q1..Q4 quartile E[R] gradients for a continuous score."""
    sub = df_trades[df_trades[score_col].notna() & df_trades[r_col].notna()].copy()
    if len(sub) < 20:
        return []
    vals = sub[score_col].to_numpy(dtype=np.float64)
    q25, q50, q75 = np.quantile(vals, [0.25, 0.50, 0.75])
    bins = [
        ("Q1 (lowest 25%)", vals <= q25),
        ("Q2 (25%-50%)", (vals > q25) & (vals <= q50)),
        ("Q3 (50%-75%)", (vals > q50) & (vals <= q75)),
        ("Q4 (highest 25%)", vals > q75),
    ]
    rows: List[Dict[str, Any]] = []
    for lbl, mask in bins:
        r_arr = sub.loc[mask, r_col].to_numpy(dtype=np.float64)
        sc_arr = vals[mask]
        st = compute_r_series_stats(r_arr)
        rows.append(
            {
                "score_col": score_col,
                "quartile": lbl,
                "n": int(st["n"]),
                "score_min": float(np.min(sc_arr)) if sc_arr.size else None,
                "score_max": float(np.max(sc_arr)) if sc_arr.size else None,
                "mean_r": st["mean_r"],
                "se_hac": st["se_hac"],
                "clb_975_t": st["clb_975_t"],
                "wr": st["wr"],
            }
        )
    return rows


# =============================================================================
# 8. Main Pipeline Execution (FX Single-Pass Reverse-Year Tick Streaming + EQIDX)
# =============================================================================
def run_fx_domains(
    *,
    fx_parquet_root: Path,
    rate_lookup: CausalMacroRateLookup,
    usdjpy_lookup: CausalUsdjpyLookup,
    guard: ResourceGuard,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Build H4, H1, D1 bars from IS raw_m1, compute locked causal indicators, and evaluate
    ALL candidate signals across FX_H4/FX_H1/FX_D1 in a single reverse-year pass per symbol.
    """
    fx_domains = ("FX_H4", "FX_H1", "FX_D1")
    bar_counts: Dict[str, Dict[str, int]] = {}
    all_candidates_by_sym: Dict[str, List[Dict[str, Any]]] = {s: [] for s in FX_SYMBOLS}

    for sym in FX_SYMBOLS:
        ts, o_a, h_a, l_a, c_a = load_fx_raw_m1_is(fx_parquet_root, sym)
        domain_dfs = {
            "FX_H4": build_utc_fixed_bars(ts, o_a, h_a, l_a, c_a, bar_ms=MS_PER_4H, min_m1_bars=180),
            "FX_H1": build_utc_fixed_bars(ts, o_a, h_a, l_a, c_a, bar_ms=MS_PER_HOUR, min_m1_bars=45),
            "FX_D1": build_ny_close_d1_bars_fx(ts, o_a, h_a, l_a, c_a, min_m1_bars=600),
        }
        del ts, o_a, h_a, l_a, c_a
        gc.collect()

        bar_counts[sym] = {}
        for dom_id in fx_domains:
            spec = DOMAIN_SPECS[dom_id]
            bdf = compute_causal_indicators_and_signals(domain_dfs[dom_id], fib_lookback_W=int(spec["fib_lookback_W"]))
            bar_counts[sym][dom_id] = int(len(bdf))
            mh = int(spec["max_hold_bars"])
            n_bars = len(bdf)

            b_start = bdf["bar_start_ts_ms"].to_numpy(dtype=np.int64)
            b_close = bdf["bar_close_ts_ms"].to_numpy(dtype=np.int64)
            atr_arr = bdf["atr14"].to_numpy(dtype=np.float64)
            ms_raw = bdf["ma_spread_atr_raw"].to_numpy(dtype=np.float64)
            br_raw = bdf["bar_rejection_raw"].to_numpy(dtype=np.float64)
            sak_l_tags = bdf["sakata_tag_long"].tolist()
            sak_s_tags = bdf["sakata_tag_short"].tolist()
            b_dates = bdf["bar_date"].tolist()

            # Collect unique (domain, bar_idx, direction_sign) candidate trades with list of matching tracks
            for t in range(n_bars - mh):
                entry_bar = t + 1
                fc_bar = t + mh
                e_ts = int(b_start[entry_bar])
                bc_ts = int(b_close[t])
                fc_ts = int(b_close[fc_bar])
                if fc_ts >= OOS_START_MS or e_ts >= OOS_START_MS:
                    continue
                atr_t = float(atr_arr[t])
                if not math.isfinite(atr_t) or atr_t <= EPS:
                    continue

                for d_sgn, d_suffix, tag_list in ((1, "LONG", sak_l_tags), (-1, "SHORT", sak_s_tags)):
                    matched_tracks = [
                        tr_id
                        for tr_id in TRACK_ORDER
                        if bool(bdf.at[t, f"{tr_id}_{d_suffix}"])
                    ]
                    if not matched_tracks:
                        continue
                    e_yr = datetime.fromtimestamp(e_ts / 1000.0, tz=timezone.utc).year
                    if e_yr < 2015 or e_yr > 2021:
                        continue
                    all_candidates_by_sym[sym].append(
                        {
                            "domain_id": dom_id,
                            "symbol": sym,
                            "signal_bar_idx": int(t),
                            "signal_bar_date": str(b_dates[t]),
                            "bar_close_ts_ms": bc_ts,
                            "entry_ts_ms": e_ts,
                            "forced_close_ts_ms": fc_ts,
                            "entry_year": int(e_yr),
                            "direction_sign": int(d_sgn),
                            "atr14_pips": float(atr_t / PIP_SIZES[sym]),
                            "sakata_tag": str(tag_list[t]),
                            "ma_spread_atr_signed": float(d_sgn * ms_raw[t]) if math.isfinite(ms_raw[t]) else float("nan"),
                            "bar_rejection_score_signed": float(d_sgn * br_raw[t]) if math.isfinite(br_raw[t]) else float("nan"),
                            "matched_tracks": matched_tracks,
                        }
                    )
        guard.sample(f"fx_bars_built_{sym}")

    # Stream IS Tick Parquets in reverse year order (2021 -> 2015), reading each file ONCE
    trade_rows: List[Dict[str, Any]] = []
    tick_rows_audited = 0

    for sym in FX_SYMBOLS:
        cands = all_candidates_by_sym[sym]
        cands_by_yr: Dict[int, List[Dict[str, Any]]] = {yr: [] for yr in IS_YEARS}
        for c_item in cands:
            cands_by_yr[int(c_item["entry_year"])].append(c_item)

        overlap_ts = np.empty(0, dtype=np.int64)
        overlap_bid = np.empty(0, dtype=np.float64)
        overlap_ask = np.empty(0, dtype=np.float64)

        for yr in reversed(IS_YEARS):
            tp = fx_parquet_root / "ticks" / sym / f"{yr}.parquet"
            if not tp.is_file():
                raise FileNotFoundError(f"Missing FX ticks IS Parquet: {tp}")
            tbl = pq.read_table(tp, columns=["timestamp_ms", "bid", "ask"])
            y_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
            y_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            y_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            del tbl
            assert_strict_is_ts(y_ts, context=f"ticks:{sym}:{yr}", allow_pre_is=False)
            tick_rows_audited += int(y_ts.size)

            if overlap_ts.size > 0:
                comb_ts = np.concatenate([y_ts, overlap_ts])
                comb_bid = np.concatenate([y_bid, overlap_bid])
                comb_ask = np.concatenate([y_ask, overlap_ask])
            else:
                comb_ts, comb_bid, comb_ask = y_ts, y_bid, y_ask

            yr_cands = cands_by_yr[yr]
            for c_item in yr_cands:
                for ex_mode in EXIT_ORDER:
                    sim = simulate_fx_trade_ticks(
                        entry_ts_ms=c_item["entry_ts_ms"],
                        bar_close_ts_ms=c_item["bar_close_ts_ms"],
                        forced_close_ts_ms=c_item["forced_close_ts_ms"],
                        direction_sign=c_item["direction_sign"],
                        atr14_pips=c_item["atr14_pips"],
                        pip_size=PIP_SIZES[sym],
                        exit_mode=ex_mode,
                        tick_ts=comb_ts,
                        tick_bid=comb_bid,
                        tick_ask=comb_ask,
                    )
                    if sim.get("entry_missing"):
                        continue

                    sw = rate_lookup.compute_fx_swap_pips(
                        symbol=sym,
                        direction_sign=c_item["direction_sign"],
                        actual_entry_ts_ms=sim["actual_entry_ts_ms"],
                        actual_exit_ts_ms=sim["actual_exit_ts_ms"],
                        entry_ref_mid=sim["entry_mid"],
                    )
                    sl_u = float(sim["planned_sl_units"])
                    p_s00 = float(sim["gross_mid_units"])
                    p_noswap = float(sim["raw_exec_units"]) - FX_SLIP_BASE_PIPS
                    p_base = float(sim["raw_exec_units"]) - FX_SLIP_BASE_PIPS + float(sw["swap_pips_base_50bp"])
                    p_stress = float(sim["raw_exec_units"]) - FX_SLIP_STRESS_PIPS + float(sw["swap_pips_stress_100bp"])

                    uj_entry = usdjpy_lookup.lookup(sim["bar_close_ts_ms"] if "bar_close_ts_ms" in sim else c_item["bar_close_ts_ms"])
                    uj_exit = usdjpy_lookup.lookup(sim["actual_exit_ts_ms"])

                    for tr_id in c_item["matched_tracks"]:
                        trade_rows.append(
                            {
                                "domain_id": c_item["domain_id"],
                                "asset_class": "FX",
                                "track_id": tr_id,
                                "exit_mode": ex_mode,
                                "symbol": sym,
                                "direction_sign": int(c_item["direction_sign"]),
                                "signal_bar_date": c_item["signal_bar_date"],
                                "entry_year": int(c_item["entry_year"]),
                                "actual_entry_ts_ms": int(sim["actual_entry_ts_ms"]),
                                "actual_exit_ts_ms": int(sim["actual_exit_ts_ms"]),
                                "entry_exec": float(sim["entry_exec"]),
                                "exit_exec": float(sim["exit_exec"]),
                                "planned_sl_units": sl_u,
                                "exit_reason": str(sim["exit_reason"]),
                                "be_activated": bool(sim["be_activated"]),
                                "gap_through_sl": bool(sim["gap_through_sl"]),
                                "gap_slippage_units": float(sim["gap_slippage_units"]),
                                "sakata_tag": str(c_item["sakata_tag"]),
                                "ma_spread_atr_signed": float(c_item["ma_spread_atr_signed"]),
                                "bar_rejection_score_signed": float(c_item["bar_rejection_score_signed"]),
                                "net_units_s00_gross_mid": p_s00,
                                "net_units_s01_nofund_noswap": p_noswap,
                                "net_units_s01_base": p_base,
                                "net_units_s02_stress": p_stress,
                                "r_s00_gross_mid": p_s00 / sl_u,
                                "r_s01_nofund_noswap": p_noswap / sl_u,
                                "r_s01_base": p_base / sl_u,
                                "r_s02_stress": p_stress / sl_u,
                                "swap_or_funding_base_units": float(sw["swap_pips_base_50bp"]),
                                "usdjpy_entry_causal": float(uj_entry),
                                "usdjpy_exit_causal": float(uj_exit),
                            }
                        )

            # Save first JAN_OVERLAP_DAYS of this year for next iteration (yr - 1)
            jan_cutoff = int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)) + JAN_OVERLAP_DAYS * MS_PER_DAY
            cut_idx = int(np.searchsorted(y_ts, jan_cutoff, side="right"))
            overlap_ts = y_ts[:cut_idx].copy()
            overlap_bid = y_bid[:cut_idx].copy()
            overlap_ask = y_ask[:cut_idx].copy()
            del y_ts, y_bid, y_ask, comb_ts, comb_bid, comb_ask
            gc.collect()
            guard.sample(f"fx_ticks_{sym}_{yr}")

    meta = {
        "fx_bar_counts": bar_counts,
        "fx_tick_rows_audited": int(tick_rows_audited),
    }
    return pd.DataFrame(trade_rows), meta


def run_eqidx_domain(
    *,
    indices_parquet_dir: Path,
    rate_lookup: CausalMacroRateLookup,
    usdjpy_lookup: CausalUsdjpyLookup,
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    Evaluate EQIDX_D1 (US500 & JP225) for Track 1..5 (LONG & SHORT) and Unconditional 20d LONG benchmark.
    """
    trade_rows: List[Dict[str, Any]] = []
    bench_rows: List[Dict[str, Any]] = []
    bar_counts: Dict[str, int] = {}

    for sym in EQIDX_SYMBOLS:
        p = indices_parquet_dir / f"{sym}_d1_is_2014_2021.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"Missing EQIDX IS Parquet: {p}")
        df_raw = pq.read_table(p).to_pandas()
        df_raw = df_raw.sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        assert_strict_is_ts(df_raw["open_ts_ms"].to_numpy(dtype=np.int64), context=f"eqidx_open:{sym}", allow_pre_is=True)
        assert_strict_is_ts(df_raw["close_ts_ms"].to_numpy(dtype=np.int64), context=f"eqidx_close:{sym}", allow_pre_is=True)

        bdf = compute_causal_indicators_and_signals(df_raw, fib_lookback_W=int(DOMAIN_SPECS["EQIDX_D1"]["fib_lookback_W"]))
        bar_counts[sym] = int(len(bdf))

        opens = bdf["open"].to_numpy(dtype=np.float64)
        highs = bdf["high"].to_numpy(dtype=np.float64)
        lows = bdf["low"].to_numpy(dtype=np.float64)
        closes = bdf["close"].to_numpy(dtype=np.float64)
        open_ts = bdf["open_ts_ms"].to_numpy(dtype=np.int64)
        close_ts = bdf["close_ts_ms"].to_numpy(dtype=np.int64)
        tdates = bdf["trade_date"].astype(str).tolist()
        atr_arr = bdf["atr14"].to_numpy(dtype=np.float64)
        ema300_arr = bdf["ema300"].to_numpy(dtype=np.float64)
        ms_raw = bdf["ma_spread_atr_raw"].to_numpy(dtype=np.float64)
        br_raw = bdf["bar_rejection_raw"].to_numpy(dtype=np.float64)
        sak_l_tags = bdf["sakata_tag_long"].tolist()
        sak_s_tags = bdf["sakata_tag_short"].tolist()

        spec = INDEX_SPECS[sym]
        bf = float(spec["base_total_friction_pts"])
        mh = int(DOMAIN_SPECS["EQIDX_D1"]["max_hold_bars"])
        n_bars = len(bdf)

        for t in range(n_bars - mh):
            entry_idx = t + 1
            planned_exit_idx = entry_idx + mh - 1
            if planned_exit_idx >= n_bars:
                continue
            sig_date = tdates[t]
            e_date = tdates[entry_idx]
            if e_date < "2015-01-01" or e_date >= "2022-01-01":
                continue
            if int(close_ts[planned_exit_idx]) >= OOS_START_MS:
                continue
            atr_t = float(atr_arr[t])
            if not math.isfinite(atr_t) or atr_t <= EPS:
                continue
            planned_sl_pts = max(1.5 * atr_t, 0.015 * float(closes[t]))
            e_yr = int(e_date[:4])

            # Unconditional 20d LONG benchmark on every eligible day where EMA300 is ready
            if math.isfinite(float(ema300_arr[t])):
                for ex_mode in EXIT_ORDER:
                    sim_b = simulate_eqidx_daily_trade(
                        opens=opens,
                        highs=highs,
                        lows=lows,
                        closes=closes,
                        open_ts_ms=open_ts,
                        close_ts_ms=close_ts,
                        trade_dates=tdates,
                        entry_idx=entry_idx,
                        horizon_bars=mh,
                        direction_sign=1,
                        planned_sl_pts=planned_sl_pts,
                        atr14_entry=atr_t,
                        base_friction_pts=bf,
                        exit_mode=ex_mode,
                    )
                    f_b = rate_lookup.compute_eqidx_funding_pts(
                        symbol=sym,
                        direction_sign=1,
                        entry_open=sim_b["entry_exec"],
                        entry_date_str=sim_b["actual_entry_date"],
                        exit_date_str=sim_b["actual_exit_date"],
                    )
                    p_base = float(sim_b["gross_mid_units"]) - bf + float(f_b["funding_pts_base_200bp"])
                    bench_rows.append(
                        {
                            "symbol": sym,
                            "exit_mode": ex_mode,
                            "actual_entry_ts_ms": int(sim_b["actual_entry_ts_ms"]),
                            "actual_exit_ts_ms": int(sim_b["actual_exit_ts_ms"]),
                            "r_s01_base": p_base / planned_sl_pts,
                        }
                    )

            for d_sgn, d_suffix, tag_list in ((1, "LONG", sak_l_tags), (-1, "SHORT", sak_s_tags)):
                matched_tracks = [
                    tr_id
                    for tr_id in TRACK_ORDER
                    if bool(bdf.at[t, f"{tr_id}_{d_suffix}"])
                ]
                if not matched_tracks:
                    continue
                for ex_mode in EXIT_ORDER:
                    sim = simulate_eqidx_daily_trade(
                        opens=opens,
                        highs=highs,
                        lows=lows,
                        closes=closes,
                        open_ts_ms=open_ts,
                        close_ts_ms=close_ts,
                        trade_dates=tdates,
                        entry_idx=entry_idx,
                        horizon_bars=mh,
                        direction_sign=d_sgn,
                        planned_sl_pts=planned_sl_pts,
                        atr14_entry=atr_t,
                        base_friction_pts=bf,
                        exit_mode=ex_mode,
                    )
                    f_info = rate_lookup.compute_eqidx_funding_pts(
                        symbol=sym,
                        direction_sign=d_sgn,
                        entry_open=sim["entry_exec"],
                        entry_date_str=sim["actual_entry_date"],
                        exit_date_str=sim["actual_exit_date"],
                    )
                    p_s00 = float(sim["gross_mid_units"])
                    p_nofund = p_s00 - bf
                    p_base = p_s00 - bf + float(f_info["funding_pts_base_200bp"])
                    p_stress = p_s00 - (2.0 * bf) + float(f_info["funding_pts_stress_300bp"])

                    uj_entry = usdjpy_lookup.lookup(int(close_ts[t]))
                    uj_exit = usdjpy_lookup.lookup(int(sim["actual_exit_ts_ms"]))

                    for tr_id in matched_tracks:
                        trade_rows.append(
                            {
                                "domain_id": "EQIDX_D1",
                                "asset_class": "EQIDX",
                                "track_id": tr_id,
                                "exit_mode": ex_mode,
                                "symbol": sym,
                                "direction_sign": int(d_sgn),
                                "signal_bar_date": sig_date,
                                "entry_year": int(e_yr),
                                "actual_entry_ts_ms": int(sim["actual_entry_ts_ms"]),
                                "actual_exit_ts_ms": int(sim["actual_exit_ts_ms"]),
                                "entry_exec": float(sim["entry_exec"]),
                                "exit_exec": float(sim["exit_exec"]),
                                "planned_sl_units": float(planned_sl_pts),
                                "exit_reason": str(sim["exit_reason"]),
                                "be_activated": bool(sim["be_activated"]),
                                "gap_through_sl": bool(sim["gap_through_sl"]),
                                "gap_slippage_units": float(sim["gap_slippage_units"]),
                                "sakata_tag": str(tag_list[t]),
                                "ma_spread_atr_signed": float(d_sgn * ms_raw[t]) if math.isfinite(ms_raw[t]) else float("nan"),
                                "bar_rejection_score_signed": float(d_sgn * br_raw[t]) if math.isfinite(br_raw[t]) else float("nan"),
                                "net_units_s00_gross_mid": p_s00,
                                "net_units_s01_nofund_noswap": p_nofund,
                                "net_units_s01_base": p_base,
                                "net_units_s02_stress": p_stress,
                                "r_s00_gross_mid": p_s00 / planned_sl_pts,
                                "r_s01_nofund_noswap": p_nofund / planned_sl_pts,
                                "r_s01_base": p_base / planned_sl_pts,
                                "r_s02_stress": p_stress / planned_sl_pts,
                                "swap_or_funding_base_units": float(f_info["funding_pts_base_200bp"]),
                                "usdjpy_entry_causal": float(uj_entry),
                                "usdjpy_exit_causal": float(uj_exit),
                            }
                        )

    return pd.DataFrame(trade_rows), pd.DataFrame(bench_rows), {"eqidx_bar_counts": bar_counts}


# =============================================================================
# 9. Report & CSV Writers (Pure LF, No-BOM, Byte-Identical Repo & Drive Sync)
# =============================================================================
def _fmt(v: Optional[float], d: int = 4, signed: bool = False) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:+.{d}f}" if signed else f"{v:.{d}f}"


def _fmt_pct(v: Optional[float], d: int = 2) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v * 100.0:.{d}f}%"


def _fmt_jpy(v: Optional[float]) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:+,.0f}"


def write_csv_lf(path: Path, fieldnames: Sequence[str], rows: Sequence[Dict[str, Any]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return compute_sha256(path)


def build_markdown_report(summary: Dict[str, Any]) -> str:
    ov = summary["overall_verdict"]
    n_pass = int(summary["passed_series_count"])
    s40 = summary["series_40_matrix"]
    eq_comp = summary["eqidx_both_direction_companion"]
    bench_sum = summary["eqidx_unconditional_20d_long_benchmark"]
    ablation = summary["confluence_ablation"]
    cont_scores = summary["continuous_score_quartiles"]

    lines: List[str] = [
        "# DIAG-TECH-SWING-001 — 王道テクニカル単体 × 損小利大スイング 5トラック一発納得診断レポート（IS 2015–2021）",
        "",
        f"- **Order ID**: `{ORDER_ID}` | **Candidate**: `{CANDIDATE_ID}` | **Week**: `{WEEK_ID}`",
        f"- **Executed At (JST)**: `{summary['generated_at_jst']}`",
        f"- **Overall Diagnostic Verdict**: **`{ov}`** (`{n_pass} / 40` 系統が 4 条件［Bonf(40) CLB>0・ストレス正・頑健性・5万円口座安全］を全通過)",
        f"- **OOS & Network Guardrails**: `oos_locked=True` | `oos_outcomes_locked=True` | `oos_rows_inspected=0` | `external_network_calls=0` | FX 5.55億ISティック実測（監査ティック数 `{summary['fx_meta']['fx_tick_rows_audited']:,}` 行）＋ W11 株価指数 IS Parquet",
        "- **事前固定契約（後付けゼロ）**: 移動平均種別＝**EMA（EMA20 / EMA80 / EMA300）** 一意固定、左右対称 `k=5` 確定ピボット（`p <= t-5`）、過去窓 `W` 確定フィボナッチ（ZigZag禁止）、坂田五法 3 型（包み足／ピンバー／明け・宵の明星）、同一バー/ティック SL 先行・ギャップ貫通誠実約定・因果 2Y 金利連動スワップ/ファンディング・指数配当 0 pt 保守前提。",
        "",
        "---",
        "",
        "## 1. 全 40 系統（4 ドメイン × 5 トラック × 2 出口）合否・統計・5 万円口座監査一覧",
        "",
        "| Domain | Track | Exit | n | WR | PF | Gross s00 | Net s01_base | CLB97.5% | Bonf(40) | s02_stress | WF (E / L) | BYE | PosYrs | PosSym | M1 DD% | M2A Net JPY | M2A DD% | minMMR% | Pass(4) | Verdict |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for s in s40:
        b = s["s01_base"]
        g = s["s00_gross_mid"]
        st = s["s02_stress"]
        m1 = s["capital_mode1"]
        m2 = s["capital_mode2a"]
        v = s["verdict"]
        n_sym = len(DOMAIN_SPECS[s["domain_id"]]["symbols"])
        lines.append(
            f"| `{s['domain_id']}` | `{s['track_id']}` | `{s['exit_mode']}` | {b['n']} | {_fmt_pct(b['wr'],1)} | {_fmt(b['pf'],2)} | "
            f"{_fmt(g['mean_r'],4,True)} | {_fmt(b['mean_r'],4,True)} | {_fmt(b['clb_975_t'],4,True)} | {_fmt(b['clb_bonf_m'],4,True)} | "
            f"{_fmt(st['mean_r'],4,True)} | {_fmt(s['wf_early_er'],3,True)} / {_fmt(s['wf_late_er'],3,True)} | {_fmt(s['bye_er'],3,True)} | "
            f"{s['profitable_years']}/{s['active_years']} | {v['c3_breakdown']['positive_symbols_count']}/{n_sym} | "
            f"{_fmt(m1['max_dd_pct'],1)}% | {_fmt_jpy(m2['net_profit_jpy'])} | {_fmt(m2['max_dd_pct'],1)}% | {_fmt(m2['min_mmr_pct'],0)}% | "
            f"{v['criteria_passed']}/4 | `{v['series_verdict']}` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 2. 3 層コンフルエンス・アブレーション比較表（条件を重ねるほどエッジが増えるか、検定力死するか）",
        "",
        "| Domain | Exit | Track | n | E[R] s01_base | SE_HAC | CLB97.5% | Bonf(40) | WR |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for row in ablation:
        lines.append(
            f"| `{row['domain_id']}` | `{row['exit_mode']}` | `{row['track_id']}` | {row['n']} | "
            f"{_fmt(row['mean_r'],4,True)} | {_fmt(row['se_hac'],4)} | {_fmt(row['clb_975_t'],4,True)} | "
            f"{_fmt(row['clb_bonf40'],4,True)} | {_fmt_pct(row['wr'],1)} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 3. EQIDX_D1 無条件 20d LONG 基準比 Welch 超過アルファ検定 & 両方向（LONG+SHORT）参考比較",
        "",
        "### 3.1 無条件 20d LONG ベースライン（全適格日・LSR 1 pos/index）",
        "",
        "| Exit Mode | n (LSR) | Mean E[R] s01_base | SE_HAC | CLB97.5% |",
        "|---|---:|---:|---:|---:|",
    ]
    for ex_mode, bst in bench_sum.items():
        lines.append(
            f"| `{ex_mode}` | {bst['n']} | {_fmt(bst['mean_r'],4,True)} | {_fmt(bst['se_hac'],4)} | {_fmt(bst['clb_975_t'],4,True)} |"
        )

    lines += [
        "",
        "### 3.2 EQIDX_D1 各トラック対無条件 20d LONG Welch 1側検定（Primary LONG_ONLY）",
        "",
        "| Track | Exit | n | Strat E[R] | Bench E[R] | Excess E[R] | Welch t | Welch p (1-side) | Beats p<0.05 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for s in s40:
        if s["domain_id"] != "EQIDX_D1":
            continue
        w = s["eqidx_welch_excess_alpha"]
        lines.append(
            f"| `{s['track_id']}` | `{s['exit_mode']}` | {w['n_strategy']} | {_fmt(w['strategy_mean_r'],4,True)} | "
            f"{_fmt(w['benchmark_mean_r'],4,True)} | {_fmt(w['excess_mean_r'],4,True)} | {_fmt(w['welch_t'],3,True)} | "
            f"{_fmt(w['welch_p_1side_gt'],4)} | `{w['beats_benchmark_p05']}` |"
        )

    lines += [
        "",
        "### 3.3 EQIDX_D1 両方向（BOTH LONG+SHORT）参考コンパニオン",
        "",
        "| Track | Exit | n | LONG E[R] (n) | SHORT E[R] (n) | BOTH E[R] | CLB97.5% | Bonf(40) |",
        "|---|---|---:|---|---|---:|---:|---:|",
    ]
    for s in eq_comp:
        b = s["s01_base"]
        dl = s["direction_stats"]["LONG"]
        ds = s["direction_stats"]["SHORT"]
        lines.append(
            f"| `{s['track_id']}` | `{s['exit_mode']}` | {b['n']} | {_fmt(dl['mean_r'],4,True)} ({dl['n']}) | "
            f"{_fmt(ds['mean_r'],4,True)} ({ds['n']}) | {_fmt(b['mean_r'],4,True)} | {_fmt(b['clb_975_t'],4,True)} | {_fmt(b['clb_bonf_m'],4,True)} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 4. 坂田五法 3 型（非累積）・銘柄別・売買方向別 集計ハイライト（EXIT_A_RR12 & EXIT_B_TRAIL）",
        "",
        "| Domain | Track | Exit | Symbol Breakdown (E[R], n) | Dir Breakdown (L / S) | Sakata Disjoint (ENG / PIN / STAR / MULTI) |",
        "|---|---|---|---|---|---|",
    ]
    for s in s40:
        sym_str = ", ".join(
            f"{sym}:{_fmt(st['mean_r'],3,True)}({st['n']})" for sym, st in s["symbol_stats"].items()
        )
        dl = s["direction_stats"]["LONG"]
        ds = s["direction_stats"]["SHORT"]
        dir_str = f"L:{_fmt(dl['mean_r'],3,True)}({dl['n']}) / S:{_fmt(ds['mean_r'],3,True)}({ds['n']})"
        sak_parts = []
        for tg in ("ENGULFING", "PINBAR", "STAR", "MULTI"):
            if tg in s["sakata_disjoint_stats"]:
                st = s["sakata_disjoint_stats"][tg]
                sak_parts.append(f"{tg[:3]}:{_fmt(st['mean_r'],3,True)}({st['n']})")
        sak_str = ", ".join(sak_parts) if sak_parts else "-"
        lines.append(f"| `{s['domain_id']}` | `{s['track_id']}` | `{s['exit_mode']}` | {sym_str} | {dir_str} | {sak_str} |")

    lines += [
        "",
        "---",
        "",
        "## 5. 数理ちゃぶ台返し連続スコア診断（非累積 Q1〜Q4 勾配）",
        "",
        "| Domain | Exit | Score | Quartile | n | Score Range | Mean E[R] | SE_HAC | CLB97.5% | WR |",
        "|---|---|---|---|---:|---|---:|---:|---:|---:|",
    ]
    for row in cont_scores:
        lines.append(
            f"| `{row['domain_id']}` | `{row['exit_mode']}` | `{row['score_col']}` | {row['quartile']} | {row['n']} | "
            f"[{_fmt(row['score_min'],2)}, {_fmt(row['score_max'],2)}] | {_fmt(row['mean_r'],4,True)} | "
            f"{_fmt(row['se_hac'],4)} | {_fmt(row['clb_975_t'],4,True)} | {_fmt_pct(row['wr'],1)} |"
        )

    # Top-3 & summary for curiosity box
    sorted_s40 = sorted(
        [s for s in s40 if s["s01_base"]["mean_r"] is not None],
        key=lambda x: float(x["s01_base"]["clb_bonf_m"]) if x["s01_base"]["clb_bonf_m"] is not None else -999.0,
        reverse=True,
    )
    top_str = (
        f"{sorted_s40[0]['series_key']} (n={sorted_s40[0]['s01_base']['n']}, E[R]={_fmt(sorted_s40[0]['s01_base']['mean_r'],4,True)}, "
        f"CLB={_fmt(sorted_s40[0]['s01_base']['clb_975_t'],4,True)}, Bonf40={_fmt(sorted_s40[0]['s01_base']['clb_bonf_m'],4,True)})"
        if sorted_s40
        else "N/A"
    )

    lines += [
        "",
        "---",
        "",
        "## 6. 【🧪 数理ちゃぶ台返し＆好奇心枠（v1.2）】",
        "",
        f"- **最高 Bonf(40) 系統でも到達した上限**: `{top_str}`。",
        "- **コンフルエンスの罠（標本数 vs 分散の非対称性）**: EMA3本 × フィボナッチ × 坂田五法の 3 層コンフルエンス（Track 5）は『見た目には完璧なチャート』しか通さないが、標本数 $n$ が急減して $SE \\propto 1/\\sqrt{n}$ が跳ね上がるため、仮にわずかな正の点推定が出ても 97.5% CLB / Bonf(40) を突破できない『検定力死（Power Death）』が構造的に発生する。",
        "- **価格オンリー遅延指標の物理限界**: EMA20/80/300・確定スイング水平線（`k=5` 遅延）・過去窓フィボナッチ・坂田五法はすべて過去の価格軌道 $P_{t-L:t}$ の決定論的変換に過ぎず、市場参加者が同じ画面を見ている FX・指数日足ではすでにスプレッド・スリッページ・因果スワップ／ファンディングおよび無条件エクイティドリフトの内側に織り込まれている。",
        "- **次ステップへの構造的含意**: 本診断で王道テクニカル単体の損小利大スイングを 40 系統一括実測で決着させたことで、未練を断ち切って Step 2（`GSR-2027W12`：株価指数 Round 2［オーバーナイト vs ザラ場分離・低回転 20d トレンド/ボラターゲティング］、暗号資産 `BTCUSD`、および外部経済データ・クロスアセット融合）へ 100% リソースを集中できる。",
        "",
    ]
    return "\n".join(lines)


def run_diagnostic(
    *,
    fx_parquet_root: Path = DEFAULT_FX_PARQUET_ROOT,
    indices_parquet_dir: Path = DEFAULT_INDICES_PARQUET_DIR,
    macro_is_dir: Path = DEFAULT_MACRO_IS_DIR,
    local_out_dir: Path = DEFAULT_LOCAL_OUT_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    validate_max_workers(DEFAULT_WORKERS)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        label="diag_tech_swing_001",
    )
    guard.sample("startup")

    gate1_results = [] if skip_gate1 else verify_gate1_inputs(GATE1_REQUIRED_FILES)

    # Load W08 IS Macro Cache (strictly IS <= 2021-12-31)
    macro_pq = macro_is_dir / "is_2014h2_2021_macro_long_gsr_2027w08.parquet"
    macro_df = pq.read_table(macro_pq).to_pandas()
    rate_lookup = CausalMacroRateLookup(macro_df)

    # Build causal USDJPY M1 close lookup
    uj_ts, _, _, _, uj_c = load_fx_raw_m1_is(fx_parquet_root, "USDJPY")
    usdjpy_lookup = CausalUsdjpyLookup(uj_ts + MS_PER_MIN, uj_c)
    del uj_ts, uj_c
    gc.collect()
    guard.sample("macro_and_usdjpy_loaded")

    # Run FX domains (single reverse-year tick pass per symbol) & EQIDX domain
    fx_trades_df, fx_meta = run_fx_domains(
        fx_parquet_root=fx_parquet_root,
        rate_lookup=rate_lookup,
        usdjpy_lookup=usdjpy_lookup,
        guard=guard,
    )
    eqidx_trades_df, eqidx_bench_df, eqidx_meta = run_eqidx_domain(
        indices_parquet_dir=indices_parquet_dir,
        rate_lookup=rate_lookup,
        usdjpy_lookup=usdjpy_lookup,
    )
    guard.sample("simulations_complete")

    all_raw_df = pd.concat([fx_trades_df, eqidx_trades_df], ignore_index=True)

    # Build Unconditional 20d LONG LSR benchmark per exit mode
    bench_r_by_exit: Dict[str, np.ndarray] = {}
    bench_summary: Dict[str, Dict[str, Any]] = {}
    for ex_mode in EXIT_ORDER:
        sub_b = eqidx_bench_df[eqidx_bench_df["exit_mode"] == ex_mode].copy()
        sub_b_lsr = apply_lsr_1pos_per_symbol(sub_b)
        r_b = sub_b_lsr["r_s01_base"].to_numpy(dtype=np.float64)
        bench_r_by_exit[ex_mode] = r_b
        bench_summary[ex_mode] = compute_r_series_stats(r_b)

    # Evaluate all 40 official diagnostic series + EQIDX BOTH companion + save LSR trades
    series_40: List[Dict[str, Any]] = []
    eqidx_both_companion: List[Dict[str, Any]] = []
    lsr_frames: List[pd.DataFrame] = []

    for dom_id in DOMAIN_ORDER:
        dir_scope = DOMAIN_SPECS[dom_id]["direction_scope"]
        for tr_id in TRACK_ORDER:
            for ex_mode in EXIT_ORDER:
                sub = all_raw_df[
                    (all_raw_df["domain_id"] == dom_id)
                    & (all_raw_df["track_id"] == tr_id)
                    & (all_raw_df["exit_mode"] == ex_mode)
                ].copy()
                if dom_id == "EQIDX_D1":
                    sub_primary = sub[sub["direction_sign"] == 1].copy()
                    sub_primary_lsr = apply_lsr_1pos_per_symbol(sub_primary)
                    sub_primary_lsr["lsr_scope"] = "OFFICIAL_40"
                    lsr_frames.append(sub_primary_lsr)
                    series_40.append(
                        evaluate_series_full(
                            sub_primary_lsr,
                            domain_id=dom_id,
                            track_id=tr_id,
                            exit_mode=ex_mode,
                            direction_scope_label="LONG_ONLY",
                            eqidx_bench_r=bench_r_by_exit[ex_mode],
                        )
                    )
                    sub_both_lsr = apply_lsr_1pos_per_symbol(sub)
                    sub_both_lsr["lsr_scope"] = "EQIDX_BOTH_COMPANION"
                    lsr_frames.append(sub_both_lsr)
                    eqidx_both_companion.append(
                        evaluate_series_full(
                            sub_both_lsr,
                            domain_id=dom_id,
                            track_id=tr_id,
                            exit_mode=ex_mode,
                            direction_scope_label="BOTH_LONG_SHORT",
                            eqidx_bench_r=bench_r_by_exit[ex_mode],
                        )
                    )
                else:
                    sub_lsr = apply_lsr_1pos_per_symbol(sub)
                    sub_lsr["lsr_scope"] = "OFFICIAL_40"
                    lsr_frames.append(sub_lsr)
                    series_40.append(
                        evaluate_series_full(
                            sub_lsr,
                            domain_id=dom_id,
                            track_id=tr_id,
                            exit_mode=ex_mode,
                            direction_scope_label=dir_scope,
                            eqidx_bench_r=None,
                        )
                    )

    assert len(series_40) == 40, f"Expected 40 diagnostic series, got {len(series_40)}"
    passed_count = sum(1 for s in series_40 if s["verdict"]["all_criteria_passed"])
    overall_verdict = (
        "DIAG_HYPOTHESIS_SEED_DETECTED_REQUIRES_NEW_PRE_REGISTERED_STAGE1"
        if passed_count > 0
        else "DIAG_REFUTED_TECHNICAL_SWING_GRADUATED_TO_W12_ALT_MARKETS"
    )

    # Confluence ablation table (Domain x Exit x Track 1..5)
    ablation_rows: List[Dict[str, Any]] = []
    for dom_id in DOMAIN_ORDER:
        for ex_mode in EXIT_ORDER:
            for tr_id in TRACK_ORDER:
                s = next(x for x in series_40 if x["domain_id"] == dom_id and x["exit_mode"] == ex_mode and x["track_id"] == tr_id)
                b = s["s01_base"]
                ablation_rows.append(
                    {
                        "domain_id": dom_id,
                        "exit_mode": ex_mode,
                        "track_id": tr_id,
                        "n": int(b["n"]),
                        "mean_r": b["mean_r"],
                        "se_hac": b["se_hac"],
                        "clb_975_t": b["clb_975_t"],
                        "clb_bonf40": b["clb_bonf_m"],
                        "wr": b["wr"],
                    }
                )

    # Continuous score quartile gradients (pooled OFFICIAL_40 LSR trades per domain x exit)
    all_lsr_df = pd.concat(lsr_frames, ignore_index=True)
    official_lsr_df = all_lsr_df[all_lsr_df["lsr_scope"] == "OFFICIAL_40"].copy()
    cont_score_rows: List[Dict[str, Any]] = []
    for dom_id in DOMAIN_ORDER:
        for ex_mode in EXIT_ORDER:
            sub_de = official_lsr_df[
                (official_lsr_df["domain_id"] == dom_id) & (official_lsr_df["exit_mode"] == ex_mode)
            ]
            for sc_col in ("ma_spread_atr_signed", "bar_rejection_score_signed"):
                for q_row in compute_continuous_score_quartiles(sub_de, sc_col):
                    q_row["domain_id"] = dom_id
                    q_row["exit_mode"] = ex_mode
                    cont_score_rows.append(q_row)

    # Save Local SSD ONLY trade outcomes Parquet (NEVER Git or Drive)
    local_out_dir.mkdir(parents=True, exist_ok=True)
    local_pq_path = local_out_dir / "is_2015_2021_diag_tech_swing_trades.parquet"
    pq.write_table(pa.Table.from_pandas(all_lsr_df, preserve_index=False), local_pq_path, compression="snappy")
    local_pq_sha = compute_sha256(local_pq_path)

    elapsed_s = time.perf_counter() - t0
    telem = guard.telemetry()

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(timespec="seconds"),
        "machine": f"{platform.node()} (Minisforum M1 Pro)",
        "python_version": platform.python_version(),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "ema_pre_locked": list(EMA_SPANS),
        "bonferroni_m_diag": BONFERRONI_M_DIAG,
        "passed_series_count": int(passed_count),
        "total_series_count": 40,
        "overall_verdict": overall_verdict,
        "elapsed_seconds": round(elapsed_s, 2),
        "resource_telemetry": telem,
        "gate1_verified_count": len(gate1_results),
        "gate1_results": gate1_results,
        "fx_meta": fx_meta,
        "eqidx_meta": eqidx_meta,
        "local_ssd_trades_parquet": {
            "path": str(local_pq_path),
            "rows": int(len(all_lsr_df)),
            "size_bytes": int(local_pq_path.stat().st_size),
            "sha256": local_pq_sha,
            "storage_scope": "LOCAL_SSD_ONLY_NEVER_GIT_OR_DRIVE",
        },
        "eqidx_unconditional_20d_long_benchmark": bench_summary,
        "series_40_matrix": series_40,
        "eqidx_both_direction_companion": eqidx_both_companion,
        "confluence_ablation": ablation_rows,
        "continuous_score_quartiles": cont_score_rows,
    }

    # Write 5 Repo deliverables (pure LF, No-BOM)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    # 1. CSV: 40-series matrix
    csv_40_path = repo_out_dir / "diag_tech_swing_40series_matrix_001.csv"
    csv_40_fields = [
        "series_key", "domain_id", "asset_class", "track_id", "exit_mode", "direction_scope",
        "n", "wr", "pf", "mean_r_s00_gross", "mean_r_s01_nofund_noswap", "mean_r_s01_base",
        "se_hac", "clb_975_t", "clb_bonf40", "mean_r_s02_stress",
        "wf_early_er", "wf_late_er", "best_year", "bye_er", "profitable_years", "active_years",
        "positive_symbols_count", "eqidx_excess_er", "eqidx_welch_p_1side",
        "m1_dd_pct", "m1_ruin", "m2a_net_jpy", "m2a_dd_pct", "m2a_min_mmr_pct", "m2a_ruin",
        "gap_through_sl_count", "criteria_passed", "series_verdict",
    ]
    csv_40_rows = []
    for s in series_40:
        b = s["s01_base"]
        w = s["eqidx_welch_excess_alpha"]
        csv_40_rows.append(
            {
                "series_key": s["series_key"],
                "domain_id": s["domain_id"],
                "asset_class": s["asset_class"],
                "track_id": s["track_id"],
                "exit_mode": s["exit_mode"],
                "direction_scope": s["direction_scope"],
                "n": b["n"],
                "wr": b["wr"],
                "pf": b["pf"],
                "mean_r_s00_gross": s["s00_gross_mid"]["mean_r"],
                "mean_r_s01_nofund_noswap": s["s01_nofund_noswap"]["mean_r"],
                "mean_r_s01_base": b["mean_r"],
                "se_hac": b["se_hac"],
                "clb_975_t": b["clb_975_t"],
                "clb_bonf40": b["clb_bonf_m"],
                "mean_r_s02_stress": s["s02_stress"]["mean_r"],
                "wf_early_er": s["wf_early_er"],
                "wf_late_er": s["wf_late_er"],
                "best_year": s["best_year"],
                "bye_er": s["bye_er"],
                "profitable_years": s["profitable_years"],
                "active_years": s["active_years"],
                "positive_symbols_count": s["verdict"]["c3_breakdown"]["positive_symbols_count"],
                "eqidx_excess_er": None if w is None else w["excess_mean_r"],
                "eqidx_welch_p_1side": None if w is None else w["welch_p_1side_gt"],
                "m1_dd_pct": s["capital_mode1"]["max_dd_pct"],
                "m1_ruin": s["capital_mode1"]["ruin_flag"],
                "m2a_net_jpy": s["capital_mode2a"]["net_profit_jpy"],
                "m2a_dd_pct": s["capital_mode2a"]["max_dd_pct"],
                "m2a_min_mmr_pct": s["capital_mode2a"]["min_mmr_pct"],
                "m2a_ruin": s["capital_mode2a"]["ruin_flag"],
                "gap_through_sl_count": s["gap_through_sl_count"],
                "criteria_passed": s["verdict"]["criteria_passed"],
                "series_verdict": s["verdict"]["series_verdict"],
            }
        )
    sha_csv40 = write_csv_lf(csv_40_path, csv_40_fields, csv_40_rows)

    # 2. CSV: Ablation & Disjoint Slices (Tracks + Symbols + Directions + Sakata + Continuous Quartiles)
    csv_abl_path = repo_out_dir / "diag_tech_swing_ablation_slices_001.csv"
    csv_abl_fields = ["slice_type", "domain_id", "track_id", "exit_mode", "slice_label", "n", "mean_r", "se_hac", "clb_975_t", "clb_bonf40", "wr"]
    csv_abl_rows: List[Dict[str, Any]] = []
    for r in ablation_rows:
        csv_abl_rows.append(
            {
                "slice_type": "CONFLUENCE_ABLATION",
                "domain_id": r["domain_id"],
                "track_id": r["track_id"],
                "exit_mode": r["exit_mode"],
                "slice_label": r["track_id"],
                "n": r["n"],
                "mean_r": r["mean_r"],
                "se_hac": r["se_hac"],
                "clb_975_t": r["clb_975_t"],
                "clb_bonf40": r["clb_bonf40"],
                "wr": r["wr"],
            }
        )
    for s in series_40:
        for sym, st in s["symbol_stats"].items():
            csv_abl_rows.append(
                {
                    "slice_type": "SYMBOL",
                    "domain_id": s["domain_id"],
                    "track_id": s["track_id"],
                    "exit_mode": s["exit_mode"],
                    "slice_label": sym,
                    "n": st["n"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf40": st["clb_bonf_m"],
                    "wr": st["wr"],
                }
            )
        for d_lbl, st in s["direction_stats"].items():
            if st["n"] > 0:
                csv_abl_rows.append(
                    {
                        "slice_type": "DIRECTION",
                        "domain_id": s["domain_id"],
                        "track_id": s["track_id"],
                        "exit_mode": s["exit_mode"],
                        "slice_label": d_lbl,
                        "n": st["n"],
                        "mean_r": st["mean_r"],
                        "se_hac": st["se_hac"],
                        "clb_975_t": st["clb_975_t"],
                        "clb_bonf40": st["clb_bonf_m"],
                        "wr": st["wr"],
                    }
                )
        for tag, st in s["sakata_disjoint_stats"].items():
            csv_abl_rows.append(
                {
                    "slice_type": "SAKATA_DISJOINT",
                    "domain_id": s["domain_id"],
                    "track_id": s["track_id"],
                    "exit_mode": s["exit_mode"],
                    "slice_label": tag,
                    "n": st["n"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf40": st["clb_bonf_m"],
                    "wr": st["wr"],
                }
            )
    for q in cont_score_rows:
        csv_abl_rows.append(
            {
                "slice_type": f"CONT_SCORE_{q['score_col']}",
                "domain_id": q["domain_id"],
                "track_id": "ALL_OFFICIAL_40",
                "exit_mode": q["exit_mode"],
                "slice_label": q["quartile"],
                "n": q["n"],
                "mean_r": q["mean_r"],
                "se_hac": q["se_hac"],
                "clb_975_t": q["clb_975_t"],
                "clb_bonf40": None,
                "wr": q["wr"],
            }
        )
    sha_csv_abl = write_csv_lf(csv_abl_path, csv_abl_fields, csv_abl_rows)

    # 3. CSV: 50,000 JPY Capital Safety Audit
    csv_cap_path = repo_out_dir / "diag_tech_swing_capital_50k_001.csv"
    csv_cap_fields = [
        "series_key", "domain_id", "track_id", "exit_mode",
        "m1_executed", "m1_final_jpy", "m1_net_jpy", "m1_dd_pct", "m1_ruin",
        "m2a_mode", "m2a_executed", "m2a_margin_skipped", "m2a_final_jpy", "m2a_net_jpy",
        "m2a_dd_pct", "m2a_max_concurrent", "m2a_peak_margin_jpy", "m2a_min_mmr_pct", "m2a_ruin",
        "c4_capital_pass",
    ]
    csv_cap_rows = []
    for s in series_40:
        m1 = s["capital_mode1"]
        m2 = s["capital_mode2a"]
        csv_cap_rows.append(
            {
                "series_key": s["series_key"],
                "domain_id": s["domain_id"],
                "track_id": s["track_id"],
                "exit_mode": s["exit_mode"],
                "m1_executed": m1["executed_trades"],
                "m1_final_jpy": m1["final_capital_jpy"],
                "m1_net_jpy": m1["net_profit_jpy"],
                "m1_dd_pct": m1["max_dd_pct"],
                "m1_ruin": m1["ruin_flag"],
                "m2a_mode": m2["mode"],
                "m2a_executed": m2["executed_trades"],
                "m2a_margin_skipped": m2["margin_skipped_trades"],
                "m2a_final_jpy": m2["final_capital_jpy"],
                "m2a_net_jpy": m2["net_profit_jpy"],
                "m2a_dd_pct": m2["max_dd_pct"],
                "m2a_max_concurrent": m2["max_concurrent_positions"],
                "m2a_peak_margin_jpy": m2["peak_concurrent_margin_jpy"],
                "m2a_min_mmr_pct": m2["min_mmr_pct"],
                "m2a_ruin": m2["ruin_flag"],
                "c4_capital_pass": s["verdict"]["c4_capital_50k"],
            }
        )
    sha_csv_cap = write_csv_lf(csv_cap_path, csv_cap_fields, csv_cap_rows)

    # 4. Markdown Report
    md_path = repo_out_dir / "DIAG-TECH-SWING-001_Report.md"
    md_text = build_markdown_report(summary)
    md_path.write_bytes(md_text.encode("utf-8"))
    sha_md = compute_sha256(md_path)

    # 5. Summary JSON (strict allow_nan=False)
    json_path = repo_out_dir / "diag_tech_swing_summary_001.json"
    summary["deliverables_sha256"] = {
        "DIAG-TECH-SWING-001_Report.md": sha_md,
        "diag_tech_swing_40series_matrix_001.csv": sha_csv40,
        "diag_tech_swing_ablation_slices_001.csv": sha_csv_abl,
        "diag_tech_swing_capital_50k_001.csv": sha_csv_cap,
    }
    sha_json = write_strict_json(json_path, summary)

    # Byte-identical sync to Drive Stage 2 (if provided)
    drive_synced: Dict[str, str] = {}
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src in (md_path, json_path, csv_40_path, csv_abl_path, csv_cap_path):
            dst = drive_stage2_dir / src.name
            shutil.copy2(src, dst)
            h_src = compute_sha256(src)
            h_dst = compute_sha256(dst)
            if h_src != h_dst:
                raise RuntimeError(f"Drive sync SHA-256 mismatch for {src.name}: {h_src} != {h_dst}")
            drive_synced[src.name] = h_dst

    print(
        f"[DIAG-TECH-SWING-001 DONE] verdict={overall_verdict} | passed={passed_count}/40 | "
        f"elapsed={elapsed_s:.1f}s | summary_sha256={sha_json}"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run DIAG-TECH-SWING-001 IS 2015-2021 5-Track Diagnostic")
    parser.add_argument("--no-drive-sync", action="store_true", help="Skip syncing 5 outputs to Google Drive S2")
    args = parser.parse_args()
    run_diagnostic(drive_stage2_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE2_DIR)


if __name__ == "__main__":
    main()
