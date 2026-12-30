#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w09/stage1_profile_gsr_xauusd_001.py

Order GSR-2027W09-S1-XAUUSD-001 (Phase 3 Step 3-A — Gold Spot XAUUSD First Trial):
Stage 1 Pure Label-Free Structural Profiling & Opportunity Ledger Builder for GSR-XAUUSD-001.

Zero-Base M=2 (Both LONG ONLY +1 — Non-Zero-Sum Gold Risk Premia):
  - Track A (TRACK_A_MACRO_REAL_RATE_TREND_10D):
      r_usd_10y_real_chg_20d_bps <= -10.0 AND xau_ret_20d_pct > 0.0 AND vix_close < 30.0
      Horizon: 10 NY weekdays (forced_close = d+11 weekday 02:00:00Z)
  - Track B (TRACK_B_SAFE_HAVEN_RISKOFF_5D):
      (vix_z60 >= 1.5 AND vix_close >= 18.0) OR (sp500_ret_5d_pct <= -2.0)
      Horizon: 5 NY weekdays (forced_close = d+6 weekday 02:00:00Z)

Planned SL & Core Spread Gate (USD/oz):
  - planned_sl_usd = max(8.0, 1.0 * atr14_d1_usd, 15.0 * pre_entry_spread_usd)
  - spread_tax_pct_r = 100.0 * pre_entry_spread_usd / planned_sl_usd
  - CORE gate: pre_entry_spread_usd <= 1.50 AND spread_tax_pct_r <= 5.0%

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (XAUUSD, USDJPY, AND EXTERNAL MACRO):
   - Reads ONLY 2015-2021 IS Parquet files (< 1640995200000 ms) and <= 2021-12-31 macro cache.
   - Fails closed with RuntimeError on ANY timestamp >= OOS_START_MS.
2. PURE LABEL-FREE PROTECTION:
   - Enforces FORBIDDEN_STAGE1_COLUMNS (22 columns) == empty set via RuntimeError.
   - Zero win/loss/EV/PnL/R/MFE/MAE/entry-price/exit-price/future-price/future-macro/future-USDJPY.
   - Holding continuity inspects sorted int64 M1 timestamps ONLY.
3. PUBLICATION-LAG CAUSALITY & ZERO BFILL:
   - Independent backward merge_asof per macro series on available_at_ts_ms <= d 22:00:00Z
     (strictly < entry_ts_ms = d+1 02:00:00Z). Staleness > 5 weekdays excluded with 100% conservation.
4. FROZEN CORE & RESOURCE COEXISTENCE:
   - Uses frozen gsr_audit_core v1.0.0, float64 precision, pure LF outputs, single-thread pinning.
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
import gc
import json
import math
import platform
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import gsr_audit_core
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

from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import (
    FORBIDDEN_STAGE1_COLUMNS,
    add_weekdays,
    compute_dual_horizon_schedule,
    count_weekdays_between,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W09-S1-XAUUSD-001"
WEEK_ID = "GSR-2027W09"
CANDIDATE_ID = "GSR-XAUUSD-001"
STRATEGY_TRACK = "PHASE3_STEP3A_GOLD_SPOT_XAUUSD_NON_FX_EXPANSION"
STAGE_NAME = "STAGE1_IS_XAUUSD_PARQUET_BUILD_REAL_YIELD_MACRO_AND_PURE_LABEL_FREE_PROFILING"
SYMBOL = "XAUUSD"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")

MS_PER_MIN = 60_000
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MIN_M1_BARS_PER_D1 = 600
ENTRY_UTC_HOUR = 2
ENTRY_UTC_MINUTE = 0
HOLDING_WEEKDAYS_A = 10
HOLDING_WEEKDAYS_B = 5
IS_HORIZON_CAP_MS = int(round(datetime(2021, 12, 31, 20, 30, 0, tzinfo=timezone.utc).timestamp() * 1000))

ATR14_D1_WINDOW = 14
RET_20D_LOOKBACK = 20
D1_WARMUP_MIN_IDX = 20
REAL_YIELD_CHG_20D_LOOKBACK = 20
VIX_Z60_WINDOW = 60
SP500_RET_5D_LOOKBACK = 5
MAX_DAILY_MACRO_STALE_WEEKDAYS = 5

# Planned SL & Core spread gate (USD/oz)
SL_FLOOR_USD = 8.0
SL_ATR_MULT = 1.0
SL_SPREAD_MULT = 15.0
CORE_MAX_SPREAD_USD = 1.50
CORE_MAX_SPREAD_TAX_PCT = 5.0

# Track A & B thresholds
TRACK_A_REAL_YIELD_CHG_MAX_BPS = -10.0
TRACK_A_VIX_MAX = 30.0
TRACK_A_SENS_BPS_LEVELS: Tuple[float, ...] = (-5.0, -10.0, -15.0)

TRACK_B_VIX_Z60_MIN = 1.5
TRACK_B_VIX_MIN = 18.0
TRACK_B_SP500_RET5D_MAX_PCT = -2.0

# Gold CFD Economics (Domestic 50,000 JPY account, 0.01 lot = 1 troy oz)
ACCOUNT_INITIAL_JPY = 50_000.0
CFD_LEVERAGE_PRIMARY = 20.0
CFD_LEVERAGE_REF = 25.0
FUNDING_MARKUP_BPS_LEVELS: Tuple[int, ...] = (0, 150, 250)
THEORETICAL_SE_SIGMA_R = 1.25

REQUIRED_MACRO_COLS: Tuple[str, ...] = (
    "r_usd_10y_real_pct",
    "r_usd_2y_pct",
    "vix_close",
    "sp500_close",
)

TRACK_A_AXIS1_LABELS: Tuple[str, ...] = ("(-inf, -25.0]", "(-25.0, -15.0]", "(-15.0, -10.0]")
TRACK_A_AXIS2_LABELS: Tuple[str, ...] = ("(0, 14)", "[14, 20)", "[20, 30)")
TRACK_A_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_A_AXIS1_LABELS for a2 in TRACK_A_AXIS2_LABELS
)

TRACK_B_AXIS1_LABELS: Tuple[str, ...] = ("[1.5, 2.2)", "[2.2, 3.0)", "[3.0, inf)")
TRACK_B_AXIS2_LABELS: Tuple[str, ...] = ("[18, 25)", "[25, 35)", "[35, inf)")
TRACK_B_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_B_AXIS1_LABELS for a2 in TRACK_B_AXIS2_LABELS
)
TRACK_B_SP500_OUTSIDE_GRID_BUCKET = "SP500_ONLY_OUTSIDE_VIX_GRID"
TRACK_B_ALL_GRID_LABELS: Tuple[str, ...] = TRACK_B_9CELL_LABELS + (TRACK_B_SP500_OUTSIDE_GRID_BUCKET,)

DEFAULT_XAUUSD_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_xauusd")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W09_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w09"
DEFAULT_DRIVE_STAGE1_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
    {
        "name": "GSR-2027W08_Stage3_to_W09_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W08_Stage3_to_W09_Stage1_Handover.md"),
        "sha256": "9797197089fbf0c2b4125ef8e95c432cd15c71a6109c6873303bcc31ed5b4e40",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 23 cases / 12 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "8b4b2cda61aec4cd305bbc6826810c24cc7204c0f32325951d4cdc9cdad7707f",
    },
    {
        "name": "explored_space_matrix.md (KC01 23 cases / 12 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "explored_space_matrix.md"),
        "sha256": "4c9f0f6c037eda85a64b7c51e34ca2deb876266f606898fd44809cae7ffd7100",
    },
    {
        "name": "macro_is_manifest_gsr_2027w08.json (W08 primary US2Y/VIX/SP500 manifest)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"),
        "sha256": "ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 SSD IS macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY for JPY conversion)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)


# =============================================================================
# 2. Strict Label-Free & OOS Guards + Disjoint Binning
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "xauusd001_ledger") -> None:
    col_set = {str(c).strip().lower() for c in columns}
    overlap = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if overlap:
        raise RuntimeError(f"[{context}] LABEL-FREE VIOLATION: forbidden columns detected: {overlap}")


def assert_strict_is_ts(ts_ms: np.ndarray, context: str, *, allow_pre_is: bool = False) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=allow_pre_is, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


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


def assign_track_a_bins(real_chg_bps: float, vix_val: float, is_signal: bool) -> Tuple[str, str, str]:
    if not is_signal:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if real_chg_bps <= -25.0 + EPS:
        a1 = "(-inf, -25.0]"
    elif real_chg_bps <= -15.0 + EPS:
        a1 = "(-25.0, -15.0]"
    else:
        a1 = "(-15.0, -10.0]"

    if vix_val < 14.0 - EPS:
        a2 = "(0, 14)"
    elif vix_val < 20.0 - EPS:
        a2 = "[14, 20)"
    else:
        a2 = "[20, 30)"
    return a1, a2, f"{a1}|{a2}"


def assign_track_b_bins(vix_z60: float, vix_val: float, is_signal: bool) -> Tuple[str, str, str]:
    if not is_signal:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if vix_z60 >= TRACK_B_VIX_Z60_MIN - EPS and vix_val >= TRACK_B_VIX_MIN - EPS:
        if vix_z60 < 2.2 - EPS:
            a1 = "[1.5, 2.2)"
        elif vix_z60 < 3.0 - EPS:
            a1 = "[2.2, 3.0)"
        else:
            a1 = "[3.0, inf)"

        if vix_val < 25.0 - EPS:
            a2 = "[18, 25)"
        elif vix_val < 35.0 - EPS:
            a2 = "[25, 35)"
        else:
            a2 = "[35, inf)"
        return a1, a2, f"{a1}|{a2}"

    a1 = "<1.5_SP500_ONLY" if vix_z60 < TRACK_B_VIX_Z60_MIN - EPS else ">=1.5_VIX_LT18"
    a2 = "<18_SP500_ONLY" if vix_val < TRACK_B_VIX_MIN - EPS else ">=18_Z60_LT1.5"
    return a1, a2, TRACK_B_SP500_OUTSIDE_GRID_BUCKET


# =============================================================================
# 3. NY-Close D1 Builder & Causal Macro Preparation
# =============================================================================
def build_ny_close_d1_from_m1_df(
    m1_df: pd.DataFrame,
    *,
    min_bars_per_d1: int = MIN_M1_BARS_PER_D1,
    context: str = "XAUUSD",
) -> Tuple[pd.DataFrame, np.ndarray, Dict[str, int]]:
    """
    Aggregate strict IS M1 bars into DST-aware NY-Close 17:00 America/New_York weekday D1 bars.
    Session for NY weekday d spans [d-1 17:00 NY, d 17:00 NY).
    """
    ts_ms = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    assert_strict_is_ts(ts_ms, context=f"m1:{context}", allow_pre_is=False)
    if ts_ms.size > 1 and not bool(np.all(ts_ms[:-1] < ts_ms[1:])):
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort").drop_duplicates("timestamp_ms").reset_index(drop=True)
        ts_ms = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)

    dt_utc = pd.to_datetime(ts_ms, unit="ms", utc=True)
    dt_ny = dt_utc.tz_convert(TZ_NY)
    # Bars with local NY time >= 17:00 belong to NEXT calendar day's NY-close session
    ny_dates = dt_ny.date
    ny_hours = dt_ny.hour
    session_dates = [
        (d + timedelta(days=1)) if h >= 17 else d
        for d, h in zip(ny_dates, ny_hours)
    ]

    work = pd.DataFrame(
        {
            "session_date": session_dates,
            "timestamp_ms": ts_ms,
            "open": m1_df["open"].to_numpy(dtype=np.float64, copy=False),
            "high": m1_df["high"].to_numpy(dtype=np.float64, copy=False),
            "low": m1_df["low"].to_numpy(dtype=np.float64, copy=False),
            "close": m1_df["close"].to_numpy(dtype=np.float64, copy=False),
        }
    )

    grp = work.groupby("session_date", sort=True)
    rows: List[Dict[str, Any]] = []
    weekend_or_short_excluded = 0
    total_sessions_seen = 0
    for s_date, g in grp:
        total_sessions_seen += 1
        if s_date.weekday() >= 5:
            weekend_or_short_excluded += 1
            continue
        cnt = int(len(g))
        if cnt < min_bars_per_d1:
            weekend_or_short_excluded += 1
            continue
        sched = compute_dual_horizon_schedule(s_date)
        rows.append(
            {
                "signal_d1_date": s_date,
                "d1_m1_bars": cnt,
                "d1_open": float(g["open"].iloc[0]),
                "d1_high": float(g["high"].max()),
                "d1_low": float(g["low"].min()),
                "d1_close": float(g["close"].iloc[-1]),
                **sched,
            }
        )

    d1_df = pd.DataFrame(rows).sort_values("signal_d1_date").reset_index(drop=True)
    # Causal ATR14_D1 (USD/oz) & 20-day return (%) strictly up to day d
    highs = d1_df["d1_high"].to_numpy(dtype=np.float64)
    lows = d1_df["d1_low"].to_numpy(dtype=np.float64)
    closes = d1_df["d1_close"].to_numpy(dtype=np.float64)
    n = len(d1_df)
    tr = np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        if i == 0:
            tr[i] = highs[i] - lows[i]
        else:
            tr[i] = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
    atr14 = pd.Series(tr).rolling(window=ATR14_D1_WINDOW, min_periods=ATR14_D1_WINDOW).mean().to_numpy(dtype=np.float64)
    ret20_pct = np.full(n, np.nan, dtype=np.float64)
    for i in range(RET_20D_LOOKBACK, n):
        ret20_pct[i] = 100.0 * (closes[i] / closes[i - RET_20D_LOOKBACK] - 1.0)

    d1_df["atr14_d1_usd"] = atr14
    d1_df["xau_ret_20d_pct"] = ret20_pct
    d1_df["d1_idx"] = np.arange(n, dtype=np.int64)

    stats_d1 = {
        "total_m1_rows": int(len(ts_ms)),
        "total_sessions_seen": int(total_sessions_seen),
        "weekend_or_short_excluded": int(weekend_or_short_excluded),
        "valid_d1_bars": int(n),
    }
    return d1_df, ts_ms.copy(), stats_d1


def prepare_w09_causal_macro_tables(
    macro_long_df: pd.DataFrame,
) -> Dict[str, pd.DataFrame]:
    """
    Validate strict IS-only isolation (< 2022-01-01 & available_at_ts_ms < OOS_START_MS)
    and compute strictly causal series-level features BEFORE any merge_asof join:
      - r_usd_10y_real_pct: r_usd_10y_real_chg_20d_bps[k] = (val[k] - val[k-20]) * 100.0
      - vix_close: vix_z60[k] = (val[k] - mean(val[k-60:k])) / std(val[k-60:k], ddof=1)
      - sp500_close: sp500_ret_5d_pct[k] = 100.0 * (val[k] / val[k-5] - 1.0)
      - r_usd_2y_pct: causal funding reference rate
    """
    prepared: Dict[str, pd.DataFrame] = {}
    for col_name in REQUIRED_MACRO_COLS:
        sub = macro_long_df[macro_long_df["series_col"] == col_name].copy()
        if len(sub) == 0:
            raise KeyError(f"Missing required macro series in W09 macro table: {col_name}")
        sub["obs_date"] = sub["obs_date"].astype(str)
        sub["available_at_ts_ms"] = sub["available_at_ts_ms"].astype(np.int64)
        sub["value"] = sub["value"].astype(np.float64)

        if int((sub["obs_date"] >= "2022-01-01").sum()) != 0:
            raise RuntimeError(f"[{col_name}] OOS MACRO CONTAMINATION BLOCKED: obs_date >= 2022-01-01")
        assert_strict_is_ts(sub["available_at_ts_ms"].to_numpy(dtype=np.int64), context=f"macro:{col_name}", allow_pre_is=True)
        if not bool(np.all(np.isfinite(sub["value"].to_numpy(dtype=np.float64)))):
            raise RuntimeError(f"[{col_name}] Non-finite value detected!")

        sub = sub.sort_values("available_at_ts_ms", kind="mergesort").reset_index(drop=True)
        ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
        if ts_arr.size >= 2 and not bool(np.all(np.diff(ts_arr) > 0)):
            raise RuntimeError(f"[{col_name}] Non-strictly-increasing available_at_ts_ms!")

        vals = sub["value"].to_numpy(dtype=np.float64)
        n = len(vals)
        if col_name == "r_usd_10y_real_pct":
            chg = np.full(n, np.nan, dtype=np.float64)
            for k in range(REAL_YIELD_CHG_20D_LOOKBACK, n):
                chg[k] = (vals[k] - vals[k - REAL_YIELD_CHG_20D_LOOKBACK]) * 100.0
            sub["r_usd_10y_real_chg_20d_bps"] = chg
        elif col_name == "vix_close":
            z60 = np.full(n, np.nan, dtype=np.float64)
            for k in range(VIX_Z60_WINDOW, n):
                win = vals[k - VIX_Z60_WINDOW : k]
                sd = float(np.std(win, ddof=1))
                if sd > 1e-12:
                    z60[k] = (vals[k] - float(np.mean(win))) / sd
            sub["vix_z60"] = z60
        elif col_name == "sp500_close":
            r5 = np.full(n, np.nan, dtype=np.float64)
            for k in range(SP500_RET_5D_LOOKBACK, n):
                r5[k] = 100.0 * (vals[k] / vals[k - SP500_RET_5D_LOOKBACK] - 1.0)
            sub["sp500_ret_5d_pct"] = r5

        prepared[col_name] = sub
    return prepared


def causal_join_macro_to_d1(
    d1_df: pd.DataFrame,
    prepared_macro: Dict[str, pd.DataFrame],
    *,
    max_stale_weekdays: int = MAX_DAILY_MACRO_STALE_WEEKDAYS,
) -> pd.DataFrame:
    """
    Causal backward merge_asof of each macro series onto signal_d1_date at decision_utc_ms
    (= signal_d1_date 22:00:00Z, strictly < entry_ts_ms = next weekday 02:00:00Z).
    NO bfill; staleness > max_stale_weekdays flagged cleanly as macro_valid=False.
    """
    out = d1_df.copy()
    dec_ms = [
        int(round(datetime(d.year, d.month, d.day, 22, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
        for d in out["signal_d1_date"]
    ]
    out["decision_ts_ms"] = np.asarray(dec_ms, dtype=np.int64)
    if not bool(np.all(out["decision_ts_ms"].to_numpy() < out["entry_ts_ms"].to_numpy())):
        raise RuntimeError("Causality breach: decision_ts_ms >= entry_ts_ms!")

    stale_max = np.zeros(len(out), dtype=np.int64)
    all_valid = np.ones(len(out), dtype=bool)

    for col_name, mdf in prepared_macro.items():
        keep_cols = ["available_at_ts_ms", "obs_date", "value"]
        extra_cols = [c for c in ("r_usd_10y_real_chg_20d_bps", "vix_z60", "sp500_ret_5d_pct") if c in mdf.columns]
        right = mdf[keep_cols + extra_cols].rename(
            columns={
                "available_at_ts_ms": f"_avail_{col_name}",
                "obs_date": f"macro_obs_date_{col_name}",
                "value": col_name,
            }
        )
        merged = pd.merge_asof(
            out[["decision_ts_ms"]].sort_values("decision_ts_ms"),
            right.sort_values(f"_avail_{col_name}"),
            left_on="decision_ts_ms",
            right_on=f"_avail_{col_name}",
            direction="backward",
            allow_exact_matches=True,
        )
        # Re-align to out index (out is already sorted by signal_d1_date -> decision_ts_ms)
        out[col_name] = merged[col_name].to_numpy(dtype=np.float64)
        out[f"macro_obs_date_{col_name}"] = merged[f"macro_obs_date_{col_name}"].astype(str).to_numpy()
        avail_col = merged[f"_avail_{col_name}"].to_numpy()
        for ec in extra_cols:
            out[ec] = merged[ec].to_numpy(dtype=np.float64)

        for i, d_sig in enumerate(out["signal_d1_date"]):
            val_ok = np.isfinite(out[col_name].iloc[i]) and all(np.isfinite(out[ec].iloc[i]) for ec in extra_cols)
            obs_s = str(out[f"macro_obs_date_{col_name}"].iloc[i])
            if (not val_ok) or obs_s in ("nan", "None", "") or np.isnan(avail_col[i]):
                all_valid[i] = False
                stale_max[i] = max(stale_max[i], 999)
                continue
            if int(avail_col[i]) > int(out["decision_ts_ms"].iloc[i]):
                raise RuntimeError(f"Future macro leak detected on {col_name} row {i}!")
            obs_d = date.fromisoformat(obs_s)
            stale_wd = count_weekdays_between(obs_d, d_sig)
            stale_max[i] = max(stale_max[i], stale_wd)
            if stale_wd > max_stale_weekdays:
                all_valid[i] = False

    out["macro_stale_weekdays_max"] = stale_max
    out["macro_causal_valid"] = all_valid
    return out


def compute_pre_entry_60s_spreads_from_ticks(
    entry_ts_ms_arr: np.ndarray,
    xauusd_parquet_dir: Path,
    *,
    years: Sequence[int] = IS_YEARS,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[np.ndarray, np.ndarray, int]:
    """
    Measure median(ask - bid) strictly in [entry_ts_ms - 60_000, entry_ts_ms) (zero lookahead!)
    streaming year-by-year from XAUUSD_ticks_{year}.parquet.
    """
    n = len(entry_ts_ms_arr)
    med_spread = np.full(n, np.nan, dtype=np.float64)
    tick_cnt = np.zeros(n, dtype=np.int64)
    total_ticks_scanned = 0

    entry_years = np.array(
        [datetime.fromtimestamp(int(ts) / 1000.0, tz=timezone.utc).year for ts in entry_ts_ms_arr],
        dtype=np.int64,
    )

    for yr in sorted(int(y) for y in years):
        if guard is not None:
            guard.check(stage=f"spread_ticks_{yr}")
        idxs = np.where(entry_years == yr)[0]
        tk_p = xauusd_parquet_dir / f"{SYMBOL}_ticks_{yr}.parquet"
        tbl = pq.read_table(tk_p, columns=["timestamp_ms", "bid", "ask"])
        t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        assert_strict_is_ts(t_ts, context=f"ticks:{tk_p.name}", allow_pre_is=False)
        t_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        t_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        total_ticks_scanned += int(t_ts.size)

        for i in idxs:
            e_ms = int(entry_ts_ms_arr[i])
            lo = int(np.searchsorted(t_ts, e_ms - MS_PER_MIN, side="left"))
            hi = int(np.searchsorted(t_ts, e_ms, side="left"))  # strict < entry_ts_ms!
            c = hi - lo
            tick_cnt[i] = c
            if c > 0:
                sp = t_ask[lo:hi] - t_bid[lo:hi]
                med_spread[i] = float(np.median(sp))

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    return med_spread, tick_cnt, total_ticks_scanned


def compute_timestamp_continuity_only(
    m1_ts_sorted: np.ndarray,
    entry_ts_ms_arr: np.ndarray,
    fc_a_ms_arr: np.ndarray,
    fc_b_ms_arr: np.ndarray,
) -> Dict[str, np.ndarray]:
    """
    Strictly timestamps-only holding continuity check (ZERO future OHLC reads).
    Checks M1 bar presence at/near entry, near forced-close windows, and weekday M1 coverage ratio.
    """
    n = len(entry_ts_ms_arr)
    entry_exists = np.zeros(n, dtype=bool)
    fc_a_exists = np.zeros(n, dtype=bool)
    fc_b_exists = np.zeros(n, dtype=bool)
    cov_a = np.zeros(n, dtype=np.float64)
    cov_b = np.zeros(n, dtype=np.float64)

    # Expected trading minutes in 10 weekdays (~10 * 23h * 60 = 13,800) and 5 weekdays (~6,900)
    exp_min_a = 10.0 * 23.0 * 60.0
    exp_min_b = 5.0 * 23.0 * 60.0

    for i in range(n):
        e_ms = int(entry_ts_ms_arr[i])
        fa_ms = int(fc_a_ms_arr[i])
        fb_ms = int(fc_b_ms_arr[i])

        # Entry M1 bar exists within [e_ms, e_ms + 5*60_000]
        i0 = int(np.searchsorted(m1_ts_sorted, e_ms, side="left"))
        entry_exists[i] = (i0 < m1_ts_sorted.size) and (int(m1_ts_sorted[i0]) <= e_ms + 5 * MS_PER_MIN)

        # Forced-close M1 window exists within [fc - 60min, fc + 60min]
        ia0 = int(np.searchsorted(m1_ts_sorted, fa_ms - 60 * MS_PER_MIN, side="left"))
        ia1 = int(np.searchsorted(m1_ts_sorted, fa_ms + 60 * MS_PER_MIN, side="right"))
        fc_a_exists[i] = (ia1 - ia0) > 0

        ib0 = int(np.searchsorted(m1_ts_sorted, fb_ms - 60 * MS_PER_MIN, side="left"))
        ib1 = int(np.searchsorted(m1_ts_sorted, fb_ms + 60 * MS_PER_MIN, side="right"))
        fc_b_exists[i] = (ib1 - ib0) > 0

        # Coverage ratio capped at 1.0
        ca = int(np.searchsorted(m1_ts_sorted, fa_ms, side="right")) - i0
        cb = int(np.searchsorted(m1_ts_sorted, fb_ms, side="right")) - i0
        cov_a[i] = min(1.0, max(0.0, ca / exp_min_a))
        cov_b[i] = min(1.0, max(0.0, cb / exp_min_b))

    return {
        "entry_m1_exists": entry_exists,
        "forced_close_m1_window_exists_a": fc_a_exists,
        "forced_close_m1_window_exists_b": fc_b_exists,
        "holding_m1_coverage_ratio_a": cov_a,
        "holding_m1_coverage_ratio_b": cov_b,
    }


def compute_gold_cfd_50k_economics(
    df: pd.DataFrame,
) -> Dict[str, Any]:
    """
    Compute Label-Free Gold CFD 50,000 JPY account feasibility at 0.01 lot = 1 troy oz
    (20x FSA statutory commodity CFD PRIMARY + 25x reference) and 3-scenario long funding drag.
    """
    if len(df) == 0:
        return {"n": 0}

    def _q(arr: np.ndarray) -> Dict[str, float]:
        return {
            "p05": round(float(np.percentile(arr, 5)), 4),
            "p50": round(float(np.percentile(arr, 50)), 4),
            "p95": round(float(np.percentile(arr, 95)), 4),
            "max": round(float(np.max(arr)), 4),
        }

    notional = df["notional_jpy_1oz"].to_numpy(dtype=np.float64)
    m20 = df["margin_20x_jpy_1oz"].to_numpy(dtype=np.float64)
    m25 = df["margin_25x_jpy_1oz"].to_numpy(dtype=np.float64)
    mmr20 = df["mmr_20x_pct_50k"].to_numpy(dtype=np.float64)
    mmr25 = df["mmr_25x_pct_50k"].to_numpy(dtype=np.float64)
    sl_jpy = df["sl_risk_jpy_1oz"].to_numpy(dtype=np.float64)
    sl_pct = df["sl_risk_pct_50k"].to_numpy(dtype=np.float64)
    sp_tax = df["spread_tax_pct_r"].to_numpy(dtype=np.float64)

    return {
        "n": int(len(df)),
        "notional_jpy_1oz": _q(notional),
        "margin_20x_jpy_1oz_primary": _q(m20),
        "margin_25x_jpy_1oz_ref": _q(m25),
        "mmr_20x_pct_at_50k_1pos_min": round(float(np.min(mmr20)), 2),
        "mmr_20x_pct_at_50k_1pos_p50": round(float(np.median(mmr20)), 2),
        "mmr_25x_pct_at_50k_1pos_min": round(float(np.min(mmr25)), 2),
        "mmr_25x_pct_at_50k_1pos_p50": round(float(np.median(mmr25)), 2),
        "sl_risk_jpy_1oz": _q(sl_jpy),
        "sl_risk_pct_of_50k": _q(sl_pct),
        "pct_trades_1r_risk_gt_5pct_2500jpy": round(float(np.mean(sl_pct > 5.0) * 100.0), 2),
        "pct_trades_1r_risk_gt_10pct_5000jpy": round(float(np.mean(sl_pct > 10.0) * 100.0), 2),
        "spread_tax_pct_r": _q(sp_tax),
        "funding_cost_pct_r_track_a_14d": {
            f"markup_{m}bp": _q(df[f"funding_pct_r_14d_{m}bp"].to_numpy(dtype=np.float64))
            for m in FUNDING_MARKUP_BPS_LEVELS
        },
        "funding_cost_pct_r_track_b_7d": {
            f"markup_{m}bp": _q(df[f"funding_pct_r_7d_{m}bp"].to_numpy(dtype=np.float64))
            for m in FUNDING_MARKUP_BPS_LEVELS
        },
    }


def _greedy_nonoverlap_flags(
    eligible_mask: np.ndarray,
    entry_ts_ms: np.ndarray,
    fc_ts_ms: np.ndarray,
) -> np.ndarray:
    n = len(eligible_mask)
    flags = np.zeros(n, dtype=bool)
    next_free_ms = -1
    for i in range(n):
        if eligible_mask[i] and int(entry_ts_ms[i]) >= next_free_ms:
            flags[i] = True
            next_free_ms = int(fc_ts_ms[i])
    return flags


# =============================================================================
# 4. Core Pure Label-Free Profiling Pipeline
# =============================================================================
def build_xauusd_stage1_ledger_from_dataframes(
    xau_m1_df: pd.DataFrame,
    usdjpy_m1_df: pd.DataFrame,
    macro_long_df: pd.DataFrame,
    *,
    pre_entry_spread_usd_override: Optional[Tuple[np.ndarray, np.ndarray]] = None,
    xauusd_parquet_dir: Optional[Path] = DEFAULT_XAUUSD_PARQUET_DIR,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure, deterministic, testable Stage 1 profiler operating strictly on IS dataframes.
    Zero lookahead, zero outcome columns, 100% conservation.
    """
    d1_xau, xau_m1_ts, xau_d1_stats = build_ny_close_d1_from_m1_df(xau_m1_df, context="XAUUSD")
    d1_jpy, _, jpy_d1_stats = build_ny_close_d1_from_m1_df(usdjpy_m1_df, context="USDJPY")

    # Causal join of USDJPY D1 close (strictly <= XAUUSD d1_close_ts_ms)
    jpy_ref = d1_jpy[["signal_d1_date", "d1_close_ts_ms", "d1_close"]].rename(
        columns={"signal_d1_date": "_jpy_date", "d1_close_ts_ms": "_jpy_close_ts_ms", "d1_close": "usdjpy_close_causal"}
    )
    m_jpy = pd.merge_asof(
        d1_xau[["d1_close_ts_ms"]].sort_values("d1_close_ts_ms"),
        jpy_ref.sort_values("_jpy_close_ts_ms"),
        left_on="d1_close_ts_ms",
        right_on="_jpy_close_ts_ms",
        direction="backward",
        allow_exact_matches=True,
    )
    d1_xau["usdjpy_close_causal"] = m_jpy["usdjpy_close_causal"].to_numpy(dtype=np.float64)
    jpy_valid = np.ones(len(d1_xau), dtype=bool)
    for i, d_sig in enumerate(d1_xau["signal_d1_date"]):
        jd = m_jpy["_jpy_date"].iloc[i]
        if pd.isna(jd) or not np.isfinite(d1_xau["usdjpy_close_causal"].iloc[i]):
            jpy_valid[i] = False
        elif count_weekdays_between(jd, d_sig) > MAX_DAILY_MACRO_STALE_WEEKDAYS:
            jpy_valid[i] = False
    d1_xau["usdjpy_causal_valid"] = jpy_valid

    # Causal macro join
    prep_macro = prepare_w09_causal_macro_tables(macro_long_df)
    d1_full = causal_join_macro_to_d1(d1_xau, prep_macro)

    # Pre-entry 60s spread strictly in [entry_ts_ms - 60_000, entry_ts_ms)
    entry_arr = d1_full["entry_ts_ms"].to_numpy(dtype=np.int64)
    if pre_entry_spread_usd_override is not None:
        med_sp, tk_cnt = pre_entry_spread_usd_override
        total_ticks_scanned = 0
    else:
        assert xauusd_parquet_dir is not None
        med_sp, tk_cnt, total_ticks_scanned = compute_pre_entry_60s_spreads_from_ticks(
            entry_arr, xauusd_parquet_dir, guard=guard
        )
    d1_full["pre_entry_spread_usd"] = med_sp
    d1_full["tick_count_60s"] = tk_cnt

    # Population Conservation Flow (strictly sequential mutually-exclusive exclusions!)
    n_valid_d1 = int(len(d1_full))
    mask_warmup = d1_full["d1_idx"].to_numpy(dtype=np.int64) < D1_WARMUP_MIN_IDX
    rem = ~mask_warmup

    mask_is_end = rem & (d1_full["forced_close_ts_ms_a"].to_numpy(dtype=np.int64) > IS_HORIZON_CAP_MS)
    rem = rem & (~mask_is_end)

    mask_tick_miss = rem & ((d1_full["tick_count_60s"].to_numpy(dtype=np.int64) <= 0) | (~np.isfinite(d1_full["pre_entry_spread_usd"].to_numpy(dtype=np.float64))))
    rem = rem & (~mask_tick_miss)

    mask_macro_miss = rem & (~d1_full["macro_causal_valid"].to_numpy(dtype=bool))
    rem = rem & (~mask_macro_miss)

    mask_jpy_miss = rem & (~d1_full["usdjpy_causal_valid"].to_numpy(dtype=bool))
    rem = rem & (~mask_jpy_miss)

    base_df = d1_full[rem].copy().reset_index(drop=True)
    n_base = int(len(base_df))

    conservation = {
        "valid_d1_bars": n_valid_d1,
        "excl_warmup_d_lt_20": int(mask_warmup.sum()),
        "excl_is_end_10d_cap": int(mask_is_end.sum()),
        "excl_tick_60s_missing": int(mask_tick_miss.sum()),
        "excl_macro_stale_or_missing": int(mask_macro_miss.sum()),
        "excl_usdjpy_causal_missing": int(mask_jpy_miss.sum()),
        "common_baseline_rows": n_base,
    }
    if (
        conservation["excl_warmup_d_lt_20"]
        + conservation["excl_is_end_10d_cap"]
        + conservation["excl_tick_60s_missing"]
        + conservation["excl_macro_stale_or_missing"]
        + conservation["excl_usdjpy_causal_missing"]
        + conservation["common_baseline_rows"]
        != conservation["valid_d1_bars"]
    ):
        raise AssertionError(f"Population conservation failed: {conservation}")

    # Planned SL, spread tax, and CORE spread gate
    atr = base_df["atr14_d1_usd"].to_numpy(dtype=np.float64)
    sp = base_df["pre_entry_spread_usd"].to_numpy(dtype=np.float64)
    sl_floor_arr = np.full(n_base, SL_FLOOR_USD, dtype=np.float64)
    sl_atr_arr = SL_ATR_MULT * atr
    sl_sp_arr = SL_SPREAD_MULT * sp
    planned_sl = np.maximum(sl_floor_arr, np.maximum(sl_atr_arr, sl_sp_arr))
    sl_bind = [
        "FLOOR_8USD" if sl_floor_arr[i] >= sl_atr_arr[i] and sl_floor_arr[i] >= sl_sp_arr[i]
        else ("SPREAD_15X" if sl_sp_arr[i] > sl_atr_arr[i] else "ATR14_D1")
        for i in range(n_base)
    ]
    sp_tax_pct = 100.0 * sp / planned_sl
    core_sp_pass = (sp <= CORE_MAX_SPREAD_USD + EPS) & (sp_tax_pct <= CORE_MAX_SPREAD_TAX_PCT + EPS)

    base_df["planned_sl_usd"] = planned_sl
    base_df["sl_binding"] = sl_bind
    base_df["spread_tax_pct_r"] = sp_tax_pct
    base_df["core_spread_pass"] = core_sp_pass
    base_df["year_utc"] = [int(d.year) for d in base_df["signal_d1_date"]]
    base_df["signal_day_of_week"] = [int(d.weekday()) for d in base_df["signal_d1_date"]]
    base_df["entry_day_of_week"] = [int(d.weekday()) for d in base_df["entry_date"]]

    # Signals: Track A (10d real-yield drop + Gold 20d uptrend + calm VIX) & sensitivity {-5, -10, -15} bps
    ry_chg = base_df["r_usd_10y_real_chg_20d_bps"].to_numpy(dtype=np.float64)
    xau_r20 = base_df["xau_ret_20d_pct"].to_numpy(dtype=np.float64)
    vix = base_df["vix_close"].to_numpy(dtype=np.float64)
    vix_z = base_df["vix_z60"].to_numpy(dtype=np.float64)
    sp5_r5 = base_df["sp500_ret_5d_pct"].to_numpy(dtype=np.float64)

    ta_sig = (ry_chg <= TRACK_A_REAL_YIELD_CHG_MAX_BPS + EPS) & (xau_r20 > 0.0 + EPS) & (vix < TRACK_A_VIX_MAX - EPS)
    ta_sig_m5 = (ry_chg <= -5.0 + EPS) & (xau_r20 > 0.0 + EPS) & (vix < TRACK_A_VIX_MAX - EPS)
    ta_sig_m15 = (ry_chg <= -15.0 + EPS) & (xau_r20 > 0.0 + EPS) & (vix < TRACK_A_VIX_MAX - EPS)
    ta_core = ta_sig & core_sp_pass

    tb_vix = (vix_z >= TRACK_B_VIX_Z60_MIN - EPS) & (vix >= TRACK_B_VIX_MIN - EPS)
    tb_sp5 = sp5_r5 <= TRACK_B_SP500_RET5D_MAX_PCT + EPS
    tb_sig = tb_vix | tb_sp5
    tb_src = [
        "BOTH" if (tb_vix[i] and tb_sp5[i])
        else ("VIX_ONLY" if tb_vix[i] else ("SP500_ONLY" if tb_sp5[i] else "NONE"))
        for i in range(n_base)
    ]
    tb_core = tb_sig & core_sp_pass

    ta_nonov = _greedy_nonoverlap_flags(
        ta_core,
        base_df["entry_ts_ms"].to_numpy(dtype=np.int64),
        base_df["forced_close_ts_ms_a"].to_numpy(dtype=np.int64),
    )
    tb_nonov = _greedy_nonoverlap_flags(
        tb_core,
        base_df["entry_ts_ms"].to_numpy(dtype=np.int64),
        base_df["forced_close_ts_ms_b"].to_numpy(dtype=np.int64),
    )

    ta_bins = [assign_track_a_bins(float(ry_chg[i]), float(vix[i]), bool(ta_core[i])) for i in range(n_base)]
    tb_bins = [assign_track_b_bins(float(vix_z[i]), float(vix[i]), bool(tb_core[i])) for i in range(n_base)]

    base_df["track_a_signal"] = ta_sig
    base_df["track_a_signal_m5bp_sens"] = ta_sig_m5
    base_df["track_a_signal_m15bp_sens"] = ta_sig_m15
    base_df["track_a_core_pass"] = ta_core
    base_df["track_a_nonoverlap_10d"] = ta_nonov
    base_df["track_a_dir"] = np.where(ta_sig, 1, 0).astype(np.int8)
    base_df["track_a_side"] = np.where(ta_sig, "LONG", "NONE")
    base_df["track_a_axis1_bin"] = [b[0] for b in ta_bins]
    base_df["track_a_axis2_bin"] = [b[1] for b in ta_bins]
    base_df["track_a_grid_9cell_id"] = [b[2] for b in ta_bins]

    base_df["track_b_vix_trigger"] = tb_vix
    base_df["track_b_sp500_trigger"] = tb_sp5
    base_df["track_b_trigger_source"] = tb_src
    base_df["track_b_signal"] = tb_sig
    base_df["track_b_core_pass"] = tb_core
    base_df["track_b_nonoverlap_5d"] = tb_nonov
    base_df["track_b_dir"] = np.where(tb_sig, 1, 0).astype(np.int8)
    base_df["track_b_side"] = np.where(tb_sig, "LONG", "NONE")
    base_df["track_b_axis1_bin"] = [b[0] for b in tb_bins]
    base_df["track_b_axis2_bin"] = [b[1] for b in tb_bins]
    base_df["track_b_grid_9cell_id"] = [b[2] for b in tb_bins]
    base_df["both_tracks_signal"] = ta_sig & tb_sig
    base_df["both_tracks_core_pass"] = ta_core & tb_core

    # Domestic 50k JPY 0.01 lot (1 troy oz) CFD 20x/25x Economics & 3-scenario Long Funding Drag
    d1_cl = base_df["d1_close"].to_numpy(dtype=np.float64)
    jpy_cl = base_df["usdjpy_close_causal"].to_numpy(dtype=np.float64)
    us2y = base_df["r_usd_2y_pct"].to_numpy(dtype=np.float64)

    notional_jpy = d1_cl * jpy_cl
    m20_jpy = notional_jpy / CFD_LEVERAGE_PRIMARY
    m25_jpy = notional_jpy / CFD_LEVERAGE_REF
    sl_jpy = planned_sl * jpy_cl

    base_df["notional_jpy_1oz"] = notional_jpy
    base_df["margin_20x_jpy_1oz"] = m20_jpy
    base_df["margin_25x_jpy_1oz"] = m25_jpy
    base_df["mmr_20x_pct_50k"] = 100.0 * ACCOUNT_INITIAL_JPY / m20_jpy
    base_df["mmr_25x_pct_50k"] = 100.0 * ACCOUNT_INITIAL_JPY / m25_jpy
    base_df["sl_risk_jpy_1oz"] = sl_jpy
    base_df["sl_risk_pct_50k"] = 100.0 * sl_jpy / ACCOUNT_INITIAL_JPY

    for m_bp in FUNDING_MARKUP_BPS_LEVELS:
        ann_pct = np.maximum(0.0, us2y + (m_bp / 100.0))
        fund_14d_usd = d1_cl * (ann_pct / 100.0) * (14.0 / 365.0)
        fund_7d_usd = d1_cl * (ann_pct / 100.0) * (7.0 / 365.0)
        base_df[f"funding_ann_pct_{m_bp}bp"] = ann_pct
        base_df[f"funding_usd_14d_{m_bp}bp"] = fund_14d_usd
        base_df[f"funding_pct_r_14d_{m_bp}bp"] = 100.0 * fund_14d_usd / planned_sl
        base_df[f"funding_usd_7d_{m_bp}bp"] = fund_7d_usd
        base_df[f"funding_pct_r_7d_{m_bp}bp"] = 100.0 * fund_7d_usd / planned_sl

    # Timestamp-only continuity check (zero future OHLC reads!)
    cont = compute_timestamp_continuity_only(
        xau_m1_ts,
        base_df["entry_ts_ms"].to_numpy(dtype=np.int64),
        base_df["forced_close_ts_ms_a"].to_numpy(dtype=np.int64),
        base_df["forced_close_ts_ms_b"].to_numpy(dtype=np.int64),
    )
    for ck, cv in cont.items():
        base_df[ck] = cv

    # Metadata columns & string ISO dates for clean Parquet/CSV serialization
    base_df["week_id"] = WEEK_ID
    base_df["candidate_id"] = CANDIDATE_ID
    base_df["strategy_track"] = STRATEGY_TRACK
    base_df["symbol"] = SYMBOL
    for dcol in ("signal_d1_date", "entry_date", "forced_close_date_a", "forced_close_date_b"):
        base_df[dcol] = [d.isoformat() for d in base_df[dcol]]
    base_df["d1_close_ts_utc"] = [
        datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for x in base_df["d1_close_ts_ms"]
    ]
    base_df["entry_ts_utc"] = [
        datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for x in base_df["entry_ts_ms"]
    ]
    base_df["forced_close_ts_utc_a"] = [
        datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for x in base_df["forced_close_ts_ms_a"]
    ]
    base_df["forced_close_ts_utc_b"] = [
        datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for x in base_df["forced_close_ts_ms_b"]
    ]

    # Drop internal helper flags before final Label-Free assertion
    drop_helpers = [c for c in ("d1_idx", "usdjpy_causal_valid", "macro_causal_valid") if c in base_df.columns]
    ledger_df = base_df.drop(columns=drop_helpers).reset_index(drop=True)
    assert_label_free_columns(ledger_df.columns, context="stage1_xauusd_ledger")

    # 9-cell & SP500 conservation checks
    ta_core_df = ledger_df[ledger_df["track_a_core_pass"]]
    ta_nonov_df = ledger_df[ledger_df["track_a_nonoverlap_10d"]]
    tb_core_df = ledger_df[ledger_df["track_b_core_pass"]]
    tb_nonov_df = ledger_df[ledger_df["track_b_nonoverlap_5d"]]

    grid_a = {
        cid: {
            "core": int((ta_core_df["track_a_grid_9cell_id"] == cid).sum()),
            "nonoverlap_10d": int((ta_nonov_df["track_a_grid_9cell_id"] == cid).sum()),
        }
        for cid in TRACK_A_9CELL_LABELS
    }
    if sum(v["core"] for v in grid_a.values()) != len(ta_core_df):
        raise AssertionError("Track A 9-cell CORE conservation failed!")
    if sum(v["nonoverlap_10d"] for v in grid_a.values()) != len(ta_nonov_df):
        raise AssertionError("Track A 9-cell nonoverlap conservation failed!")

    grid_b = {
        cid: {
            "core": int((tb_core_df["track_b_grid_9cell_id"] == cid).sum()),
            "nonoverlap_5d": int((tb_nonov_df["track_b_grid_9cell_id"] == cid).sum()),
        }
        for cid in TRACK_B_ALL_GRID_LABELS
    }
    if sum(v["core"] for v in grid_b.values()) != len(tb_core_df):
        raise AssertionError("Track B 9-cell + SP500 CORE conservation failed!")
    if sum(v["nonoverlap_5d"] for v in grid_b.values()) != len(tb_nonov_df):
        raise AssertionError("Track B 9-cell + SP500 nonoverlap conservation failed!")

    # Yearly macro & signal sensitivity breakdown (2015..2021)
    yearly_rows: List[Dict[str, Any]] = []
    for yr in sorted(ledger_df["year_utc"].unique().tolist()):
        sub = ledger_df[ledger_df["year_utc"] == yr]
        ry = sub["r_usd_10y_real_pct"].to_numpy(dtype=np.float64)
        ryc = sub["r_usd_10y_real_chg_20d_bps"].to_numpy(dtype=np.float64)
        vx = sub["vix_close"].to_numpy(dtype=np.float64)
        yearly_rows.append(
            {
                "year": int(yr),
                "baseline_days": int(len(sub)),
                "real_10y_p05": round(float(np.percentile(ry, 5)), 3),
                "real_10y_p50": round(float(np.percentile(ry, 50)), 3),
                "real_10y_p95": round(float(np.percentile(ry, 95)), 3),
                "real_chg20d_bps_p05": round(float(np.percentile(ryc, 5)), 1),
                "real_chg20d_bps_p50": round(float(np.percentile(ryc, 50)), 1),
                "real_chg20d_bps_p95": round(float(np.percentile(ryc, 95)), 1),
                "vix_p50": round(float(np.percentile(vx, 50)), 2),
                "ta_m5bp_sig": int(sub["track_a_signal_m5bp_sens"].sum()),
                "ta_m10bp_sig_official": int(sub["track_a_signal"].sum()),
                "ta_m15bp_sig": int(sub["track_a_signal_m15bp_sens"].sum()),
                "ta_core": int(sub["track_a_core_pass"].sum()),
                "ta_nonov_10d": int(sub["track_a_nonoverlap_10d"].sum()),
                "tb_vix_only": int((sub["track_b_trigger_source"] == "VIX_ONLY").sum()),
                "tb_sp500_only": int((sub["track_b_trigger_source"] == "SP500_ONLY").sum()),
                "tb_both": int((sub["track_b_trigger_source"] == "BOTH").sum()),
                "tb_core": int(sub["track_b_core_pass"].sum()),
                "tb_nonov_5d": int(sub["track_b_nonoverlap_5d"].sum()),
            }
        )

    union_sig_days = int((ledger_df["track_a_signal"] | ledger_df["track_b_signal"]).sum())
    overlap_sig_days = int(ledger_df["both_tracks_signal"].sum())
    excl_pct = round(100.0 * (1.0 - (overlap_sig_days / union_sig_days)), 2) if union_sig_days > 0 else 100.0

    ta_n = int(len(ta_nonov_df))
    tb_n = int(len(tb_nonov_df))
    profile = {
        "xauusd_d1_stats": xau_d1_stats,
        "usdjpy_d1_stats": jpy_d1_stats,
        "total_ticks_scanned_for_60s_spread": int(total_ticks_scanned),
        "population_conservation": conservation,
        "core_spread_gate_summary": {
            "core_pass_days": int(ledger_df["core_spread_pass"].sum()),
            "excess_spread_days": int((~ledger_df["core_spread_pass"]).sum()),
            "sl_binding_counts": {k: int(v) for k, v in ledger_df["sl_binding"].value_counts().to_dict().items()},
        },
        "tracks_summary": {
            "track_a": {
                "all_signals": int(ledger_df["track_a_signal"].sum()),
                "core_pass": int(len(ta_core_df)),
                "excess_spread_excluded": int(ledger_df["track_a_signal"].sum() - len(ta_core_df)),
                "nonoverlap_10d": ta_n,
                "theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(ta_n), 4) if ta_n > 0 else None,
                "sens_m5bp_signals": int(ledger_df["track_a_signal_m5bp_sens"].sum()),
                "sens_m15bp_signals": int(ledger_df["track_a_signal_m15bp_sens"].sum()),
            },
            "track_b": {
                "all_signals": int(ledger_df["track_b_signal"].sum()),
                "core_pass": int(len(tb_core_df)),
                "excess_spread_excluded": int(ledger_df["track_b_signal"].sum() - len(tb_core_df)),
                "nonoverlap_5d": tb_n,
                "theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(tb_n), 4) if tb_n > 0 else None,
                "trigger_breakdown_all": {
                    k: int((ledger_df["track_b_trigger_source"] == k).sum())
                    for k in ("VIX_ONLY", "SP500_ONLY", "BOTH")
                },
                "trigger_breakdown_nonov": {
                    k: int((tb_nonov_df["track_b_trigger_source"] == k).sum())
                    for k in ("VIX_ONLY", "SP500_ONLY", "BOTH")
                },
            },
            "track_a_b_overlap": {
                "union_signal_days": union_sig_days,
                "overlap_signal_days": overlap_sig_days,
                "mutual_exclusivity_pct": excl_pct,
            },
        },
        "grid_9cell_track_a": grid_a,
        "grid_9cell_plus_sp500_track_b": grid_b,
        "yearly_macro_and_signal_breakdown": yearly_rows,
        "gold_50k_cfd_economics": {
            "baseline_all": compute_gold_cfd_50k_economics(ledger_df),
            "track_a_nonoverlap_10d": compute_gold_cfd_50k_economics(ta_nonov_df),
            "track_b_nonoverlap_5d": compute_gold_cfd_50k_economics(tb_nonov_df),
        },
        "timestamp_continuity": {
            "entry_m1_exists_pct": round(float(ledger_df["entry_m1_exists"].mean() * 100.0), 2),
            "fc_window_a_exists_pct": round(float(ledger_df["forced_close_m1_window_exists_a"].mean() * 100.0), 2),
            "fc_window_b_exists_pct": round(float(ledger_df["forced_close_m1_window_exists_b"].mean() * 100.0), 2),
            "holding_cov_a_p50_pct": round(float(ledger_df["holding_m1_coverage_ratio_a"].median() * 100.0), 2),
            "holding_cov_b_p50_pct": round(float(ledger_df["holding_m1_coverage_ratio_b"].median() * 100.0), 2),
        },
    }
    return ledger_df, profile


# =============================================================================
# 5. Report Renderer (Pure Label-Free, Pure LF, Curiosity Box v1.2)
# =============================================================================
def render_stage1_xauusd_report(manifest: Dict[str, Any]) -> str:
    prof = manifest["profile"]
    cons = prof["population_conservation"]
    ts = prof["tracks_summary"]
    ta = ts["track_a"]
    tb = ts["track_b"]
    ov = ts["track_a_b_overlap"]
    ec_a = prof["gold_50k_cfd_economics"]["track_a_nonoverlap_10d"]
    ec_b = prof["gold_50k_cfd_economics"]["track_b_nonoverlap_5d"]
    ec_all = prof["gold_50k_cfd_economics"]["baseline_all"]
    tc = prof["timestamp_continuity"]
    rg = manifest["resource_guard"]
    ssd = manifest["local_ssd_artifacts_never_git_or_drive"]

    lines: List[str] = []
    lines.append("# GSR-2027W09 Phase 3 Step 3-A 第1工程（Pure Label-Free）構造プロファイリング報告書 — `GSR-XAUUSD-001`（金スポット `XAUUSD` 初戦）")
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ OOS / Label-Free 物理隔離宣言")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |")
    lines.append(f"| 戦略トラック | `{STRATEGY_TRACK}`（主要3通貨FX卒業後・非FX資産クラス第1陣） |")
    lines.append(f"| 生成時刻 (JST) / 実行環境 | `{manifest['generated_at_jst']}` / `{manifest['machine']}` (`Python {manifest['python_version']}`, `gsr_audit_core v{manifest['gsr_audit_core_version']}`) |")
    lines.append(f"| 評価期間（完全 IS 限定） | `2015-01-01 .. 2021-12-31 UTC`（マクロのみ `2014-07-01..2014-12-31` ウォームアップ許可・`>= 2022-01-01` 全物理遮断） |")
    lines.append(f"| OOS 保護状態（XAUUSD＋FX＋マクロ） | `oos_locked=True` / `oos_outcomes_locked=True` / `oos_price_parse_attempted_count=0` / `oos_macro_rows_saved=0` |")
    lines.append(f"| Label-Free 厳格保証 | 禁止 22 列重複 `[]`（`RuntimeError` 物理強制）・勝敗/EV/PnL/R/MFE/MAE/約定価格/未来値 0 bit 遮断 |")
    lines.append(f"| `XAUUSD` 60s前スプレッド走査ティック数 | **`{prof['total_ticks_scanned_for_60s_spread']:,}`** ティック（`C:\\GSR_EdgeDiscovery\\data\\parquet_is_xauusd\\` 7年分読取専用） |")
    lines.append(f"| 機会台帳 Parquet / CSV（ローカル SSD 専用） | `{ssd['ledger_parquet']['rows']:,}` 行 (`{ssd['ledger_parquet']['size_bytes']:,} B`, `{ssd['ledger_parquet']['sha256'][:16]}...`) / CSV (`{ssd['ledger_csv']['size_bytes']:,} B`, `{ssd['ledger_csv']['sha256'][:16]}...`) |")
    lines.append(f"| ResourceGuard 実測 | Peak RSS **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（上限 `24.0 GiB`）、Min Avail RAM **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`）、`breached={rg['breached']}` |")
    lines.append("")
    lines.append("## 1. Label-Free 自己反証ゲート（Self-Ask A〜C）")
    lines.append("")
    lines.append("- **Self-Ask A（KC01 23戦略・12敗因との構造的差異）**: W46–W08 の 23 戦略はすべて主要 3 通貨 FX（ゼロサム二国間通貨ペア）を対象としており、W08 をもって主要 3 通貨 FX 全探索から正式卒業した。本 `GSR-XAUUSD-001` は Phase 3 第1陣として、法定通貨全体に対する実物インフレヘッジ・実質金利逆相関・安全資産需要という **非ゼロサム構造ドリフト** を持つ金スポット（`XAUUSD`）へ防弾検証工場を横展開し、W08 で構築済みの一次公式日次 `US 2Y / VIX / S&P500` IS キャッシュと新規一次公式 **米国財務省 10Y 実質金利（Daily Treasury Real Yield Curve 10 YR）** を因果結合して **LONG ONLY** ゼロベース `M = 2` を検証する。")
    lines.append("- **Self-Ask B（国内 20 倍 CFD 50,000 円口座における 0.01 lot = 1 oz の物理的現実性）**: W08 引き継ぎ書で先回り警告した通り、金 1 oz（約 `$1,200〜$2,000`）は FX 0.01 lot より 1 トレードあたり実効 1R 円リスクが大きく、かつ無利息資産ゆえのロング・ファンディングコストを負う。第 4 節で 20 倍（国内商品 CFD 法定上限・主基準）＆ 25 倍（参考）の証拠金・維持率・1R 実効円リスク比率（`> 5%` / `> 10%` 割合）・3 シナリオのファンディング負担を Label-Free で事前開示する。")
    lines.append("- **Self-Ask C（最大の事前リスク）**: ① `2015–2018` の米利上げ・実質金利上昇局面と `2019–2021` の実質金利マイナス圏突入では Track A の年次発火密度が大きく偏るリスク（第 3 節で `{-5, -10, -15}` bps 感度を事前開示）。② 1R 実効円額が 50,000 円の `5%`（2,500 円）を超える日の割合が高い場合、Stage 2 の Mode 2-A（1 oz 固定）DD が Mode 1（1R = 500 円）より数倍拡大するリスクがある。")
    lines.append("")
    lines.append("## 2. 母数保存則フロー（Population Conservation = 100.0%）")
    lines.append("")
    lines.append("| 段階 | 件数 | 備考 |")
    lines.append("|---|---:|---|")
    lines.append(f"| 有効 NY-Close D1（`>= 600` M1/平日・週末除外） | **{cons['valid_d1_bars']:,}** | XAUUSD M1 `{prof['xauusd_d1_stats']['total_m1_rows']:,}` 行から生成 |")
    lines.append(f"| 除外①: ウォームアップ（`d < 20`） | `-{cons['excl_warmup_d_lt_20']}` | `atr14_d1_usd` ＆ `xau_ret_20d_pct` 確定待ち |")
    lines.append(f"| 除外②: IS 末尾 10 営業日打切（`fc_a > 2021-12-31 20:30Z`） | `-{cons['excl_is_end_10d_cap']}` | 保有期間が 2022 年 OOS へ 1ms も跨がないよう物理打切 |")
    lines.append(f"| 除外③: 60s 前 Tick 欠損 | `-{cons['excl_tick_60s_missing']}` | `[entry_ts_ms - 60s, entry_ts_ms)` 無ティック除外 |")
    lines.append(f"| 除外④: 外部マクロ欠損 / 陳腐化（`> 5` 営業日） | `-{cons['excl_macro_stale_or_missing']}` | bfill 禁止・因果ラグ `D 22:00Z <= decision` 厳守 |")
    lines.append(f"| 除外⑤: 因果 `USDJPY` D1 欠損 | `-{cons['excl_usdjpy_causal_missing']}` | 円換算用の因果 USDJPY D1 終値 |")
    lines.append(f"| **共通ベースライン（100% 保存則一致）** | **`{cons['common_baseline_rows']:,}`** | CORE スプレッド通過 `{prof['core_spread_gate_summary']['core_pass_days']:,}` / 超過 `{prof['core_spread_gate_summary']['excess_spread_days']:,}` |")
    lines.append("")
    lines.append(f"- **Track A（10d 実質金利低下×金トレンド LONG）**: 全発火 `{ta['all_signals']}` ➔ CORE **`{ta['core_pass']}`**（スプレッド超過除外 `{ta['excess_spread_excluded']}`）➔ 非重複 10d **`{ta['nonoverlap_10d']}`**（理論 SE = **`{ta['theoretical_se_r']} R`**）")
    lines.append(f"- **Track B（5d 安全資産フロー LONG）**: 全発火 `{tb['all_signals']}` ➔ CORE **`{tb['core_pass']}`**（スプレッド超過除外 `{tb['excess_spread_excluded']}`）➔ 非重複 5d **`{tb['nonoverlap_5d']}`**（理論 SE = **`{tb['theoretical_se_r']} R`**；非重複内訳 `VIX_ONLY={tb['trigger_breakdown_nonov']['VIX_ONLY']}, SP500_ONLY={tb['trigger_breakdown_nonov']['SP500_ONLY']}, BOTH={tb['trigger_breakdown_nonov']['BOTH']}`）")
    lines.append(f"- **Track A ∩ Track B カレンダー分離度**: 発火和集合 `{ov['union_signal_days']}` 日中、重複 `{ov['overlap_signal_days']}` 日 ➔ **相互排他率 `{ov['mutual_exclusivity_pct']:.2f}%`**")
    lines.append("")
    lines.append("## 3. 年次別（2015–2021）米 10Y 実質金利レジーム ＆ 発火感度（厳格 Label-Free）")
    lines.append("")
    lines.append("| 年 | ベースライン日 | 米10Y実質金利% (p05/p50/p95) | 20d変化bps (p05/p50/p95) | VIX p50 | TA `-5bp` / **`-10bp(公式)`** / `-15bp` | TA CORE / 非重複10d | TB `VIX` / `SP5` / `BOTH` | TB CORE / 非重複5d |")
    lines.append("|---:|---:|---|---|---:|---|---|---|---|")
    for r in prof["yearly_macro_and_signal_breakdown"]:
        lines.append(
            f"| {r['year']} | {r['baseline_days']} | `{r['real_10y_p05']:+.2f}` / `{r['real_10y_p50']:+.2f}` / `{r['real_10y_p95']:+.2f}` | `{r['real_chg20d_bps_p05']:+.1f}` / `{r['real_chg20d_bps_p50']:+.1f}` / `{r['real_chg20d_bps_p95']:+.1f}` | `{r['vix_p50']:.1f}` | {r['ta_m5bp_sig']} / **{r['ta_m10bp_sig_official']}** / {r['ta_m15bp_sig']} | {r['ta_core']} / **{r['ta_nonov_10d']}** | {r['tb_vix_only']} / {r['tb_sp500_only']} / {r['tb_both']} | {r['tb_core']} / **{r['tb_nonov_5d']}** |"
        )
    lines.append("")
    lines.append("## 4. ★必須監査：国内 50,000 円 CFD（20倍主基準／25倍参考・0.01 lot = 1 oz）物理妥当性 ＆ ロング・ファンディングコスト対 SL 比")
    lines.append("")
    lines.append(f"| 指標（`0.01 lot = 1 troy oz`, 因果 `USDJPY` 換算） | 共通ベースライン (`n={ec_all['n']}`) | Track A 非重複 10d (`n={ec_a['n']}`) | Track B 非重複 5d (`n={ec_b['n']}`) |")
    lines.append("|---|---|---|---|")
    lines.append(f"| 1 oz 名目円額 (`p05 / p50 / p95`) | `{ec_all['notional_jpy_1oz']['p05']:,.0f}` / `{ec_all['notional_jpy_1oz']['p50']:,.0f}` / `{ec_all['notional_jpy_1oz']['p95']:,.0f}` 円 | `{ec_a['notional_jpy_1oz']['p05']:,.0f}` / `{ec_a['notional_jpy_1oz']['p50']:,.0f}` / `{ec_a['notional_jpy_1oz']['p95']:,.0f}` 円 | `{ec_b['notional_jpy_1oz']['p05']:,.0f}` / `{ec_b['notional_jpy_1oz']['p50']:,.0f}` / `{ec_b['notional_jpy_1oz']['p95']:,.0f}` 円 |")
    lines.append(f"| 必要証拠金 **20倍主基準** (`p05 / p50 / p95`) | `{ec_all['margin_20x_jpy_1oz_primary']['p05']:,.0f}` / `{ec_all['margin_20x_jpy_1oz_primary']['p50']:,.0f}` / `{ec_all['margin_20x_jpy_1oz_primary']['p95']:,.0f}` 円 | `{ec_a['margin_20x_jpy_1oz_primary']['p05']:,.0f}` / **`{ec_a['margin_20x_jpy_1oz_primary']['p50']:,.0f}`** / `{ec_a['margin_20x_jpy_1oz_primary']['p95']:,.0f}` 円 | `{ec_b['margin_20x_jpy_1oz_primary']['p05']:,.0f}` / **`{ec_b['margin_20x_jpy_1oz_primary']['p50']:,.0f}`** / `{ec_b['margin_20x_jpy_1oz_primary']['p95']:,.0f}` 円 |")
    lines.append(f"| 必要証拠金 25倍参考 (`p50 / p95`) | `{ec_all['margin_25x_jpy_1oz_ref']['p50']:,.0f}` / `{ec_all['margin_25x_jpy_1oz_ref']['p95']:,.0f}` 円 | `{ec_a['margin_25x_jpy_1oz_ref']['p50']:,.0f}` / `{ec_a['margin_25x_jpy_1oz_ref']['p95']:,.0f}` 円 | `{ec_b['margin_25x_jpy_1oz_ref']['p50']:,.0f}` / `{ec_b['margin_25x_jpy_1oz_ref']['p95']:,.0f}` 円 |")
    lines.append(f"| 5万円口座 1ポジ維持率 **20倍 (min / p50)** | `{ec_all['mmr_20x_pct_at_50k_1pos_min']:.1f}%` / `{ec_all['mmr_20x_pct_at_50k_1pos_p50']:.1f}%` | **`{ec_a['mmr_20x_pct_at_50k_1pos_min']:.1f}%`** / `{ec_a['mmr_20x_pct_at_50k_1pos_p50']:.1f}%` | **`{ec_b['mmr_20x_pct_at_50k_1pos_min']:.1f}%`** / `{ec_b['mmr_20x_pct_at_50k_1pos_p50']:.1f}%` |")
    lines.append(f"| **1R 実効円リスク** (`planned_sl_usd * USDJPY`, p05/p50/p95) | `{ec_all['sl_risk_jpy_1oz']['p05']:,.0f}` / `{ec_all['sl_risk_jpy_1oz']['p50']:,.0f}` / `{ec_all['sl_risk_jpy_1oz']['p95']:,.0f}` 円 | `{ec_a['sl_risk_jpy_1oz']['p05']:,.0f}` / **`{ec_a['sl_risk_jpy_1oz']['p50']:,.0f}`** / `{ec_a['sl_risk_jpy_1oz']['p95']:,.0f}` 円 | `{ec_b['sl_risk_jpy_1oz']['p05']:,.0f}` / **`{ec_b['sl_risk_jpy_1oz']['p50']:,.0f}`** / `{ec_b['sl_risk_jpy_1oz']['p95']:,.0f}` 円 |")
    lines.append(f"| **1R リスク対 5万円比率** (`p50 / p95`, **`>5%` / `>10%` 割合**) | `{ec_all['sl_risk_pct_of_50k']['p50']:.2f}%` / `{ec_all['sl_risk_pct_of_50k']['p95']:.2f}%` (`>5%`: `{ec_all['pct_trades_1r_risk_gt_5pct_2500jpy']:.1f}%`, `>10%`: `{ec_all['pct_trades_1r_risk_gt_10pct_5000jpy']:.1f}%`) | **`{ec_a['sl_risk_pct_of_50k']['p50']:.2f}%`** / `{ec_a['sl_risk_pct_of_50k']['p95']:.2f}%` (**`>5%`: `{ec_a['pct_trades_1r_risk_gt_5pct_2500jpy']:.1f}%`, `>10%`: `{ec_a['pct_trades_1r_risk_gt_10pct_5000jpy']:.1f}%`**) | **`{ec_b['sl_risk_pct_of_50k']['p50']:.2f}%`** / `{ec_b['sl_risk_pct_of_50k']['p95']:.2f}%` (**`>5%`: `{ec_b['pct_trades_1r_risk_gt_5pct_2500jpy']:.1f}%`, `>10%`: `{ec_b['pct_trades_1r_risk_gt_10pct_5000jpy']:.1f}%`**) |")
    lines.append(f"| スプレッド税 `% R` (`p50 / p95`) | `{ec_all['spread_tax_pct_r']['p50']:.2f}%` / `{ec_all['spread_tax_pct_r']['p95']:.2f}%` | **`{ec_a['spread_tax_pct_r']['p50']:.2f}%`** / `{ec_a['spread_tax_pct_r']['p95']:.2f}%` | **`{ec_b['spread_tax_pct_r']['p50']:.2f}%`** / `{ec_b['spread_tax_pct_r']['p95']:.2f}%` |")
    lines.append(f"| ロング・ファンディング負担 `% R` (`0bp / +150bp / +250bp`, p50) | 14d: `{ec_all['funding_cost_pct_r_track_a_14d']['markup_0bp']['p50']:.2f}%` / `{ec_all['funding_cost_pct_r_track_a_14d']['markup_150bp']['p50']:.2f}%` / `{ec_all['funding_cost_pct_r_track_a_14d']['markup_250bp']['p50']:.2f}%` | **14d**: `{ec_a['funding_cost_pct_r_track_a_14d']['markup_0bp']['p50']:.2f}%` / **`{ec_a['funding_cost_pct_r_track_a_14d']['markup_150bp']['p50']:.2f}%`** / `{ec_a['funding_cost_pct_r_track_a_14d']['markup_250bp']['p50']:.2f}%` | **7d**: `{ec_b['funding_cost_pct_r_track_b_7d']['markup_0bp']['p50']:.2f}%` / **`{ec_b['funding_cost_pct_r_track_b_7d']['markup_150bp']['p50']:.2f}%`** / `{ec_b['funding_cost_pct_r_track_b_7d']['markup_250bp']['p50']:.2f}%` |")
    lines.append("")
    lines.append("## 5. 事前登録 9 セル密度グリッド（100% 保存則確認済）＆ タイムスタンプ連続性")
    lines.append("")
    lines.append("| Track A 9セル (`real_chg_20d_bps | VIX`) | CORE | 非重複10d | Track B グリッド (`vix_z60 | VIX`) | CORE | 非重複5d |")
    lines.append("|---|---:|---:|---|---:|---:|")
    b_keys = list(TRACK_B_ALL_GRID_LABELS)
    a_keys = list(TRACK_A_9CELL_LABELS)
    for idx in range(max(len(a_keys), len(b_keys))):
        ak = a_keys[idx] if idx < len(a_keys) else "—"
        ac = prof["grid_9cell_track_a"][ak]["core"] if ak != "—" else "—"
        an = prof["grid_9cell_track_a"][ak]["nonoverlap_10d"] if ak != "—" else "—"
        bk = b_keys[idx] if idx < len(b_keys) else "—"
        bc = prof["grid_9cell_plus_sp500_track_b"][bk]["core"] if bk != "—" else "—"
        bn = prof["grid_9cell_plus_sp500_track_b"][bk]["nonoverlap_5d"] if bk != "—" else "—"
        lines.append(f"| `{ak}` | {ac} | {an} | `{bk}` | {bc} | {bn} |")
    lines.append("")
    lines.append(f"- **タイムスタンプ連続性（未来価格 0 読取）**: `entry_m1_exists={tc['entry_m1_exists_pct']:.2f}%`, `fc_window_a_exists={tc['fc_window_a_exists_pct']:.2f}%`, `fc_window_b_exists={tc['fc_window_b_exists_pct']:.2f}%`, `holding_cov_a_p50={tc['holding_cov_a_p50_pct']:.2f}%`, `holding_cov_b_p50={tc['holding_cov_b_p50_pct']:.2f}%`")
    lines.append("")
    lines.append("## 6. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    mult_a = ec_a["sl_risk_jpy_1oz"]["p50"] / 500.0
    mult_b = ec_b["sl_risk_jpy_1oz"]["p50"] / 500.0
    lines.append(f"- **ちゃぶ台返し①：『国内 50,000 円 CFD 口座での 1 oz 固定サイズ（1R 円リスク）は本当に破綻しないか？』**: Track A 非重複 10d（`n={ec_a['n']}`）の 1R 実効円リスク中央値は **`{ec_a['sl_risk_jpy_1oz']['p50']:,.0f} 円`**（5 万円比 **`{ec_a['sl_risk_pct_of_50k']['p50']:.2f}%`**、`> 5%` 割合 **`{ec_a['pct_trades_1r_risk_gt_5pct_2500jpy']:.1f}%`**、`> 10%` 割合 **`{ec_a['pct_trades_1r_risk_gt_10pct_5000jpy']:.1f}%`**）、Track B 非重複 5d（`n={ec_b['n']}`）の中央値は **`{ec_b['sl_risk_jpy_1oz']['p50']:,.0f} 円`**（**`{ec_b['sl_risk_pct_of_50k']['p50']:.2f}%`**、`> 5%` 割合 **`{ec_b['pct_trades_1r_risk_gt_5pct_2500jpy']:.1f}%`**）と判明した。20 倍証拠金維持率自体は最低 `{min(ec_a['mmr_20x_pct_at_50k_1pos_min'], ec_b['mmr_20x_pct_at_50k_1pos_min']):.1f}%` と十分だが、1 トレード実効リスクは FX の 1%（500円）比で Track A **`{mult_a:.1f} 倍`**・Track B **`{mult_b:.1f} 倍`** に達するため、Stage 2 では Mode 1（1R=500円）と Mode 2-A（1 oz 固定 20x）の DD 乖離を必ず分離監査する必要がある。")
    lines.append(f"- **ちゃぶ台返し②：『金ロングのファンディングコスト（スワップ負担）は致命傷か、それとも許容範囲か？』**: 現実的な `+150 bp/年` ブローカーマークアップ込みでも、Track A（14 スワップ日）のファンディング負担中央値は **`{ec_a['funding_cost_pct_r_track_a_14d']['markup_150bp']['p50']:.2f}% R`**、Track B（7 スワップ日）は **`{ec_b['funding_cost_pct_r_track_b_7d']['markup_150bp']['p50']:.2f}% R`** であり、スプレッド税（`{ec_a['spread_tax_pct_r']['p50']:.2f}%` / `{ec_b['spread_tax_pct_r']['p50']:.2f}% R`）と合算しても総摩擦コストは極めて抑制されている。Stage 2 で問われる本質はコスト負けではなく「米 10Y 実質金利低下トレンド（Track A）および VIX/株ストレス時の安全資産フロー（Track B）が、実際に金スポットの統計的有意な正ドリフト（`CLB > 0`）を生むか」である。")
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 6. Main Orchestrator
# =============================================================================
def run_w09_stage1_pipeline(
    *,
    xauusd_parquet_dir: Path = DEFAULT_XAUUSD_PARQUET_DIR,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    w09_macro_parquet: Path = DEFAULT_W09_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t_total = time.perf_counter()

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_ledger_dir,
        label="w09_stage1_xauusd001",
        enforce_threads=True,
    )
    guard.check(stage="pipeline_start")

    # 1. Gate 1 7-file SHA-256 verification
    gate1_res = verify_gate1_inputs()
    guard.check(stage="after_gate1")

    # 2. Load XAUUSD IS M1 (7 files) & USDJPY IS M1 (7 files, read-only) & W09 IS macro
    xau_m1_parts = []
    for yr in IS_YEARS:
        p = xauusd_parquet_dir / f"{SYMBOL}_raw_m1_{yr}.parquet"
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        assert_strict_is_ts(tbl["timestamp_ms"].to_numpy(zero_copy_only=False), context=f"load:{p.name}", allow_pre_is=False)
        xau_m1_parts.append(tbl.to_pandas())
    xau_m1_df = pd.concat(xau_m1_parts, ignore_index=True)
    del xau_m1_parts

    jpy_m1_parts = []
    for yr in IS_YEARS:
        p = fx_parquet_is_root / "raw_m1" / "USDJPY" / f"{yr}.parquet"
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        assert_strict_is_ts(tbl["timestamp_ms"].to_numpy(zero_copy_only=False), context=f"load:USDJPY_{yr}", allow_pre_is=False)
        jpy_m1_parts.append(tbl.to_pandas())
    jpy_m1_df = pd.concat(jpy_m1_parts, ignore_index=True)
    del jpy_m1_parts

    macro_long_df = pq.read_table(w09_macro_parquet).to_pandas()
    guard.check(stage="after_inputs_loaded")

    # 3. Build Pure Label-Free Ledger & Profile
    ledger_df, profile = build_xauusd_stage1_ledger_from_dataframes(
        xau_m1_df,
        jpy_m1_df,
        macro_long_df,
        xauusd_parquet_dir=xauusd_parquet_dir,
        guard=guard,
    )
    del xau_m1_df, jpy_m1_df, macro_long_df
    gc.collect()
    guard.check(stage="after_profiling")

    # 4. Write local SSD-only opportunity ledger (Parquet + pure LF CSV — NEVER Git or Drive!)
    ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_xauusd_001.parquet"
    ledger_csv_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_xauusd_001.csv"
    ledger_df.to_parquet(ledger_pq_path, index=False, compression="zstd")
    csv_bytes = ledger_df.to_csv(index=False, lineterminator="\n").encode("utf-8")
    if b"\r" in csv_bytes:
        raise RuntimeError("CR detected in Stage 1 ledger CSV!")
    ledger_csv_path.write_bytes(csv_bytes)

    pq_sha = compute_sha256(ledger_pq_path)
    csv_sha = compute_sha256(ledger_csv_path)

    guard.check(stage="pipeline_end")
    rg_tel = guard.telemetry()
    rg_tel["max_workers"] = int(max_workers)
    rg_tel["total_elapsed_sec"] = round(time.perf_counter() - t_total, 3)

    xau_pq_man_path = repo_out_dir / "xauusd_parquet_is_manifest.json"
    mac_man_path = repo_out_dir / "macro_is_manifest_gsr_2027w09.json"

    handover_manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "symbol": SYMBOL,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "forbidden_columns_present": [],
        "gate1_inputs": gate1_res,
        "w09_input_manifests": {
            "xauusd_parquet_is_manifest.json": {
                "size_bytes": int(xau_pq_man_path.stat().st_size),
                "sha256": compute_sha256(xau_pq_man_path),
            },
            "macro_is_manifest_gsr_2027w09.json": {
                "size_bytes": int(mac_man_path.stat().st_size),
                "sha256": compute_sha256(mac_man_path),
            },
        },
        "local_ssd_artifacts_never_git_or_drive": {
            "ledger_parquet": {
                "path": str(ledger_pq_path),
                "size_bytes": int(ledger_pq_path.stat().st_size),
                "sha256": pq_sha,
                "rows": int(len(ledger_df)),
                "cols": int(len(ledger_df.columns)),
            },
            "ledger_csv": {
                "path": str(ledger_csv_path),
                "size_bytes": int(ledger_csv_path.stat().st_size),
                "sha256": csv_sha,
                "rows": int(len(ledger_df)),
                "cols": int(len(ledger_df.columns)),
            },
            "w09_macro_parquet": {
                "path": str(w09_macro_parquet),
                "size_bytes": int(w09_macro_parquet.stat().st_size),
                "sha256": compute_sha256(w09_macro_parquet),
            },
        },
        "profile": profile,
        "resource_guard": rg_tel,
    }

    handover_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_xauusd_001.json"
    handover_sha = write_strict_json(handover_path, handover_manifest, indent=2)

    report_md = render_stage1_xauusd_report(handover_manifest)
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in Stage 1 report!")
    report_path = repo_out_dir / "GSR-2027W09_Stage1_XAUUSD001_Profile_Report.md"
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    # 5. Byte-identical sync of all 4 Stage 1 deliverables to Drive Stage 1 folder
    deliverables = (xau_pq_man_path, mac_man_path, handover_path, report_path)
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src_p in deliverables:
            r_sha = compute_sha256(src_p)
            dst_p = drive_stage1_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            d_sha = compute_sha256(dst_p)
            if d_sha != r_sha:
                raise RuntimeError(f"Drive S1 sync SHA mismatch: {dst_p}")

    ta_s = profile["tracks_summary"]["track_a"]
    tb_s = profile["tracks_summary"]["track_b"]
    print(
        f"[W09 STAGE 1 COMPLETE] baseline={len(ledger_df)} | "
        f"Track A CORE={ta_s['core_pass']} nonov10d={ta_s['nonoverlap_10d']} (SE={ta_s['theoretical_se_r']}) | "
        f"Track B CORE={tb_s['core_pass']} nonov5d={tb_s['nonoverlap_5d']} (SE={tb_s['theoretical_se_r']}) | "
        f"elapsed={rg_tel['total_elapsed_sec']}s peak_rss={rg_tel['peak_process_tree_rss_gib']:.4f}GiB",
        flush=True,
    )
    for src_p in deliverables:
        print(f"  [OUT] {src_p.name} | {src_p.stat().st_size} B | {compute_sha256(src_p)}", flush=True)

    return handover_manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GSR-2027W09 Stage 1 Pure Label-Free XAUUSD profiler.")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    args = parser.parse_args()
    run_w09_stage1_pipeline(max_workers=args.max_workers)


if __name__ == "__main__":
    main()
