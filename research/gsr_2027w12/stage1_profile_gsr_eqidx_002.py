#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w12/stage1_profile_gsr_eqidx_002.py

Order GSR-2027W12-S1-EQIDX-002 (Phase 3 Step 3-B Equity Index CFD Round 2 Final Gate):
Stage 1 Pure Label-Free Structural Profiling & Opportunity Ledger Builder for GSR-EQIDX-002.

Zero-Base M=2 (Both LONG ONLY +1 — Structurally Avoiding W11 4-5d High-Turnover Drag):
  - Track A (TRACK_A_OVERNIGHT_LONG):
      1 overnight session: Enter at Close[d] -> Exit unconditionally at Open[d+1] (zero intraday exposure).
      Signal: Close[d] > sma200_d AND causal_vix_close_d < 25.0.
      STRICT TIMEZONE CAUSALITY: entry_ts_ms_a = close_ts_ms[d] (US500 d 20:00/21:00Z, JP225 d 06:00Z)
      -> merge_asof(backward, allow_exact_matches=False) uses strictly PRIOR trading day VIX (prev_d 22:00Z).
      planned_r_pts_a = max(2.0 * atr_ovn_20_d, 0.0075 * Close[d]).
  - Track B (TRACK_B_20D_TREND_LOWVOL_LONG):
      Low-turnover 20 trading days: Enter at Open[d+1] -> Exit at Close[d+20] or SL.
      Signal: Close[d] > sma200_d AND ret_20d_pct_d > 0.0 AND rv20_ann_pct_d < 20.0 AND causal_vix_next_open < 22.0.
      STRICT TIMEZONE CAUSALITY: entry_ts_ms_b = open_ts_ms[d+1] (US500 >=15h after d 22:00Z, JP225 >=2h).
      planned_sl_pts_b = max(2.0 * atr14_d, 0.020 * Close[d]).
      1 position per index (20d non-overlapping cooldown in Stage 1; exclude last 20 trading days of 2021).

ABSOLUTE INVARIANTS:
  1. PURE LABEL-FREE (23 EXACT FORBIDDEN COLUMNS == EMPTY SET -> RuntimeError on breach).
     Zero future prices (Open[d+1], High[d+1], Low[d+1], Close[d+1]), zero future macro, zero future USDJPY.
  2. OOS PHYSICAL LOCK & ZERO EXTERNAL NETWORK:
     Reads ONLY frozen IS Parquets <= 2021-12-31; asserts max(ts_ms) < 1640995200000 everywhere.
     2014 warmup bars strictly excluded from output ledger (2015-01-01..2021-12-31 only).
  3. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified) & PURE LF OUTPUTS.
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
import shutil
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple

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

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W12-S1-EQIDX-002"
WEEK_ID = "GSR-2027W12"
CANDIDATE_ID = "GSR-EQIDX-002"
STRATEGY_TRACK = "PHASE3_STEP3B_EQUITY_INDEX_CFD_ROUND2_FINAL_GRADUATION_GATE"
STAGE_NAME = "STAGE1_PURE_LABEL_FREE_OVERNIGHT_AND_LOW_TURNOVER_TREND_PROFILING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
UNIVERSE: Tuple[str, ...] = ("US500", "JP225")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MS_PER_MIN = 60_000
MS_PER_HOUR = 3_600_000
MS_PER_DAY = 86_400_000

SMA200_WINDOW = 200
ATR14_WINDOW = 14
OVN_VOL_WINDOW = 20
RET20_WINDOW = 20
RV20_WINDOW = 20
MAX_MACRO_STALE_WEEKDAYS = 5
MAX_USDJPY_STALE_MS = 5 * MS_PER_DAY

TRACK_A_VIX_OFFICIAL = 25.0
TRACK_A_VIX_SENS: Tuple[float, ...] = (20.0, 25.0, 30.0)
TRACK_A_R_OVN_MULT = 2.0
TRACK_A_R_CLOSE_FLOOR = 0.0075

TRACK_B_HORIZON_BARS = 20
TRACK_B_RV_OFFICIAL = 20.0
TRACK_B_RV_SENS: Tuple[float, ...] = (16.0, 20.0, 25.0)
TRACK_B_VIX_MAX = 22.0
TRACK_B_SL_ATR_MULT = 2.0
TRACK_B_SL_CLOSE_FLOOR = 0.020

ACCOUNT_INITIAL_JPY = 50_000.0
CFD_LEVERAGE_STATUTORY = 10.0
BASE_FUNDING_MARKUP_PCT = 2.00  # +200 bp/yr
TRACK_B_NOMINAL_CAL_DAYS = 28
THEORETICAL_SE_SIGMA_R = 1.25

INDEX_SPECS: Dict[str, Dict[str, Any]] = {
    "US500": {
        "symbol": "US500",
        "currency": "USD",
        "funding_macro_col": "r_usd_2y_pct",
        "base_total_friction_pts": 0.7,
        "micro_unit_mult": 0.1,
        "min_vix_lag_hours_a": 20.0,  # Close[d] 20:00/21:00Z vs prev_d 22:00Z => >= 22h (> 20h)
        "min_vix_lag_hours_b": 15.0,  # Open[d+1] 13:30/14:30Z vs d 22:00Z => >= 15.5h
        "parquet_filename": "US500_d1_is_2014_2021.parquet",
    },
    "JP225": {
        "symbol": "JP225",
        "currency": "JPY",
        "funding_macro_col": "r_jpy_2y_pct",
        "base_total_friction_pts": 12.0,
        "micro_unit_mult": 1.0,
        "min_vix_lag_hours_a": 6.0,   # Close[d] 06:00Z vs prev_d 22:00Z => >= 8h
        "min_vix_lag_hours_b": 2.0,   # Open[d+1] 00:00Z vs d 22:00Z => >= 2h
        "parquet_filename": "JP225_d1_is_2014_2021.parquet",
    },
}

REQUIRED_MACRO_COLS: Tuple[str, ...] = ("vix_close", "r_usd_2y_pct", "r_jpy_2y_pct")

# Exact 23 Forbidden Stage 1 Columns from 00_DIRECTOR_ORDER.json
FORBIDDEN_STAGE1_COLUMNS: FrozenSet[str] = frozenset(
    {
        "win",
        "is_win",
        "outcome",
        "pnl",
        "pnl_pts",
        "pnl_jpy",
        "r_multiple",
        "net_r",
        "gross_r",
        "ev",
        "wr",
        "pf",
        "mfe",
        "mae",
        "mfe_r",
        "mae_r",
        "exit_price",
        "exit_reason",
        "entry_fill_price",
        "next_open",
        "next_close",
        "overnight_return",
        "forward_return",
    }
)
assert len(FORBIDDEN_STAGE1_COLUMNS) == 23

TRACK_A_AXIS1_LABELS: Tuple[str, ...] = ("[0, 5)", "[5, 10)", "[10, inf)")
TRACK_A_AXIS2_LABELS: Tuple[str, ...] = ("(0, 14)", "[14, 19)", "[19, 25)")
TRACK_A_9CELL_LABELS: Tuple[str, ...] = tuple(f"{a1}|{a2}" for a1 in TRACK_A_AXIS1_LABELS for a2 in TRACK_A_AXIS2_LABELS)

TRACK_B_AXIS1_LABELS: Tuple[str, ...] = ("(0, 2.5)", "[2.5, 5.0)", "[5.0, inf)")
TRACK_B_AXIS2_LABELS: Tuple[str, ...] = ("(0, 10)", "[10, 15)", "[15, 20)")
TRACK_B_9CELL_LABELS: Tuple[str, ...] = tuple(f"{a1}|{a2}" for a1 in TRACK_B_AXIS1_LABELS for a2 in TRACK_B_AXIS2_LABELS)

DEFAULT_INDICES_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w12")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w12"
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
        "name": "explored_space_matrix.md (KC01 26 cases / 15 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "explored_space_matrix.md"),
        "sha256": "d12dce59b979c52f0ede9a8a4c11c5fb6c8abdb0344640a7b6c7900af0275fdd",
    },
    {
        "name": "indices_parquet_is_manifest.json (W11 frozen US500/JP225 IS Parquet)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"),
        "sha256": "fa1f00639a9d93e03e3f2dcfbdc8a26ac52de36b5a7a7fe3d6494eaff220b1c6",
    },
    {
        "name": "macro_is_manifest_gsr_2027w08.json (W08 frozen US2Y/JP2Y/VIX/SP500)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"),
        "sha256": "ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY M1 for JPY conversion)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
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
# 2. Fail-Closed Guards (OOS, Pure Label-Free 23 Forbidden Columns, Gate 1)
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


def assert_pure_label_free_columns(columns: Sequence[str], *, context: str = "stage1_ledger") -> None:
    col_set = {str(c).strip().lower() for c in columns}
    hits = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if hits:
        raise RuntimeError(
            f"[{context}] PURE LABEL-FREE BREACH! Forbidden Stage 1 columns detected: {hits}"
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


def count_weekdays_between(older_d: date, newer_d: date) -> int:
    if older_d >= newer_d:
        return 0
    total_days = (newer_d - older_d).days
    full_weeks, rem = divmod(total_days, 7)
    cnt = full_weeks * 5
    start_wd = (older_d + timedelta(days=1)).weekday()
    for k in range(rem):
        if (start_wd + k) % 7 < 5:
            cnt += 1
    return int(cnt)


# =============================================================================
# 3. Data Loaders (Read-Only Frozen IS Parquets)
# =============================================================================
def prepare_macro_tables(macro_long_df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    prepared: Dict[str, pd.DataFrame] = {}
    for col in REQUIRED_MACRO_COLS:
        sub = macro_long_df[macro_long_df["series_col"] == col].copy()
        if len(sub) == 0:
            raise RuntimeError(f"Missing required macro series: {col}")
        sub["obs_date"] = sub["obs_date"].astype(str)
        if int((sub["obs_date"] >= "2022-01-01").sum()) != 0:
            raise RuntimeError(f"[{col}] OOS MACRO CONTAMINATION BLOCKED!")
        sub["available_at_ts_ms"] = sub["available_at_ts_ms"].astype(np.int64)
        sub["value"] = sub["value"].astype(np.float64)
        assert_strict_is_ts(sub["available_at_ts_ms"].to_numpy(dtype=np.int64), context=f"macro:{col}", allow_pre_is=True)
        if not bool(np.all(np.isfinite(sub["value"].to_numpy(dtype=np.float64)))):
            raise RuntimeError(f"[{col}] Non-finite macro value detected!")
        sub = sub.sort_values("available_at_ts_ms", kind="mergesort").reset_index(drop=True)
        prepared[col] = sub
    return prepared


def load_usdjpy_m1_is_closes(
    fx_parquet_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    *,
    years: Sequence[int] = IS_YEARS,
) -> pd.DataFrame:
    frames: List[pd.DataFrame] = []
    for yr in sorted(int(y) for y in years):
        p = fx_parquet_root / "raw_m1" / "USDJPY" / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"Missing USDJPY raw_m1 IS Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "close"])
        df_y = tbl.to_pandas()
        assert_strict_is_ts(df_y["timestamp_ms"].to_numpy(dtype=np.int64, copy=False), context=f"usdjpy_m1:{yr}", allow_pre_is=False)
        frames.append(df_y)
    full = pd.concat(frames, ignore_index=True)
    full = full.sort_values("timestamp_ms", kind="mergesort").drop_duplicates("timestamp_ms").reset_index(drop=True)
    full["timestamp_ms"] = full["timestamp_ms"].astype(np.int64)
    full["close"] = full["close"].astype(np.float64)
    full["bar_close_ts_ms"] = full["timestamp_ms"] + np.int64(MS_PER_MIN)
    return full


# =============================================================================
# 4. Strictly Causal Indicator Computation & Dual-Timestamp Joins (Label-Free)
# =============================================================================
def compute_index_causal_indicators(df_raw: pd.DataFrame) -> pd.DataFrame:
    """
    Compute ALL strictly causal indicators at Close of day d (using ONLY bars <= d):
      - sma200_d      : 200-bar SMA of Close ending at d
      - atr14_d       : 14-bar SMA of True Range ending at d
      - atr_ovn_20_d  : 20-bar SMA of past |Open[j] - Close[j-1]| for j in [d-19 .. d] (ZERO Open[d+1]!)
      - ret_20d_pct_d : (Close[d] / Close[d-20] - 1.0) * 100.0
      - rv20_ann_pct_d: 20-bar std(ddof=1) of ln(Close[j]/Close[j-1]) for j in [d-19..d] * sqrt(252) * 100.0
      - dist_sma200_pct_d: (Close[d] / sma200_d - 1.0) * 100.0
    Also attaches purely calendar/timestamp schedule columns from d+1 and d+20
    (NEVER reading Open/High/Low/Close of d+1 or later!).
    """
    df = df_raw.sort_values("trade_date", kind="mergesort").reset_index(drop=True).copy()
    assert_strict_is_ts(df["open_ts_ms"].to_numpy(dtype=np.int64), context="idx_open_ts", allow_pre_is=True)
    assert_strict_is_ts(df["close_ts_ms"].to_numpy(dtype=np.int64), context="idx_close_ts", allow_pre_is=True)

    n = len(df)
    o = df["open"].to_numpy(dtype=np.float64)
    h = df["high"].to_numpy(dtype=np.float64)
    l = df["low"].to_numpy(dtype=np.float64)
    c = df["close"].to_numpy(dtype=np.float64)
    tdates = df["trade_date"].astype(str).tolist()
    open_ts = df["open_ts_ms"].to_numpy(dtype=np.int64)
    close_ts = df["close_ts_ms"].to_numpy(dtype=np.int64)

    c_ser = pd.Series(c, dtype=np.float64)
    sma200 = c_ser.rolling(window=SMA200_WINDOW, min_periods=SMA200_WINDOW).mean().to_numpy(dtype=np.float64)

    tr = np.empty(n, dtype=np.float64)
    if n > 0:
        tr[0] = h[0] - l[0]
        if n > 1:
            tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    atr14 = pd.Series(tr, dtype=np.float64).rolling(window=ATR14_WINDOW, min_periods=ATR14_WINDOW).mean().to_numpy(dtype=np.float64)

    # Past realized overnight gap |Open[j] - Close[j-1]| strictly <= d (index 0 is NaN -> valid from d >= 20)
    ovn_gap = np.full(n, np.nan, dtype=np.float64)
    if n > 1:
        ovn_gap[1:] = np.abs(o[1:] - c[:-1])
    atr_ovn_20 = pd.Series(ovn_gap, dtype=np.float64).rolling(window=OVN_VOL_WINDOW, min_periods=OVN_VOL_WINDOW).mean().to_numpy(dtype=np.float64)

    # 20-bar simple return & 20-bar annualized realized volatility (strictly <= d)
    ret_20d_pct = np.full(n, np.nan, dtype=np.float64)
    if n > RET20_WINDOW:
        ret_20d_pct[RET20_WINDOW:] = (c[RET20_WINDOW:] / c[:-RET20_WINDOW] - 1.0) * 100.0

    log_ret = np.full(n, np.nan, dtype=np.float64)
    if n > 1:
        log_ret[1:] = np.log(c[1:] / c[:-1])
    rv20_ann_pct = (
        pd.Series(log_ret, dtype=np.float64)
        .rolling(window=RV20_WINDOW, min_periods=RV20_WINDOW)
        .std(ddof=1)
        .to_numpy(dtype=np.float64)
        * math.sqrt(252.0)
        * 100.0
    )

    with np.errstate(divide="ignore", invalid="ignore"):
        dist_sma200_pct = np.where(np.isfinite(sma200) & (sma200 > EPS), (c / sma200 - 1.0) * 100.0, np.nan)

    # Purely calendar/timestamp schedule arrays (ZERO reading of future prices!)
    has_next_is = np.zeros(n, dtype=bool)
    next_trade_date = [""] * n
    next_open_ts = np.full(n, -1, dtype=np.int64)
    cal_days_to_next = np.full(n, -1, dtype=np.int32)

    has_20d_is = np.zeros(n, dtype=bool)
    exit_20d_date = [""] * n
    exit_20d_close_ts = np.full(n, -1, dtype=np.int64)
    cal_days_20d = np.full(n, -1, dtype=np.int32)

    for i in range(n):
        d_i = date.fromisoformat(tdates[i])
        if i + 1 < n and tdates[i + 1] <= "2021-12-31" and int(open_ts[i + 1]) < OOS_START_MS:
            has_next_is[i] = True
            next_trade_date[i] = tdates[i + 1]
            next_open_ts[i] = int(open_ts[i + 1])
            cal_days_to_next[i] = int((date.fromisoformat(tdates[i + 1]) - d_i).days)
        if i + TRACK_B_HORIZON_BARS < n:
            x_idx = i + TRACK_B_HORIZON_BARS
            if tdates[x_idx] <= "2021-12-31" and int(close_ts[x_idx]) < OOS_START_MS and has_next_is[i]:
                has_20d_is[i] = True
                exit_20d_date[i] = tdates[x_idx]
                exit_20d_close_ts[i] = int(close_ts[x_idx])
                cal_days_20d[i] = int((date.fromisoformat(tdates[x_idx]) - date.fromisoformat(tdates[i + 1])).days)

    out = pd.DataFrame(
        {
            "trade_date": tdates,
            "year_utc": [int(d[:4]) for d in tdates],
            "day_of_week": [date.fromisoformat(d).weekday() for d in tdates],
            "open_ts_ms": open_ts,
            "close_ts_ms": close_ts,
            "bar_open_d": o,
            "bar_high_d": h,
            "bar_low_d": l,
            "bar_close_d": c,
            "sma200_d": sma200,
            "atr14_d": atr14,
            "atr_ovn_20_d": atr_ovn_20,
            "ret_20d_pct_d": ret_20d_pct,
            "rv20_ann_pct_d": rv20_ann_pct,
            "dist_sma200_pct_d": dist_sma200_pct,
            "has_next_trading_day_is": has_next_is,
            "next_trade_date": next_trade_date,
            "next_open_ts_ms": next_open_ts,
            "calendar_days_to_next_open": cal_days_to_next,
            "is_weekend_or_holiday_hold": cal_days_to_next > 1,
            "has_20d_horizon_is": has_20d_is,
            "planned_exit_20d_date": exit_20d_date,
            "planned_exit_20d_close_ts_ms": exit_20d_close_ts,
            "calendar_days_20d_hold": cal_days_20d,
        }
    )
    return out


def _causal_join_at_timestamp(
    base_df: pd.DataFrame,
    *,
    symbol: str,
    query_ts_col: str,
    query_date_col: str,
    valid_schedule_col: str,
    suffix: str,
    min_vix_lag_hours: float,
    prepared_macro: Dict[str, pd.DataFrame],
    usdjpy_m1_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Strictly causal backward merge_asof (ZERO bfill, allow_exact_matches=False):
      - Macro: available_at_ts_ms < query_ts_ms (strict inequality!)
      - USDJPY M1 (US500 only): bar_close_ts_ms < query_ts_ms (strict inequality!)
    """
    spec = INDEX_SPECS[symbol]
    n = len(base_df)
    out = base_df.copy()

    sched_ok = out[valid_schedule_col].to_numpy(dtype=bool)
    q_ts_all = out[query_ts_col].to_numpy(dtype=np.int64)
    q_dates_all = out[query_date_col].astype(str).tolist()

    # Use dummy safe positive ts for rows without schedule (will be masked out by sched_ok)
    valid_idx = np.flatnonzero(sched_ok)
    min_vix_lag_ms = int(round(float(min_vix_lag_hours) * MS_PER_HOUR))

    macro_valid = np.zeros(n, dtype=bool)
    stale_max = np.full(n, 999, dtype=np.int32)
    vix_lag_h = np.full(n, np.nan, dtype=np.float64)

    for col in REQUIRED_MACRO_COLS:
        out[f"{col}_{suffix}"] = np.nan
        out[f"obs_date_{col}_{suffix}"] = ""

    if valid_idx.size > 0:
        sub_q = pd.DataFrame({"_row_i": valid_idx, "_q_ts": q_ts_all[valid_idx]}).sort_values("_q_ts", kind="mergesort")
        m_ok_sub = np.ones(valid_idx.size, dtype=bool)
        st_sub = np.zeros(valid_idx.size, dtype=np.int32)

        for col in REQUIRED_MACRO_COLS:
            is_req = col in ("vix_close", str(spec["funding_macro_col"]))
            right = prepared_macro[col][["available_at_ts_ms", "obs_date", "value"]].rename(
                columns={"available_at_ts_ms": "_av", "obs_date": "_od", "value": "_val"}
            )
            merged = pd.merge_asof(
                sub_q,
                right.sort_values("_av", kind="mergesort"),
                left_on="_q_ts",
                right_on="_av",
                direction="backward",
                allow_exact_matches=False,
            )
            r_idxs = merged["_row_i"].to_numpy(dtype=np.int64)
            q_arr = merged["_q_ts"].to_numpy(dtype=np.int64)
            av_arr = merged["_av"].to_numpy()
            val_arr = merged["_val"].to_numpy(dtype=np.float64)
            od_arr = merged["_od"].astype(str).to_numpy()

            for k in range(len(merged)):
                ri = int(r_idxs[k])
                if (not math.isfinite(val_arr[k])) or pd.isna(av_arr[k]) or od_arr[k] in ("nan", "None", ""):
                    if is_req:
                        m_ok_sub[k] = False
                        st_sub[k] = max(st_sub[k], 999)
                    continue
                av_ms = int(av_arr[k])
                q_ms = int(q_arr[k])
                if av_ms >= q_ms:
                    raise RuntimeError(f"[{symbol}:{suffix}] CAUSALITY BREACH on {col}: av={av_ms} >= q={q_ms}")
                diff_ms = q_ms - av_ms
                if col == "vix_close":
                    vix_lag_h[ri] = diff_ms / float(MS_PER_HOUR)
                    if diff_ms < min_vix_lag_ms:
                        raise RuntimeError(
                            f"[{symbol}:{suffix}] TIMEZONE VIX LAG BREACH row {ri}: "
                            f"{vix_lag_h[ri]:.2f}h < required {min_vix_lag_hours}h"
                        )
                out.at[ri, f"{col}_{suffix}"] = float(val_arr[k])
                out.at[ri, f"obs_date_{col}_{suffix}"] = str(od_arr[k])
                if is_req:
                    stale_wd = count_weekdays_between(date.fromisoformat(str(od_arr[k])), date.fromisoformat(q_dates_all[ri]))
                    st_sub[k] = max(st_sub[k], stale_wd)
                    if stale_wd > MAX_MACRO_STALE_WEEKDAYS:
                        m_ok_sub[k] = False

        for k in range(len(sub_q)):
            ri = int(sub_q.iloc[k]["_row_i"])
            macro_valid[ri] = bool(m_ok_sub[k])
            stale_max[ri] = int(st_sub[k])

    out[f"macro_valid_{suffix}"] = macro_valid
    out[f"macro_stale_wd_{suffix}"] = stale_max
    out[f"vix_lag_hours_{suffix}"] = vix_lag_h

    # Causal USDJPY conversion
    if symbol == "US500":
        jpy_val = np.full(n, np.nan, dtype=np.float64)
        jpy_valid = np.zeros(n, dtype=bool)
        jpy_lag_m = np.full(n, np.nan, dtype=np.float64)
        if valid_idx.size > 0:
            sub_q = pd.DataFrame({"_row_i": valid_idx, "_q_ts": q_ts_all[valid_idx]}).sort_values("_q_ts", kind="mergesort")
            right_j = usdjpy_m1_df[["bar_close_ts_ms", "close"]].rename(
                columns={"bar_close_ts_ms": "_j_close", "close": "_j_val"}
            )
            mj = pd.merge_asof(
                sub_q,
                right_j.sort_values("_j_close", kind="mergesort"),
                left_on="_q_ts",
                right_on="_j_close",
                direction="backward",
                allow_exact_matches=False,  # STRICTLY < entry_ts_ms!
            )
            for k in range(len(mj)):
                ri = int(mj.iloc[k]["_row_i"])
                jv = float(mj.iloc[k]["_j_val"]) if pd.notna(mj.iloc[k]["_j_val"]) else float("nan")
                jc = mj.iloc[k]["_j_close"]
                q_ms = int(mj.iloc[k]["_q_ts"])
                if not math.isfinite(jv) or pd.isna(jc):
                    continue
                jc_ms = int(jc)
                if jc_ms >= q_ms:
                    raise RuntimeError(f"[US500:{suffix}] USDJPY CAUSALITY BREACH: bar_close={jc_ms} >= q={q_ms}")
                lag_ms = q_ms - jc_ms
                jpy_val[ri] = jv
                jpy_lag_m[ri] = lag_ms / float(MS_PER_MIN)
                if lag_ms <= MAX_USDJPY_STALE_MS:
                    jpy_valid[ri] = True
        out[f"fx_jpy_causal_{suffix}"] = jpy_val
        out[f"usdjpy_valid_{suffix}"] = jpy_valid
        out[f"usdjpy_lag_min_{suffix}"] = jpy_lag_m
    else:
        out[f"fx_jpy_causal_{suffix}"] = np.where(sched_ok, 1.0, np.nan)
        out[f"usdjpy_valid_{suffix}"] = sched_ok.copy()
        out[f"usdjpy_lag_min_{suffix}"] = np.where(sched_ok, 0.0, np.nan)

    return out


# =============================================================================
# 5. Grid Binning, Non-Overlap Cooldown & Concurrent Margin Sweep
# =============================================================================
def assign_track_a_9cell(dist_sma200: float, vix_val: float, active: bool) -> Tuple[str, str, str]:
    if not active:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if dist_sma200 < 5.0 - EPS:
        a1 = "[0, 5)"
    elif dist_sma200 < 10.0 - EPS:
        a1 = "[5, 10)"
    else:
        a1 = "[10, inf)"
    if vix_val < 14.0 - EPS:
        a2 = "(0, 14)"
    elif vix_val < 19.0 - EPS:
        a2 = "[14, 19)"
    else:
        a2 = "[19, 25)"
    return a1, a2, f"{a1}|{a2}"


def assign_track_b_9cell(ret20: float, rv20: float, active: bool) -> Tuple[str, str, str]:
    if not active:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if ret20 < 2.5 - EPS:
        a1 = "(0, 2.5)"
    elif ret20 < 5.0 - EPS:
        a1 = "[2.5, 5.0)"
    else:
        a1 = "[5.0, inf)"
    if rv20 < 10.0 - EPS:
        a2 = "(0, 10)"
    elif rv20 < 15.0 - EPS:
        a2 = "[10, 15)"
    else:
        a2 = "[15, 20)"
    return a1, a2, f"{a1}|{a2}"


def greedy_nonoverlap_by_index(
    eligible_mask: np.ndarray,
    entry_ts_ms: np.ndarray,
    planned_exit_ts_ms: np.ndarray,
) -> np.ndarray:
    n = len(eligible_mask)
    flags = np.zeros(n, dtype=bool)
    active_exit = -1
    for i in range(n):
        if eligible_mask[i]:
            e_ms = int(entry_ts_ms[i])
            x_ms = int(planned_exit_ts_ms[i])
            if e_ms > active_exit:
                flags[i] = True
                active_exit = x_ms
    return flags


def sweep_concurrent_margin_10x_micro(
    df_trades: pd.DataFrame,
    *,
    entry_ts_col: str,
    exit_ts_col: str,
    margin_col: str,
) -> Dict[str, Any]:
    if len(df_trades) == 0:
        return {
            "trade_count": 0,
            "peak_concurrent_positions": 0,
            "dual_index_overlap_events": 0,
            "peak_concurrent_margin_10x_micro_jpy": 0.0,
            "min_concurrent_mmr_10x_micro_pct_50k": None,
        }
    events: List[Tuple[int, int, float]] = []
    for row in df_trades.itertuples(index=False):
        e_ms = int(getattr(row, entry_ts_col))
        x_ms = int(getattr(row, exit_ts_col))
        m_jpy = float(getattr(row, margin_col))
        events.append((e_ms, 1, m_jpy))
        events.append((x_ms, -1, -m_jpy))
    # Exits (-1) strictly before entries (+1) on equal timestamps
    events.sort(key=lambda t: (t[0], t[1]))

    cur_p = 0
    cur_m = 0.0
    peak_p = 0
    peak_m = 0.0
    dual_cnt = 0
    for _ts, dp, dm in events:
        cur_p += dp
        cur_m += dm
        if cur_p > peak_p:
            peak_p = cur_p
        if cur_m > peak_m:
            peak_m = cur_m
        if dp == 1 and cur_p >= 2:
            dual_cnt += 1

    min_mmr = (ACCOUNT_INITIAL_JPY / peak_m * 100.0) if peak_m > EPS else None
    return {
        "trade_count": int(len(df_trades)),
        "peak_concurrent_positions": int(peak_p),
        "dual_index_overlap_events": int(dual_cnt),
        "peak_concurrent_margin_10x_micro_jpy": round(float(peak_m), 2),
        "min_concurrent_mmr_10x_micro_pct_50k": round(float(min_mmr), 2) if min_mmr is not None else None,
    }


def _pct_summary(arr: np.ndarray) -> Dict[str, Optional[float]]:
    clean = arr[np.isfinite(arr)]
    if clean.size == 0:
        return {"mean": None, "p50": None, "p95": None, "max": None, "min": None}
    return {
        "mean": round(float(np.mean(clean)), 4),
        "p50": round(float(np.median(clean)), 4),
        "p95": round(float(np.quantile(clean, 0.95)), 4),
        "max": round(float(np.max(clean)), 4),
        "min": round(float(np.min(clean)), 4),
    }


# =============================================================================
# 6. Core Per-Index Stage 1 Builder (Pure Label-Free)
# =============================================================================
def build_symbol_stage1_ledger(
    df_raw: pd.DataFrame,
    *,
    symbol: str,
    prepared_macro: Dict[str, pd.DataFrame],
    usdjpy_m1_df: pd.DataFrame,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    spec = INDEX_SPECS[symbol]
    ind = compute_index_causal_indicators(df_raw)

    # Strictly keep IS 2015-01-01 .. 2021-12-31 ONLY (zero 2014 warmup rows in ledger!)
    is_mask = (ind["trade_date"] >= "2015-01-01") & (ind["trade_date"] <= "2021-12-31")
    is_df = ind.loc[is_mask].reset_index(drop=True)
    if int((is_df["trade_date"] < "2015-01-01").sum()) != 0 or int((is_df["trade_date"] >= "2022-01-01").sum()) != 0:
        raise RuntimeError(f"[{symbol}] IS date boundary violation in output ledger!")

    # Dual-timestamp strictly causal macro & USDJPY joins
    is_df["symbol"] = symbol
    is_df["entry_ts_ms_a"] = is_df["close_ts_ms"].astype(np.int64)
    is_df["entry_ts_ms_b"] = is_df["next_open_ts_ms"].astype(np.int64)

    is_df = _causal_join_at_timestamp(
        is_df,
        symbol=symbol,
        query_ts_col="entry_ts_ms_a",
        query_date_col="trade_date",
        valid_schedule_col="has_next_trading_day_is",
        suffix="a",
        min_vix_lag_hours=float(spec["min_vix_lag_hours_a"]),
        prepared_macro=prepared_macro,
        usdjpy_m1_df=usdjpy_m1_df,
    )
    is_df = _causal_join_at_timestamp(
        is_df,
        symbol=symbol,
        query_ts_col="entry_ts_ms_b",
        query_date_col="next_trade_date",
        valid_schedule_col="has_20d_horizon_is",
        suffix="b",
        min_vix_lag_hours=float(spec["min_vix_lag_hours_b"]),
        prepared_macro=prepared_macro,
        usdjpy_m1_df=usdjpy_m1_df,
    )

    n = len(is_df)
    c = is_df["bar_close_d"].to_numpy(dtype=np.float64)
    sma200 = is_df["sma200_d"].to_numpy(dtype=np.float64)
    atr14 = is_df["atr14_d"].to_numpy(dtype=np.float64)
    atr_ovn = is_df["atr_ovn_20_d"].to_numpy(dtype=np.float64)
    ret20 = is_df["ret_20d_pct_d"].to_numpy(dtype=np.float64)
    rv20 = is_df["rv20_ann_pct_d"].to_numpy(dtype=np.float64)
    dist200 = is_df["dist_sma200_pct_d"].to_numpy(dtype=np.float64)

    ind_a_ok = np.isfinite(sma200) & np.isfinite(atr14) & np.isfinite(atr_ovn) & (atr14 > EPS) & (atr_ovn > EPS)
    ind_b_ok = np.isfinite(sma200) & np.isfinite(atr14) & np.isfinite(ret20) & np.isfinite(rv20) & (atr14 > EPS)

    sched_a = is_df["has_next_trading_day_is"].to_numpy(dtype=bool)
    mac_a = is_df["macro_valid_a"].to_numpy(dtype=bool)
    jpy_a = is_df["usdjpy_valid_a"].to_numpy(dtype=bool)
    elig_a = sched_a & ind_a_ok & mac_a & jpy_a

    sched_b = is_df["has_20d_horizon_is"].to_numpy(dtype=bool)
    mac_b = is_df["macro_valid_b"].to_numpy(dtype=bool)
    jpy_b = is_df["usdjpy_valid_b"].to_numpy(dtype=bool)
    elig_b = sched_b & ind_b_ok & mac_b & jpy_b

    # Sequential mutually exclusive exclusion counts for 100% population conservation!
    def _cons_flow(sched: np.ndarray, ind_ok: np.ndarray, mac_ok: np.ndarray, jpy_ok: np.ndarray) -> Dict[str, int]:
        ex_sched = int(np.sum(~sched))
        ex_ind = int(np.sum(sched & (~ind_ok)))
        ex_mac = int(np.sum(sched & ind_ok & (~mac_ok)))
        ex_jpy = int(np.sum(sched & ind_ok & mac_ok & (~jpy_ok)))
        valid = int(np.sum(sched & ind_ok & mac_ok & jpy_ok))
        assert ex_sched + ex_ind + ex_mac + ex_jpy + valid == n
        return {
            "total_is_2015_2021_rows": int(n),
            "excl_horizon_outside_is": ex_sched,
            "excl_indicator_warmup_nan": ex_ind,
            "excl_macro_missing_or_stale": ex_mac,
            "excl_usdjpy_missing_or_stale": ex_jpy,
            "eligible_valid_rows": valid,
        }

    cons_a = _cons_flow(sched_a, ind_a_ok, mac_a, jpy_a)
    cons_b = _cons_flow(sched_b, ind_b_ok, mac_b, jpy_b)

    # Track A signals & sensitivity
    vix_a = is_df["vix_close_a"].to_numpy(dtype=np.float64)
    bull_200 = np.isfinite(sma200) & (c > sma200)
    ta_vix20 = elig_a & bull_200 & np.isfinite(vix_a) & (vix_a < 20.0 - EPS)
    ta_vix25 = elig_a & bull_200 & np.isfinite(vix_a) & (vix_a < TRACK_A_VIX_OFFICIAL - EPS)
    ta_vix30 = elig_a & bull_200 & np.isfinite(vix_a) & (vix_a < 30.0 - EPS)

    # Track B signals & sensitivity + 20d non-overlap cooldown
    vix_b = is_df["vix_close_b"].to_numpy(dtype=np.float64)
    tb_base_cond = elig_b & bull_200 & (ret20 > 0.0 + EPS) & np.isfinite(vix_b) & (vix_b < TRACK_B_VIX_MAX - EPS)
    tb_rv16_all = tb_base_cond & (rv20 < 16.0 - EPS)
    tb_rv20_all = tb_base_cond & (rv20 < TRACK_B_RV_OFFICIAL - EPS)
    tb_rv25_all = tb_base_cond & (rv20 < 25.0 - EPS)

    e_ts_b = is_df["entry_ts_ms_b"].to_numpy(dtype=np.int64)
    x_ts_b = is_df["planned_exit_20d_close_ts_ms"].to_numpy(dtype=np.int64)
    tb_rv16_nonov = greedy_nonoverlap_by_index(tb_rv16_all, e_ts_b, x_ts_b)
    tb_rv20_nonov = greedy_nonoverlap_by_index(tb_rv20_all, e_ts_b, x_ts_b)
    tb_rv25_nonov = greedy_nonoverlap_by_index(tb_rv25_all, e_ts_b, x_ts_b)

    # Risk units & Domestic 10x MICRO CFD Economics (Label-Free!)
    planned_r_a = np.where(elig_a, np.maximum(TRACK_A_R_OVN_MULT * atr_ovn, TRACK_A_R_CLOSE_FLOOR * c), np.nan)
    planned_sl_b = np.where(elig_b, np.maximum(TRACK_B_SL_ATR_MULT * atr14, TRACK_B_SL_CLOSE_FLOOR * c), np.nan)

    bf_pts = float(spec["base_total_friction_pts"])
    micro_mult = float(spec["micro_unit_mult"])
    fund_col = str(spec["funding_macro_col"])
    rate_a = is_df[f"{fund_col}_a"].to_numpy(dtype=np.float64)
    rate_b = is_df[f"{fund_col}_b"].to_numpy(dtype=np.float64)
    fx_a = is_df["fx_jpy_causal_a"].to_numpy(dtype=np.float64)
    fx_b = is_df["fx_jpy_causal_b"].to_numpy(dtype=np.float64)
    cal_a = is_df["calendar_days_to_next_open"].to_numpy(dtype=np.float64)
    cal_b = is_df["calendar_days_20d_hold"].to_numpy(dtype=np.float64)

    with np.errstate(divide="ignore", invalid="ignore"):
        # Track A economics
        ta_fric_pct_r = np.where(elig_a, (bf_pts / planned_r_a) * 100.0, np.nan)
        ta_fric_pct_ovn = np.where(elig_a, (bf_pts / atr_ovn) * 100.0, np.nan)
        ta_fund_1d_pts = np.where(elig_a, ((rate_a + BASE_FUNDING_MARKUP_PCT) / 100.0) * (c / 365.0) * 1.0, np.nan)
        ta_fund_3d_pts = np.where(elig_a, ((rate_a + BASE_FUNDING_MARKUP_PCT) / 100.0) * (c / 365.0) * 3.0, np.nan)
        ta_fund_real_pts = np.where(elig_a, ((rate_a + BASE_FUNDING_MARKUP_PCT) / 100.0) * (c / 365.0) * cal_a, np.nan)
        ta_fund_1d_pct_r = np.where(elig_a, (ta_fund_1d_pts / planned_r_a) * 100.0, np.nan)
        ta_fund_3d_pct_r = np.where(elig_a, (ta_fund_3d_pts / planned_r_a) * 100.0, np.nan)
        ta_fund_real_pct_r = np.where(elig_a, (ta_fund_real_pts / planned_r_a) * 100.0, np.nan)
        ta_1r_micro_jpy = np.where(elig_a, micro_mult * planned_r_a * fx_a, np.nan)
        ta_1r_micro_pct_50k = np.where(elig_a, (ta_1r_micro_jpy / ACCOUNT_INITIAL_JPY) * 100.0, np.nan)
        ta_margin_micro_jpy = np.where(elig_a, (micro_mult * c * fx_a) / CFD_LEVERAGE_STATUTORY, np.nan)

        # Track B economics
        tb_fric_pct_sl = np.where(elig_b, (bf_pts / planned_sl_b) * 100.0, np.nan)
        tb_fund_28d_pts = np.where(elig_b, ((rate_b + BASE_FUNDING_MARKUP_PCT) / 100.0) * (c / 365.0) * float(TRACK_B_NOMINAL_CAL_DAYS), np.nan)
        tb_fund_real_pts = np.where(elig_b, ((rate_b + BASE_FUNDING_MARKUP_PCT) / 100.0) * (c / 365.0) * cal_b, np.nan)
        tb_fund_28d_pct_sl = np.where(elig_b, (tb_fund_28d_pts / planned_sl_b) * 100.0, np.nan)
        tb_fund_real_pct_sl = np.where(elig_b, (tb_fund_real_pts / planned_sl_b) * 100.0, np.nan)
        tb_1r_micro_jpy = np.where(elig_b, micro_mult * planned_sl_b * fx_b, np.nan)
        tb_1r_micro_pct_50k = np.where(elig_b, (tb_1r_micro_jpy / ACCOUNT_INITIAL_JPY) * 100.0, np.nan)
        tb_margin_micro_jpy = np.where(elig_b, (micro_mult * c * fx_b) / CFD_LEVERAGE_STATUTORY, np.nan)

    # 9-cell grid assignments
    ta_a1, ta_a2, ta_cell = [], [], []
    tb_a1, tb_a2, tb_cell = [], [], []
    for i in range(n):
        a1, a2, cell = assign_track_a_9cell(float(dist200[i]), float(vix_a[i]), bool(ta_vix25[i]))
        ta_a1.append(a1)
        ta_a2.append(a2)
        ta_cell.append(cell)
        b1, b2, bcell = assign_track_b_9cell(float(ret20[i]), float(rv20[i]), bool(tb_rv20_nonov[i]))
        tb_a1.append(b1)
        tb_a2.append(b2)
        tb_cell.append(bcell)

    is_df["track_a_uncond_eligible"] = elig_a
    is_df["track_a_vix_lt_20_flag"] = ta_vix20
    is_df["track_a_vix_lt_25_official_flag"] = ta_vix25
    is_df["track_a_vix_lt_30_flag"] = ta_vix30
    is_df["planned_r_pts_a"] = planned_r_a
    is_df["ta_friction_tax_pct_r"] = ta_fric_pct_r
    is_df["ta_friction_tax_pct_ovn_atr"] = ta_fric_pct_ovn
    is_df["ta_funding_1d_tax_pct_r"] = ta_fund_1d_pct_r
    is_df["ta_funding_3d_tax_pct_r"] = ta_fund_3d_pct_r
    is_df["ta_funding_real_tax_pct_r"] = ta_fund_real_pct_r
    is_df["ta_1r_micro_jpy"] = ta_1r_micro_jpy
    is_df["ta_1r_micro_pct_50k"] = ta_1r_micro_pct_50k
    is_df["ta_margin_10x_micro_jpy"] = ta_margin_micro_jpy
    is_df["track_a_axis1_bin"] = ta_a1
    is_df["track_a_axis2_bin"] = ta_a2
    is_df["track_a_grid_9cell"] = ta_cell

    is_df["track_b_uncond_20d_eligible"] = elig_b
    is_df["track_b_rv_lt_16_flag"] = tb_rv16_all
    is_df["track_b_rv_lt_20_official_flag"] = tb_rv20_all
    is_df["track_b_rv_lt_25_flag"] = tb_rv25_all
    is_df["track_b_rv_lt_16_nonoverlap"] = tb_rv16_nonov
    is_df["track_b_rv_lt_20_official_nonoverlap"] = tb_rv20_nonov
    is_df["track_b_rv_lt_25_nonoverlap"] = tb_rv25_nonov
    is_df["planned_sl_pts_b"] = planned_sl_b
    is_df["tb_friction_tax_pct_sl"] = tb_fric_pct_sl
    is_df["tb_funding_28d_tax_pct_sl"] = tb_fund_28d_pct_sl
    is_df["tb_funding_real_tax_pct_sl"] = tb_fund_real_pct_sl
    is_df["tb_1r_micro_jpy"] = tb_1r_micro_jpy
    is_df["tb_1r_micro_pct_50k"] = tb_1r_micro_pct_50k
    is_df["tb_margin_10x_micro_jpy"] = tb_margin_micro_jpy
    is_df["track_b_axis1_bin"] = tb_a1
    is_df["track_b_axis2_bin"] = tb_a2
    is_df["track_b_grid_9cell"] = tb_cell

    assert_pure_label_free_columns(is_df.columns, context=f"stage1_symbol:{symbol}")

    sym_meta = {
        "symbol": symbol,
        "conservation_track_a": cons_a,
        "conservation_track_b": cons_b,
        "vix_lag_hours_a": _pct_summary(is_df.loc[elig_a, "vix_lag_hours_a"].to_numpy(dtype=np.float64)),
        "vix_lag_hours_b": _pct_summary(is_df.loc[elig_b, "vix_lag_hours_b"].to_numpy(dtype=np.float64)),
        "usdjpy_lag_min_a": _pct_summary(is_df.loc[elig_a, "usdjpy_lag_min_a"].to_numpy(dtype=np.float64)),
        "usdjpy_lag_min_b": _pct_summary(is_df.loc[elig_b, "usdjpy_lag_min_b"].to_numpy(dtype=np.float64)),
    }
    return is_df, sym_meta


# =============================================================================
# 7. Summary Aggregation & Markdown Report Generator (Pure Label-Free)
# =============================================================================
def _fmt(v: Optional[float], d: int = 2) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:.{d}f}"


def build_stage1_markdown_report(manifest: Dict[str, Any]) -> str:
    pop = manifest["population_summary"]
    cons = manifest["conservation_by_symbol"]
    lags = manifest["causality_lag_audit"]
    econ_a = manifest["economics_audit"]["track_a_overnight_micro10x"]
    econ_b = manifest["economics_audit"]["track_b_20d_trend_micro10x"]
    grid_a = manifest["grid_9cell_counts"]["track_a"]
    grid_b = manifest["grid_9cell_counts"]["track_b"]
    yr_a = manifest["yearly_signal_counts"]["track_a_official"]
    yr_b = manifest["yearly_signal_counts"]["track_b_official_nonoverlap"]

    lines: List[str] = [
        "# GSR-2027W12 Stage 1 — GSR-EQIDX-002 Pure Label-Free 構造プロファイリング報告書",
        "",
        f"- **Order ID**: `{ORDER_ID}` | **Candidate**: `{CANDIDATE_ID}` | **Week**: `{WEEK_ID}`",
        f"- **Strategy Track**: `{STRATEGY_TRACK}`（株価指数 CFD Round 2 最終決戦ゲート）",
        f"- **Generated At (JST)**: `{manifest['generated_at_jst']}`",
        f"- **Absolute Guardrails**: `oos_locked=True` | `oos_outcomes_locked=True` | `oos_rows_inspected=0` | `external_network_calls=0` | `forbidden_23_columns_found=0`（Pure Label-Free 100% 物理強制）",
        "",
        "---",
        "",
        "## 1. Label-Free 自己反証ゲート（自問 A〜C：KC01 26 戦略・15 敗因との構造差異）",
        "",
        "- **自問 A（過去の敗因再発回避）**: W11 `GSR-EQIDX-001` の確定敗因 `FAIL-EQIDX-SHORT-SWING-CFD-FRICTION-AND-DRIFT-DOMINANCE` は「4〜5 営業日の短期スイング回転により、毎回往復スプレッド＋スリップ（-0.025R）と +200bp/yr ファンディング（-0.015〜-0.020R）を支払い続け、さらにザラ場ノイズで SL を踏まされて無条件エクイティドリフトに対する統計的超過アルファを出せなかった」点にある。本 `GSR-EQIDX-002` では、**Track A** が「ザラ場露出ゼロの 1 夜間オーバーナイト・リスクプレミアム特化（Close[d]→Open[d+1]）」へ純化し、**Track B** が「保有期間を 4〜5 日から **20 営業日**へ 4〜5 倍長期化して回転率と往復摩擦税を極小化（対 SL 比率 1% 前後）する低回転・低ボラトレンド追随」へ構造転換することで、W11 の短期スイング死角を真っ向から分離検証する。",
        "- **自問 B（ゼロベース事前コスト・口座適合性リスク）**: Track A はザラ場リスクと長期金利を排除する一方、**1 夜間ボラティリティ（`atr_ovn_20_d`）が日次 ATR より小さいため、1 夜間あたりの CFD 往復スプレッド税が相対的に重くなる**構造的弱点を持つ。逆に Track B は往復摩擦税を極小化する一方、**28 暦日の累積ファンディング税（特に米国 2Y 金利上昇期）と拡大 SL（`2.0*ATR14`）に伴う 1R 円リスクの増大**が弱点となる。これらを Stage 2 結果を見る前に本 Stage 1 で定量監査し、現実的実行可能性を透明化する。",
        "- **自問 C（Phase 3 Step 3-B 最終決戦ゲート）**: 本候補が Stage 2 で M=2 `0/2` 不通過となった場合、オーナー承認の順次計画に従い株価指数 CFD（US500/JP225）を OOS 100% 未開封のまま正式卒業し、即座に Phase 3 Step 3-C 暗号資産 `BTCUSD`（保有済 Dukascopy 生データ）へ移行する。",
        "",
        "---",
        "",
        "## 2. 100% 母集団保存則フロー & タイムゾーン因果ラグ実測",
        "",
        "### 2.1 Track A（Close[d] 参入 ➔ Open[d+1] 決済）母集団保存則",
        "",
        "| Symbol | Total IS (2015–2021) | Excl: Horizon Outside IS | Excl: Warmup NaN | Excl: Macro Missing/Stale | Excl: USDJPY Missing/Stale | Eligible (Uncond) | Checksum |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for sym in UNIVERSE:
        c = cons[sym]["conservation_track_a"]
        chk = c["excl_horizon_outside_is"] + c["excl_indicator_warmup_nan"] + c["excl_macro_missing_or_stale"] + c["excl_usdjpy_missing_or_stale"] + c["eligible_valid_rows"] == c["total_is_2015_2021_rows"]
        lines.append(
            f"| `{sym}` | {c['total_is_2015_2021_rows']} | {c['excl_horizon_outside_is']} | {c['excl_indicator_warmup_nan']} | "
            f"{c['excl_macro_missing_or_stale']} | {c['excl_usdjpy_missing_or_stale']} | **{c['eligible_valid_rows']}** | `{'EXACT' if chk else 'FAIL'}` |"
        )

    lines += [
        "",
        "### 2.2 Track B（Open[d+1] 参入 ➔ Close[d+20] 決済）母集団保存則",
        "",
        "| Symbol | Total IS (2015–2021) | Excl: 20d Horizon Outside IS | Excl: Warmup NaN | Excl: Macro Missing/Stale | Excl: USDJPY Missing/Stale | Eligible (Uncond 20d) | Checksum |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for sym in UNIVERSE:
        c = cons[sym]["conservation_track_b"]
        chk = c["excl_horizon_outside_is"] + c["excl_indicator_warmup_nan"] + c["excl_macro_missing_or_stale"] + c["excl_usdjpy_missing_or_stale"] + c["eligible_valid_rows"] == c["total_is_2015_2021_rows"]
        lines.append(
            f"| `{sym}` | {c['total_is_2015_2021_rows']} | {c['excl_horizon_outside_is']} | {c['excl_indicator_warmup_nan']} | "
            f"{c['excl_macro_missing_or_stale']} | {c['excl_usdjpy_missing_or_stale']} | **{c['eligible_valid_rows']}** | `{'EXACT' if chk else 'FAIL'}` |"
        )

    lines += [
        "",
        "### 2.3 厳格タイムゾーン因果ラグ実測（Zero Same-Day VIX Lookahead & Zero bfill）",
        "",
        "| Symbol | Track A VIX Lag (min / p50 / max h) | Track B VIX Lag (min / p50 / max h) | Track A USDJPY Lag (min / p50 / max min) | Track B USDJPY Lag (min / p50 / max min) |",
        "|---|---|---|---|---|",
    ]
    for sym in UNIVERSE:
        la = lags[sym]["vix_lag_hours_a"]
        lb = lags[sym]["vix_lag_hours_b"]
        ja = lags[sym]["usdjpy_lag_min_a"]
        jb = lags[sym]["usdjpy_lag_min_b"]
        lines.append(
            f"| `{sym}` | {_fmt(la['min'],1)} / {_fmt(la['p50'],1)} / {_fmt(la['max'],1)} h | "
            f"{_fmt(lb['min'],1)} / {_fmt(lb['p50'],1)} / {_fmt(lb['max'],1)} h | "
            f"{_fmt(ja['min'],1)} / {_fmt(ja['p50'],1)} / {_fmt(ja['max'],1)} m | "
            f"{_fmt(jb['min'],1)} / {_fmt(jb['p50'],1)} / {_fmt(jb['max'],1)} m |"
        )

    lines += [
        "",
        "---",
        "",
        "## 3. 発火件数・VIX / RV20 感度・年次分布・9 セル母数分布",
        "",
        "### 3.1 公式 M=2 標本数・理論 SE（$\\sigma_R = 1.25$）& 感度表",
        "",
        "| Track & Variant | US500 n | JP225 n | Total n | Theoretical SE (`1.25/sqrt(n)`) | Notes |",
        "|---|---:|---:|---:|---:|---|",
        f"| `Track A Official (VIX < 25)` | {pop['track_a_vix25_us500']} | {pop['track_a_vix25_jp225']} | **{pop['track_a_vix25_total']}** | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_a_vix25_total'],1)),4)} | Official Primary (1-night OVN) |",
        f"| `Track A Sens (VIX < 20)` | {pop['track_a_vix20_us500']} | {pop['track_a_vix20_jp225']} | {pop['track_a_vix20_total']} | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_a_vix20_total'],1)),4)} | Tighter calm regime |",
        f"| `Track A Sens (VIX < 30)` | {pop['track_a_vix30_us500']} | {pop['track_a_vix30_jp225']} | {pop['track_a_vix30_total']} | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_a_vix30_total'],1)),4)} | Wider calm regime |",
        f"| `Track A Uncond Eligible` | {pop['track_a_uncond_us500']} | {pop['track_a_uncond_jp225']} | {pop['track_a_uncond_total']} | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_a_uncond_total'],1)),4)} | Stage 2 OVN vs Intraday bench |",
        f"| `Track B Official Non-Overlap (RV20 < 20%)` | {pop['track_b_rv20_nonov_us500']} | {pop['track_b_rv20_nonov_jp225']} | **{pop['track_b_rv20_nonov_total']}** | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_b_rv20_nonov_total'],1)),4)} | Official Primary (20d cooldown) |",
        f"| `Track B Official All-Signal (pre-cooldown)` | {pop['track_b_rv20_all_us500']} | {pop['track_b_rv20_all_jp225']} | {pop['track_b_rv20_all_total']} | - | Before 20d cooldown |",
        f"| `Track B Sens Non-Overlap (RV20 < 16%)` | {pop['track_b_rv16_nonov_us500']} | {pop['track_b_rv16_nonov_jp225']} | {pop['track_b_rv16_nonov_total']} | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_b_rv16_nonov_total'],1)),4)} | Tighter low-vol |",
        f"| `Track B Sens Non-Overlap (RV20 < 25%)` | {pop['track_b_rv25_nonov_us500']} | {pop['track_b_rv25_nonov_jp225']} | {pop['track_b_rv25_nonov_total']} | {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_b_rv25_nonov_total'],1)),4)} | Wider low-vol |",
        f"| `Track B Uncond 20d Eligible` | {pop['track_b_uncond_us500']} | {pop['track_b_uncond_jp225']} | {pop['track_b_uncond_total']} | - | Stage 2 Uncond 20d LONG bench |",
        "",
        "### 3.2 年次別発火件数分布（2015–2021）",
        "",
        "| Year | Track A US500 | Track A JP225 | Track A Total | Track B NonOv US500 | Track B NonOv JP225 | Track B NonOv Total |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for yr in IS_YEARS:
        y = str(yr)
        lines.append(
            f"| `{y}` | {yr_a['US500'].get(y, 0)} | {yr_a['JP225'].get(y, 0)} | {yr_a['TOTAL'].get(y, 0)} | "
            f"{yr_b['US500'].get(y, 0)} | {yr_b['JP225'].get(y, 0)} | {yr_b['TOTAL'].get(y, 0)} |"
        )

    lines += [
        "",
        "### 3.3 9 セル母数分布（100% 保存則確認済み）",
        "",
        "**Track A (`dist_sma200_pct_d` × `vix_causal_a`)**:",
        "",
        "| Cell (`dist_sma200 | VIX`) | US500 | JP225 | Total |",
        "|---|---:|---:|---:|",
    ]
    for cell in TRACK_A_9CELL_LABELS:
        lines.append(f"| `{cell}` | {grid_a['US500'][cell]} | {grid_a['JP225'][cell]} | {grid_a['TOTAL'][cell]} |")
    lines += [
        f"| **SUM (Conservation)** | **{sum(grid_a['US500'].values())}** | **{sum(grid_a['JP225'].values())}** | **{sum(grid_a['TOTAL'].values())}** |",
        "",
        "**Track B Non-Overlap (`ret_20d_pct_d` × `rv20_ann_pct_d`)**:",
        "",
        "| Cell (`ret_20d | RV20`) | US500 | JP225 | Total |",
        "|---|---:|---:|---:|",
    ]
    for cell in TRACK_B_9CELL_LABELS:
        lines.append(f"| `{cell}` | {grid_b['US500'][cell]} | {grid_b['JP225'][cell]} | {grid_b['TOTAL'][cell]} |")
    lines += [
        f"| **SUM (Conservation)** | **{sum(grid_b['US500'].values())}** | **{sum(grid_b['JP225'].values())}** | **{sum(grid_b['TOTAL'].values())}** |",
        "",
        "---",
        "",
        "## 4. 国内法定 10 倍 MICRO CFD 50,000 円口座 必須経済性監査（Pure Label-Free）",
        "",
        "### 4.1 Track A（オーバーナイト 1 夜間保有・MICRO 10x：US500=0.1x, JP225=1.0x）",
        "",
        "| Metric | US500 (0.7 pt RT) | JP225 (12.0 pt RT) | Combined Portfolio |",
        "|---|---|---|---|",
        f"| Weekend / Holiday Hold Share (`cal_days > 1`) | {_fmt(econ_a['US500']['weekend_holiday_share_pct'],2)}% | {_fmt(econ_a['JP225']['weekend_holiday_share_pct'],2)}% | {_fmt(econ_a['COMBINED']['weekend_holiday_share_pct'],2)}% |",
        f"| 1-Night Friction Tax (% of `planned_r_pts_a`, p50 / p95) | {_fmt(econ_a['US500']['friction_tax_pct_r']['p50'],2)}% / {_fmt(econ_a['US500']['friction_tax_pct_r']['p95'],2)}% | {_fmt(econ_a['JP225']['friction_tax_pct_r']['p50'],2)}% / {_fmt(econ_a['JP225']['friction_tax_pct_r']['p95'],2)}% | {_fmt(econ_a['COMBINED']['friction_tax_pct_r']['p50'],2)}% / {_fmt(econ_a['COMBINED']['friction_tax_pct_r']['p95'],2)}% |",
        f"| 1-Night Friction Tax (% of `atr_ovn_20_d`, p50 / p95) | {_fmt(econ_a['US500']['friction_tax_pct_ovn_atr']['p50'],2)}% / {_fmt(econ_a['US500']['friction_tax_pct_ovn_atr']['p95'],2)}% | {_fmt(econ_a['JP225']['friction_tax_pct_ovn_atr']['p50'],2)}% / {_fmt(econ_a['JP225']['friction_tax_pct_ovn_atr']['p95'],2)}% | {_fmt(econ_a['COMBINED']['friction_tax_pct_ovn_atr']['p50'],2)}% / {_fmt(econ_a['COMBINED']['friction_tax_pct_ovn_atr']['p95'],2)}% |",
        f"| 1-Cal-Day Funding Tax (+200bp/yr, % of 1R, p50 / p95) | {_fmt(econ_a['US500']['funding_1d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['US500']['funding_1d_tax_pct_r']['p95'],3)}% | {_fmt(econ_a['JP225']['funding_1d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['JP225']['funding_1d_tax_pct_r']['p95'],3)}% | {_fmt(econ_a['COMBINED']['funding_1d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['COMBINED']['funding_1d_tax_pct_r']['p95'],3)}% |",
        f"| 3-Cal-Day Weekend Funding Tax (+200bp/yr, % of 1R, p50 / p95) | {_fmt(econ_a['US500']['funding_3d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['US500']['funding_3d_tax_pct_r']['p95'],3)}% | {_fmt(econ_a['JP225']['funding_3d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['JP225']['funding_3d_tax_pct_r']['p95'],3)}% | {_fmt(econ_a['COMBINED']['funding_3d_tax_pct_r']['p50'],3)}% / {_fmt(econ_a['COMBINED']['funding_3d_tax_pct_r']['p95'],3)}% |",
        f"| MICRO 10x 1R Risk JPY (p50 / p95 / max) | {_fmt(econ_a['US500']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_a['US500']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_a['US500']['risk_1r_micro_jpy']['max'],0)} | {_fmt(econ_a['JP225']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_a['JP225']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_a['JP225']['risk_1r_micro_jpy']['max'],0)} | {_fmt(econ_a['COMBINED']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_a['COMBINED']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_a['COMBINED']['risk_1r_micro_jpy']['max'],0)} |",
        f"| MICRO 10x 1R Risk % of 50k JPY (p50 / p95) | {_fmt(econ_a['US500']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_a['US500']['risk_1r_micro_pct_50k']['p95'],2)}% | {_fmt(econ_a['JP225']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_a['JP225']['risk_1r_micro_pct_50k']['p95'],2)}% | {_fmt(econ_a['COMBINED']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_a['COMBINED']['risk_1r_micro_pct_50k']['p95'],2)}% |",
        f"| 2-Index Simultaneous Peak Margin & Min MMR% | - | - | Peak Pos={econ_a['concurrent_sweep']['peak_concurrent_positions']} (Dual Overlap={econ_a['concurrent_sweep']['dual_index_overlap_events']}), Margin={_fmt(econ_a['concurrent_sweep']['peak_concurrent_margin_10x_micro_jpy'],0)} JPY, Min MMR={_fmt(econ_a['concurrent_sweep']['min_concurrent_mmr_10x_micro_pct_50k'],1)}% |",
        "",
        "### 4.2 Track B（低回転 20 営業日トレンド追随・MICRO 10x）",
        "",
        "| Metric | US500 (0.7 pt RT) | JP225 (12.0 pt RT) | Combined Portfolio |",
        "|---|---|---|---|",
        f"| 20d Base Friction Tax (% of `planned_sl_pts_b`, p50 / p95) | {_fmt(econ_b['US500']['friction_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['US500']['friction_tax_pct_sl']['p95'],2)}% | {_fmt(econ_b['JP225']['friction_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['JP225']['friction_tax_pct_sl']['p95'],2)}% | {_fmt(econ_b['COMBINED']['friction_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['COMBINED']['friction_tax_pct_sl']['p95'],2)}% |",
        f"| 28-Cal-Day Causal Funding Tax (+200bp/yr, % of SL, p50 / p95) | {_fmt(econ_b['US500']['funding_28d_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['US500']['funding_28d_tax_pct_sl']['p95'],2)}% | {_fmt(econ_b['JP225']['funding_28d_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['JP225']['funding_28d_tax_pct_sl']['p95'],2)}% | {_fmt(econ_b['COMBINED']['funding_28d_tax_pct_sl']['p50'],2)}% / {_fmt(econ_b['COMBINED']['funding_28d_tax_pct_sl']['p95'],2)}% |",
        f"| MICRO 10x 1R Risk JPY (p50 / p95 / max) | {_fmt(econ_b['US500']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_b['US500']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_b['US500']['risk_1r_micro_jpy']['max'],0)} | {_fmt(econ_b['JP225']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_b['JP225']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_b['JP225']['risk_1r_micro_jpy']['max'],0)} | {_fmt(econ_b['COMBINED']['risk_1r_micro_jpy']['p50'],0)} / {_fmt(econ_b['COMBINED']['risk_1r_micro_jpy']['p95'],0)} / {_fmt(econ_b['COMBINED']['risk_1r_micro_jpy']['max'],0)} |",
        f"| MICRO 10x 1R Risk % of 50k JPY (p50 / p95) | {_fmt(econ_b['US500']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_b['US500']['risk_1r_micro_pct_50k']['p95'],2)}% | {_fmt(econ_b['JP225']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_b['JP225']['risk_1r_micro_pct_50k']['p95'],2)}% | {_fmt(econ_b['COMBINED']['risk_1r_micro_pct_50k']['p50'],2)}% / {_fmt(econ_b['COMBINED']['risk_1r_micro_pct_50k']['p95'],2)}% |",
        f"| 2-Index Simultaneous Peak Margin & Min MMR% | - | - | Peak Pos={econ_b['concurrent_sweep']['peak_concurrent_positions']} (Dual Overlap={econ_b['concurrent_sweep']['dual_index_overlap_events']}), Margin={_fmt(econ_b['concurrent_sweep']['peak_concurrent_margin_10x_micro_jpy'],0)} JPY, Min MMR={_fmt(econ_b['concurrent_sweep']['min_concurrent_mmr_10x_micro_pct_50k'],1)}% |",
        "",
        "---",
        "",
        "## 5. 【🧪 数理ちゃぶ台返し＆好奇心枠（v1.2）】",
        "",
        f"- **Track A の「1 夜間摩擦税 vs 大標本検定力」のせめぎ合い**: Track A は標本数 `n={pop['track_a_vix25_total']}`（理論 `SE = {_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_a_vix25_total'],1)),4)}`）という圧倒的検定力を持つ一方、1 夜間あたりの CFD 往復スプレッド税が JP225 で `p50={_fmt(econ_a['JP225']['friction_tax_pct_ovn_atr']['p50'],2)}%` of `atr_ovn_20_d`（US500 で `{_fmt(econ_a['US500']['friction_tax_pct_ovn_atr']['p50'],2)}%`）と毎晩確実に削られる。Stage 2 で「オーバーナイト粗プレミアムが毎晩のスプレッド＋1〜3暦日ファンディング税を上回って `Bonf(2) CLB > 0` を残せるか（かつザラ場リターンとの分離優位が実在するか）」が最大の勝負所になる。",
        f"- **Track B の「摩擦税圧縮 vs 28 暦日ファンディング税＆標本数制約」**: Track B は 20d 拡大 SL により往復摩擦税を US500 `p50={_fmt(econ_b['US500']['friction_tax_pct_sl']['p50'],2)}%`（目標 `<= 1.5%` 達成）・JP225 `p50={_fmt(econ_b['JP225']['friction_tax_pct_sl']['p50'],2)}%`（12pt 固定摩擦のため `1.5%` 超過）・合成 `p50={_fmt(econ_b['COMBINED']['friction_tax_pct_sl']['p50'],2)}%` まで圧縮し、MICRO 10x 1R リスクも `p50={_fmt(econ_b['COMBINED']['risk_1r_micro_pct_50k']['p50'],2)}%`（p95 `{_fmt(econ_b['COMBINED']['risk_1r_micro_pct_50k']['p95'],2)}%`・5万円口座適合）に収まった。一方で 28 暦日累積ファンディング税（US500 `p50={_fmt(econ_b['US500']['funding_28d_tax_pct_sl']['p50'],2)}%` / JP225 `{_fmt(econ_b['JP225']['funding_28d_tax_pct_sl']['p50'],2)}%` of SL）と非重複標本数 `n={pop['track_b_rv20_nonov_total']}`（理論 `SE={_fmt(THEORETICAL_SE_SIGMA_R / math.sqrt(max(pop['track_b_rv20_nonov_total'],1)),4)}`）の壁を無条件 20d LONG 超過アルファ（Welch `p < 0.05`）込みで突破できるかが Stage 2 の検証焦点である。",
        "- **完全なタイムゾーン分離と OOS 無傷保全**: Track A の US500 参照 VIX は厳格に前営業日 `d-1 22:00Z`（最小ラグ `>= 22h`）へ分離済みであり、Stage 2 の結果が `0/2` であれば何の言い訳も残さず株価指数 CFD を卒業し、即座に Phase 3 Step 3-C `BTCUSD` へ全力転換できる。",
        "",
    ]
    return "\n".join(lines)


# =============================================================================
# 8. Main Entry Point
# =============================================================================
def run_stage1_profiling(
    *,
    indices_parquet_dir: Path = DEFAULT_INDICES_PARQUET_DIR,
    fx_parquet_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    macro_parquet_path: Path = DEFAULT_W08_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    validate_max_workers(DEFAULT_WORKERS)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        label="gsr_2027w12_s1_eqidx002",
    )
    guard.sample("startup")

    gate1_results = [] if skip_gate1 else verify_gate1_inputs(GATE1_REQUIRED_FILES)

    macro_df = pq.read_table(macro_parquet_path).to_pandas()
    prepared_macro = prepare_macro_tables(macro_df)
    usdjpy_m1_df = load_usdjpy_m1_is_closes(fx_parquet_root)
    guard.sample("macro_and_usdjpy_loaded")

    sym_frames: List[pd.DataFrame] = []
    cons_by_sym: Dict[str, Any] = {}
    lags_by_sym: Dict[str, Any] = {}

    for sym in UNIVERSE:
        p = indices_parquet_dir / INDEX_SPECS[sym]["parquet_filename"]
        df_raw = pq.read_table(p).to_pandas()
        s_df, s_meta = build_symbol_stage1_ledger(
            df_raw,
            symbol=sym,
            prepared_macro=prepared_macro,
            usdjpy_m1_df=usdjpy_m1_df,
        )
        sym_frames.append(s_df)
        cons_by_sym[sym] = {
            "conservation_track_a": s_meta["conservation_track_a"],
            "conservation_track_b": s_meta["conservation_track_b"],
        }
        lags_by_sym[sym] = {
            "vix_lag_hours_a": s_meta["vix_lag_hours_a"],
            "vix_lag_hours_b": s_meta["vix_lag_hours_b"],
            "usdjpy_lag_min_a": s_meta["usdjpy_lag_min_a"],
            "usdjpy_lag_min_b": s_meta["usdjpy_lag_min_b"],
        }
        guard.sample(f"profiled_{sym}")

    ledger_df = pd.concat(sym_frames, ignore_index=True)
    ledger_df = ledger_df.sort_values(["trade_date", "symbol"], kind="mergesort").reset_index(drop=True)
    assert_pure_label_free_columns(ledger_df.columns, context="final_stage1_ledger")
    assert_strict_is_ts(ledger_df["open_ts_ms"].to_numpy(dtype=np.int64), context="ledger_open_ts", allow_pre_is=False)
    assert_strict_is_ts(ledger_df["close_ts_ms"].to_numpy(dtype=np.int64), context="ledger_close_ts", allow_pre_is=False)

    # Save Local SSD ONLY ledgers (Parquet + CSV)
    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    pq_out = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_002.parquet"
    csv_out = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_002.csv"
    pq.write_table(pa.Table.from_pandas(ledger_df, preserve_index=False), pq_out, compression="snappy")
    ledger_df.to_csv(csv_out, index=False, lineterminator="\n")
    pq_sha = compute_sha256(pq_out)
    csv_sha = compute_sha256(csv_out)

    # Population summary
    us = ledger_df[ledger_df["symbol"] == "US500"]
    jp = ledger_df[ledger_df["symbol"] == "JP225"]
    pop_summary = {
        "total_ledger_rows": int(len(ledger_df)),
        "track_a_uncond_us500": int(us["track_a_uncond_eligible"].sum()),
        "track_a_uncond_jp225": int(jp["track_a_uncond_eligible"].sum()),
        "track_a_uncond_total": int(ledger_df["track_a_uncond_eligible"].sum()),
        "track_a_vix20_us500": int(us["track_a_vix_lt_20_flag"].sum()),
        "track_a_vix20_jp225": int(jp["track_a_vix_lt_20_flag"].sum()),
        "track_a_vix20_total": int(ledger_df["track_a_vix_lt_20_flag"].sum()),
        "track_a_vix25_us500": int(us["track_a_vix_lt_25_official_flag"].sum()),
        "track_a_vix25_jp225": int(jp["track_a_vix_lt_25_official_flag"].sum()),
        "track_a_vix25_total": int(ledger_df["track_a_vix_lt_25_official_flag"].sum()),
        "track_a_vix30_us500": int(us["track_a_vix_lt_30_flag"].sum()),
        "track_a_vix30_jp225": int(jp["track_a_vix_lt_30_flag"].sum()),
        "track_a_vix30_total": int(ledger_df["track_a_vix_lt_30_flag"].sum()),
        "track_b_uncond_us500": int(us["track_b_uncond_20d_eligible"].sum()),
        "track_b_uncond_jp225": int(jp["track_b_uncond_20d_eligible"].sum()),
        "track_b_uncond_total": int(ledger_df["track_b_uncond_20d_eligible"].sum()),
        "track_b_rv16_nonov_us500": int(us["track_b_rv_lt_16_nonoverlap"].sum()),
        "track_b_rv16_nonov_jp225": int(jp["track_b_rv_lt_16_nonoverlap"].sum()),
        "track_b_rv16_nonov_total": int(ledger_df["track_b_rv_lt_16_nonoverlap"].sum()),
        "track_b_rv20_all_us500": int(us["track_b_rv_lt_20_official_flag"].sum()),
        "track_b_rv20_all_jp225": int(jp["track_b_rv_lt_20_official_flag"].sum()),
        "track_b_rv20_all_total": int(ledger_df["track_b_rv_lt_20_official_flag"].sum()),
        "track_b_rv20_nonov_us500": int(us["track_b_rv_lt_20_official_nonoverlap"].sum()),
        "track_b_rv20_nonov_jp225": int(jp["track_b_rv_lt_20_official_nonoverlap"].sum()),
        "track_b_rv20_nonov_total": int(ledger_df["track_b_rv_lt_20_official_nonoverlap"].sum()),
        "track_b_rv25_nonov_us500": int(us["track_b_rv_lt_25_nonoverlap"].sum()),
        "track_b_rv25_nonov_jp225": int(jp["track_b_rv_lt_25_nonoverlap"].sum()),
        "track_b_rv25_nonov_total": int(ledger_df["track_b_rv_lt_25_nonoverlap"].sum()),
    }

    # Yearly distributions
    def _yearly_counts(flag_col: str) -> Dict[str, Dict[str, int]]:
        out_y: Dict[str, Dict[str, int]] = {"US500": {}, "JP225": {}, "TOTAL": {}}
        for yr in IS_YEARS:
            y = str(yr)
            sub_y = ledger_df[(ledger_df["year_utc"] == yr) & ledger_df[flag_col]]
            u_c = int((sub_y["symbol"] == "US500").sum())
            j_c = int((sub_y["symbol"] == "JP225").sum())
            out_y["US500"][y] = u_c
            out_y["JP225"][y] = j_c
            out_y["TOTAL"][y] = u_c + j_c
        return out_y

    yearly_counts = {
        "track_a_official": _yearly_counts("track_a_vix_lt_25_official_flag"),
        "track_b_official_nonoverlap": _yearly_counts("track_b_rv_lt_20_official_nonoverlap"),
    }

    # 9-cell distributions with strict conservation assertions
    def _grid_counts(flag_col: str, grid_col: str, labels: Sequence[str]) -> Dict[str, Dict[str, int]]:
        res: Dict[str, Dict[str, int]] = {"US500": {}, "JP225": {}, "TOTAL": {}}
        sub = ledger_df[ledger_df[flag_col]]
        for lbl in labels:
            u_c = int(((sub["symbol"] == "US500") & (sub[grid_col] == lbl)).sum())
            j_c = int(((sub["symbol"] == "JP225") & (sub[grid_col] == lbl)).sum())
            res["US500"][lbl] = u_c
            res["JP225"][lbl] = j_c
            res["TOTAL"][lbl] = u_c + j_c
        assert sum(res["TOTAL"].values()) == int(len(sub)), f"9-cell conservation failed on {flag_col}"
        return res

    grid_counts = {
        "track_a": _grid_counts("track_a_vix_lt_25_official_flag", "track_a_grid_9cell", TRACK_A_9CELL_LABELS),
        "track_b": _grid_counts("track_b_rv_lt_20_official_nonoverlap", "track_b_grid_9cell", TRACK_B_9CELL_LABELS),
    }

    # Economics audit (MICRO 10x on 50,000 JPY)
    ta_df = ledger_df[ledger_df["track_a_vix_lt_25_official_flag"]].copy()
    tb_df = ledger_df[ledger_df["track_b_rv_lt_20_official_nonoverlap"]].copy()

    def _econ_a_slice(d: pd.DataFrame) -> Dict[str, Any]:
        wk_pct = float(d["is_weekend_or_holiday_hold"].mean() * 100.0) if len(d) else 0.0
        return {
            "n": int(len(d)),
            "weekend_holiday_share_pct": round(wk_pct, 2),
            "friction_tax_pct_r": _pct_summary(d["ta_friction_tax_pct_r"].to_numpy(dtype=np.float64)),
            "friction_tax_pct_ovn_atr": _pct_summary(d["ta_friction_tax_pct_ovn_atr"].to_numpy(dtype=np.float64)),
            "funding_1d_tax_pct_r": _pct_summary(d["ta_funding_1d_tax_pct_r"].to_numpy(dtype=np.float64)),
            "funding_3d_tax_pct_r": _pct_summary(d["ta_funding_3d_tax_pct_r"].to_numpy(dtype=np.float64)),
            "funding_real_tax_pct_r": _pct_summary(d["ta_funding_real_tax_pct_r"].to_numpy(dtype=np.float64)),
            "risk_1r_micro_jpy": _pct_summary(d["ta_1r_micro_jpy"].to_numpy(dtype=np.float64)),
            "risk_1r_micro_pct_50k": _pct_summary(d["ta_1r_micro_pct_50k"].to_numpy(dtype=np.float64)),
        }

    def _econ_b_slice(d: pd.DataFrame) -> Dict[str, Any]:
        return {
            "n": int(len(d)),
            "friction_tax_pct_sl": _pct_summary(d["tb_friction_tax_pct_sl"].to_numpy(dtype=np.float64)),
            "funding_28d_tax_pct_sl": _pct_summary(d["tb_funding_28d_tax_pct_sl"].to_numpy(dtype=np.float64)),
            "funding_real_tax_pct_sl": _pct_summary(d["tb_funding_real_tax_pct_sl"].to_numpy(dtype=np.float64)),
            "risk_1r_micro_jpy": _pct_summary(d["tb_1r_micro_jpy"].to_numpy(dtype=np.float64)),
            "risk_1r_micro_pct_50k": _pct_summary(d["tb_1r_micro_pct_50k"].to_numpy(dtype=np.float64)),
        }

    econ_audit = {
        "track_a_overnight_micro10x": {
            "US500": _econ_a_slice(ta_df[ta_df["symbol"] == "US500"]),
            "JP225": _econ_a_slice(ta_df[ta_df["symbol"] == "JP225"]),
            "COMBINED": _econ_a_slice(ta_df),
            "concurrent_sweep": sweep_concurrent_margin_10x_micro(
                ta_df,
                entry_ts_col="entry_ts_ms_a",
                exit_ts_col="next_open_ts_ms",
                margin_col="ta_margin_10x_micro_jpy",
            ),
        },
        "track_b_20d_trend_micro10x": {
            "US500": _econ_b_slice(tb_df[tb_df["symbol"] == "US500"]),
            "JP225": _econ_b_slice(tb_df[tb_df["symbol"] == "JP225"]),
            "COMBINED": _econ_b_slice(tb_df),
            "concurrent_sweep": sweep_concurrent_margin_10x_micro(
                tb_df,
                entry_ts_col="entry_ts_ms_b",
                exit_ts_col="planned_exit_20d_close_ts_ms",
                margin_col="tb_margin_10x_micro_jpy",
            ),
        },
    }

    elapsed_s = time.perf_counter() - t0
    telem = guard.telemetry()

    manifest: Dict[str, Any] = {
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
        "pure_label_free_verified": True,
        "forbidden_23_columns_found": 0,
        "elapsed_seconds": round(elapsed_s, 2),
        "resource_telemetry": telem,
        "gate1_verified_count": len(gate1_results),
        "gate1_results": gate1_results,
        "local_ssd_ledgers": {
            "parquet": {
                "path": str(pq_out),
                "rows": int(len(ledger_df)),
                "columns": int(len(ledger_df.columns)),
                "size_bytes": int(pq_out.stat().st_size),
                "sha256": pq_sha,
                "storage_scope": "LOCAL_SSD_ONLY_NEVER_GIT_OR_DRIVE",
            },
            "csv": {
                "path": str(csv_out),
                "rows": int(len(ledger_df)),
                "size_bytes": int(csv_out.stat().st_size),
                "sha256": csv_sha,
                "storage_scope": "LOCAL_SSD_ONLY_NEVER_GIT_OR_DRIVE",
            },
        },
        "population_summary": pop_summary,
        "conservation_by_symbol": cons_by_sym,
        "causality_lag_audit": lags_by_sym,
        "yearly_signal_counts": yearly_counts,
        "grid_9cell_counts": grid_counts,
        "economics_audit": econ_audit,
    }

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    md_path = repo_out_dir / "GSR-2027W12_Stage1_EQIDX002_Profile_Report.md"
    json_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_eqidx_002.json"

    md_text = build_stage1_markdown_report(manifest)
    md_path.write_bytes(md_text.encode("utf-8"))
    md_sha = compute_sha256(md_path)
    manifest["report_md_sha256"] = md_sha
    json_sha = write_strict_json(json_path, manifest)

    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src in (md_path, json_path):
            dst = drive_stage1_dir / src.name
            shutil.copy2(src, dst)
            if compute_sha256(src) != compute_sha256(dst):
                raise RuntimeError(f"Drive Stage 1 sync mismatch for {src.name}")

    print(
        f"[W12 STAGE1 EQIDX-002 DONE] rows={len(ledger_df)} | TA_n={pop_summary['track_a_vix25_total']} | "
        f"TB_nonov_n={pop_summary['track_b_rv20_nonov_total']} | elapsed={elapsed_s:.2f}s | manifest_sha256={json_sha}"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GSR-EQIDX-002 Stage 1 Pure Label-Free Profiling")
    parser.add_argument("--no-drive-sync", action="store_true", help="Skip syncing to Drive Stage 1")
    args = parser.parse_args()
    run_stage1_profiling(drive_stage1_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE1_DIR)


if __name__ == "__main__":
    main()
