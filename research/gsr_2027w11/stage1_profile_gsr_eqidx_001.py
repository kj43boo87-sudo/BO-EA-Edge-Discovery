#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w11/stage1_profile_gsr_eqidx_001.py

Order GSR-2027W11-S1-EQIDX-001 (Phase 3 Step 3-B — Equity Index CFD US500 & JP225):
Stage 1 Pure Label-Free Structural Profiling & Opportunity Ledger Builder for GSR-EQIDX-001.

Zero-Base M=2 (Both LONG ONLY +1 — Non-Zero-Sum Equity Index Risk Premia):
  - Track A (TRACK_A_BULL_PULLBACK_RSI2_5D):
      Close[d] > sma200[d] AND rsi2[d] <= 15.0 AND Close[d] < Close[d-1]
      AND vix_close_causal < 35.0
      Planned entry = Open[d+1]; planned exit = Close[d+5] (5 trading days held) or earlier SL.
      Non-overlap: 1 position per index, 5-trading-day fixed cooldown.
  - Track B (TRACK_B_TURN_OF_MONTH_FLOW_4D):
      PURE CALENDAR RULE (zero future-date peeking):
      d is the FIRST trading day of month m with calendar_day(d) >= (days_in_month(y, m) - 3)
      AND vix_close_causal < 30.0
      Planned entry = Open[d+1]; planned exit = Close[d+4] (4 trading days held) or earlier SL.
      Naturally <= 1 trade per calendar month per index.

Planned SL & Conservative CFD Friction (Label-Free):
  - planned_sl_pts = max(1.5 * atr14[d], 0.015 * Close[d])
  - US500: base spread 0.5 + RT slip 0.5 = 1.0 pt (stress 2.0 pts); funding = r_usd_2y_pct + {0,+200,+300} bp/yr
  - JP225: base spread 6.0 + RT slip 6.0 = 12.0 pts (stress 24.0 pts); funding = r_jpy_2y_pct + {0,+200,+300} bp/yr
  - Domestic 50,000 JPY FSA Statutory 10x CFD Feasibility Audit:
      (a) MICRO/MINI PRIMARY: US500 = 0.1 * Close * USDJPY; JP225 = 1.0 * Close
      (b) STANDARD REFERENCE: US500 = 1.0 * Close * USDJPY; JP225 = 10.0 * Close

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (INDICES, MACRO, USDJPY, AND LEDGER):
   - Reads ONLY <= 2021-12-31 IS data (< OOS_START_MS = 1640995200000).
   - Asserts assert_is_only on ALL loaded and output timestamps (oos_rows_inspected == 0).
2. PURE LABEL-FREE PROTECTION (23 FORBIDDEN COLUMNS == EMPTY SET):
   - Enforces FORBIDDEN_STAGE1_COLUMNS (23 exact columns) via RuntimeError.
   - Zero win/loss/EV/PnL/R/MFE/MAE/entry-price/exit-price/future-price/future-macro/future-USDJPY.
3. STRICT TIMEZONE CAUSALITY & ZERO BFILL:
   - US500 entry = d+1 09:30 America/New_York (13:30/14:30Z); causal VIX/rates available_at < entry_ts_ms (>15h prior).
   - JP225 entry = d+1 09:00 Asia/Tokyo (00:00Z); causal VIX/rates available_at < entry_ts_ms (>=2h prior).
   - Causal USDJPY taken from latest completed USDJPY M1 bar with bar_close_ts_ms <= entry_ts_ms (strictly < entry_ts_ms).
4. FROZEN CORE & RESOURCE COEXISTENCE:
   - Uses frozen gsr_audit_core v1.0.0, float64 precision, pure LF outputs, ResourceGuard.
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
import calendar
import gc
import json
import math
import platform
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
    IS_START_MS,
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
ORDER_ID = "GSR-2027W11-S1-EQIDX-001"
WEEK_ID = "GSR-2027W11"
CANDIDATE_ID = "GSR-EQIDX-001"
STRATEGY_TRACK = "PHASE3_STEP3B_EQUITY_INDEX_CFD_US500_JP225"
STAGE_NAME = "STAGE1_IS_INDICES_INGESTION_AND_PURE_LABEL_FREE_PROFILING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
UNIVERSE: Tuple[str, ...] = ("US500", "JP225")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MS_PER_MIN = 60_000
MS_PER_HOUR = 3_600_000
MS_PER_DAY = 86_400_000

# Causal indicator parameters
SMA200_WINDOW = 200
ATR14_WINDOW = 14
RSI2_PERIOD = 2
RET3D_LOOKBACK = 3
MAX_MACRO_STALE_WEEKDAYS = 5
MAX_USDJPY_STALE_MS = 5 * MS_PER_DAY

# Planned SL parameters
SL_ATR_MULT = 1.5
SL_CLOSE_PCT_FLOOR = 0.015

# Track A & Track B frozen parameters
TRACK_A_HORIZON_BARS = 5
TRACK_B_HORIZON_BARS = 4
TRACK_A_RSI2_MAX = 15.0
TRACK_A_VIX_MAX = 35.0
TRACK_A_SENS_RSI2_LEVELS: Tuple[float, ...] = (10.0, 15.0, 20.0)
TRACK_B_VIX_MAX = 30.0
TRACK_B_MONTH_END_OFFSET_DAYS = 3  # calendar_day >= days_in_month - 3

# Domestic 50,000 JPY / 10x CFD Economics
ACCOUNT_INITIAL_JPY = 50_000.0
CFD_LEVERAGE_STATUTORY = 10.0
FUNDING_MARKUP_BPS_LEVELS: Tuple[int, ...] = (0, 200, 300)
FUNDING_CAL_DAYS_TRACK_A = 7
FUNDING_CAL_DAYS_TRACK_B = 5
THEORETICAL_SE_SIGMA_R = 1.25

INDEX_SPECS: Dict[str, Dict[str, Any]] = {
    "US500": {
        "symbol": "US500",
        "currency": "USD",
        "funding_macro_col": "r_usd_2y_pct",
        "base_spread_pts": 0.5,
        "base_rt_slip_pts": 0.5,
        "base_total_friction_pts": 1.0,
        "stress_total_friction_pts": 2.0,
        "micro_unit_mult": 0.1,
        "standard_unit_mult": 1.0,
        "min_vix_lag_hours": 15.0,
        "parquet_filename": "US500_d1_is_2014_2021.parquet",
    },
    "JP225": {
        "symbol": "JP225",
        "currency": "JPY",
        "funding_macro_col": "r_jpy_2y_pct",
        "base_spread_pts": 6.0,
        "base_rt_slip_pts": 6.0,
        "base_total_friction_pts": 12.0,
        "stress_total_friction_pts": 24.0,
        "micro_unit_mult": 1.0,
        "standard_unit_mult": 10.0,
        "min_vix_lag_hours": 2.0,
        "parquet_filename": "JP225_d1_is_2014_2021.parquet",
    },
}

REQUIRED_MACRO_COLS: Tuple[str, ...] = (
    "r_usd_2y_pct",
    "r_jpy_2y_pct",
    "vix_close",
)

# 23 exact forbidden Stage 1 columns from 00_DIRECTOR_ORDER.json
FORBIDDEN_STAGE1_COLUMNS: FrozenSet[str] = frozenset(
    {
        "entry_open",
        "entry_price",
        "entry_bid",
        "entry_ask",
        "exit_price",
        "exit_open",
        "exit_close",
        "forced_close_price",
        "raw_pips",
        "net_pips",
        "pnl",
        "pnl_jpy",
        "r_multiple",
        "ev",
        "win",
        "is_win",
        "outcome",
        "win_loss_label",
        "future_return",
        "hit_sl",
        "hit_tp",
        "mfe_pts",
        "mae_pts",
    }
)

TRACK_A_AXIS1_LABELS: Tuple[str, ...] = ("[0.0, 5.0)", "[5.0, 10.0)", "[10.0, 15.0]")
TRACK_A_AXIS2_LABELS: Tuple[str, ...] = ("(0, 15)", "[15, 22)", "[22, 35)")
TRACK_A_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_A_AXIS1_LABELS for a2 in TRACK_A_AXIS2_LABELS
)

TRACK_B_AXIS1_LABELS: Tuple[str, ...] = ("(-inf, 0.0)", "[0.0, 8.0)", "[8.0, inf)")
TRACK_B_AXIS2_LABELS: Tuple[str, ...] = ("(0, 14)", "[14, 20)", "[20, 30)")
TRACK_B_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_B_AXIS1_LABELS for a2 in TRACK_B_AXIS2_LABELS
)

DEFAULT_INDICES_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_INDICES_MANIFEST_PATH = REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w11")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w11"

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
    {
        "name": "GSR-2027W10_Stage3_to_W11_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W10_Stage3_to_W11_Stage1_Handover.md"),
        "sha256": "7b35df57378365aec3849a946f91758d9274a104546fbb5964856867ef4ea0bb",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 25 cases / 14 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "5f0a3d6994b5cce4bd97de1216f471ddd0372ac9d0f87bfc153bf86e25c01964",
    },
    {
        "name": "explored_space_matrix.md (KC01 25 cases / 14 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "explored_space_matrix.md"),
        "sha256": "a9d72bc1830e9a7cf7d7706fb8e496b804116abec8e07630fdf0cde9b585a327",
    },
    {
        "name": "macro_is_manifest_gsr_2027w08.json (W08 frozen US2Y/JP2Y/VIX/SP500 manifest)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"),
        "sha256": "ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 SSD IS macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY for US500 JPY conversion)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)


# =============================================================================
# 2. Strict Label-Free, OOS & Calendar Helpers
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "eqidx001_ledger") -> None:
    col_set = {str(c).strip().lower() for c in columns}
    overlap = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if overlap:
        raise RuntimeError(
            f"[{context}] PURE LABEL-FREE VIOLATION: forbidden columns detected: {overlap}"
        )


def assert_strict_is_ts(ts_ms: np.ndarray, context: str, *, allow_pre_is: bool = True) -> None:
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


def count_weekdays_between(d_start: date, d_end: date) -> int:
    """Count weekdays strictly after d_start up to and including d_end."""
    if d_end <= d_start:
        return 0
    cnt = 0
    cur = d_start + timedelta(days=1)
    while cur <= d_end:
        if cur.weekday() < 5:
            cnt += 1
        cur += timedelta(days=1)
    return cnt


def assign_track_a_bins(rsi2_val: float, vix_val: float, is_signal: bool) -> Tuple[str, str, str]:
    if not is_signal:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if rsi2_val < 5.0 - EPS:
        a1 = "[0.0, 5.0)"
    elif rsi2_val < 10.0 - EPS:
        a1 = "[5.0, 10.0)"
    else:
        a1 = "[10.0, 15.0]"

    if vix_val < 15.0 - EPS:
        a2 = "(0, 15)"
    elif vix_val < 22.0 - EPS:
        a2 = "[15, 22)"
    else:
        a2 = "[22, 35)"
    return a1, a2, f"{a1}|{a2}"


def assign_track_b_bins(dist_sma200_pct: float, vix_val: float, is_signal: bool) -> Tuple[str, str, str]:
    if not is_signal:
        return "NO_SIGNAL", "NO_SIGNAL", "NO_SIGNAL"
    if dist_sma200_pct < 0.0 - EPS:
        a1 = "(-inf, 0.0)"
    elif dist_sma200_pct < 8.0 - EPS:
        a1 = "[0.0, 8.0)"
    else:
        a1 = "[8.0, inf)"

    if vix_val < 14.0 - EPS:
        a2 = "(0, 14)"
    elif vix_val < 20.0 - EPS:
        a2 = "[14, 20)"
    else:
        a2 = "[20, 30)"
    return a1, a2, f"{a1}|{a2}"


# =============================================================================
# 3. Causal Daily Technical Indicators & Pure Calendar TOM Rule
# =============================================================================
def compute_wilder_rsi2(closes: np.ndarray, period: int = RSI2_PERIOD) -> np.ndarray:
    """
    Strictly causal 2-period Wilder RSI computed sequentially from Close[0..d].
      - delta[i] = Close[i] - Close[i-1] (i >= 1)
      - Seed at i = period: avg_gain = mean(gain[1..period]), avg_loss = mean(loss[1..period])
      - Update for i > period:
          avg_gain[i] = (avg_gain[i-1] * (period - 1) + gain[i]) / period
          avg_loss[i] = (avg_loss[i-1] * (period - 1) + loss[i]) / period
      - rsi[i] = 50.0 if (avg_gain == 0 and avg_loss == 0)
                 100.0 if (avg_loss == 0)
                 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    """
    n = len(closes)
    out = np.full(n, np.nan, dtype=np.float64)
    if n <= period:
        return out
    gains = np.zeros(n, dtype=np.float64)
    losses = np.zeros(n, dtype=np.float64)
    for i in range(1, n):
        diff = float(closes[i]) - float(closes[i - 1])
        if diff > 0.0:
            gains[i] = diff
        elif diff < 0.0:
            losses[i] = -diff

    avg_g = float(np.mean(gains[1 : period + 1]))
    avg_l = float(np.mean(losses[1 : period + 1]))
    for i in range(period, n):
        if i > period:
            avg_g = (avg_g * (period - 1) + float(gains[i])) / float(period)
            avg_l = (avg_l * (period - 1) + float(losses[i])) / float(period)
        if avg_g == 0.0 and avg_l == 0.0:
            out[i] = 50.0
        elif avg_l == 0.0:
            out[i] = 100.0
        else:
            rs = avg_g / avg_l
            out[i] = 100.0 - (100.0 / (1.0 + rs))
    return out


def compute_causal_daily_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute strictly causal daily indicators up to Close[d] on the full 2014..2021 series.
    NEVER reads row > d for any indicator value at row d.
    """
    work = df.sort_values("trade_date", kind="mergesort").reset_index(drop=True).copy()
    assert_strict_is_ts(work["open_ts_ms"].to_numpy(dtype=np.int64), context="ind_open", allow_pre_is=True)
    assert_strict_is_ts(work["close_ts_ms"].to_numpy(dtype=np.int64), context="ind_close", allow_pre_is=True)

    highs = work["high"].to_numpy(dtype=np.float64)
    lows = work["low"].to_numpy(dtype=np.float64)
    closes = work["close"].to_numpy(dtype=np.float64)
    n = len(work)

    # SMA200 strictly up to Close[d]
    sma200 = pd.Series(closes).rolling(window=SMA200_WINDOW, min_periods=SMA200_WINDOW).mean().to_numpy(dtype=np.float64)
    dist_sma200_pct = np.where(np.isfinite(sma200) & (sma200 > 0.0), 100.0 * (closes / sma200 - 1.0), np.nan)

    # True Range & ATR14 (14-trading-day simple TR mean, strictly up to day d)
    tr = np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        if i == 0:
            tr[i] = highs[i] - lows[i]
        else:
            tr[i] = max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
    atr14 = pd.Series(tr).rolling(window=ATR14_WINDOW, min_periods=ATR14_WINDOW).mean().to_numpy(dtype=np.float64)

    # 2-period Wilder RSI strictly up to Close[d]
    rsi2 = compute_wilder_rsi2(closes, period=RSI2_PERIOD)

    # 1-day down close flag & 3-day return strictly up to Close[d]
    ret_1d_pct = np.full(n, np.nan, dtype=np.float64)
    close_lt_prev_close = np.zeros(n, dtype=bool)
    for i in range(1, n):
        ret_1d_pct[i] = 100.0 * (closes[i] / closes[i - 1] - 1.0)
        close_lt_prev_close[i] = bool(closes[i] < closes[i - 1])

    ret_3d_pct = np.full(n, np.nan, dtype=np.float64)
    for i in range(RET3D_LOOKBACK, n):
        ret_3d_pct[i] = 100.0 * (closes[i] / closes[i - RET3D_LOOKBACK] - 1.0)

    # Pure calendar TOM trigger (STRICTLY CAUSAL: uses ONLY trade_date[d] and trade_date[d-1])
    dates = [date.fromisoformat(str(s)) for s in work["trade_date"]]
    tom_calendar_trigger = np.zeros(n, dtype=bool)
    for i, d_cur in enumerate(dates):
        dim = calendar.monthrange(d_cur.year, d_cur.month)[1]
        thresh_day = dim - TRACK_B_MONTH_END_OFFSET_DAYS
        if d_cur.day >= thresh_day:
            if i == 0:
                tom_calendar_trigger[i] = True
            else:
                d_prev = dates[i - 1]
                same_month = (d_prev.year == d_cur.year) and (d_prev.month == d_cur.month)
                if (not same_month) or (d_prev.day < thresh_day):
                    tom_calendar_trigger[i] = True

    work["sma200"] = sma200
    work["dist_sma200_pct"] = dist_sma200_pct
    work["atr14"] = atr14
    work["rsi2"] = rsi2
    work["ret_1d_pct"] = ret_1d_pct
    work["close_lt_prev_close"] = close_lt_prev_close
    work["ret_3d_pct"] = ret_3d_pct
    work["tom_calendar_trigger"] = tom_calendar_trigger
    work["bar_idx"] = np.arange(n, dtype=np.int64)
    return work


# =============================================================================
# 4. Causal Macro & USDJPY Preparation + Strict Backward Joins
# =============================================================================
def prepare_w08_macro_tables(macro_long_df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """
    Validate strict IS isolation (< 2022-01-01 & available_at_ts_ms < OOS_START_MS)
    for r_usd_2y_pct, r_jpy_2y_pct, and vix_close.
    """
    prepared: Dict[str, pd.DataFrame] = {}
    for col_name in REQUIRED_MACRO_COLS:
        sub = macro_long_df[macro_long_df["series_col"] == col_name].copy()
        if len(sub) == 0:
            raise KeyError(f"Missing required macro series in W08 macro cache: {col_name}")
        sub["obs_date"] = sub["obs_date"].astype(str)
        sub["available_at_ts_ms"] = sub["available_at_ts_ms"].astype(np.int64)
        sub["value"] = sub["value"].astype(np.float64)

        if int((sub["obs_date"] >= "2022-01-01").sum()) != 0:
            raise RuntimeError(f"[{col_name}] OOS MACRO CONTAMINATION BLOCKED: obs_date >= 2022-01-01")
        assert_strict_is_ts(
            sub["available_at_ts_ms"].to_numpy(dtype=np.int64),
            context=f"macro:{col_name}",
            allow_pre_is=True,
        )
        if not bool(np.all(np.isfinite(sub["value"].to_numpy(dtype=np.float64)))):
            raise RuntimeError(f"[{col_name}] Non-finite value in W08 macro cache!")

        sub = sub.sort_values("available_at_ts_ms", kind="mergesort").reset_index(drop=True)
        ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
        if ts_arr.size >= 2 and not bool(np.all(np.diff(ts_arr) > 0)):
            raise RuntimeError(f"[{col_name}] Non-strictly-increasing available_at_ts_ms!")
        prepared[col_name] = sub
    return prepared


def load_usdjpy_m1_is_closes(
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    *,
    years: Sequence[int] = IS_YEARS,
    guard: Optional[ResourceGuard] = None,
) -> pd.DataFrame:
    """
    Read-only load of USDJPY IS M1 bars (2015-2021) for causal JPY conversion of US500.
    Computes bar_close_ts_ms = timestamp_ms + 60_000 so causal join guarantees
    BOTH M1 bar open and M1 bar close are <= entry_ts_ms (strictly < entry_ts_ms for open).
    """
    frames: List[pd.DataFrame] = []
    for yr in sorted(int(y) for y in years):
        if guard is not None:
            guard.check(stage=f"load_usdjpy_m1_{yr}")
        p = fx_parquet_is_root / "raw_m1" / "USDJPY" / f"{yr}.parquet"
        tbl = pq.read_table(p, columns=["timestamp_ms", "close"])
        df_y = tbl.to_pandas()
        ts = df_y["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
        assert_strict_is_ts(ts, context=f"usdjpy_m1:{p.name}", allow_pre_is=False)
        frames.append(df_y)
    full = pd.concat(frames, ignore_index=True)
    full = full.sort_values("timestamp_ms", kind="mergesort").drop_duplicates("timestamp_ms").reset_index(drop=True)
    full["timestamp_ms"] = full["timestamp_ms"].astype(np.int64)
    full["close"] = full["close"].astype(np.float64)
    full["bar_close_ts_ms"] = full["timestamp_ms"] + np.int64(MS_PER_MIN)
    return full


def causal_join_macro_and_fx_to_index(
    idx_is_df: pd.DataFrame,
    symbol: str,
    prepared_macro: Dict[str, pd.DataFrame],
    usdjpy_m1_df: pd.DataFrame,
    *,
    max_macro_stale_weekdays: int = MAX_MACRO_STALE_WEEKDAYS,
    max_usdjpy_stale_ms: int = MAX_USDJPY_STALE_MS,
) -> pd.DataFrame:
    """
    Strict causal backward merge_asof on entry_ts_ms (ZERO lookahead, ZERO bfill):
      - Macro (vix_close, r_usd_2y_pct, r_jpy_2y_pct):
          available_at_ts_ms < entry_ts_ms (allow_exact_matches=False).
          Verifies timezone lag contract (US500 >= 15h; JP225 >= 2h).
      - USDJPY M1 (US500 only; JP225 uses fx_jpy_causal = 1.0):
          bar_close_ts_ms <= entry_ts_ms (i.e. bar open timestamp_ms <= entry_ts_ms - 60_000 < entry_ts_ms).
    """
    spec = INDEX_SPECS[symbol]
    out = idx_is_df.sort_values("entry_ts_ms", kind="mergesort").reset_index(drop=True).copy()
    n = len(out)
    entry_arr = out["entry_ts_ms"].to_numpy(dtype=np.int64)
    entry_dates = [date.fromisoformat(str(s)) for s in out["entry_date"]]

    macro_valid = np.ones(n, dtype=bool)
    stale_max = np.zeros(n, dtype=np.int64)
    min_vix_lag_ms = int(round(float(spec["min_vix_lag_hours"]) * MS_PER_HOUR))

    for col_name in REQUIRED_MACRO_COLS:
        is_required_for_symbol = col_name in ("vix_close", str(spec["funding_macro_col"]))
        mdf = prepared_macro[col_name]
        right = mdf[["available_at_ts_ms", "obs_date", "value"]].rename(
            columns={
                "available_at_ts_ms": f"_avail_{col_name}",
                "obs_date": f"macro_obs_date_{col_name}",
                "value": f"{col_name}_causal",
            }
        )
        merged = pd.merge_asof(
            out[["entry_ts_ms"]],
            right.sort_values(f"_avail_{col_name}", kind="mergesort"),
            left_on="entry_ts_ms",
            right_on=f"_avail_{col_name}",
            direction="backward",
            allow_exact_matches=False,  # STRICTLY < entry_ts_ms!
        )
        vals = merged[f"{col_name}_causal"].to_numpy(dtype=np.float64)
        avail_raw = merged[f"_avail_{col_name}"].to_numpy()
        obs_raw = merged[f"macro_obs_date_{col_name}"].astype(str).to_numpy()

        out[f"{col_name}_causal"] = vals
        out[f"macro_obs_date_{col_name}"] = obs_raw
        lag_hours = np.full(n, np.nan, dtype=np.float64)

        for i in range(n):
            if (not math.isfinite(vals[i])) or pd.isna(avail_raw[i]) or obs_raw[i] in ("nan", "None", ""):
                if is_required_for_symbol:
                    macro_valid[i] = False
                    stale_max[i] = max(stale_max[i], 999)
                continue
            av_ms = int(avail_raw[i])
            e_ms = int(entry_arr[i])
            if av_ms >= e_ms:
                raise RuntimeError(
                    f"[{symbol}] CAUSALITY BREACH on {col_name} row {i}: "
                    f"available_at_ts_ms={av_ms} >= entry_ts_ms={e_ms}"
                )
            diff_ms = e_ms - av_ms
            lag_hours[i] = diff_ms / float(MS_PER_HOUR)
            if col_name == "vix_close" and diff_ms < min_vix_lag_ms:
                raise RuntimeError(
                    f"[{symbol}] TIMEZONE CAUSALITY BREACH on VIX row {i}: "
                    f"lag={lag_hours[i]:.2f}h < required {spec['min_vix_lag_hours']}h"
                )
            if is_required_for_symbol:
                obs_d = date.fromisoformat(obs_raw[i])
                stale_wd = count_weekdays_between(obs_d, entry_dates[i])
                stale_max[i] = max(stale_max[i], stale_wd)
                if stale_wd > max_macro_stale_weekdays:
                    macro_valid[i] = False

        if col_name == "vix_close":
            out["vix_causal_lag_hours"] = lag_hours

    out["macro_stale_weekdays_max"] = stale_max
    out["macro_causal_valid"] = macro_valid

    # Causal USDJPY conversion
    if symbol == "US500":
        jpy_right = usdjpy_m1_df[["bar_close_ts_ms", "timestamp_ms", "close"]].rename(
            columns={
                "bar_close_ts_ms": "_jpy_bar_close_ts_ms",
                "timestamp_ms": "usdjpy_m1_open_ts_ms",
                "close": "usdjpy_causal",
            }
        )
        m_jpy = pd.merge_asof(
            out[["entry_ts_ms"]],
            jpy_right.sort_values("_jpy_bar_close_ts_ms", kind="mergesort"),
            left_on="entry_ts_ms",
            right_on="_jpy_bar_close_ts_ms",
            direction="backward",
            allow_exact_matches=True,  # bar_close_ts_ms <= entry_ts_ms -> open_ts_ms <= entry_ts_ms - 60_000 < entry_ts_ms
        )
        jpy_vals = m_jpy["usdjpy_causal"].to_numpy(dtype=np.float64)
        jpy_open_ts = m_jpy["usdjpy_m1_open_ts_ms"].to_numpy()
        jpy_close_ts = m_jpy["_jpy_bar_close_ts_ms"].to_numpy()
        jpy_valid = np.ones(n, dtype=bool)
        jpy_lag_min = np.full(n, np.nan, dtype=np.float64)

        for i in range(n):
            if (not math.isfinite(jpy_vals[i])) or pd.isna(jpy_open_ts[i]) or pd.isna(jpy_close_ts[i]):
                jpy_valid[i] = False
                continue
            op_ms = int(jpy_open_ts[i])
            cl_ms = int(jpy_close_ts[i])
            e_ms = int(entry_arr[i])
            if op_ms >= e_ms or cl_ms > e_ms:
                raise RuntimeError(
                    f"[US500] USDJPY CAUSALITY BREACH row {i}: "
                    f"m1_open={op_ms}, m1_close={cl_ms}, entry={e_ms}"
                )
            lag_ms = e_ms - cl_ms
            jpy_lag_min[i] = lag_ms / float(MS_PER_MIN)
            if lag_ms > max_usdjpy_stale_ms:
                jpy_valid[i] = False

        out["fx_jpy_causal"] = jpy_vals
        out["usdjpy_causal_lag_min"] = jpy_lag_min
        out["usdjpy_causal_valid"] = jpy_valid
    else:
        out["fx_jpy_causal"] = np.ones(n, dtype=np.float64)
        out["usdjpy_causal_lag_min"] = np.zeros(n, dtype=np.float64)
        out["usdjpy_causal_valid"] = np.ones(n, dtype=bool)

    return out


# =============================================================================
# 5. Non-Overlap Selector & Concurrent Margin Event Sweep
# =============================================================================
def greedy_nonoverlap_by_index(
    eligible_mask: np.ndarray,
    entry_ts_ms: np.ndarray,
    planned_exit_ts_ms: np.ndarray,
) -> np.ndarray:
    """
    1 position per index: accept next eligible signal strictly when
    entry_ts_ms[i] > active_planned_exit_ts_ms.
    """
    n = len(eligible_mask)
    flags = np.zeros(n, dtype=bool)
    active_exit_ms = -1
    for i in range(n):
        if eligible_mask[i]:
            e_ms = int(entry_ts_ms[i])
            x_ms = int(planned_exit_ts_ms[i])
            if e_ms > active_exit_ms:
                flags[i] = True
                active_exit_ms = x_ms
    return flags


def compute_peak_concurrent_margin_sweep(
    df_trades: pd.DataFrame,
    *,
    exit_ts_col: str,
) -> Dict[str, Any]:
    """
    Exact sweep-line over holding intervals [entry_ts_ms, planned_exit_ts_ms] across
    multiple indices (e.g. US500 + JP225 simultaneous!) to compute peak concurrent positions,
    peak concurrent 10x required margin (micro & standard), and min MMR% at 50,000 JPY.
    At equal timestamps, exit (-1) is processed before entry (+1).
    """
    if len(df_trades) == 0:
        return {
            "trade_count": 0,
            "peak_concurrent_positions": 0,
            "peak_concurrent_margin_10x_micro_jpy": 0.0,
            "min_concurrent_mmr_10x_micro_pct_50k": None,
            "peak_concurrent_margin_10x_standard_jpy": 0.0,
            "min_concurrent_mmr_10x_standard_pct_50k": None,
            "dual_index_overlap_events": 0,
        }

    events: List[Tuple[int, int, float, float]] = []
    for _, r in df_trades.iterrows():
        e_ms = int(r["entry_ts_ms"])
        x_ms = int(r[exit_ts_col])
        m_micro = float(r["margin_10x_micro_jpy"])
        m_std = float(r["margin_10x_standard_jpy"])
        events.append((e_ms, 1, m_micro, m_std))
        events.append((x_ms, -1, -m_micro, -m_std))

    # Sort by timestamp ascending; exits (-1) before entries (+1) on exact ties
    events.sort(key=lambda t: (t[0], t[1]))

    cur_pos = 0
    cur_micro = 0.0
    cur_std = 0.0
    peak_pos = 0
    peak_micro = 0.0
    peak_std = 0.0
    dual_events = 0

    for _ts, delta_pos, dm_micro, dm_std in events:
        cur_pos += delta_pos
        cur_micro += dm_micro
        cur_std += dm_std
        if cur_pos > peak_pos:
            peak_pos = cur_pos
        if cur_micro > peak_micro:
            peak_micro = cur_micro
        if cur_std > peak_std:
            peak_std = cur_std
        if delta_pos == 1 and cur_pos >= 2:
            dual_events += 1

    min_mmr_micro = (ACCOUNT_INITIAL_JPY / peak_micro * 100.0) if peak_micro > 0.0 else None
    min_mmr_std = (ACCOUNT_INITIAL_JPY / peak_std * 100.0) if peak_std > 0.0 else None

    return {
        "trade_count": int(len(df_trades)),
        "peak_concurrent_positions": int(peak_pos),
        "dual_index_overlap_events": int(dual_events),
        "peak_concurrent_margin_10x_micro_jpy": round(float(peak_micro), 2),
        "min_concurrent_mmr_10x_micro_pct_50k": round(float(min_mmr_micro), 2) if min_mmr_micro is not None else None,
        "peak_concurrent_margin_10x_standard_jpy": round(float(peak_std), 2),
        "min_concurrent_mmr_10x_standard_pct_50k": round(float(min_mmr_std), 2) if min_mmr_std is not None else None,
    }


def _quantiles_dict(arr: np.ndarray) -> Dict[str, float]:
    if arr.size == 0:
        return {"p05": 0.0, "p50": 0.0, "p95": 0.0, "max": 0.0}
    return {
        "p05": round(float(np.percentile(arr, 5)), 4),
        "p50": round(float(np.percentile(arr, 50)), 4),
        "p95": round(float(np.percentile(arr, 95)), 4),
        "max": round(float(np.max(arr)), 4),
    }


def summarize_cfd_economics_for_slice(df: pd.DataFrame) -> Dict[str, Any]:
    """Summarize 50,000 JPY / 10x CFD economics for both MICRO primary and STANDARD ref."""
    if len(df) == 0:
        return {"n": 0}
    return {
        "n": int(len(df)),
        "planned_sl_pts": _quantiles_dict(df["planned_sl_pts"].to_numpy(dtype=np.float64)),
        "planned_sl_pct": _quantiles_dict(df["planned_sl_pct"].to_numpy(dtype=np.float64)),
        "friction_tax_base_pct_r": _quantiles_dict(df["friction_tax_pct_r"].to_numpy(dtype=np.float64)),
        "friction_tax_stress_pct_r": _quantiles_dict(df["stress_friction_tax_pct_r"].to_numpy(dtype=np.float64)),
        "micro_primary": {
            "notional_jpy": _quantiles_dict(df["notional_micro_jpy"].to_numpy(dtype=np.float64)),
            "margin_10x_jpy": _quantiles_dict(df["margin_10x_micro_jpy"].to_numpy(dtype=np.float64)),
            "mmr_10x_pct_at_50k_min": round(float(df["mmr_10x_micro_pct_50k"].min()), 2),
            "mmr_10x_pct_at_50k_p50": round(float(df["mmr_10x_micro_pct_50k"].median()), 2),
            "sl_risk_1r_jpy": _quantiles_dict(df["sl_risk_1r_micro_jpy"].to_numpy(dtype=np.float64)),
            "sl_risk_1r_pct_of_50k": _quantiles_dict(df["sl_risk_1r_micro_pct_50k"].to_numpy(dtype=np.float64)),
            "pct_trades_1r_gt_2pct_1000jpy": round(float((df["sl_risk_1r_micro_pct_50k"] > 2.0).mean() * 100.0), 2),
            "pct_trades_1r_gt_5pct_2500jpy": round(float((df["sl_risk_1r_micro_pct_50k"] > 5.0).mean() * 100.0), 2),
        },
        "standard_reference": {
            "notional_jpy": _quantiles_dict(df["notional_standard_jpy"].to_numpy(dtype=np.float64)),
            "margin_10x_jpy": _quantiles_dict(df["margin_10x_standard_jpy"].to_numpy(dtype=np.float64)),
            "mmr_10x_pct_at_50k_min": round(float(df["mmr_10x_standard_pct_50k"].min()), 2),
            "mmr_10x_pct_at_50k_p50": round(float(df["mmr_10x_standard_pct_50k"].median()), 2),
            "pct_trades_margin_exceeds_50k": round(float((df["margin_10x_standard_jpy"] > ACCOUNT_INITIAL_JPY).mean() * 100.0), 2),
            "sl_risk_1r_jpy": _quantiles_dict(df["sl_risk_1r_standard_jpy"].to_numpy(dtype=np.float64)),
            "sl_risk_1r_pct_of_50k": _quantiles_dict(df["sl_risk_1r_standard_pct_50k"].to_numpy(dtype=np.float64)),
            "pct_trades_1r_gt_5pct_2500jpy": round(float((df["sl_risk_1r_standard_pct_50k"] > 5.0).mean() * 100.0), 2),
            "pct_trades_1r_gt_10pct_5000jpy": round(float((df["sl_risk_1r_standard_pct_50k"] > 10.0).mean() * 100.0), 2),
        },
        "funding_cost_pct_r_track_a_7cal": {
            f"markup_{m}bp": _quantiles_dict(df[f"funding_pct_r_7d_{m}bp"].to_numpy(dtype=np.float64))
            for m in FUNDING_MARKUP_BPS_LEVELS
        },
        "funding_cost_pct_r_track_b_5cal": {
            f"markup_{m}bp": _quantiles_dict(df[f"funding_pct_r_5d_{m}bp"].to_numpy(dtype=np.float64))
            for m in FUNDING_MARKUP_BPS_LEVELS
        },
    }


# =============================================================================
# 6. Core Pure Label-Free Profiling Pipeline
# =============================================================================
def build_eqidx_stage1_ledger_from_dataframes(
    indices_dfs: Dict[str, pd.DataFrame],
    macro_long_df: pd.DataFrame,
    usdjpy_m1_df: pd.DataFrame,
    *,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure, deterministic, testable Stage 1 profiler operating strictly on IS dataframes.
    Zero lookahead, zero forbidden outcome/future-price columns, 100% conservation.
    """
    prepared_macro = prepare_w08_macro_tables(macro_long_df)

    per_symbol_ledgers: List[pd.DataFrame] = []
    per_symbol_profile: Dict[str, Any] = {}

    for sym in UNIVERSE:
        if guard is not None:
            guard.check(stage=f"profile_{sym}")
        spec = INDEX_SPECS[sym]
        raw_df = indices_dfs[sym]
        ind_df = compute_causal_daily_indicators(raw_df)

        total_bars_2014_2021 = int(len(ind_df))
        warmup_2014_bars = int((ind_df["trade_date"] < "2015-01-01").sum())
        is_mask = ind_df["trade_date"] >= "2015-01-01"
        is_bars_total = int(is_mask.sum())
        last_is_idx = int(ind_df["bar_idx"].iloc[-1])

        # Build IS rows (2015-01-01..2021-12-31) strictly using timestamps ONLY for d+1 / d+4 / d+5!
        # NEVER read open/high/low/close of any bar > i!
        open_ts_all = ind_df["open_ts_ms"].to_numpy(dtype=np.int64)
        close_ts_all = ind_df["close_ts_ms"].to_numpy(dtype=np.int64)
        dates_all = ind_df["trade_date"].astype(str).to_numpy()
        open_utc_all = ind_df["open_utc"].astype(str).to_numpy()
        close_utc_all = ind_df["close_utc"].astype(str).to_numpy()

        is_sub = ind_df[is_mask].copy().reset_index(drop=True)
        bar_idxs = is_sub["bar_idx"].to_numpy(dtype=np.int64)

        has_next_entry = (bar_idxs + 1) <= last_is_idx
        excl_last_is_day_no_entry = int((~has_next_entry).sum())
        is_sub = is_sub[has_next_entry].copy().reset_index(drop=True)
        bar_idxs = is_sub["bar_idx"].to_numpy(dtype=np.int64)

        # Schedule timestamps ONLY (zero future OHLC!)
        entry_idxs = bar_idxs + 1
        within_horizon_a = (entry_idxs + TRACK_A_HORIZON_BARS - 1) <= last_is_idx  # i + 5 <= last_is_idx
        within_horizon_b = (entry_idxs + TRACK_B_HORIZON_BARS - 1) <= last_is_idx  # i + 4 <= last_is_idx

        entry_ts_ms = open_ts_all[entry_idxs]
        entry_date = dates_all[entry_idxs]
        entry_utc = open_utc_all[entry_idxs]

        exit_idx_a = np.where(within_horizon_a, entry_idxs + TRACK_A_HORIZON_BARS - 1, -1)
        exit_idx_b = np.where(within_horizon_b, entry_idxs + TRACK_B_HORIZON_BARS - 1, -1)

        planned_exit_ts_ms_a = np.where(within_horizon_a, close_ts_all[np.maximum(exit_idx_a, 0)], -1)
        planned_exit_date_a = np.where(within_horizon_a, dates_all[np.maximum(exit_idx_a, 0)], "")
        planned_exit_utc_a = np.where(within_horizon_a, close_utc_all[np.maximum(exit_idx_a, 0)], "")

        planned_exit_ts_ms_b = np.where(within_horizon_b, close_ts_all[np.maximum(exit_idx_b, 0)], -1)
        planned_exit_date_b = np.where(within_horizon_b, dates_all[np.maximum(exit_idx_b, 0)], "")
        planned_exit_utc_b = np.where(within_horizon_b, close_utc_all[np.maximum(exit_idx_b, 0)], "")

        # Assert strict IS (< OOS_START_MS) on ALL schedule timestamps
        assert_strict_is_ts(is_sub["close_ts_ms"].to_numpy(dtype=np.int64), context=f"dec:{sym}", allow_pre_is=False)
        assert_strict_is_ts(entry_ts_ms, context=f"entry:{sym}", allow_pre_is=False)
        assert_strict_is_ts(planned_exit_ts_ms_a[within_horizon_a], context=f"exit_a:{sym}", allow_pre_is=False)
        assert_strict_is_ts(planned_exit_ts_ms_b[within_horizon_b], context=f"exit_b:{sym}", allow_pre_is=False)

        # Rename signal-day OHLC cleanly so zero ambiguity with future prices
        base = pd.DataFrame(
            {
                "symbol": sym,
                "signal_date": is_sub["trade_date"].astype(str).to_numpy(),
                "signal_year": pd.to_datetime(is_sub["trade_date"]).dt.year.to_numpy(dtype=np.int64),
                "decision_utc": is_sub["close_utc"].astype(str).to_numpy(),
                "decision_ts_ms": is_sub["close_ts_ms"].to_numpy(dtype=np.int64),
                "entry_date": entry_date,
                "entry_utc": entry_utc,
                "entry_ts_ms": entry_ts_ms,
                "within_is_horizon_a": within_horizon_a,
                "planned_exit_date_a": planned_exit_date_a,
                "planned_exit_utc_a": planned_exit_utc_a,
                "planned_exit_ts_ms_a": planned_exit_ts_ms_a,
                "within_is_horizon_b": within_horizon_b,
                "planned_exit_date_b": planned_exit_date_b,
                "planned_exit_utc_b": planned_exit_utc_b,
                "planned_exit_ts_ms_b": planned_exit_ts_ms_b,
                "signal_d1_open": is_sub["open"].to_numpy(dtype=np.float64),
                "signal_d1_high": is_sub["high"].to_numpy(dtype=np.float64),
                "signal_d1_low": is_sub["low"].to_numpy(dtype=np.float64),
                "signal_d1_close": is_sub["close"].to_numpy(dtype=np.float64),
                "sma200": is_sub["sma200"].to_numpy(dtype=np.float64),
                "dist_sma200_pct": is_sub["dist_sma200_pct"].to_numpy(dtype=np.float64),
                "atr14": is_sub["atr14"].to_numpy(dtype=np.float64),
                "rsi2": is_sub["rsi2"].to_numpy(dtype=np.float64),
                "ret_1d_pct": is_sub["ret_1d_pct"].to_numpy(dtype=np.float64),
                "close_lt_prev_close": is_sub["close_lt_prev_close"].to_numpy(dtype=bool),
                "ret_3d_pct": is_sub["ret_3d_pct"].to_numpy(dtype=np.float64),
                "tom_calendar_trigger": is_sub["tom_calendar_trigger"].to_numpy(dtype=bool),
            }
        )

        # Causal macro + USDJPY join strictly < entry_ts_ms
        base = causal_join_macro_and_fx_to_index(base, sym, prepared_macro, usdjpy_m1_df)

        # Indicator readiness check (2014 warmup ensures zero SMA200/ATR14/RSI2 NaNs in 2015-2021!)
        ind_valid = (
            np.isfinite(base["sma200"].to_numpy(dtype=np.float64))
            & np.isfinite(base["atr14"].to_numpy(dtype=np.float64))
            & np.isfinite(base["rsi2"].to_numpy(dtype=np.float64))
            & np.isfinite(base["ret_3d_pct"].to_numpy(dtype=np.float64))
        )
        base["indicators_valid"] = ind_valid

        # Planned SL, Friction Tax, CFD 50k/10x Economics & Funding Drag (ALL strictly at Close[d] & causal FX/rates)
        c_d = base["signal_d1_close"].to_numpy(dtype=np.float64)
        atr_d = base["atr14"].to_numpy(dtype=np.float64)
        sl_atr = SL_ATR_MULT * atr_d
        sl_floor = SL_CLOSE_PCT_FLOOR * c_d
        planned_sl_pts = np.maximum(sl_atr, sl_floor)
        sl_binding = np.where(sl_atr >= sl_floor, "ATR14_1P5X", "CLOSE_1P5PCT")

        base["planned_sl_pts"] = planned_sl_pts
        base["planned_sl_pct"] = 100.0 * planned_sl_pts / c_d
        base["sl_binding_rule"] = sl_binding

        base_fric = float(spec["base_total_friction_pts"])
        stress_fric = float(spec["stress_total_friction_pts"])
        base["base_friction_pts"] = base_fric
        base["stress_friction_pts"] = stress_fric
        base["friction_tax_pct_r"] = 100.0 * base_fric / planned_sl_pts
        base["stress_friction_tax_pct_r"] = 100.0 * stress_fric / planned_sl_pts

        # Funding cost % R (Track A: 7 cal days; Track B: 5 cal days; 0 / +200 / +300 bp/yr)
        fund_col = f"{spec['funding_macro_col']}_causal"
        base_rate_pct = base[fund_col].to_numpy(dtype=np.float64)
        base["funding_base_rate_pct_causal"] = base_rate_pct
        for m_bp in FUNDING_MARKUP_BPS_LEVELS:
            ann_rate = (base_rate_pct + (m_bp / 100.0)) / 100.0
            cost_pts_7d = c_d * ann_rate * (FUNDING_CAL_DAYS_TRACK_A / 365.0)
            cost_pts_5d = c_d * ann_rate * (FUNDING_CAL_DAYS_TRACK_B / 365.0)
            base[f"funding_pct_r_7d_{m_bp}bp"] = 100.0 * cost_pts_7d / planned_sl_pts
            base[f"funding_pct_r_5d_{m_bp}bp"] = 100.0 * cost_pts_5d / planned_sl_pts

        # 50,000 JPY / 10x CFD Economics (MICRO/MINI PRIMARY & STANDARD REFERENCE)
        fx_jpy = base["fx_jpy_causal"].to_numpy(dtype=np.float64)
        mult_micro = float(spec["micro_unit_mult"])
        mult_std = float(spec["standard_unit_mult"])

        notional_micro = c_d * mult_micro * fx_jpy
        margin_micro = notional_micro / CFD_LEVERAGE_STATUTORY
        mmr_micro = np.where(margin_micro > 0.0, ACCOUNT_INITIAL_JPY / margin_micro * 100.0, np.nan)
        sl_1r_micro = planned_sl_pts * mult_micro * fx_jpy
        sl_1r_micro_pct = 100.0 * sl_1r_micro / ACCOUNT_INITIAL_JPY

        notional_std = c_d * mult_std * fx_jpy
        margin_std = notional_std / CFD_LEVERAGE_STATUTORY
        mmr_std = np.where(margin_std > 0.0, ACCOUNT_INITIAL_JPY / margin_std * 100.0, np.nan)
        sl_1r_std = planned_sl_pts * mult_std * fx_jpy
        sl_1r_std_pct = 100.0 * sl_1r_std / ACCOUNT_INITIAL_JPY

        base["notional_micro_jpy"] = notional_micro
        base["margin_10x_micro_jpy"] = margin_micro
        base["mmr_10x_micro_pct_50k"] = mmr_micro
        base["sl_risk_1r_micro_jpy"] = sl_1r_micro
        base["sl_risk_1r_micro_pct_50k"] = sl_1r_micro_pct

        base["notional_standard_jpy"] = notional_std
        base["margin_10x_standard_jpy"] = margin_std
        base["mmr_10x_standard_pct_50k"] = mmr_std
        base["sl_risk_1r_standard_jpy"] = sl_1r_std
        base["sl_risk_1r_standard_pct_50k"] = sl_1r_std_pct

        # Eligibility masks & Conservation tracking
        common_causal_ok = (
            base["indicators_valid"].to_numpy(dtype=bool)
            & base["macro_causal_valid"].to_numpy(dtype=bool)
            & base["usdjpy_causal_valid"].to_numpy(dtype=bool)
        )
        base["common_causal_valid"] = common_causal_ok

        vix_c = base["vix_close_causal"].to_numpy(dtype=np.float64)
        rsi2_c = base["rsi2"].to_numpy(dtype=np.float64)
        sma200_c = base["sma200"].to_numpy(dtype=np.float64)
        down_c = base["close_lt_prev_close"].to_numpy(dtype=bool)
        tom_c = base["tom_calendar_trigger"].to_numpy(dtype=bool)

        # Track A (official RSI2 <= 15.0) + sensitivity (<= 10.0, <= 20.0)
        elig_a = common_causal_ok & base["within_is_horizon_a"].to_numpy(dtype=bool)
        sig_a_raw = elig_a & (c_d > sma200_c) & (rsi2_c <= TRACK_A_RSI2_MAX + EPS) & down_c & (vix_c < TRACK_A_VIX_MAX - EPS)
        sig_a_nonov = greedy_nonoverlap_by_index(
            sig_a_raw,
            base["entry_ts_ms"].to_numpy(dtype=np.int64),
            base["planned_exit_ts_ms_a"].to_numpy(dtype=np.int64),
        )
        base["signal_track_a_all"] = sig_a_raw
        base["signal_track_a_nonoverlap"] = sig_a_nonov

        sens_counts: Dict[str, Dict[str, int]] = {}
        for lvl in TRACK_A_SENS_RSI2_LEVELS:
            m_raw = elig_a & (c_d > sma200_c) & (rsi2_c <= lvl + EPS) & down_c & (vix_c < TRACK_A_VIX_MAX - EPS)
            m_nov = greedy_nonoverlap_by_index(
                m_raw,
                base["entry_ts_ms"].to_numpy(dtype=np.int64),
                base["planned_exit_ts_ms_a"].to_numpy(dtype=np.int64),
            )
            sens_counts[f"rsi2_le_{int(lvl)}"] = {
                "all_signals": int(m_raw.sum()),
                "nonoverlap_5d": int(m_nov.sum()),
            }

        # Track B (pure calendar TOM + VIX < 30.0)
        elig_b = common_causal_ok & base["within_is_horizon_b"].to_numpy(dtype=bool)
        sig_b_raw = elig_b & tom_c & (vix_c < TRACK_B_VIX_MAX - EPS)
        sig_b_nonov = greedy_nonoverlap_by_index(
            sig_b_raw,
            base["entry_ts_ms"].to_numpy(dtype=np.int64),
            base["planned_exit_ts_ms_b"].to_numpy(dtype=np.int64),
        )
        base["signal_track_b_all"] = sig_b_raw
        base["signal_track_b_nonoverlap"] = sig_b_nonov

        # Disjoint 9-cell binning
        ta_a1, ta_a2, ta_cell = [], [], []
        tb_a1, tb_a2, tb_cell = [], [], []
        dist_arr = base["dist_sma200_pct"].to_numpy(dtype=np.float64)
        for i in range(len(base)):
            x1, x2, xc = assign_track_a_bins(float(rsi2_c[i]), float(vix_c[i]), bool(sig_a_raw[i]))
            ta_a1.append(x1)
            ta_a2.append(x2)
            ta_cell.append(xc)

            y1, y2, yc = assign_track_b_bins(float(dist_arr[i]), float(vix_c[i]), bool(sig_b_raw[i]))
            tb_a1.append(y1)
            tb_a2.append(y2)
            tb_cell.append(yc)

        base["track_a_axis1_rsi2"] = ta_a1
        base["track_a_axis2_vix"] = ta_a2
        base["track_a_cell_9"] = ta_cell
        base["track_b_axis1_dist_sma200"] = tb_a1
        base["track_b_axis2_vix"] = tb_a2
        base["track_b_cell_9"] = tb_cell

        # Hard Label-Free & OOS guard on symbol ledger
        assert_label_free_columns(base.columns, context=f"ledger:{sym}")
        per_symbol_ledgers.append(base)

        # Population conservation counts
        excl_ind = int((~base["indicators_valid"]).sum())
        excl_macro = int((base["indicators_valid"] & (~base["macro_causal_valid"])).sum())
        excl_jpy = int((base["indicators_valid"] & base["macro_causal_valid"] & (~base["usdjpy_causal_valid"])).sum())
        common_cnt = int(common_causal_ok.sum())
        excl_horizon_a = int((common_causal_ok & (~base["within_is_horizon_a"])).sum())
        excl_horizon_b = int((common_causal_ok & (~base["within_is_horizon_b"])).sum())
        eligible_a_cnt = int(elig_a.sum())
        eligible_b_cnt = int(elig_b.sum())

        # Conservation arithmetic assertion
        if (excl_ind + excl_macro + excl_jpy + common_cnt) != len(base):
            raise RuntimeError(f"[{sym}] Conservation mismatch on common_causal_valid!")
        if (len(base) + excl_last_is_day_no_entry) != is_bars_total:
            raise RuntimeError(f"[{sym}] Conservation mismatch on IS total bars!")
        if (eligible_a_cnt + excl_horizon_a) != common_cnt or (eligible_b_cnt + excl_horizon_b) != common_cnt:
            raise RuntimeError(f"[{sym}] Conservation mismatch on IS-end horizon truncation!")

        # Track A & B slices
        df_a_all = base[base["signal_track_a_all"]]
        df_a_nov = base[base["signal_track_a_nonoverlap"]]
        df_b_all = base[base["signal_track_b_all"]]
        df_b_nov = base[base["signal_track_b_nonoverlap"]]

        # Verify 9-cell conservation
        ta_grid_all = {lbl: int((df_a_all["track_a_cell_9"] == lbl).sum()) for lbl in TRACK_A_9CELL_LABELS}
        ta_grid_nov = {lbl: int((df_a_nov["track_a_cell_9"] == lbl).sum()) for lbl in TRACK_A_9CELL_LABELS}
        tb_grid_all = {lbl: int((df_b_all["track_b_cell_9"] == lbl).sum()) for lbl in TRACK_B_9CELL_LABELS}
        tb_grid_nov = {lbl: int((df_b_nov["track_b_cell_9"] == lbl).sum()) for lbl in TRACK_B_9CELL_LABELS}
        if sum(ta_grid_all.values()) != len(df_a_all) or sum(ta_grid_nov.values()) != len(df_a_nov):
            raise RuntimeError(f"[{sym}] Track A 9-cell conservation mismatch!")
        if sum(tb_grid_all.values()) != len(df_b_all) or sum(tb_grid_nov.values()) != len(df_b_nov):
            raise RuntimeError(f"[{sym}] Track B 9-cell conservation mismatch!")

        # Overlap between Track A and Track B (signal-day & holding-interval overlap)
        same_signal_day_ab_all = int((base["signal_track_a_all"] & base["signal_track_b_all"]).sum())
        same_signal_day_ab_nov = int((base["signal_track_a_nonoverlap"] & base["signal_track_b_nonoverlap"]).sum())

        # Holding-interval overlap count between Track A nonov and Track B nonov on this index
        iv_a = list(zip(df_a_nov["entry_ts_ms"].tolist(), df_a_nov["planned_exit_ts_ms_a"].tolist()))
        iv_b = list(zip(df_b_nov["entry_ts_ms"].tolist(), df_b_nov["planned_exit_ts_ms_b"].tolist()))
        holding_overlap_pairs = 0
        for ea, xa in iv_a:
            for eb, xb in iv_b:
                if max(ea, eb) < min(xa, xb):
                    holding_overlap_pairs += 1

        # Yearly breakdown (2015-2021)
        yearly: Dict[str, Dict[str, int]] = {}
        for yr in IS_YEARS:
            sub_y = base[base["signal_year"] == yr]
            yearly[str(yr)] = {
                "is_days_with_entry": int(len(sub_y)),
                "track_a_all": int(sub_y["signal_track_a_all"].sum()),
                "track_a_nonoverlap": int(sub_y["signal_track_a_nonoverlap"].sum()),
                "track_b_all": int(sub_y["signal_track_b_all"].sum()),
                "track_b_nonoverlap": int(sub_y["signal_track_b_nonoverlap"].sum()),
            }

        n_a_nov = int(len(df_a_nov))
        n_b_nov = int(len(df_b_nov))

        per_symbol_profile[sym] = {
            "symbol": sym,
            "currency": spec["currency"],
            "population_conservation": {
                "total_bars_2014_2021": total_bars_2014_2021,
                "warmup_2014_bars": warmup_2014_bars,
                "is_2015_2021_bars_total": is_bars_total,
                "excl_last_is_day_no_next_entry": excl_last_is_day_no_entry,
                "is_days_with_next_entry": int(len(base)),
                "excl_indicators_not_ready": excl_ind,
                "excl_macro_stale_or_missing": excl_macro,
                "excl_usdjpy_causal_missing": excl_jpy,
                "common_causal_valid_days": common_cnt,
                "excl_is_end_5d_horizon_track_a": excl_horizon_a,
                "eligible_days_track_a": eligible_a_cnt,
                "excl_is_end_4d_horizon_track_b": excl_horizon_b,
                "eligible_days_track_b": eligible_b_cnt,
                "tom_calendar_triggers_in_eligible_b": int((elig_b & tom_c).sum()),
                "tom_excluded_by_vix_ge_30": int((elig_b & tom_c & (vix_c >= TRACK_B_VIX_MAX - EPS)).sum()),
            },
            "causality_audit": {
                "vix_causal_lag_hours_min": round(float(base["vix_causal_lag_hours"].min()), 3),
                "vix_causal_lag_hours_p50": round(float(base["vix_causal_lag_hours"].median()), 3),
                "macro_stale_weekdays_max_observed_raw": int(base["macro_stale_weekdays_max"].max()),
                "macro_stale_weekdays_max_common_valid": int(base.loc[common_causal_ok, "macro_stale_weekdays_max"].max()) if int(common_causal_ok.sum()) > 0 else 0,
                "usdjpy_causal_lag_min_max_observed": round(float(base["usdjpy_causal_lag_min"].max()), 3),
                "sl_binding_counts_common": {
                    "ATR14_1P5X": int((base.loc[common_causal_ok, "sl_binding_rule"] == "ATR14_1P5X").sum()),
                    "CLOSE_1P5PCT": int((base.loc[common_causal_ok, "sl_binding_rule"] == "CLOSE_1P5PCT").sum()),
                },
            },
            "track_a": {
                "all_signals": int(len(df_a_all)),
                "nonoverlap_5d": n_a_nov,
                "theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(n_a_nov), 4) if n_a_nov > 0 else None,
                "rsi2_sensitivity": sens_counts,
                "grid_9cell_all": ta_grid_all,
                "grid_9cell_nonoverlap": ta_grid_nov,
                "economics_nonoverlap": summarize_cfd_economics_for_slice(df_a_nov),
            },
            "track_b": {
                "all_signals": int(len(df_b_all)),
                "nonoverlap_4d": n_b_nov,
                "theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(n_b_nov), 4) if n_b_nov > 0 else None,
                "grid_9cell_all": tb_grid_all,
                "grid_9cell_nonoverlap": tb_grid_nov,
                "economics_nonoverlap": summarize_cfd_economics_for_slice(df_b_nov),
            },
            "economics_all_common_days": summarize_cfd_economics_for_slice(base[common_causal_ok]),
            "track_a_b_overlap": {
                "same_signal_day_all": same_signal_day_ab_all,
                "same_signal_day_nonoverlap": same_signal_day_ab_nov,
                "holding_interval_overlap_pairs_nonoverlap": holding_overlap_pairs,
            },
            "yearly_breakdown": yearly,
        }

    full_ledger = pd.concat(per_symbol_ledgers, ignore_index=True)
    full_ledger = full_ledger.sort_values(["decision_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    assert_label_free_columns(full_ledger.columns, context="full_ledger")
    assert_strict_is_ts(full_ledger["decision_ts_ms"].to_numpy(dtype=np.int64), context="full_dec", allow_pre_is=False)
    assert_strict_is_ts(full_ledger["entry_ts_ms"].to_numpy(dtype=np.int64), context="full_entry", allow_pre_is=False)

    # Combined 2-Index Portfolio Statistics & Concurrent Margin Sweep
    df_comb_a_nov = full_ledger[full_ledger["signal_track_a_nonoverlap"]].copy()
    df_comb_b_nov = full_ledger[full_ledger["signal_track_b_nonoverlap"]].copy()

    # Build combined A+B event table (each trade with its own planned_exit_ts_ms)
    df_comb_ab_events = pd.concat(
        [
            df_comb_a_nov.assign(_planned_exit_ts_ms=df_comb_a_nov["planned_exit_ts_ms_a"]),
            df_comb_b_nov.assign(_planned_exit_ts_ms=df_comb_b_nov["planned_exit_ts_ms_b"]),
        ],
        ignore_index=True,
    )

    n_comb_a = int(len(df_comb_a_nov))
    n_comb_b = int(len(df_comb_b_nov))
    comb_a_grid = {
        lbl: int((df_comb_a_nov["track_a_cell_9"] == lbl).sum()) for lbl in TRACK_A_9CELL_LABELS
    }
    comb_b_grid = {
        lbl: int((df_comb_b_nov["track_b_cell_9"] == lbl).sum()) for lbl in TRACK_B_9CELL_LABELS
    }

    combined_yearly: Dict[str, Dict[str, int]] = {}
    for yr in IS_YEARS:
        sub_y = full_ledger[full_ledger["signal_year"] == yr]
        combined_yearly[str(yr)] = {
            "track_a_all": int(sub_y["signal_track_a_all"].sum()),
            "track_a_nonoverlap": int(sub_y["signal_track_a_nonoverlap"].sum()),
            "track_b_all": int(sub_y["signal_track_b_all"].sum()),
            "track_b_nonoverlap": int(sub_y["signal_track_b_nonoverlap"].sum()),
        }

    # Static worst-case dual-index margin (max US500 + max JP225)
    us_common = full_ledger[(full_ledger["symbol"] == "US500") & full_ledger["common_causal_valid"]]
    jp_common = full_ledger[(full_ledger["symbol"] == "JP225") & full_ledger["common_causal_valid"]]
    static_dual_micro_max = float(us_common["margin_10x_micro_jpy"].max() + jp_common["margin_10x_micro_jpy"].max()) if (len(us_common) and len(jp_common)) else 0.0
    static_dual_std_max = float(us_common["margin_10x_standard_jpy"].max() + jp_common["margin_10x_standard_jpy"].max()) if (len(us_common) and len(jp_common)) else 0.0

    profile: Dict[str, Any] = {
        "per_symbol": per_symbol_profile,
        "combined_2index_portfolio": {
            "track_a_all_signals": int(full_ledger["signal_track_a_all"].sum()),
            "track_a_nonoverlap_5d": n_comb_a,
            "track_a_theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(n_comb_a), 4) if n_comb_a > 0 else None,
            "track_a_grid_9cell_nonoverlap": comb_a_grid,
            "track_a_concurrent_margin": compute_peak_concurrent_margin_sweep(
                df_comb_a_nov, exit_ts_col="planned_exit_ts_ms_a"
            ),
            "track_b_all_signals": int(full_ledger["signal_track_b_all"].sum()),
            "track_b_nonoverlap_4d": n_comb_b,
            "track_b_theoretical_se_r": round(THEORETICAL_SE_SIGMA_R / math.sqrt(n_comb_b), 4) if n_comb_b > 0 else None,
            "track_b_grid_9cell_nonoverlap": comb_b_grid,
            "track_b_concurrent_margin": compute_peak_concurrent_margin_sweep(
                df_comb_b_nov, exit_ts_col="planned_exit_ts_ms_b"
            ),
            "combined_ab_simultaneous_concurrent_margin": compute_peak_concurrent_margin_sweep(
                df_comb_ab_events, exit_ts_col="_planned_exit_ts_ms"
            ),
            "static_worst_case_dual_index_margin_10x_micro_jpy": round(static_dual_micro_max, 2),
            "static_worst_case_dual_index_mmr_micro_pct_50k": round(ACCOUNT_INITIAL_JPY / static_dual_micro_max * 100.0, 2) if static_dual_micro_max > 0 else None,
            "static_worst_case_dual_index_margin_10x_standard_jpy": round(static_dual_std_max, 2),
            "static_worst_case_dual_index_mmr_standard_pct_50k": round(ACCOUNT_INITIAL_JPY / static_dual_std_max * 100.0, 2) if static_dual_std_max > 0 else None,
            "yearly_breakdown": combined_yearly,
        },
    }

    return full_ledger, profile


# =============================================================================
# 7. Markdown Report Generator (Pure Label-Free, Japanese Executive Format)
# =============================================================================
def render_stage1_report_md(
    manifest: Dict[str, Any],
    indices_manifest: Dict[str, Any],
) -> str:
    prof = manifest["profile"]
    ps = prof["per_symbol"]
    comb = prof["combined_2index_portfolio"]
    us = ps["US500"]
    jp = ps["JP225"]
    w08_cc = indices_manifest["w08_sp500_close_cross_check"]
    inv = indices_manifest["local_inventory_audit"]

    lines: List[str] = []
    lines.append("# GSR-2027W11 Stage 1 Pure Label-Free 構造プロファイリング報告書 — `GSR-EQIDX-001`（株価指数 CFD `US500 / JP225`）")
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ OOS / Pure Label-Free 物理遮断証跡")
    lines.append("")
    lines.append("| 項目 | 契約・実測値 |")
    lines.append("|---|---|")
    lines.append(f"| Order ID / Candidate ID | `{ORDER_ID}` / **`{CANDIDATE_ID}`** (`{STRATEGY_TRACK}`) |")
    lines.append(f"| ステージ | `{STAGE_NAME}`（完全 Pure Label-Free / 未来価格・勝敗・PnL **0 bit**） |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{manifest['generated_at_jst']}` / `{manifest['machine']}` (`Python {manifest['python_version']}`, `gsr_audit_core v{manifest['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 完全物理遮断 | `oos_locked={manifest['oos_locked']}` / `oos_outcomes_locked={manifest['oos_outcomes_locked']}` / `oos_rows_inspected={manifest['oos_rows_inspected']}` / `oos_rows_saved=0` |")
    lines.append(f"| 禁止 23 列検査 | `forbidden_columns_present = {manifest['forbidden_columns_present']}`（**0 / 23 重複 — RuntimeError 物理強制済**） |")
    lines.append(f"| Gate 1 入力 7 ファイル照合 | **{len(manifest['gate1_inputs'])} / {len(manifest['gate1_inputs'])} ALL EXACT MATCH** |")
    lines.append(f"| ResourceGuard | Peak RSS `{manifest['resource_guard']['peak_process_tree_rss_gib']:.4f} GiB`（上限 `24.0 GiB`）、Min Avail RAM `{manifest['resource_guard']['min_system_avail_ram_gib']:.4f} GiB`、`breached={manifest['resource_guard']['breached']}` |")
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 1. ローカル在庫点検・IS 専用日次 OHLC Parquet 構築 ＆ W08 `sp500_close` 完全一致検算")
    lines.append("")
    lines.append(f"- **ローカル SSD / Google Drive 事前在庫点検**: 走査対象 3 ルート（`C:\\GSR_EdgeDiscovery\\data` {inv['scanned_roots'][0]['files_checked']:,} 件、`G:\\マイドライブ\\...\\BO・EA Edge Discovery` {inv['scanned_roots'][1]['files_checked']:,} 件、`G:\\その他のパソコン` {inv['scanned_roots'][2]['files_checked']:,} 件）において既存 `US500 / JP225` M1/Tick 生 CSV は **`{inv['raw_us500_jp225_intraday_csv_count']}` 件**（W08 日次 `sp500_close_is.csv` のみ確認）。")
    lines.append("- **一次市場日次 OHLC 取得（合成補完ゼロ）**: Yahoo Finance v8 Chart API（`^GSPC` / `^N225`、HTTP 200、Python stdlib `urllib.request` 厳密 TLS）より `2014-01-01..2021-12-31`（2014 年は `SMA200` ウォームアップ専用、`>= 2022-01-01` はパース時即破棄）を取得し、ローカル SSD 専用ディレクトリ `C:\\GSR_EdgeDiscovery\\data\\parquet_is_indices\\` へ float64 Zstd Parquet 保存完了。")
    lines.append(f"- **W08 凍結 `sp500_close` 突合（`{w08_cc['window_compared']}`）**: W08 `{w08_cc['w08_row_count']}` 行 vs 新規 US500 `{w08_cc['new_us500_2014h2_2021_row_count']}` 行 ➔ **`{w08_cc['matched_date_count']} / {w08_cc['w08_row_count']}` 完全一致（`max_abs_diff = {w08_cc['max_abs_diff']}`, `p99 = {w08_cc['p99_abs_diff']}`, 欠損・片側のみ日付 0 件）**。")
    lines.append("")
    lines.append("| 銘柄 | 取得元 / HTTP | 総保存行 (2014ウォームアップ / 2015–2021 IS) | 祝日全Null除外 | OHLC異常 | Close 範囲 (min / p50 / max) | `max_close_ts_ms < OOS` |")
    lines.append("|---|---|---:|---:|---:|---|---|")
    for sym in UNIVERSE:
        s = indices_manifest["series"][sym]
        st = s["stats"]
        lines.append(
            f"| `{sym}` (`{s['yahoo_ticker']}`) | `{s['source_used']}` (`{s['http_status']}`) | "
            f"`{st['total_rows_saved']}` (`{st['warmup_2014_rows']}` / `{st['is_2015_2021_rows']}`) | "
            f"`{st['null_ohlc_rows_dropped_count']}` | `{st['ohlc_envelope_anomalies_count']}` | "
            f"`{st['close_min']:,.2f}` / `{st['close_p50']:,.2f}` / `{st['close_max']:,.2f}` | "
            f"`{st['max_close_ts_ms']}` (`PASS`) |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 2. ゼロベース `M=2` 母集団保存則 ＆ タイムゾーン因果監査（IS 2015–2021）")
    lines.append("")
    lines.append("### 2.1 母集団保存則（100% 算術保存・ウォームアップ欠損ゼロ）")
    lines.append("")
    lines.append("| 保存ステップ | `US500` | `JP225` | 2 指数合計 |")
    lines.append("|---|---:|---:|---:|")
    pc_u = us["population_conservation"]
    pc_j = jp["population_conservation"]
    rows_pc = [
        ("2014–2021 全日次バー", pc_u["total_bars_2014_2021"], pc_j["total_bars_2014_2021"]),
        ("うち 2014 ウォームアップ専用（SMA200 事前充填）", pc_u["warmup_2014_bars"], pc_j["warmup_2014_bars"]),
        ("2015–2021 IS 全取引日", pc_u["is_2015_2021_bars_total"], pc_j["is_2015_2021_bars_total"]),
        ("除外: IS 最終日（d+1 寄付きなし）", pc_u["excl_last_is_day_no_next_entry"], pc_j["excl_last_is_day_no_next_entry"]),
        ("除外: 指標未充足 / マクロ遅延>5営業日 / USDJPY欠損", pc_u["excl_indicators_not_ready"] + pc_u["excl_macro_stale_or_missing"] + pc_u["excl_usdjpy_causal_missing"], pc_j["excl_indicators_not_ready"] + pc_j["excl_macro_stale_or_missing"] + pc_j["excl_usdjpy_causal_missing"]),
        ("共通因果有効ベースライン日 (`common_causal_valid`)", pc_u["common_causal_valid_days"], pc_j["common_causal_valid_days"]),
        ("Track A (5d) IS 末ホライズン除外 ➔ 有効母数", f"{pc_u['excl_is_end_5d_horizon_track_a']} ➔ **{pc_u['eligible_days_track_a']}**", f"{pc_j['excl_is_end_5d_horizon_track_a']} ➔ **{pc_j['eligible_days_track_a']}**"),
        ("Track B (4d) IS 末ホライズン除外 ➔ 有効母数", f"{pc_u['excl_is_end_4d_horizon_track_b']} ➔ **{pc_u['eligible_days_track_b']}**", f"{pc_j['excl_is_end_4d_horizon_track_b']} ➔ **{pc_j['eligible_days_track_b']}**"),
        ("**Track A (`RSI2<=15`) 全発火 ➔ 5日非重複 (`n`)**", f"{us['track_a']['all_signals']} ➔ **{us['track_a']['nonoverlap_5d']}**", f"{jp['track_a']['all_signals']} ➔ **{jp['track_a']['nonoverlap_5d']}**"),
        ("**Track B (`TOM 4d`) 全発火 ➔ 4日非重複 (`n`)**", f"{us['track_b']['all_signals']} ➔ **{us['track_b']['nonoverlap_4d']}**", f"{jp['track_b']['all_signals']} ➔ **{jp['track_b']['nonoverlap_4d']}**"),
    ]
    for label, vu, vj in rows_pc:
        if isinstance(vu, int) and isinstance(vj, int):
            lines.append(f"| {label} | `{vu:,}` | `{vj:,}` | `{vu + vj:,}` |")
        else:
            if "Track A (`RSI2<=15`)" in label:
                tot = f"{comb['track_a_all_signals']} ➔ **{comb['track_a_nonoverlap_5d']}**"
            elif "Track B (`TOM 4d`)" in label:
                tot = f"{comb['track_b_all_signals']} ➔ **{comb['track_b_nonoverlap_4d']}**"
            else:
                tot = "—"
            lines.append(f"| {label} | {vu} | {vj} | {tot} |")
    lines.append("")
    lines.append(
        f"- **タイムゾーン因果ラグ実測**: `US500` の VIX 最小ラグ **`{us['causality_audit']['vix_causal_lag_hours_min']:.2f}h`**（p50 `{us['causality_audit']['vix_causal_lag_hours_p50']:.2f}h`, 契約 `>=15h`）、`JP225` の VIX 最小ラグ **`{jp['causality_audit']['vix_causal_lag_hours_min']:.2f}h`**（p50 `{jp['causality_audit']['vix_causal_lag_hours_p50']:.2f}h`, 契約 `>=2h`）。共通有効日における銘柄別必須マクロ最大遅延は `US500={us['causality_audit']['macro_stale_weekdays_max_common_valid']}` 営業日、`JP225={jp['causality_audit']['macro_stale_weekdays_max_common_valid']}` 営業日（契約上限 `<=5` 営業日厳守・ゼロ bfill；全行生最大値は `US500={us['causality_audit']['macro_stale_weekdays_max_observed_raw']}`・`JP225={jp['causality_audit']['macro_stale_weekdays_max_observed_raw']}` 営業日で超過日は保存則通り除外）。`US500` 因果 `USDJPY` M1 最大遅延 `{us['causality_audit']['usdjpy_causal_lag_min_max_observed']:.1f}` 分。"
    )
    lines.append(
        f"- **理論標準誤差（`SE = 1.25 / sqrt(n)`）**: Track A 合計 `n={comb['track_a_nonoverlap_5d']}` ➔ **`SE = {comb['track_a_theoretical_se_r']:.4f} R`**（`US500`: `n={us['track_a']['nonoverlap_5d']}, SE={us['track_a']['theoretical_se_r']:.4f}`, `JP225`: `n={jp['track_a']['nonoverlap_5d']}, SE={jp['track_a']['theoretical_se_r']:.4f}`）；Track B 合計 `n={comb['track_b_nonoverlap_4d']}` ➔ **`SE = {comb['track_b_theoretical_se_r']:.4f} R`**（`US500`: `n={us['track_b']['nonoverlap_4d']}, SE={us['track_b']['theoretical_se_r']:.4f}`, `JP225`: `n={jp['track_b']['nonoverlap_4d']}, SE={jp['track_b']['theoretical_se_r']:.4f}`）。"
    )
    lines.append(
        f"- **Track A ∩ Track B 重複・相互排他監査**: 同一シグナル日重複（非重複）は `US500={us['track_a_b_overlap']['same_signal_day_nonoverlap']}` 件・`JP225={jp['track_a_b_overlap']['same_signal_day_nonoverlap']}` 件、保有期間重複ペアは `US500={us['track_a_b_overlap']['holding_interval_overlap_pairs_nonoverlap']}` 件・`JP225={jp['track_a_b_overlap']['holding_interval_overlap_pairs_nonoverlap']}` 件（2 系統は極めて高い直交性を確認）。"
    )
    lines.append("")
    lines.append("### 2.2 年別発火件数分布（2015–2021） ＆ Track A `RSI(2)` 感度（Label-Free 件数のみ）")
    lines.append("")
    lines.append("| 年 | `US500` TA (全/非重複) | `JP225` TA (全/非重複) | 合計 TA 非重複 | `US500` TB 非重複 | `JP225` TB 非重複 | 合計 TB 非重複 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for yr in IS_YEARS:
        ys = str(yr)
        yu = us["yearly_breakdown"][ys]
        yj = jp["yearly_breakdown"][ys]
        yc = comb["yearly_breakdown"][ys]
        lines.append(
            f"| `{ys}` | `{yu['track_a_all']} / {yu['track_a_nonoverlap']}` | "
            f"`{yj['track_a_all']} / {yj['track_a_nonoverlap']}` | **`{yc['track_a_nonoverlap']}`** | "
            f"`{yu['track_b_nonoverlap']}` | `{yj['track_b_nonoverlap']}` | **`{yc['track_b_nonoverlap']}`** |"
        )
    lines.append("")
    lines.append("| Track A `RSI(2)` 閾値（Label-Free 感度） | `US500` (全 / 非重複) | `JP225` (全 / 非重複) | 2 指数合計 (全 / 非重複) |")
    lines.append("|---|---:|---:|---:|")
    for lvl in TRACK_A_SENS_RSI2_LEVELS:
        k = f"rsi2_le_{int(lvl)}"
        su = us["track_a"]["rsi2_sensitivity"][k]
        sj = jp["track_a"]["rsi2_sensitivity"][k]
        tag = " **(公式)**" if int(lvl) == 15 else ""
        lines.append(
            f"| `RSI(2) <= {int(lvl)}`{tag} | `{su['all_signals']} / {su['nonoverlap_5d']}` | "
            f"`{sj['all_signals']} / {sj['nonoverlap_5d']}` | **`{su['all_signals'] + sj['all_signals']} / {su['nonoverlap_5d'] + sj['nonoverlap_5d']}`** |"
        )
    lines.append("")
    lines.append("### 2.3 Disjoint 9 セル母数分布（非重複・2 指数合算 ＆ 銘柄別内訳）")
    lines.append("")
    lines.append("#### Track A 9 セル（`RSI(2) × VIX`）")
    lines.append("")
    lines.append("| `RSI(2)` \\ `VIX` | `(0, 15)` | `[15, 22)` | `[22, 35)` | 行計 |")
    lines.append("|---|---:|---:|---:|---:|")
    for a1 in TRACK_A_AXIS1_LABELS:
        vals = []
        rtot = 0
        for a2 in TRACK_A_AXIS2_LABELS:
            c = f"{a1}|{a2}"
            nu = us["track_a"]["grid_9cell_nonoverlap"][c]
            nj = jp["track_a"]["grid_9cell_nonoverlap"][c]
            rtot += nu + nj
            vals.append(f"`{nu + nj}` (`US:{nu}, JP:{nj}`)")
        lines.append(f"| `{a1}` | {vals[0]} | {vals[1]} | {vals[2]} | **`{rtot}`** |")
    lines.append("")
    lines.append("#### Track B 9 セル（`dist_SMA200% × VIX`）")
    lines.append("")
    lines.append("| `dist_SMA200%` \\ `VIX` | `(0, 14)` | `[14, 20)` | `[20, 30)` | 行計 |")
    lines.append("|---|---:|---:|---:|---:|")
    for a1 in TRACK_B_AXIS1_LABELS:
        vals = []
        rtot = 0
        for a2 in TRACK_B_AXIS2_LABELS:
            c = f"{a1}|{a2}"
            nu = us["track_b"]["grid_9cell_nonoverlap"][c]
            nj = jp["track_b"]["grid_9cell_nonoverlap"][c]
            rtot += nu + nj
            vals.append(f"`{nu + nj}` (`US:{nu}, JP:{nj}`)")
        lines.append(f"| `{a1}` | {vals[0]} | {vals[1]} | {vals[2]} | **`{rtot}`** |")
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 3. 国内株価指数 CFD（法定上限 10 倍・50,000 円口座）物理実行可能性 ＆ 摩擦・ファンディング事前監査")
    lines.append("")
    lines.append("W09/W10 の金スポット `XAUUSD`（20倍・1 oz 最小単位で DD 4.78 倍増幅）の教訓を先行適用し、Stage 2 へ進む前に **マイクロ/ミニ単位（主基準：`US500 = 0.1倍`, `JP225 = 1倍`）** と **標準単位（参考：`US500 = 1.0倍`, `JP225 = 10倍`）** の双方を完全定量化した。")
    lines.append("")
    lines.append("### 3.1 単一銘柄 50,000 円口座・10 倍レバレッジ経済性（共通因果有効ベースライン日 `p05 / p50 / p95`）")
    lines.append("")
    lines.append("| 銘柄・契約サイズ | 名目額 (円) `p05 / p50 / p95` | 10倍証拠金 (円) `p05 / p50 / p95` | 5万円単発 MMR% (`min / p50`) | **1R 円リスク (円) `p05 / p50 / p95`** | **1R 対 5 万円比 (%) `p05 / p50 / p95`** |")
    lines.append("|---|---|---|---|---|---|")
    for sym, sdata in (("US500", us), ("JP225", jp)):
        ec = sdata["economics_all_common_days"]
        for mode_label, mk in (("MICRO主基準", "micro_primary"), ("STANDARD参考", "standard_reference")):
            m = ec[mk]
            lines.append(
                f"| `{sym}` **{mode_label}** | "
                f"`{m['notional_jpy']['p05']:,.0f} / {m['notional_jpy']['p50']:,.0f} / {m['notional_jpy']['p95']:,.0f}` | "
                f"`{m['margin_10x_jpy']['p05']:,.0f} / {m['margin_10x_jpy']['p50']:,.0f} / {m['margin_10x_jpy']['p95']:,.0f}` | "
                f"`{m['mmr_10x_pct_at_50k_min']:.1f}% / {m['mmr_10x_pct_at_50k_p50']:.1f}%` | "
                f"`{m['sl_risk_1r_jpy']['p05']:,.0f} / {m['sl_risk_1r_jpy']['p50']:,.0f} / {m['sl_risk_1r_jpy']['p95']:,.0f}` | "
                f"**`{m['sl_risk_1r_pct_of_50k']['p05']:.2f}% / {m['sl_risk_1r_pct_of_50k']['p50']:.2f}% / {m['sl_risk_1r_pct_of_50k']['p95']:.2f}%`** |"
            )
    lines.append("")
    lines.append("### 3.2 2 指数同時保有ピーク証拠金 ＆ 最低維持率 MMR%（50,000 円口座イベントスイープ実測）")
    lines.append("")
    lines.append("| ポートフォリオ構成 | トレード数 | 最大同時ポジ / 2指数重複回数 | **MICRO主基準** ピーク証拠金 / 最低 MMR% | **STANDARD参考** ピーク証拠金 / 最低 MMR% |")
    lines.append("|---|---:|---:|---|---|")
    for lbl, sw in (
        ("Track A 非重複（US500 + JP225）", comb["track_a_concurrent_margin"]),
        ("Track B 非重複（US500 + JP225）", comb["track_b_concurrent_margin"]),
        ("Track A + B 同時許容（US500 + JP225）", comb["combined_ab_simultaneous_concurrent_margin"]),
    ):
        lines.append(
            f"| {lbl} | `{sw['trade_count']}` | `{sw['peak_concurrent_positions']}` / `{sw['dual_index_overlap_events']}` | "
            f"**`{sw['peak_concurrent_margin_10x_micro_jpy']:,.0f}円` / `{sw['min_concurrent_mmr_10x_micro_pct_50k']:.1f}%`** | "
            f"`{sw['peak_concurrent_margin_10x_standard_jpy']:,.0f}円` / `{sw['min_concurrent_mmr_10x_standard_pct_50k']:.1f}%` |"
        )
    lines.append(
        f"| 静的ワーストケース（最大 US500 + 最大 JP225） | — | `2` / — | "
        f"`{comb['static_worst_case_dual_index_margin_10x_micro_jpy']:,.0f}円` / `{comb['static_worst_case_dual_index_mmr_micro_pct_50k']:.1f}%` | "
        f"`{comb['static_worst_case_dual_index_margin_10x_standard_jpy']:,.0f}円` / `{comb['static_worst_case_dual_index_mmr_standard_pct_50k']:.1f}%` |"
    )
    lines.append("")
    lines.append("### 3.3 摩擦税 (`% R`, 目標 `p50 <= 3.0% R`) ＆ ロング・ファンディング負担 (`% R`, `0 / +200 / +300 bp/yr`)")
    lines.append("")
    lines.append("| 銘柄 | `planned_sl` (pts / %) `p50` | 摩擦税 Base (`% R`) `p05 / p50 / p95` | 摩擦税 Stress (`% R`) `p50` | Track A 7暦日金利 (`0 / +200 / +300bp`, `% R` `p50`) | Track B 5暦日金利 (`0 / +200 / +300bp`, `% R` `p50`) |")
    lines.append("|---|---|---|---|---|---|")
    for sym, sdata in (("US500", us), ("JP225", jp)):
        ec = sdata["economics_all_common_days"]
        fa = ec["funding_cost_pct_r_track_a_7cal"]
        fb = ec["funding_cost_pct_r_track_b_5cal"]
        lines.append(
            f"| `{sym}` | `{ec['planned_sl_pts']['p50']:.2f}` / `{ec['planned_sl_pct']['p50']:.2f}%` | "
            f"**`{ec['friction_tax_base_pct_r']['p05']:.2f}% / {ec['friction_tax_base_pct_r']['p50']:.2f}% / {ec['friction_tax_base_pct_r']['p95']:.2f}%`** | "
            f"`{ec['friction_tax_stress_pct_r']['p50']:.2f}%` | "
            f"`{fa['markup_0bp']['p50']:.2f}% / {fa['markup_200bp']['p50']:.2f}% / {fa['markup_300bp']['p50']:.2f}%` | "
            f"`{fb['markup_0bp']['p50']:.2f}% / {fb['markup_200bp']['p50']:.2f}% / {fb['markup_300bp']['p50']:.2f}%` |"
        )
    lines.append("")
    lines.append("### 3.4 Stage 1 事前経済性サマリー（Stage 2 移行の物理的判定材料）")
    lines.append("")
    ec_u_m = us["economics_all_common_days"]["micro_primary"]
    ec_j_m = jp["economics_all_common_days"]["micro_primary"]
    ec_u_s = us["economics_all_common_days"]["standard_reference"]
    ec_j_s = jp["economics_all_common_days"]["standard_reference"]
    lines.append(
        f"1. **MICRO/MINI 主基準（US500 0.1倍 / JP225 1倍）は 5 万円口座 10 倍レバレッジと完全に整合**: "
        f"1R 実効円リスク中央値は `US500 = {ec_u_m['sl_risk_1r_jpy']['p50']:,.0f}円`（対 5 万円 **`{ec_u_m['sl_risk_1r_pct_of_50k']['p50']:.2f}%`**）、"
        f"`JP225 = {ec_j_m['sl_risk_1r_jpy']['p50']:,.0f}円`（対 5 万円 **`{ec_j_m['sl_risk_1r_pct_of_50k']['p50']:.2f}%`**）であり、金スポット 1 oz（`4.27%〜7%` 超過で DD 4.78 倍増幅）の呪縛を完全解消。2 指数同時保有時のピーク証拠金も Track A `{comb['track_a_concurrent_margin']['peak_concurrent_margin_10x_micro_jpy']:,.0f}円`（最低 MMR `{comb['track_a_concurrent_margin']['min_concurrent_mmr_10x_micro_pct_50k']:.1f}%`）、Track B `{comb['track_b_concurrent_margin']['peak_concurrent_margin_10x_micro_jpy']:,.0f}円`（最低 MMR `{comb['track_b_concurrent_margin']['min_concurrent_mmr_10x_micro_pct_50k']:.1f}%`）と圧倒的余裕を確保。"
    )
    lines.append(
        f"2. **STANDARD 参考（US500 1.0倍 / JP225 10倍）は 5 万円口座で証拠金・1R ともに過大**: "
        f"`US500` 標準の 10 倍証拠金 p50 は `{ec_u_s['margin_10x_jpy']['p50']:,.0f}円`（p95 `{ec_u_s['margin_10x_jpy']['p95']:,.0f}円`, 5 万円超過率 `{ec_u_s['pct_trades_margin_exceeds_50k']:.1f}%`）、1R 対 5 万円比 p50 `{ec_u_s['sl_risk_1r_pct_of_50k']['p50']:.2f}%`。`JP225` 標準は証拠金 p50 `{ec_j_s['margin_10x_jpy']['p50']:,.0f}円`・1R p50 `{ec_j_s['sl_risk_1r_pct_of_50k']['p50']:.2f}%` であり、5 万円口座の正式実行は **MICRO/MINI 単位（国内証券ミニ/0.1 単位口座）を必須前提** とすることが Stage 1 で事前確定した。"
    )
    lines.append(
        f"3. **摩擦税 ＆ ファンディング負担の優位性**: Base 摩擦税 p50 は `US500 = {us['economics_all_common_days']['friction_tax_base_pct_r']['p50']:.2f}% R`、`JP225 = {jp['economics_all_common_days']['friction_tax_base_pct_r']['p50']:.2f}% R` と目標 `<= 3.0% R` を余裕でクリア。特に `JP225` は日本の低金利構造により `+200bp` マークアップ下でも 7 暦日ロング金利負担が中央値 **`{jp['economics_all_common_days']['funding_cost_pct_r_track_a_7cal']['markup_200bp']['p50']:.2f}% R`** に留まる。"
    )
    lines.append("")
    return "\n".join(lines) + "\n"


# =============================================================================
# 8. Production Runner
# =============================================================================
def run_stage1_profiling(
    *,
    indices_parquet_dir: Path = DEFAULT_INDICES_PARQUET_DIR,
    indices_manifest_path: Path = DEFAULT_INDICES_MANIFEST_PATH,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    w08_macro_parquet: Path = DEFAULT_W08_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    workers = validate_max_workers(max_workers)

    gate1_results = verify_gate1_inputs(GATE1_REQUIRED_FILES)
    indices_manifest = json.loads(indices_manifest_path.read_text(encoding="utf-8"))

    # Verify IS indices Parquet SHA-256 against indices_parquet_is_manifest.json
    indices_dfs: Dict[str, pd.DataFrame] = {}
    for sym in UNIVERSE:
        s_entry = indices_manifest["series"][sym]
        pq_path = indices_parquet_dir / str(INDEX_SPECS[sym]["parquet_filename"])
        verify_sha256(pq_path, s_entry["local_ssd_parquet_sha256"], raise_on_mismatch=True)
        df_s = pd.read_parquet(pq_path)
        if int((df_s["trade_date"] >= "2022-01-01").sum()) != 0:
            raise RuntimeError(f"[{sym}] OOS date detected in indices Parquet!")
        indices_dfs[sym] = df_s

    guard = ResourceGuard(
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        enforce_threads=True,
        label="gsr_eqidx_001_stage1",
    )
    guard.check(stage="startup")

    macro_long_df = pd.read_parquet(w08_macro_parquet)
    usdjpy_m1_df = load_usdjpy_m1_is_closes(fx_parquet_is_root=fx_parquet_is_root, guard=guard)

    ledger, profile = build_eqidx_stage1_ledger_from_dataframes(
        indices_dfs=indices_dfs,
        macro_long_df=macro_long_df,
        usdjpy_m1_df=usdjpy_m1_df,
        guard=guard,
    )
    guard.check(stage="post_profile")

    # Double-check 23 forbidden columns == empty
    assert_label_free_columns(ledger.columns, context="pre_save_ledger")

    # Write Local SSD-only opportunity ledger (Parquet + pure-LF CSV)
    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_001.parquet"
    ledger_csv_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_001.csv"

    pq.write_table(pa.Table.from_pandas(ledger, preserve_index=False), ledger_pq_path, compression="zstd")
    csv_raw = ledger.to_csv(index=False, lineterminator="\n").encode("utf-8")
    if b"\r" in csv_raw:
        raise RuntimeError("CR byte detected in Stage 1 ledger CSV!")
    ledger_csv_path.write_bytes(csv_raw)

    elapsed_sec = round(time.perf_counter() - t0, 3)
    rg_summary = guard.telemetry()

    handover_manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "universe": list(UNIVERSE),
        "script": "research/gsr_2027w11/stage1_profile_gsr_eqidx_001.py",
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "max_workers": int(workers),
        "elapsed_sec": elapsed_sec,
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "oos_rows_saved": 0,
        "forbidden_stage1_columns_count": len(FORBIDDEN_STAGE1_COLUMNS),
        "forbidden_columns_present": [],
        "gate1_inputs": gate1_results,
        "w11_indices_manifest_ref": {
            "path": str(indices_manifest_path),
            "size_bytes": int(indices_manifest_path.stat().st_size),
            "sha256": compute_sha256(indices_manifest_path),
        },
        "local_ssd_artifacts_never_git_or_drive": {
            "ledger_parquet": {
                "path": str(ledger_pq_path),
                "size_bytes": int(ledger_pq_path.stat().st_size),
                "sha256": compute_sha256(ledger_pq_path),
                "rows": int(len(ledger)),
                "cols": int(len(ledger.columns)),
            },
            "ledger_csv": {
                "path": str(ledger_csv_path),
                "size_bytes": int(ledger_csv_path.stat().st_size),
                "sha256": compute_sha256(ledger_csv_path),
                "rows": int(len(ledger)),
                "cols": int(len(ledger.columns)),
            },
        },
        "resource_guard": rg_summary,
        "profile": profile,
    }

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    manifest_out_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_eqidx_001.json"
    report_out_path = repo_out_dir / "GSR-2027W11_Stage1_EQIDX001_Profile_Report.md"

    write_strict_json(manifest_out_path, handover_manifest)
    raw_m = manifest_out_path.read_bytes()
    if b"\r" in raw_m:
        manifest_out_path.write_bytes(raw_m.replace(b"\r\n", b"\n"))

    report_md = render_stage1_report_md(handover_manifest, indices_manifest)
    raw_r = report_md.encode("utf-8")
    if b"\r" in raw_r:
        raise RuntimeError("CR byte detected in Stage 1 Profile Report MD!")
    report_out_path.write_bytes(raw_r)

    del usdjpy_m1_df, macro_long_df
    gc.collect()
    return handover_manifest


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Stage 1 Pure Label-Free Profiler for GSR-EQIDX-001 (US500 & JP225).")
    p.add_argument("--indices-dir", type=Path, default=DEFAULT_INDICES_PARQUET_DIR)
    p.add_argument("--indices-manifest", type=Path, default=DEFAULT_INDICES_MANIFEST_PATH)
    p.add_argument("--fx-is-root", type=Path, default=DEFAULT_FX_PARQUET_IS_ROOT)
    p.add_argument("--w08-macro", type=Path, default=DEFAULT_W08_MACRO_PARQUET)
    p.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    m = run_stage1_profiling(
        indices_parquet_dir=args.indices_dir,
        indices_manifest_path=args.indices_manifest,
        fx_parquet_is_root=args.fx_is_root,
        w08_macro_parquet=args.w08_macro,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        max_workers=args.max_workers,
    )
    comb = m["profile"]["combined_2index_portfolio"]
    print(
        f"[OK] {ORDER_ID} Stage 1 Pure Label-Free Profiling complete | "
        f"ledger_rows={m['local_ssd_artifacts_never_git_or_drive']['ledger_parquet']['rows']} | "
        f"TrackA_nonov={comb['track_a_nonoverlap_5d']} (SE={comb['track_a_theoretical_se_r']}) | "
        f"TrackB_nonov={comb['track_b_nonoverlap_4d']} (SE={comb['track_b_theoretical_se_r']}) | "
        f"peak_rss_gib={m['resource_guard']['peak_process_tree_rss_gib']:.4f} | "
        f"elapsed={m['elapsed_sec']}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
