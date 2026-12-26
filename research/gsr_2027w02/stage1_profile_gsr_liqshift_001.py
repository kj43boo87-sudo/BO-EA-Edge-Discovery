#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w02/stage1_profile_gsr_liqshift_001.py

GSR-2027W02 Stage 1: Pure Label-Free Structural Profiling & Opportunity Ledger Builder
Candidate: GSR-LIQSHIFT-001 (Session Liquidity Shift — Thin-Book Sweep to Liquidity Surge & Spread Compression Reversion)
Order: GSR-2027W02-S1-LIQSHIFT-001

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL ISOLATION (oos_locked=True):
   - Reads ONLY IS Parquet files (2015-01-01 .. 2021-12-31 UTC) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Never accesses raw CSV files.
   - Asserts max(timestamp_ms) < 1640995200000 (and assert_is_only) on EVERY loaded Parquet table.
2. STRICTLY LABEL-FREE:
   - Never computes, accesses, or emits win/loss labels, returns, PnL, EV, or future prices (Open[t+1], Open[t+6], etc.).
   - continuity_pass_6m checks ONLY membership of entry_ts_ms and expiry_ts_ms in the M1 timestamp set.
   - Enforces zero forbidden columns before saving any ledger.
3. ZERO LOOKAHEAD:
   - For decision bar t ([t_ms, t_ms + 60,000)), all features and trigger filters use strictly
     M1 bars <= t and ticks with ts_ms < t_ms + 60,000.
4. RESOURCE COEXISTENCE:
   - Uses gsr_audit_core.resource_guard.ResourceGuard (warning=22.0 GiB, hard=24.0 GiB, avail floor=10.0 GiB),
     internal single-thread pinning, bounded max_workers <= 4, float64 precision, no downsampling.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# Pin internal thread pools BEFORE importing numpy / pandas / pyarrow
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
import multiprocessing
import platform
import shutil
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    IS_START_MS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    PIP_SIZES,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import (
    ResourceGuard,
    ResourceLimitBreachError,
    SharedStopRequestedError,
    enforce_single_thread_env,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W02-S1-LIQSHIFT-001"
WEEK_ID = "GSR-2027W02"
CANDIDATE_ID = "GSR-LIQSHIFT-001"
STRATEGY_TRACK = "BO_STANDARD"
STAGE_NAME = "STAGE1_LABEL_FREE_PROFILING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
MS_PER_MIN = 60_000
EXPIRY_OFFSET_MS = 360_000  # t_ms + 360,000 = Open[t+6], exact 300s after entry Open[t+1]
COOLDOWN_MS = 360_000  # entry_ts_ms[i+1] - entry_ts_ms[i] >= 360,000 ms (skip t+1..t+5)
IS_YEARS = tuple(range(2015, 2022))

DEFAULT_SYMBOLS = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS = ("AUDJPY",)
SECONDARY_SYMBOLS = ("EURUSD", "USDJPY")

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_PARQUET_MANIFEST_PATH = DEFAULT_PARQUET_IS_ROOT / "parquet_is_manifest.json"
EXPECTED_PARQUET_MANIFEST_SHA256 = "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7"
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w02"
DEFAULT_DRIVE_STAGE1_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)

# Stage 1 Candidate Prefilter (frozen pre-registered thresholds)
PREFILTER_TICK_COUNT_T_MIN = 10
PREFILTER_TICK_SURGE_RATIO_MIN = 1.5
PREFILTER_SPREAD_COMPRESS_RATIO_MAX = 0.95
PREFILTER_ABS_SWEEP_ATR_RATIO_MIN = 1.25
PREFILTER_COOLDOWN_BARS = 5
PREFILTER_HISTORY_30M_MAX_SPAN_MS = 45 * MS_PER_MIN

# Mandatory time exclusion windows on entry_ts_utc (both endpoints inclusive)
EXCLUSION_WINDOWS: Tuple[Dict[str, Any], ...] = (
    {"name": "TOKYO_FIX_EXCL", "tz": "UTC", "start_min": 0 * 60 + 50, "end_min": 1 * 60 + 5},
    {"name": "LONDON_FIX_EXCL", "tz": "Europe/London", "start_min": 15 * 60 + 50, "end_min": 16 * 60 + 10},
    {"name": "NY_CUT_EXCL", "tz": "America/New_York", "start_min": 9 * 60 + 50, "end_min": 10 * 60 + 10},
    {"name": "DAILY_ROLLOVER_EXCL", "tz": "UTC", "start_min": 21 * 60 + 50, "end_min": 22 * 60 + 15},
)

# Pre-registered 3D Disjoint Plateau Axes (4 x 4 x 4 = 64 cells)
AXIS1_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("[1.50,2.00)", 1.50, 2.00, False),
    ("[2.00,2.75)", 2.00, 2.75, False),
    ("[2.75,4.00)", 2.75, 4.00, False),
    ("[4.00,inf)", 4.00, float("inf"), True),
)
AXIS2_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("(-inf,0.70)", float("-inf"), 0.70, False),
    ("[0.70,0.80)", 0.70, 0.80, False),
    ("[0.80,0.88)", 0.80, 0.88, False),
    ("[0.88,0.95]", 0.88, 0.95, True),
)
AXIS3_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("[1.25,1.75)", 1.25, 1.75, False),
    ("[1.75,2.35)", 1.75, 2.35, False),
    ("[2.35,3.20)", 2.35, 3.20, False),
    ("[3.20,inf)", 3.20, float("inf"), True),
)

SESSION_ORDER: Tuple[str, ...] = (
    "ASIA_OPEN",
    "TOKYO_MAIN",
    "PRE_LONDON_SHIFT",
    "LONDON_CORE",
    "NY_OVERLAP_SHIFT",
    "NY_AFTERNOON",
)

FORBIDDEN_STAGE1_COLUMNS: FrozenSet[str] = frozenset(
    {
        "entry_open",
        "expiry_open",
        "entry_price",
        "expiry_price",
        "raw_pips",
        "net_pips",
        "win",
        "is_win",
        "win_loss_label",
        "outcome",
        "ev",
        "pnl",
        "pnl_jpy",
        "future_return",
    }
)

LEDGER_COLUMNS: Tuple[str, ...] = (
    "week_id",
    "candidate_id",
    "symbol",
    "bar_t_ms",
    "bar_t_utc",
    "decision_ts_ms",
    "entry_ts_ms",
    "entry_ts_utc",
    "expiry_ts_ms",
    "year_utc",
    "session_utc",
    "direction",
    "continuity_pass_6m",
    "tick_count_t",
    "tick_median_30m",
    "tick_surge_ratio",
    "pre15m_thinness_ratio",
    "spread_median_t_pips",
    "spread_median_pre15m_pips",
    "spread_compress_ratio",
    "spread_now_pips",
    "sweep_pips_15m",
    "atr14_m1_pips",
    "abs_sweep_atr_ratio",
    "bar_t_body_pips",
    "bar_t_opp_wick_ratio",
    "tick_imbalance_t",
    "axis1_bin",
    "axis2_bin",
    "axis3_bin",
    "plateau_cell_id",
)

DIAGNOSTIC_QUANTILE_FEATURES: Tuple[str, ...] = (
    "tick_count_t",
    "tick_median_30m",
    "tick_surge_ratio",
    "pre15m_thinness_ratio",
    "spread_median_t_pips",
    "spread_median_pre15m_pips",
    "spread_compress_ratio",
    "spread_now_pips",
    "sweep_pips_15m",
    "atr14_m1_pips",
    "abs_sweep_atr_ratio",
    "bar_t_body_pips",
    "bar_t_opp_wick_ratio",
    "tick_imbalance_t",
)


# =============================================================================
# 2. Pure Causal Helpers (OOS-Safe, Label-Free, Exact Int64 Epoch MS)
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "ledger") -> None:
    """Fail-Closed check guaranteeing zero forbidden outcome/future-price columns."""
    col_set = {str(c).strip().lower() for c in columns}
    overlap = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if overlap:
        raise RuntimeError(
            f"[{context}] LABEL-FREE VIOLATION: forbidden columns detected: {overlap}"
        )


def assert_strict_is_parquet_ts(ts_ms: np.ndarray, context: str) -> None:
    """Runtime OOS guard executed on every loaded Parquet table."""
    assert_is_only(ts_ms, allow_pre_is=False, context=context)
    if ts_ms.size > 0 and int(np.max(ts_ms)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION: max(ts_ms)={int(np.max(ts_ms))} >= {OOS_START_MS}"
        )


def classify_session_utc_hours(hours_utc: np.ndarray) -> np.ndarray:
    """Classify entry_utc hour into the 6 pre-registered UTC sessions."""
    h = np.asarray(hours_utc, dtype=np.int64)
    out = np.full(h.shape, "NY_AFTERNOON", dtype=object)
    out[np.isin(h, (22, 23, 0, 1))] = "ASIA_OPEN"
    out[np.isin(h, (2, 3, 4, 5))] = "TOKYO_MAIN"
    out[np.isin(h, (6, 7, 8))] = "PRE_LONDON_SHIFT"
    out[np.isin(h, (9, 10, 11))] = "LONDON_CORE"
    out[np.isin(h, (12, 13, 14, 15))] = "NY_OVERLAP_SHIFT"
    out[np.isin(h, (16, 17, 18, 19, 20, 21))] = "NY_AFTERNOON"
    return out


def compute_mandatory_exclusion_masks(entry_ts_ms: np.ndarray) -> Dict[str, np.ndarray]:
    """
    Evaluate all 4 mandatory time exclusion windows on entry_ts_ms (entry_ts_utc = t+1),
    both endpoints inclusive, with exact IANA DST handling for Europe/London and America/New_York.
    """
    ts_utc = pd.to_datetime(np.asarray(entry_ts_ms, dtype=np.int64), unit="ms", utc=True)
    masks: Dict[str, np.ndarray] = {}

    for win in EXCLUSION_WINDOWS:
        tz_name = win["tz"]
        ts_local = ts_utc if tz_name == "UTC" else ts_utc.tz_convert(ZoneInfo(tz_name))
        minute_of_day = (ts_local.hour.to_numpy(dtype=np.int32) * 60) + ts_local.minute.to_numpy(dtype=np.int32)
        masks[win["name"]] = (minute_of_day >= win["start_min"]) & (minute_of_day <= win["end_min"])

    return masks


def assign_disjoint_bins(
    values: np.ndarray,
    bins: Tuple[Tuple[str, float, float, bool], ...],
    axis_name: str,
) -> np.ndarray:
    """Assign each float64 value to strictly disjoint pre-registered bins."""
    arr = np.asarray(values, dtype=np.float64)
    out = np.full(arr.shape, "", dtype=object)
    for label, lo, hi, inc_hi in bins:
        if inc_hi:
            mask = (arr >= lo) & (arr <= hi)
        else:
            mask = (arr >= lo) & (arr < hi)
        out[mask] = label
    if np.any(out == ""):
        bad_vals = arr[out == ""][:5].tolist()
        raise ValueError(f"[{axis_name}] Values fell outside disjoint plateau bins: {bad_vals}")
    return out


def aggregate_ticks_to_m1_features(
    tick_ts_ms: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    pip_size: float,
    context: str = "ticks",
) -> pd.DataFrame:
    """
    Aggregate raw float64 IS ticks into exact M1 bar buckets via integer floor division:
      bar_ts_ms = (tick_ts_ms // 60_000) * 60_000
    Strictly causal within each M1 bucket [t_ms, t_ms + 60,000).

    Returns DataFrame with columns:
      timestamp_ms (int64), tick_count_t (int64), spread_median_t_pips (float64),
      spread_now_pips (float64), tick_imbalance_t (float64).
    """
    ts = np.asarray(tick_ts_ms, dtype=np.int64)
    bid = np.asarray(tick_bid, dtype=np.float64)
    ask = np.asarray(tick_ask, dtype=np.float64)

    assert_strict_is_parquet_ts(ts, context=context)

    if ts.size == 0:
        return pd.DataFrame(
            {
                "timestamp_ms": np.array([], dtype=np.int64),
                "tick_count_t": np.array([], dtype=np.int64),
                "spread_median_t_pips": np.array([], dtype=np.float64),
                "spread_now_pips": np.array([], dtype=np.float64),
                "tick_imbalance_t": np.array([], dtype=np.float64),
            }
        )

    if not bool(np.all(ts[:-1] <= ts[1:])):
        order = np.argsort(ts, kind="mergesort")
        ts = ts[order]
        bid = bid[order]
        ask = ask[order]

    bar_ts = (ts // MS_PER_MIN) * MS_PER_MIN
    spread_pips = (ask - bid) / float(pip_size)
    mid = 0.5 * (bid + ask)

    # Sorted bar boundary indices
    change_idx = np.flatnonzero(np.diff(bar_ts) != 0) + 1
    starts = np.concatenate((np.array([0], dtype=np.int64), change_idx))
    ends = np.concatenate((change_idx, np.array([bar_ts.size], dtype=np.int64)))

    unique_bar_ts = bar_ts[starts]
    tick_counts = (ends - starts).astype(np.int64)
    spread_now = spread_pips[ends - 1].astype(np.float64)

    # Within-bar tick_imbalance_t: (n_up - n_down) / max(n_up + n_down, 1)
    if bar_ts.size >= 2:
        dmid = np.diff(mid)
        same_bar = bar_ts[1:] == bar_ts[:-1]
        is_up = (dmid > 0.0) & same_bar
        is_down = (dmid < 0.0) & same_bar
        cs_up = np.concatenate((np.array([0], dtype=np.int64), np.cumsum(is_up, dtype=np.int64)))
        cs_down = np.concatenate((np.array([0], dtype=np.int64), np.cumsum(is_down, dtype=np.int64)))
        n_up = cs_up[ends - 1] - cs_up[starts]
        n_down = cs_down[ends - 1] - cs_down[starts]
        denom = np.maximum(n_up + n_down, 1)
        tick_imbalance = (n_up - n_down).astype(np.float64) / denom.astype(np.float64)
    else:
        tick_imbalance = np.zeros(unique_bar_ts.size, dtype=np.float64)

    # Fast Cython grouped median on already-sorted bar_ts
    spread_med_ser = pd.Series(spread_pips, dtype=np.float64).groupby(bar_ts, sort=False).median()
    spread_median = spread_med_ser.to_numpy(dtype=np.float64, copy=False)

    return pd.DataFrame(
        {
            "timestamp_ms": unique_bar_ts,
            "tick_count_t": tick_counts,
            "spread_median_t_pips": spread_median,
            "spread_now_pips": spread_now,
            "tick_imbalance_t": tick_imbalance,
        }
    )


def compute_causal_features_and_ledger(
    m1_df: pd.DataFrame,
    tick_bar_df: pd.DataFrame,
    *,
    symbol: str,
    pip_size: float,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure causal Stage 1 feature engine and Label-Free opportunity ledger builder for one symbol.
    Strictly zero lookahead and zero access to future bar OHLC prices.
    """
    m1 = m1_df[["timestamp_ms", "open", "high", "low", "close"]].copy()
    m1["timestamp_ms"] = m1["timestamp_ms"].astype(np.int64)
    for c in ("open", "high", "low", "close"):
        m1[c] = m1[c].astype(np.float64)

    if not m1["timestamp_ms"].is_monotonic_increasing:
        m1 = m1.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    ts = m1["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    assert_strict_is_parquet_ts(ts, context=f"m1/{symbol}")

    n_total_m1 = int(len(m1))
    if n_total_m1 == 0:
        raise ValueError(f"[{symbol}] Empty M1 dataframe.")

    # Build M1 timestamp set ONLY (zero prices!) for strictly Label-Free 6m continuity check
    m1_ts_set = frozenset(ts.tolist())

    # Left-join pre-aggregated per-bar tick features onto M1 timeline
    merged = m1.merge(tick_bar_df, on="timestamp_ms", how="left", sort=False)
    del m1

    tick_count = merged["tick_count_t"].fillna(0).to_numpy(dtype=np.int64)
    spread_med_t = merged["spread_median_t_pips"].to_numpy(dtype=np.float64)
    spread_now_t = merged["spread_now_pips"].to_numpy(dtype=np.float64)
    tick_imb_t = merged["tick_imbalance_t"].to_numpy(dtype=np.float64)

    o_arr = merged["open"].to_numpy(dtype=np.float64)
    h_arr = merged["high"].to_numpy(dtype=np.float64)
    l_arr = merged["low"].to_numpy(dtype=np.float64)
    c_arr = merged["close"].to_numpy(dtype=np.float64)
    del merged

    # -------------------------------------------------------------------------
    # Causal Rolling & Continuity Features (strictly <= bar t)
    # -------------------------------------------------------------------------
    idx_arr = np.arange(n_total_m1, dtype=np.int64)

    # 1. 30m tick history span check: i >= 30 and ts[i] - ts[i-30] <= 45 min
    has_30_lookback = idx_arr >= 30
    span_30_ok = np.zeros(n_total_m1, dtype=bool)
    if n_total_m1 > 30:
        span_30_ok[30:] = (ts[30:] - ts[:-30]) <= PREFILTER_HISTORY_30M_MAX_SPAN_MS

    # 2. 15m M1 strict 1-minute continuity: ts[i] - ts[i-14] == 14 * 60,000 ms
    #    Plus contiguous prevC for TR[i-14] requires ts[i] - ts[i-15] == 15 * 60,000 ms
    cont_15m_m1 = np.zeros(n_total_m1, dtype=bool)
    if n_total_m1 > 14:
        cont_15m_m1[14:] = (ts[14:] - ts[:-14]) == (14 * MS_PER_MIN)

    # Contiguous prevC for every bar k >= 1: ts[k] - ts[k-1] == 60,000 ms
    prev_contig = np.zeros(n_total_m1, dtype=bool)
    if n_total_m1 > 1:
        prev_contig[1:] = (ts[1:] - ts[:-1]) == MS_PER_MIN

    tr_pips = np.full(n_total_m1, np.nan, dtype=np.float64)
    if n_total_m1 > 1:
        hl = h_arr[1:] - l_arr[1:]
        hc = np.abs(h_arr[1:] - c_arr[:-1])
        lc = np.abs(l_arr[1:] - c_arr[:-1])
        tr_raw = np.maximum(hl, np.maximum(hc, lc)) / float(pip_size)
        tr_pips[1:] = np.where(prev_contig[1:], tr_raw, np.nan)

    # atr14_m1_pips[i] = mean(tr_pips[i-14 : i]) -> strictly past 14 bars [t-14 .. t-1]
    atr14_pips = (
        pd.Series(tr_pips, dtype=np.float64)
        .rolling(window=14, min_periods=14)
        .mean()
        .shift(1)
        .to_numpy(dtype=np.float64)
    )

    # sweep_pips_15m[i] = (Close[i] - Open[i-14]) / pip_size
    sweep_pips_15m = np.full(n_total_m1, np.nan, dtype=np.float64)
    if n_total_m1 > 14:
        sweep_pips_15m[14:] = (c_arr[14:] - o_arr[:-14]) / float(pip_size)

    # tick_median_30m[i] = median(tick_count[i-30 : i])
    tc_ser = pd.Series(tick_count, dtype=np.float64)
    tick_median_30m = tc_ser.rolling(window=30, min_periods=30).median().shift(1).to_numpy(dtype=np.float64)

    # Diagnostic pre15m_thinness_ratio = median(tc[t-15..t-1]) / median(tc[t-240..t-16])
    med_pre15 = tc_ser.rolling(window=15, min_periods=15).median().shift(1).to_numpy(dtype=np.float64)
    med_base225 = tc_ser.rolling(window=225, min_periods=225).median().shift(16).to_numpy(dtype=np.float64)
    with np.errstate(divide="ignore", invalid="ignore"):
        pre15m_thinness_ratio = np.where(
            np.isfinite(med_pre15) & np.isfinite(med_base225) & (med_base225 > 0.0),
            med_pre15 / med_base225,
            np.nan,
        )

    # spread_median_pre15m_pips[i] = median(spread_med[i-15 : i])
    spread_med_pre15m = (
        pd.Series(spread_med_t, dtype=np.float64)
        .rolling(window=15, min_periods=15)
        .median()
        .shift(1)
        .to_numpy(dtype=np.float64)
    )

    # -------------------------------------------------------------------------
    # Stage 1 Population Conservation Flow
    # -------------------------------------------------------------------------
    # Gate A: History & Continuity validity (mutually exclusive sequential breakdown)
    fail_lookback_30 = ~has_30_lookback
    rem = ~fail_lookback_30

    fail_span_45m = rem & (~span_30_ok)
    rem = rem & (~fail_span_45m)

    fail_15m_cont_or_atr_contig = rem & (~(cont_15m_m1 & np.isfinite(atr14_pips) & (atr14_pips > 0.0)))
    rem = rem & (~fail_15m_cont_or_atr_contig)

    valid_tick_spread_denom = (
        np.isfinite(tick_median_30m)
        & (tick_median_30m >= 1.0)
        & np.isfinite(spread_med_t)
        & (spread_med_t > 0.0)
        & np.isfinite(spread_med_pre15m)
        & (spread_med_pre15m > 0.0)
        & np.isfinite(spread_now_t)
        & np.isfinite(tick_imb_t)
        & np.isfinite(sweep_pips_15m)
    )
    fail_missing_tick_or_denom = rem & (~valid_tick_spread_denom)
    mask_history_ok = rem & valid_tick_spread_denom

    n_history_ok = int(np.sum(mask_history_ok))
    n_fail_history_total = n_total_m1 - n_history_ok
    assert (
        int(np.sum(fail_lookback_30))
        + int(np.sum(fail_span_45m))
        + int(np.sum(fail_15m_cont_or_atr_contig))
        + int(np.sum(fail_missing_tick_or_denom))
        == n_fail_history_total
    )

    # Ratios computed safely on valid rows
    with np.errstate(divide="ignore", invalid="ignore"):
        tick_surge_ratio = np.where(mask_history_ok, tick_count.astype(np.float64) / tick_median_30m, np.nan)
        spread_compress_ratio = np.where(mask_history_ok, spread_med_t / spread_med_pre15m, np.nan)
        abs_sweep_atr_ratio = np.where(mask_history_ok, np.abs(sweep_pips_15m) / atr14_pips, np.nan)

    # Gate B: Mandatory 4 Time Exclusion Windows on entry_ts_ms = ts + 60,000
    entry_ts_all = ts + MS_PER_MIN
    excl_masks_all = compute_mandatory_exclusion_masks(entry_ts_all)

    excl_union_on_ok = np.zeros(n_total_m1, dtype=bool)
    excl_raw_counts: Dict[str, int] = {}
    excl_exclusive_counts: Dict[str, int] = {}
    rem_time = mask_history_ok.copy()
    for win in EXCLUSION_WINDOWS:
        wname = win["name"]
        w_on_ok = mask_history_ok & excl_masks_all[wname]
        excl_raw_counts[wname] = int(np.sum(w_on_ok))
        w_excl = rem_time & excl_masks_all[wname]
        excl_exclusive_counts[wname] = int(np.sum(w_excl))
        rem_time = rem_time & (~w_excl)
        excl_union_on_ok |= w_on_ok

    n_excl_time_total = int(np.sum(excl_union_on_ok))
    window_overlap_count = sum(excl_raw_counts.values()) - n_excl_time_total
    mask_after_time = mask_history_ok & (~excl_union_on_ok)
    n_after_time = int(np.sum(mask_after_time))
    assert n_history_ok - n_excl_time_total == n_after_time
    assert sum(excl_exclusive_counts.values()) == n_excl_time_total

    # Gate C: Stage 1 Candidate Prefilter (sequential breakdown + marginal pass counts)
    p_tick_cnt = tick_count >= PREFILTER_TICK_COUNT_T_MIN
    p_surge = tick_surge_ratio >= PREFILTER_TICK_SURGE_RATIO_MIN
    p_comp = spread_compress_ratio <= PREFILTER_SPREAD_COMPRESS_RATIO_MAX
    p_sweep = abs_sweep_atr_ratio >= PREFILTER_ABS_SWEEP_ATR_RATIO_MIN

    mask_prefilter_pass = mask_after_time & p_tick_cnt & p_surge & p_comp & p_sweep
    n_prefilter_pass = int(np.sum(mask_prefilter_pass))
    n_prefilter_rejected = n_after_time - n_prefilter_pass

    # Sequential prefilter rejection breakdown for exact audit visibility
    pf_rem = mask_after_time
    rej_tick_cnt = int(np.sum(pf_rem & (~p_tick_cnt)))
    pf_rem = pf_rem & p_tick_cnt
    rej_surge = int(np.sum(pf_rem & (~p_surge)))
    pf_rem = pf_rem & p_surge
    rej_comp = int(np.sum(pf_rem & (~p_comp)))
    pf_rem = pf_rem & p_comp
    rej_sweep = int(np.sum(pf_rem & (~p_sweep)))
    assert rej_tick_cnt + rej_surge + rej_comp + rej_sweep == n_prefilter_rejected

    # Gate D: Non-Overlapping Cooldown (skip t+1..t+5 => entry_ts_ms gap >= 360,000 ms)
    cand_indices = np.flatnonzero(mask_prefilter_pass)
    accepted_indices: List[int] = []
    last_accepted_entry_ms = -10**18
    last_accepted_bar_idx = -10**9

    for idx_i in cand_indices.tolist():
        e_ms = int(entry_ts_all[idx_i])
        if (idx_i - last_accepted_bar_idx) > PREFILTER_COOLDOWN_BARS and (e_ms - last_accepted_entry_ms) >= COOLDOWN_MS:
            accepted_indices.append(idx_i)
            last_accepted_entry_ms = e_ms
            last_accepted_bar_idx = idx_i

    n_final_accepted = len(accepted_indices)
    n_cooldown_excluded = n_prefilter_pass - n_final_accepted
    assert n_prefilter_pass - n_cooldown_excluded == n_final_accepted

    acc_idx = np.asarray(accepted_indices, dtype=np.int64)

    # Verify non-overlapping cooldown invariant strictly on accepted signals
    if acc_idx.size >= 2:
        acc_entry_diffs = np.diff(entry_ts_all[acc_idx])
        if int(np.min(acc_entry_diffs)) < COOLDOWN_MS:
            raise RuntimeError(
                f"[{symbol}] Cooldown violation: min entry_ts_ms diff={int(np.min(acc_entry_diffs))} < {COOLDOWN_MS}"
            )

    # -------------------------------------------------------------------------
    # Construct Strictly Label-Free Opportunity Ledger Rows
    # -------------------------------------------------------------------------
    bar_t_ms_acc = ts[acc_idx]
    decision_ts_ms_acc = bar_t_ms_acc + MS_PER_MIN
    entry_ts_ms_acc = decision_ts_ms_acc
    expiry_ts_ms_acc = bar_t_ms_acc + EXPIRY_OFFSET_MS

    # Strictly Label-Free 6m continuity: ONLY timestamp set membership (ZERO price lookup!)
    cont_6m_acc = np.array(
        [(int(e_ms) in m1_ts_set) and (int(x_ms) in m1_ts_set) for e_ms, x_ms in zip(entry_ts_ms_acc.tolist(), expiry_ts_ms_acc.tolist())],
        dtype=bool,
    )
    n_cont_6m_true = int(np.sum(cont_6m_acc))
    n_cont_6m_false = n_final_accepted - n_cont_6m_true
    assert n_cont_6m_true + n_cont_6m_false == n_final_accepted

    bar_t_dt = pd.to_datetime(bar_t_ms_acc, unit="ms", utc=True)
    entry_dt = pd.to_datetime(entry_ts_ms_acc, unit="ms", utc=True)

    sweep_acc = sweep_pips_15m[acc_idx]
    direction_acc = np.where(sweep_acc > 0.0, "SELL", "BUY")

    o_acc = o_arr[acc_idx]
    h_acc = h_arr[acc_idx]
    l_acc = l_arr[acc_idx]
    c_acc = c_arr[acc_idx]
    bar_t_body_pips_acc = (c_acc - o_acc) / float(pip_size)
    bar_range = np.maximum(h_acc - l_acc, 1e-12)
    upper_wick_ratio = (h_acc - np.maximum(o_acc, c_acc)) / bar_range
    lower_wick_ratio = (np.minimum(o_acc, c_acc) - l_acc) / bar_range
    bar_t_opp_wick_ratio_acc = np.where(sweep_acc > 0.0, upper_wick_ratio, lower_wick_ratio)

    surge_acc = tick_surge_ratio[acc_idx]
    comp_acc = spread_compress_ratio[acc_idx]
    sw_atr_acc = abs_sweep_atr_ratio[acc_idx]

    axis1_bin = assign_disjoint_bins(surge_acc, AXIS1_BINS, "axis1_tick_surge_ratio") if acc_idx.size > 0 else np.array([], dtype=object)
    axis2_bin = assign_disjoint_bins(comp_acc, AXIS2_BINS, "axis2_spread_compress_ratio") if acc_idx.size > 0 else np.array([], dtype=object)
    axis3_bin = assign_disjoint_bins(sw_atr_acc, AXIS3_BINS, "axis3_abs_sweep_atr_ratio") if acc_idx.size > 0 else np.array([], dtype=object)
    cell_id = np.array(
        [f"{a1}|{a2}|{a3}" for a1, a2, a3 in zip(axis1_bin.tolist(), axis2_bin.tolist(), axis3_bin.tolist())],
        dtype=object,
    )

    session_acc = classify_session_utc_hours(entry_dt.hour.to_numpy(dtype=np.int64))
    year_acc = entry_dt.year.to_numpy(dtype=np.int32)

    ledger_df = pd.DataFrame(
        {
            "week_id": np.full(n_final_accepted, WEEK_ID, dtype=object),
            "candidate_id": np.full(n_final_accepted, CANDIDATE_ID, dtype=object),
            "symbol": np.full(n_final_accepted, symbol, dtype=object),
            "bar_t_ms": bar_t_ms_acc.astype(np.int64),
            "bar_t_utc": [t.strftime("%Y-%m-%dT%H:%M:%SZ") for t in bar_t_dt],
            "decision_ts_ms": decision_ts_ms_acc.astype(np.int64),
            "entry_ts_ms": entry_ts_ms_acc.astype(np.int64),
            "entry_ts_utc": [t.strftime("%Y-%m-%dT%H:%M:%SZ") for t in entry_dt],
            "expiry_ts_ms": expiry_ts_ms_acc.astype(np.int64),
            "year_utc": year_acc.astype(np.int32),
            "session_utc": session_acc,
            "direction": direction_acc,
            "continuity_pass_6m": cont_6m_acc.astype(bool),
            "tick_count_t": tick_count[acc_idx].astype(np.int64),
            "tick_median_30m": tick_median_30m[acc_idx].astype(np.float64),
            "tick_surge_ratio": surge_acc.astype(np.float64),
            "pre15m_thinness_ratio": pre15m_thinness_ratio[acc_idx].astype(np.float64),
            "spread_median_t_pips": spread_med_t[acc_idx].astype(np.float64),
            "spread_median_pre15m_pips": spread_med_pre15m[acc_idx].astype(np.float64),
            "spread_compress_ratio": comp_acc.astype(np.float64),
            "spread_now_pips": spread_now_t[acc_idx].astype(np.float64),
            "sweep_pips_15m": sweep_acc.astype(np.float64),
            "atr14_m1_pips": atr14_pips[acc_idx].astype(np.float64),
            "abs_sweep_atr_ratio": sw_atr_acc.astype(np.float64),
            "bar_t_body_pips": bar_t_body_pips_acc.astype(np.float64),
            "bar_t_opp_wick_ratio": bar_t_opp_wick_ratio_acc.astype(np.float64),
            "tick_imbalance_t": tick_imb_t[acc_idx].astype(np.float64),
            "axis1_bin": axis1_bin,
            "axis2_bin": axis2_bin,
            "axis3_bin": axis3_bin,
            "plateau_cell_id": cell_id,
        },
        columns=list(LEDGER_COLUMNS),
    )

    assert_label_free_columns(ledger_df.columns, context=f"ledger/{symbol}")

    # -------------------------------------------------------------------------
    # Label-Free Profile Summary (Breakdowns, Quantiles, 64-Cell Counts)
    # -------------------------------------------------------------------------
    yearly_counts = {str(y): int(np.sum(year_acc == y)) for y in IS_YEARS}
    yearly_cont6m_counts = {str(y): int(np.sum((year_acc == y) & cont_6m_acc)) for y in IS_YEARS}
    session_counts = {s: int(np.sum(session_acc == s)) for s in SESSION_ORDER}
    direction_counts = {
        "BUY": int(np.sum(direction_acc == "BUY")),
        "SELL": int(np.sum(direction_acc == "SELL")),
    }

    quantiles_summary: Dict[str, Dict[str, Optional[float]]] = {}
    for feat in DIAGNOSTIC_QUANTILE_FEATURES:
        vals = ledger_df[feat].to_numpy(dtype=np.float64)
        finite_vals = vals[np.isfinite(vals)]
        if finite_vals.size == 0:
            quantiles_summary[feat] = {"count_finite": 0, "p05": None, "p25": None, "p50": None, "p75": None, "p95": None}
        else:
            qs = np.percentile(finite_vals, [5, 25, 50, 75, 95])
            quantiles_summary[feat] = {
                "count_finite": int(finite_vals.size),
                "p05": round(float(qs[0]), 6),
                "p25": round(float(qs[1]), 6),
                "p50": round(float(qs[2]), 6),
                "p75": round(float(qs[3]), 6),
                "p95": round(float(qs[4]), 6),
            }

    # Full 64-cell disjoint plateau count distribution (all 64 cells explicitly enumerated)
    cell_counts_all: Dict[str, int] = {}
    cell_counts_cont6m: Dict[str, int] = {}
    vc_all = ledger_df["plateau_cell_id"].value_counts().to_dict() if n_final_accepted > 0 else {}
    vc_c6 = (
        ledger_df.loc[ledger_df["continuity_pass_6m"], "plateau_cell_id"].value_counts().to_dict()
        if n_cont_6m_true > 0
        else {}
    )
    for a1_lbl, _, _, _ in AXIS1_BINS:
        for a2_lbl, _, _, _ in AXIS2_BINS:
            for a3_lbl, _, _, _ in AXIS3_BINS:
                cid = f"{a1_lbl}|{a2_lbl}|{a3_lbl}"
                cell_counts_all[cid] = int(vc_all.get(cid, 0))
                cell_counts_cont6m[cid] = int(vc_c6.get(cid, 0))

    counts_arr = np.array(list(cell_counts_all.values()), dtype=np.int64)
    counts_c6_arr = np.array(list(cell_counts_cont6m.values()), dtype=np.int64)

    plateau_64_summary = {
        "total_cells": 64,
        "all_accepted": {
            "total_signals": int(np.sum(counts_arr)),
            "min_cell_n": int(np.min(counts_arr)),
            "p25_cell_n": round(float(np.percentile(counts_arr, 25)), 2),
            "median_cell_n": round(float(np.median(counts_arr)), 2),
            "p75_cell_n": round(float(np.percentile(counts_arr, 75)), 2),
            "max_cell_n": int(np.max(counts_arr)),
            "cells_n_eq_0": int(np.sum(counts_arr == 0)),
            "cells_n_lt_30": int(np.sum(counts_arr < 30)),
            "cells_n_lt_100": int(np.sum(counts_arr < 100)),
            "cells_n_ge_100": int(np.sum(counts_arr >= 100)),
            "cell_counts": cell_counts_all,
        },
        "continuity_pass_6m_only": {
            "total_signals": int(np.sum(counts_c6_arr)),
            "min_cell_n": int(np.min(counts_c6_arr)),
            "median_cell_n": round(float(np.median(counts_c6_arr)), 2),
            "max_cell_n": int(np.max(counts_c6_arr)),
            "cells_n_eq_0": int(np.sum(counts_c6_arr == 0)),
            "cells_n_lt_30": int(np.sum(counts_c6_arr < 30)),
            "cells_n_lt_100": int(np.sum(counts_c6_arr < 100)),
            "cells_n_ge_100": int(np.sum(counts_c6_arr >= 100)),
            "cell_counts": cell_counts_cont6m,
        },
    }

    profile = {
        "symbol": symbol,
        "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
        "pip_size": float(pip_size),
        "is_min_m1_ts_utc": pd.Timestamp(int(ts[0]), unit="ms", tz="UTC").isoformat(),
        "is_max_m1_ts_utc": pd.Timestamp(int(ts[-1]), unit="ms", tz="UTC").isoformat(),
        "is_max_m1_ts_ms": int(ts[-1]),
        "oos_verified_lt_2022": bool(int(ts[-1]) < OOS_START_MS),
        "population_flow": {
            "total_m1_bars": n_total_m1,
            "excluded_history_or_continuity_total": n_fail_history_total,
            "excluded_history_breakdown": {
                "insufficient_lookback_30m": int(np.sum(fail_lookback_30)),
                "history_30m_span_gt_45m": int(np.sum(fail_span_45m)),
                "non_contiguous_15m_m1_or_atr14_invalid": int(np.sum(fail_15m_cont_or_atr_contig)),
                "missing_tick_or_zero_median_or_spread_invalid": int(np.sum(fail_missing_tick_or_denom)),
            },
            "history_and_continuity_ok": n_history_ok,
            "excluded_mandatory_time_total": n_excl_time_total,
            "excluded_mandatory_time_raw_by_window": excl_raw_counts,
            "excluded_mandatory_time_exclusive_by_window": excl_exclusive_counts,
            "excluded_mandatory_time_window_overlaps": window_overlap_count,
            "after_mandatory_time_exclusions": n_after_time,
            "excluded_prefilter_total": n_prefilter_rejected,
            "excluded_prefilter_sequential_breakdown": {
                "fail_tick_count_lt_10": rej_tick_cnt,
                "fail_tick_surge_lt_1_50": rej_surge,
                "fail_spread_compress_gt_0_95": rej_comp,
                "fail_abs_sweep_atr_lt_1_25": rej_sweep,
            },
            "prefilter_passed": n_prefilter_pass,
            "excluded_cooldown": n_cooldown_excluded,
            "final_accepted_signals": n_final_accepted,
            "continuity_pass_6m_true": n_cont_6m_true,
            "continuity_pass_6m_false": n_cont_6m_false,
            "continuity_pass_6m_rate_pct": round((n_cont_6m_true / n_final_accepted) * 100.0, 4) if n_final_accepted > 0 else 0.0,
            "conservation_verified": True,
        },
        "yearly_counts": yearly_counts,
        "yearly_continuity_pass_6m_counts": yearly_cont6m_counts,
        "session_counts": session_counts,
        "direction_counts": direction_counts,
        "feature_quantiles": quantiles_summary,
        "plateau_64_cells": plateau_64_summary,
    }
    return ledger_df, profile


# =============================================================================
# 3. Per-Symbol IS Parquet Loader & Worker (Year-by-Year Low-RAM Tick Scan)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def profile_single_symbol_from_parquet(
    *,
    symbol: str,
    parquet_is_root: str,
    temp_out_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    """Load IS-only Parquet files for one symbol, run Stage 1 profiling, and write per-symbol temp ledger."""
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = PIP_SIZES[symbol]
    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"stage1_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _check_stop(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[stage1/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _check_stop("worker_start")

    # 1. Load IS M1 Parquets (2015..2021)
    m1_frames: List[pd.DataFrame] = []
    m1_files_loaded: List[str] = []
    for yr in years:
        _check_stop(f"load_m1_{yr}")
        p = pq_root / "raw_m1" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS M1 Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False)
        assert_strict_is_parquet_ts(ts_np, context=f"raw_m1/{symbol}/{yr}.parquet")
        m1_frames.append(tbl.to_pandas())
        m1_files_loaded.append(str(p))
        del tbl

    m1_df = pd.concat(m1_frames, ignore_index=True)
    del m1_frames
    gc.collect()

    # 2. Stream IS Tick Parquets year-by-year -> aggregate immediately to M1 bar summaries
    tick_bar_frames: List[pd.DataFrame] = []
    tick_files_loaded: List[str] = []
    total_ticks_processed = 0

    for yr in years:
        _check_stop(f"load_ticks_{yr}")
        p = pq_root / "ticks" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS Tick Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "bid", "ask"])
        t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False)
        t_bid = tbl["bid"].to_numpy(zero_copy_only=False)
        t_ask = tbl["ask"].to_numpy(zero_copy_only=False)
        total_ticks_processed += int(len(t_ts))

        bar_agg = aggregate_ticks_to_m1_features(
            t_ts, t_bid, t_ask, pip_size=pip_size, context=f"ticks/{symbol}/{yr}.parquet"
        )
        tick_bar_frames.append(bar_agg)
        tick_files_loaded.append(str(p))

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    tick_bar_df = pd.concat(tick_bar_frames, ignore_index=True)
    del tick_bar_frames
    gc.collect()

    _check_stop("compute_features")
    ledger_df, profile = compute_causal_features_and_ledger(
        m1_df,
        tick_bar_df,
        symbol=symbol,
        pip_size=pip_size,
    )
    del m1_df, tick_bar_df
    gc.collect()

    assert_label_free_columns(ledger_df.columns, context=f"write_tmp/{symbol}")
    tmp_ledger_path = Path(temp_out_dir) / f"_tmp_ledger_{symbol}.parquet"
    tmp_ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger_df.to_parquet(tmp_ledger_path, engine="pyarrow", compression="zstd", index=False)

    elapsed = time.perf_counter() - t0
    tel = local_guard.telemetry()
    profile["elapsed_sec"] = round(elapsed, 3)
    profile["total_is_ticks_processed"] = total_ticks_processed
    profile["m1_parquet_files_count"] = len(m1_files_loaded)
    profile["tick_parquet_files_count"] = len(tick_files_loaded)
    profile["worker_peak_rss_gib"] = tel["peak_process_tree_rss_gib"]
    profile["tmp_ledger_path"] = str(tmp_ledger_path)
    return profile


# =============================================================================
# 4. Markdown Stage 1 Profile Report Generator (Strictly Label-Free)
# =============================================================================
def render_stage1_profile_report(manifest: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append(f"# {WEEK_ID} Stage 1 Label-Free 構造プロファイリング報告書 (`{CANDIDATE_ID}`)")
    lines.append("")
    lines.append("## 1. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` | `{manifest['order_id']}` |")
    lines.append(f"| `week_id` / `candidate_id` | `{manifest['week_id']}` / `{manifest['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{manifest['strategy_track']}` / `{manifest['stage']}` |")
    lines.append(f"| 生成日時 (JST) | `{manifest['generated_at_jst']}` |")
    lines.append(f"| 実行マシン / Python | `{manifest['machine']}` / `Python {manifest['python_version']}` |")
    lines.append(f"| `oos_locked` / `oos_rows_inspected` | `{manifest['oos_locked']}` / **`{manifest['oos_rows_inspected']}`** |")
    lines.append(f"| `label_free_verified` / `forbidden_columns_present` | `{manifest['label_free_verified']}` / **`0`** |")
    lines.append(f"| 入力マニフェスト v1.3 SHA-256 | `{manifest['input_parquet_manifest']['sha256']}` (42/42 IS Parquet 確認済み) |")
    lines.append(f"| ローカル台帳 Parquet SHA-256 | `{manifest['local_ledgers']['parquet']['sha256']}` (`{manifest['local_ledgers']['parquet']['rows']:,}` 行) |")
    lines.append(f"| ローカル台帳 CSV SHA-256 | `{manifest['local_ledgers']['csv']['sha256']}` (`{manifest['local_ledgers']['csv']['rows']:,}` 行) |")
    lines.append("")
    lines.append("> **純粋 Label-Free 宣言**: 本工程では勝敗・損益・期待値・未来リターンおよび未来バーの価格（`Open[t+1]`, `Open[t+6]` 等）を一切参照・計算・出力していない。`continuity_pass_6m` は `entry_ts_ms` と `expiry_ts_ms` のタイムスタンプ存在のみを検査している。")
    lines.append("")

    lines.append("## 2. 通貨別 母数フロー（100% 保存則一致）")
    lines.append("")
    lines.append("| 通貨 (区分) | 総M1バー | 履歴/連続性除外 | 履歴OK | 4除外帯除外 | 除外帯後 | プレフィルタ除外 | プレフィルタ通過 | クールダウン除外 | 最終受理件数 | `continuity_pass_6m` | 連続率 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym_prof in manifest["symbols"]:
        pf = sym_prof["population_flow"]
        lines.append(
            f"| `{sym_prof['symbol']}` ({sym_prof['tier']}) | {pf['total_m1_bars']:,} | {pf['excluded_history_or_continuity_total']:,} | "
            f"{pf['history_and_continuity_ok']:,} | {pf['excluded_mandatory_time_total']:,} | {pf['after_mandatory_time_exclusions']:,} | "
            f"{pf['excluded_prefilter_total']:,} | {pf['prefilter_passed']:,} | {pf['excluded_cooldown']:,} | "
            f"**{pf['final_accepted_signals']:,}** | **{pf['continuity_pass_6m_true']:,}** | {pf['continuity_pass_6m_rate_pct']:.2f}% |"
        )
    tot = manifest["aggregate_population_flow"]
    lines.append(
        f"| **合計 (3通貨)** | **{tot['total_m1_bars']:,}** | **{tot['excluded_history_or_continuity_total']:,}** | "
        f"**{tot['history_and_continuity_ok']:,}** | **{tot['excluded_mandatory_time_total']:,}** | **{tot['after_mandatory_time_exclusions']:,}** | "
        f"**{tot['excluded_prefilter_total']:,}** | **{tot['prefilter_passed']:,}** | **{tot['excluded_cooldown']:,}** | "
        f"**{tot['final_accepted_signals']:,}** | **{tot['continuity_pass_6m_true']:,}** | **{tot['continuity_pass_6m_rate_pct']:.2f}%** |"
    )
    lines.append("")

    lines.append("### 2.1 必須4除外帯（entry_ts_utc基準・両端含む）帯域別除外内訳")
    lines.append("")
    lines.append("| 通貨 | `TOKYO_FIX_EXCL` (UTC 00:50-01:05) | `LONDON_FIX_EXCL` (London 15:50-16:10) | `NY_CUT_EXCL` (NY 09:50-10:10) | `DAILY_ROLLOVER_EXCL` (UTC 21:50-22:15) | 帯域重複 | 除外合計 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for sym_prof in manifest["symbols"]:
        pf = sym_prof["population_flow"]
        raw = pf["excluded_mandatory_time_raw_by_window"]
        lines.append(
            f"| `{sym_prof['symbol']}` | {raw['TOKYO_FIX_EXCL']:,} | {raw['LONDON_FIX_EXCL']:,} | "
            f"{raw['NY_CUT_EXCL']:,} | {raw['DAILY_ROLLOVER_EXCL']:,} | {pf['excluded_mandatory_time_window_overlaps']:,} | "
            f"{pf['excluded_mandatory_time_total']:,} |"
        )
    lines.append("")

    lines.append("## 3. 年次別（2015–2021）・セッション別（6区分）・方向別 分布")
    lines.append("")
    lines.append("### 3.1 年次別 最終受理件数（括弧内は `continuity_pass_6m=True` 件数）")
    lines.append("")
    lines.append("| 通貨 | 2015 | 2016 | 2017 | 2018 | 2019 | 2020 | 2021 | 合計 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym_prof in manifest["symbols"]:
        yc = sym_prof["yearly_counts"]
        yc6 = sym_prof["yearly_continuity_pass_6m_counts"]
        cells = " | ".join(f"{yc[str(y)]:,} ({yc6[str(y)]:,})" for y in IS_YEARS)
        pf = sym_prof["population_flow"]
        lines.append(f"| `{sym_prof['symbol']}` | {cells} | {pf['final_accepted_signals']:,} ({pf['continuity_pass_6m_true']:,}) |")
    lines.append("")

    lines.append("### 3.2 セッション別（`entry_utc` 6区分）＆方向別（BUY / SELL）")
    lines.append("")
    sess_hdr = " | ".join(f"`{s}`" for s in SESSION_ORDER)
    lines.append(f"| 通貨 | {sess_hdr} | `BUY` | `SELL` |")
    lines.append("|---|" + "---:|" * (len(SESSION_ORDER) + 2))
    for sym_prof in manifest["symbols"]:
        sc = sym_prof["session_counts"]
        dc = sym_prof["direction_counts"]
        s_vals = " | ".join(f"{sc[s]:,}" for s in SESSION_ORDER)
        lines.append(f"| `{sym_prof['symbol']}` | {s_vals} | {dc['BUY']:,} | {dc['SELL']:,} |")
    lines.append("")

    lines.append("## 4. 事前定義 3D Disjoint Plateau 64 セル件数分布（通貨別・Label-Free）")
    lines.append("")
    lines.append("軸定義: `axis1_tick_surge_ratio` (4) × `axis2_spread_compress_ratio` (4) × `axis3_abs_sweep_atr_ratio` (4) = 64 非累積セル。")
    lines.append("")
    lines.append("| 通貨 | 対象 | 総件数 | 最小セル n | 中央セル n | 最大セル n | `n == 0` セル | `n < 30` セル | `n < 100` セル | `n >= 100` セル |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym_prof in manifest["symbols"]:
        p_all = sym_prof["plateau_64_cells"]["all_accepted"]
        p_c6 = sym_prof["plateau_64_cells"]["continuity_pass_6m_only"]
        lines.append(
            f"| `{sym_prof['symbol']}` | 全受理 | {p_all['total_signals']:,} | {p_all['min_cell_n']:,} | "
            f"{p_all['median_cell_n']:.1f} | {p_all['max_cell_n']:,} | {p_all['cells_n_eq_0']} | "
            f"{p_all['cells_n_lt_30']} | {p_all['cells_n_lt_100']} | {p_all['cells_n_ge_100']} |"
        )
        lines.append(
            f"| `{sym_prof['symbol']}` | `6m連続のみ` | {p_c6['total_signals']:,} | {p_c6['min_cell_n']:,} | "
            f"{p_c6['median_cell_n']:.1f} | {p_c6['max_cell_n']:,} | {p_c6['cells_n_eq_0']} | "
            f"{p_c6['cells_n_lt_30']} | {p_c6['cells_n_lt_100']} | {p_c6['cells_n_ge_100']} |"
        )
    lines.append("")

    lines.append("## 5. 特徴量分位点サマリー（`p05 / p25 / p50 / p75 / p95`）")
    lines.append("")
    for sym_prof in manifest["symbols"]:
        lines.append(f"### 5.{manifest['symbols'].index(sym_prof) + 1} `{sym_prof['symbol']}`")
        lines.append("")
        lines.append("| 特徴量 | 有効件数 | p05 | p25 | p50 | p75 | p95 |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        for feat in DIAGNOSTIC_QUANTILE_FEATURES:
            q = sym_prof["feature_quantiles"][feat]
            if q["p50"] is None:
                lines.append(f"| `{feat}` | 0 | — | — | — | — | — |")
            else:
                lines.append(
                    f"| `{feat}` | {q['count_finite']:,} | {q['p05']:.4f} | {q['p25']:.4f} | "
                    f"{q['p50']:.4f} | {q['p75']:.4f} | {q['p95']:.4f} |"
                )
        lines.append("")

    tel = manifest["resource_telemetry"]
    lines.append("## 6. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| 並列ワーカー数 (`max_workers`) | `{manifest['config']['max_workers']}` (内部スレッド全1固定) |")
    lines.append(f"| 総実行時間 | `{manifest['total_elapsed_sec']:.3f} s` |")
    lines.append(f"| ピーク親・子合算 RSS | `{tel['peak_process_tree_rss_gib']:.4f} GiB` (警戒 `22.0 GiB` / 上限 `24.0 GiB`) |")
    lines.append(f"| システム最小空き RAM | `{tel['min_system_avail_ram_gib']:.4f} GiB` (下限 `10.0 GiB`) |")
    lines.append(f"| ピーク CPU 使用率 | `{tel['peak_cpu_percent']:.2f}%` |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={tel['breached']}`, `warning_triggered={tel['warning_triggered']}` |")
    lines.append("")

    return "\n".join(lines) + "\n"


# =============================================================================
# 5. Full IS Orchestrator
# =============================================================================
def run_stage1_profiling(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    parquet_manifest_path: Optional[Path] = DEFAULT_PARQUET_MANIFEST_PATH,
    expected_manifest_sha256: Optional[str] = EXPECTED_PARQUET_MANIFEST_SHA256,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    if workers > 4:
        raise ValueError(f"Stage 1 order caps max_workers <= 4, got {workers}")

    manifest_check: Dict[str, Any] = {"verified": False, "path": None, "sha256": None}
    if parquet_manifest_path is not None:
        if expected_manifest_sha256 is not None:
            ver = verify_sha256(parquet_manifest_path, expected_manifest_sha256, raise_on_mismatch=True)
            manifest_check = {
                "verified": True,
                "path": str(parquet_manifest_path),
                "sha256": ver["actual_sha256"],
            }
        else:
            manifest_check = {
                "verified": True,
                "path": str(parquet_manifest_path),
                "sha256": compute_sha256(parquet_manifest_path),
            }

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = local_ledger_dir / "_tmp_stage1"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.perf_counter()
    sym_profiles: List[Dict[str, Any]] = []

    try:
        if workers == 1 or len(symbols) == 1:
            with ResourceGuard(
                max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
                warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
                min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
                evidence_dir=local_ledger_dir,
                label="stage1_liqshift_001",
                poll_interval_sec=0.5,
                enforce_threads=True,
            ) as guard:
                for sym in symbols:
                    guard.check_can_submit(stage=f"before_{sym}")
                    prof = profile_single_symbol_from_parquet(
                        symbol=sym,
                        parquet_is_root=str(parquet_is_root),
                        temp_out_dir=str(tmp_dir),
                        years=tuple(years),
                    )
                    sym_profiles.append(prof)
            telemetry = guard.telemetry()
        else:
            with multiprocessing.Manager() as mp_manager:
                stop_evt = mp_manager.Event()
                commit_lock = mp_manager.Lock()
                with ResourceGuard(
                    max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
                    warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
                    min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
                    evidence_dir=local_ledger_dir,
                    label="stage1_liqshift_001",
                    poll_interval_sec=0.5,
                    enforce_threads=True,
                    shared_stop_event=stop_evt,
                    commit_stop_lock=commit_lock,
                ) as guard:
                    pending = deque(symbols)
                    in_flight: Dict[Future[Dict[str, Any]], str] = {}
                    with ProcessPoolExecutor(
                        max_workers=min(workers, len(symbols)),
                        initializer=_worker_init,
                    ) as executor:
                        try:
                            while pending or in_flight:
                                while pending and len(in_flight) < min(workers, len(symbols)):
                                    sym_next = pending[0]
                                    guard.check_can_submit(stage=f"submit_{sym_next}")
                                    pending.popleft()
                                    fut = executor.submit(
                                        profile_single_symbol_from_parquet,
                                        symbol=sym_next,
                                        parquet_is_root=str(parquet_is_root),
                                        temp_out_dir=str(tmp_dir),
                                        years=tuple(years),
                                        shared_stop_event=stop_evt,
                                        commit_stop_lock=commit_lock,
                                    )
                                    in_flight[fut] = sym_next

                                if not in_flight:
                                    break

                                done, _ = wait(in_flight.keys(), timeout=0.05, return_when=FIRST_COMPLETED)
                                guard.raise_if_breached()
                                for fut in done:
                                    sym_done = in_flight.pop(fut)
                                    prof = fut.result()
                                    sym_profiles.append(prof)
                                    pf = prof["population_flow"]
                                    print(
                                        f"[STAGE1_PASS] {sym_done}: m1={pf['total_m1_bars']:,}, "
                                        f"ticks={prof['total_is_ticks_processed']:,}, "
                                        f"accepted={pf['final_accepted_signals']:,}, "
                                        f"cont6m={pf['continuity_pass_6m_true']:,} "
                                        f"({pf['continuity_pass_6m_rate_pct']:.2f}%), "
                                        f"elapsed={prof['elapsed_sec']:.1f}s",
                                        flush=True,
                                    )
                                if done:
                                    guard.check(stage="after_symbol_complete", halt_on_warning=bool(pending))
                        except BaseException:
                            guard.signal_stop()
                            pending.clear()
                            for f_rem in list(in_flight.keys()):
                                f_rem.cancel()
                            if in_flight:
                                wait(in_flight.keys(), timeout=15.0)
                            raise
                telemetry = guard.telemetry()

        # Combine per-symbol ledgers in deterministic symbol order
        sym_order = {s: i for i, s in enumerate(symbols)}
        sym_profiles.sort(key=lambda p: sym_order.get(p["symbol"], 999))

        ledger_parts = [pd.read_parquet(p["tmp_ledger_path"]) for p in sym_profiles]
        full_ledger = pd.concat(ledger_parts, ignore_index=True)
        del ledger_parts
        assert_label_free_columns(full_ledger.columns, context="final_combined_ledger")

        # Write local SSD-only ledgers (Parquet + CSV, LF line endings)
        ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet"
        ledger_csv_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_liqshift_001.csv"

        full_ledger.to_parquet(ledger_pq_path, engine="pyarrow", compression="zstd", index=False)
        full_ledger.to_csv(ledger_csv_path, index=False, lineterminator="\n", encoding="utf-8")

        pq_sha = compute_sha256(ledger_pq_path)
        csv_sha = compute_sha256(ledger_csv_path)
        pq_bytes = ledger_pq_path.stat().st_size
        csv_bytes = ledger_csv_path.stat().st_size
        total_rows = int(len(full_ledger))
        del full_ledger
        gc.collect()
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # Remove transient tmp path field from profiles
    for p in sym_profiles:
        p.pop("tmp_ledger_path", None)

    # Aggregate population flow across all symbols
    agg_keys = (
        "total_m1_bars",
        "excluded_history_or_continuity_total",
        "history_and_continuity_ok",
        "excluded_mandatory_time_total",
        "after_mandatory_time_exclusions",
        "excluded_prefilter_total",
        "prefilter_passed",
        "excluded_cooldown",
        "final_accepted_signals",
        "continuity_pass_6m_true",
        "continuity_pass_6m_false",
    )
    agg_flow = {k: sum(p["population_flow"][k] for p in sym_profiles) for k in agg_keys}
    agg_flow["continuity_pass_6m_rate_pct"] = (
        round((agg_flow["continuity_pass_6m_true"] / agg_flow["final_accepted_signals"]) * 100.0, 4)
        if agg_flow["final_accepted_signals"] > 0
        else 0.0
    )
    assert agg_flow["final_accepted_signals"] == total_rows
    assert agg_flow["total_m1_bars"] - agg_flow["excluded_history_or_continuity_total"] == agg_flow["history_and_continuity_ok"]
    assert agg_flow["history_and_continuity_ok"] - agg_flow["excluded_mandatory_time_total"] == agg_flow["after_mandatory_time_exclusions"]
    assert agg_flow["after_mandatory_time_exclusions"] - agg_flow["excluded_prefilter_total"] == agg_flow["prefilter_passed"]
    assert agg_flow["prefilter_passed"] - agg_flow["excluded_cooldown"] == agg_flow["final_accepted_signals"]
    assert agg_flow["continuity_pass_6m_true"] + agg_flow["continuity_pass_6m_false"] == agg_flow["final_accepted_signals"]

    total_elapsed = time.perf_counter() - t0

    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "packages": {
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "pyarrow": pa.__version__,
        },
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "label_free_verified": True,
        "forbidden_columns_checked": sorted(FORBIDDEN_STAGE1_COLUMNS),
        "ledger_columns": list(LEDGER_COLUMNS),
        "input_parquet_manifest": manifest_check,
        "config": {
            "symbols": list(symbols),
            "years": list(years),
            "max_workers": workers,
            "prefilter": {
                "tick_count_t_min": PREFILTER_TICK_COUNT_T_MIN,
                "tick_surge_ratio_min": PREFILTER_TICK_SURGE_RATIO_MIN,
                "spread_compress_ratio_max": PREFILTER_SPREAD_COMPRESS_RATIO_MAX,
                "abs_sweep_atr_ratio_min": PREFILTER_ABS_SWEEP_ATR_RATIO_MIN,
                "cooldown_bars": PREFILTER_COOLDOWN_BARS,
                "cooldown_ms": COOLDOWN_MS,
                "require_15m_m1_continuity": True,
                "require_30m_history_max_span_min": 45,
            },
            "mandatory_time_exclusions": [
                {"name": w["name"], "tz": w["tz"], "start_min": w["start_min"], "end_min": w["end_min"]}
                for w in EXCLUSION_WINDOWS
            ],
            "pre_registered_3d_plateau_axes": {
                "axis1_tick_surge_ratio": [b[0] for b in AXIS1_BINS],
                "axis2_spread_compress_ratio": [b[0] for b in AXIS2_BINS],
                "axis3_abs_sweep_atr_ratio": [b[0] for b in AXIS3_BINS],
            },
        },
        "local_ledgers": {
            "storage_policy": "LOCAL_SSD_ONLY (excluded from Git and Google Drive)",
            "parquet": {
                "path": str(ledger_pq_path),
                "rows": total_rows,
                "size_bytes": pq_bytes,
                "sha256": pq_sha,
            },
            "csv": {
                "path": str(ledger_csv_path),
                "rows": total_rows,
                "size_bytes": csv_bytes,
                "sha256": csv_sha,
            },
        },
        "total_elapsed_sec": round(total_elapsed, 3),
        "resource_telemetry": telemetry,
        "aggregate_population_flow": agg_flow,
        "symbols": sym_profiles,
    }

    # Write lightweight canonical artifacts (strict allow_nan=False JSON + LF Markdown)
    repo_manifest_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_2027w02.json"
    repo_report_path = repo_out_dir / "GSR-2027W02_Stage1_Profile_Report.md"

    manifest_sha = write_strict_json(repo_manifest_path, manifest)
    report_text = render_stage1_profile_report(manifest)
    with repo_report_path.open("w", encoding="utf-8", newline="\n") as rf:
        rf.write(report_text)
    report_sha = compute_sha256(repo_report_path)

    # Deploy byte-identical copies to Google Drive Stage 1 folder if configured
    drive_artifacts: Dict[str, Any] = {}
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        drv_manifest = drive_stage1_dir / repo_manifest_path.name
        drv_report = drive_stage1_dir / repo_report_path.name
        shutil.copy2(repo_manifest_path, drv_manifest)
        shutil.copy2(repo_report_path, drv_report)
        drv_m_sha = compute_sha256(drv_manifest)
        drv_r_sha = compute_sha256(drv_report)
        assert drv_m_sha == manifest_sha, f"Drive manifest copy SHA mismatch: {drv_m_sha} vs {manifest_sha}"
        assert drv_r_sha == report_sha, f"Drive report copy SHA mismatch: {drv_r_sha} vs {report_sha}"
        drive_artifacts = {
            "manifest": {"path": str(drv_manifest), "sha256": drv_m_sha},
            "report": {"path": str(drv_report), "sha256": drv_r_sha},
        }

    return {
        "manifest": manifest,
        "repo_manifest": {"path": str(repo_manifest_path), "sha256": manifest_sha, "size_bytes": repo_manifest_path.stat().st_size},
        "repo_report": {"path": str(repo_report_path), "sha256": report_sha, "size_bytes": repo_report_path.stat().st_size},
        "drive_artifacts": drive_artifacts,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="GSR-2027W02 Stage 1 Pure Label-Free Profiling for GSR-LIQSHIFT-001"
    )
    parser.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    parser.add_argument("--parquet-manifest-path", type=Path, default=DEFAULT_PARQUET_MANIFEST_PATH)
    parser.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    parser.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    parser.add_argument("--drive-stage1-dir", type=Path, default=DEFAULT_DRIVE_STAGE1_DIR)
    parser.add_argument("--no-drive-copy", action="store_true")
    parser.add_argument("--symbols", nargs="+", default=list(DEFAULT_SYMBOLS))
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    args = parser.parse_args(argv)

    out = run_stage1_profiling(
        parquet_is_root=args.parquet_is_root,
        parquet_manifest_path=args.parquet_manifest_path,
        expected_manifest_sha256=EXPECTED_PARQUET_MANIFEST_SHA256,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage1_dir=None if args.no_drive_copy else args.drive_stage1_dir,
        symbols=tuple(args.symbols),
        max_workers=args.max_workers,
    )
    m = out["manifest"]
    tot = m["aggregate_population_flow"]
    tel = m["resource_telemetry"]
    print(
        f"[ALL_PASS] total_accepted={tot['final_accepted_signals']:,} "
        f"cont6m={tot['continuity_pass_6m_true']:,} ({tot['continuity_pass_6m_rate_pct']:.2f}%) "
        f"elapsed={m['total_elapsed_sec']:.1f}s "
        f"peak_rss={tel['peak_process_tree_rss_gib']:.3f}GiB "
        f"min_avail={tel['min_system_avail_ram_gib']:.3f}GiB "
        f"manifest_sha256={out['repo_manifest']['sha256']} "
        f"report_sha256={out['repo_report']['sha256']}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
