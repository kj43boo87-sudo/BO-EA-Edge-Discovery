#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w02/stage1_profile_gsr_evtopen_001.py

TASK_B of Order GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT:
GSR-2027W02 Stage 1 Pure Label-Free Profiling & Opportunity Ledger Builder for GSR-EVTOPEN-001
(Untapped Institutional Event Boundaries x Full-Tick Microstructure, BO_STANDARD 5m).

4 Untapped Event Boundaries (Zero overlap with frozen/viewed fixes):
  1. TOKYO_EQUITY_OPEN : Asia/Tokyo       decision 08:59 -> entry 09:00 -> expiry 09:05
  2. EU_CASH_OPEN      : Europe/London    decision 07:59 -> entry 08:00 -> expiry 08:05
  3. ECB_REF_FIX       : Europe/Berlin    decision 14:14 -> entry 14:15 -> expiry 14:20
  4. NY_EQUITY_OPEN    : America/New_York decision 09:29 -> entry 09:30 -> expiry 09:35

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Parquet files (2015-01-01 .. 2021-12-31 UTC) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on EVERY Parquet table.
2. STRICTLY LABEL-FREE:
   - ZERO win/loss/EV/PnL/future-price computation or output (enforces FORBIDDEN_STAGE1_COLUMNS == empty).
   - continuity_pass_6m inspects ONLY M1 timestamp set membership (zero price lookups).
3. ZERO LOOKAHEAD:
   - Every feature uses strictly M1 bars <= t and ticks strictly < t_ms + 60,000.
4. ANTI-OVERLAP ASSERTION:
   - Runtime-asserts strictly 0 overlaps with the 4 permanently frozen/viewed bands.
5. RESOURCE COEXISTENCE:
   - Uses frozen gsr_audit_core.resource_guard.ResourceGuard (warning=22 GiB, hard=24 GiB, avail floor=10 GiB),
     max_workers <= 4, internal single-thread pinning, float64 precision, pure LF outputs.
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
import multiprocessing
import platform
import shutil
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple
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
    PIP_SIZES,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, dumps_strict_json, verify_sha256, write_strict_json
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
ORDER_ID = "GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT"
TASK_ID = "TASK_B_STAGE1_GSR_EVTOPEN_001_LABEL_FREE"
WEEK_ID = "GSR-2027W02"
CANDIDATE_ID = "GSR-EVTOPEN-001"
STRATEGY_TRACK = "BO_STANDARD"
STAGE_NAME = "STAGE1_EVTOPEN001_LABEL_FREE"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
MS_PER_MIN = 60_000
MS_FIRST45S = 45_000
EXPIRY_OFFSET_MS = 360_000  # bar_t_ms + 360,000 = Open[t+6] (exact 300s after entry Open[t+1])
IS_YEARS = tuple(range(2015, 2022))

DEFAULT_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS: Tuple[str, ...] = ("AUDJPY",)
SECONDARY_SYMBOLS: Tuple[str, ...] = ("EURUSD", "USDJPY")

NORMAL_SPREAD_CAPS_PIPS: Dict[str, float] = {
    "AUDJPY": 0.80,
    "EURUSD": 0.40,
    "USDJPY": 0.40,
}

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_PARQUET_MANIFEST_PATH = DEFAULT_PARQUET_IS_ROOT / "parquet_is_manifest.json"
EXPECTED_PARQUET_MANIFEST_SHA256 = "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7"
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w02"
DEFAULT_DRIVE_STAGE1_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)

# 4 Untapped Institutional Event Boundaries (matched strictly on entry_ts_ms in event's IANA TZ)
EVENT_BOUNDARIES: Tuple[Dict[str, Any], ...] = (
    {
        "event_id": "TOKYO_EQUITY_OPEN",
        "tz": "Asia/Tokyo",
        "decision_hhmm": "08:59",
        "entry_hour": 9,
        "entry_minute": 0,
        "entry_hhmm": "09:00",
        "expiry_hhmm": "09:05",
    },
    {
        "event_id": "EU_CASH_OPEN",
        "tz": "Europe/London",
        "decision_hhmm": "07:59",
        "entry_hour": 8,
        "entry_minute": 0,
        "entry_hhmm": "08:00",
        "expiry_hhmm": "08:05",
    },
    {
        "event_id": "ECB_REF_FIX",
        "tz": "Europe/Berlin",
        "decision_hhmm": "14:14",
        "entry_hour": 14,
        "entry_minute": 15,
        "entry_hhmm": "14:15",
        "expiry_hhmm": "14:20",
    },
    {
        "event_id": "NY_EQUITY_OPEN",
        "tz": "America/New_York",
        "decision_hhmm": "09:29",
        "entry_hour": 9,
        "entry_minute": 30,
        "entry_hhmm": "09:30",
        "expiry_hhmm": "09:35",
    },
)
EVENT_IDS: Tuple[str, ...] = tuple(e["event_id"] for e in EVENT_BOUNDARIES)

# Permanently Frozen / Viewed Bands (runtime assertion requires strictly 0 overlaps!)
FROZEN_VIEWED_BANDS: Tuple[Dict[str, Any], ...] = (
    {"name": "TOKYO_FIX_FROZEN", "tz": "Asia/Tokyo", "start_min": 9 * 60 + 30, "end_min": 10 * 60 + 15},
    {"name": "LONDON_FIX_FROZEN", "tz": "Europe/London", "start_min": 15 * 60 + 30, "end_min": 16 * 60 + 15},
    {"name": "NY_CUT_FROZEN", "tz": "America/New_York", "start_min": 9 * 60 + 50, "end_min": 10 * 60 + 10},
    {"name": "DAILY_ROLLOVER_FROZEN", "tz": "UTC", "start_min": 21 * 60 + 50, "end_min": 22 * 60 + 15},
)

# Pre-registered Coarse Disjoint Slices (Anti-TRAP-07: 3x3 = 9-cell 2D grid + Normal/Wide spread)
AXIS1_MOVE_ATR_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("[0.00,1.50)", 0.0, 1.50, False),
    ("[1.50,3.00)", 1.50, 3.00, False),
    ("[3.00,inf)", 3.00, float("inf"), True),
)
AXIS2_TWAP_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("[0.00,0.35)", -1e-12, 0.35, False),
    ("[0.35,0.55)", 0.35, 0.55, False),
    ("[0.55,1.00]", 0.55, 1.0 + 1e-9, True),
)
AXIS3_SPREAD_LEVELS: Tuple[str, ...] = ("NORMAL_SPREAD", "WIDE_SPREAD")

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
    "event_id",
    "event_tz",
    "bar_t_ms",
    "bar_t_utc",
    "decision_ts_ms",
    "entry_ts_ms",
    "entry_ts_utc",
    "entry_local_iso",
    "expiry_ts_ms",
    "year_utc",
    "day_of_week",
    "is_month_end_bday",
    "is_dst_active",
    "continuity_pass_6m",
    "pre_15m_move_pips",
    "pre_15m_abs_move_pips",
    "pre_15m_range_pips",
    "atr14_m1_pips",
    "pre_15m_move_atr",
    "pre_15m_path_efficiency",
    "w_twap_5m_ratio",
    "pre_15m_peak_age_ratio",
    "bar_t_opp_wick_ratio",
    "tick_count_t",
    "tick_median_pre15m",
    "tick_surge_ratio_15m",
    "ticks_first45s",
    "ticks_last15s",
    "tick_decel_last15s_ratio",
    "spread_now_pips",
    "spread_median_t_pips",
    "spread_median_pre15m_pips",
    "spread_compress_ratio",
    "normal_spread_flag",
    "tick_imbalance_t",
    "pre_event_drift_sign",
    "dir_reversion",
    "dir_continuation",
    "axis1_move_bin",
    "axis2_twap_bin",
    "axis3_spread_bin",
    "grid_9cell_id",
)

DIAGNOSTIC_QUANTILE_FEATURES: Tuple[str, ...] = (
    "pre_15m_move_atr",
    "pre_15m_path_efficiency",
    "w_twap_5m_ratio",
    "pre_15m_peak_age_ratio",
    "bar_t_opp_wick_ratio",
    "tick_count_t",
    "tick_surge_ratio_15m",
    "tick_decel_last15s_ratio",
    "spread_now_pips",
    "spread_compress_ratio",
    "tick_imbalance_t",
)


# =============================================================================
# 2. Pure Causal Helpers & Runtime Invariant Assertions
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "evtopen001_ledger") -> None:
    col_set = {str(c).strip().lower() for c in columns}
    overlap = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if overlap:
        raise RuntimeError(f"[{context}] LABEL-FREE VIOLATION: forbidden columns detected: {overlap}")


def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}")


def assert_zero_overlap_with_frozen_bands(entry_ts_ms: np.ndarray, context: str = "anti_overlap") -> Dict[str, int]:
    """
    Runtime assertion verifying strictly 0 overlaps between extracted entry_ts_ms and the
    4 permanently frozen/viewed bands (Tokyo Fix, London Fix, NY Cut, Daily Rollover).
    """
    arr = np.asarray(entry_ts_ms, dtype=np.int64)
    counts: Dict[str, int] = {}
    if arr.size == 0:
        for b in FROZEN_VIEWED_BANDS:
            counts[b["name"]] = 0
        return counts

    ts_utc = pd.to_datetime(arr, unit="ms", utc=True)
    for b in FROZEN_VIEWED_BANDS:
        tz_name = b["tz"]
        ts_loc = ts_utc if tz_name == "UTC" else ts_utc.tz_convert(ZoneInfo(tz_name))
        mod = (ts_loc.hour.to_numpy(dtype=np.int32) * 60) + ts_loc.minute.to_numpy(dtype=np.int32)
        hit = (mod >= b["start_min"]) & (mod <= b["end_min"])
        n_hit = int(np.sum(hit))
        counts[b["name"]] = n_hit
        if n_hit > 0:
            first_ts = ts_utc[hit][0].isoformat()
            raise RuntimeError(
                f"[{context}] ANTI-OVERLAP VIOLATION: {n_hit} row(s) overlapped frozen/viewed band "
                f"{b['name']} (first={first_ts})."
            )
    return counts


def is_month_end_business_day(d: date) -> bool:
    """Deterministic calendar predicate: True iff d is a weekday (Mon-Fri) and the last weekday of its month."""
    if d.weekday() >= 5:
        return False
    nxt = d + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt.month != d.month


def assign_disjoint_bins(
    values: np.ndarray,
    bins: Tuple[Tuple[str, float, float, bool], ...],
    axis_name: str,
) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    out = np.full(arr.shape, "", dtype=object)
    for label, lo, hi, inc_hi in bins:
        mask = ((arr >= lo) & (arr <= hi)) if inc_hi else ((arr >= lo) & (arr < hi))
        out[mask] = label
    if bool(np.any(out == "")):
        bad = arr[out == ""][:5].tolist()
        raise ValueError(f"[{axis_name}] Values outside disjoint bins: {bad}")
    return out


def identify_event_decision_bars(m1_ts_ms: np.ndarray) -> pd.DataFrame:
    """
    Identify all M1 bars t whose entry timestamp (entry_ts_ms = t_ms + 60,000) matches one of the
    4 untapped institutional event boundaries on a local weekday (Mon-Fri), using exact ZoneInfo DST.

    Returns DataFrame with columns:
      m1_idx, bar_t_ms, entry_ts_ms, event_id, event_tz, entry_local_iso,
      day_of_week, is_month_end_bday, is_dst_active.
    """
    ts = np.asarray(m1_ts_ms, dtype=np.int64)
    assert_strict_is_ts(ts, context="identify_events/m1_ts")
    if ts.size == 0:
        return pd.DataFrame(
            columns=[
                "m1_idx", "bar_t_ms", "entry_ts_ms", "event_id", "event_tz",
                "entry_local_iso", "day_of_week", "is_month_end_bday", "is_dst_active",
            ]
        )

    entry_all = ts + MS_PER_MIN
    entry_utc_idx = pd.to_datetime(entry_all, unit="ms", utc=True)

    matched_frames: List[pd.DataFrame] = []
    for ev in EVENT_BOUNDARIES:
        tz_obj = ZoneInfo(ev["tz"])
        loc = entry_utc_idx.tz_convert(tz_obj)
        dow = loc.day_of_week.to_numpy(dtype=np.int32)
        hr = loc.hour.to_numpy(dtype=np.int32)
        mn = loc.minute.to_numpy(dtype=np.int32)

        hit_mask = (dow < 5) & (hr == ev["entry_hour"]) & (mn == ev["entry_minute"])
        hit_indices = np.flatnonzero(hit_mask)
        if hit_indices.size == 0:
            continue

        loc_hit = loc[hit_indices]
        local_isos: List[str] = []
        month_end_flags: List[bool] = []
        dst_flags: List[bool] = []
        for dt_val in loc_hit:
            py_dt = dt_val.to_pydatetime()
            local_isos.append(py_dt.isoformat())
            month_end_flags.append(is_month_end_business_day(py_dt.date()))
            dst_off = py_dt.dst()
            dst_flags.append(bool(dst_off is not None and dst_off.total_seconds() != 0.0))

        matched_frames.append(
            pd.DataFrame(
                {
                    "m1_idx": hit_indices.astype(np.int64),
                    "bar_t_ms": ts[hit_indices].astype(np.int64),
                    "entry_ts_ms": entry_all[hit_indices].astype(np.int64),
                    "event_id": np.full(hit_indices.size, ev["event_id"], dtype=object),
                    "event_tz": np.full(hit_indices.size, ev["tz"], dtype=object),
                    "entry_local_iso": local_isos,
                    "day_of_week": dow[hit_indices].astype(np.int32),
                    "is_month_end_bday": np.array(month_end_flags, dtype=bool),
                    "is_dst_active": np.array(dst_flags, dtype=bool),
                }
            )
        )

    if not matched_frames:
        return pd.DataFrame(
            columns=[
                "m1_idx", "bar_t_ms", "entry_ts_ms", "event_id", "event_tz",
                "entry_local_iso", "day_of_week", "is_month_end_bday", "is_dst_active",
            ]
        )

    out = pd.concat(matched_frames, ignore_index=True)
    out = out.sort_values(["bar_t_ms", "event_id"], kind="mergesort", ignore_index=True)
    return out


def aggregate_targeted_ticks_for_evtopen(
    target_bar_ts_ms: np.ndarray,
    tick_ts_ms: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    *,
    pip_size: float,
    context: str = "ticks_evtopen",
) -> pd.DataFrame:
    """
    Strictly causal tick aggregation ONLY for target M1 bars [t_ms, t_ms + 60,000).
    NEVER reads or touches ticks with ts_ms >= t_ms + 60,000 for bar t.

    Computes per target bar:
      timestamp_ms, tick_count, spread_median_pips, spread_now_pips, tick_imbalance,
      ticks_first45s, ticks_last15s, tick_decel_last15s_ratio (NaN when ticks_first45s == 0!).
    """
    t_bars = np.unique(np.asarray(target_bar_ts_ms, dtype=np.int64))
    ts = np.asarray(tick_ts_ms, dtype=np.int64)
    bid = np.asarray(tick_bid, dtype=np.float64)
    ask = np.asarray(tick_ask, dtype=np.float64)

    assert_strict_is_ts(t_bars, context=f"{context}/targets")
    assert_strict_is_ts(ts, context=f"{context}/ticks")

    if t_bars.size == 0 or ts.size == 0:
        return pd.DataFrame(
            {
                "timestamp_ms": np.array([], dtype=np.int64),
                "tick_count": np.array([], dtype=np.int64),
                "spread_median_pips": np.array([], dtype=np.float64),
                "spread_now_pips": np.array([], dtype=np.float64),
                "tick_imbalance": np.array([], dtype=np.float64),
                "ticks_first45s": np.array([], dtype=np.int64),
                "ticks_last15s": np.array([], dtype=np.int64),
                "tick_decel_last15s_ratio": np.array([], dtype=np.float64),
            }
        )

    if not bool(np.all(ts[:-1] <= ts[1:])):
        ord_i = np.argsort(ts, kind="mergesort")
        ts = ts[ord_i]
        bid = bid[ord_i]
        ask = ask[ord_i]

    bar_ts = (ts // MS_PER_MIN) * MS_PER_MIN
    pos = np.searchsorted(t_bars, bar_ts)
    hit = (pos < t_bars.size) & (t_bars[np.minimum(pos, t_bars.size - 1)] == bar_ts)
    if not bool(np.any(hit)):
        return pd.DataFrame(
            {
                "timestamp_ms": np.array([], dtype=np.int64),
                "tick_count": np.array([], dtype=np.int64),
                "spread_median_pips": np.array([], dtype=np.float64),
                "spread_now_pips": np.array([], dtype=np.float64),
                "tick_imbalance": np.array([], dtype=np.float64),
                "ticks_first45s": np.array([], dtype=np.int64),
                "ticks_last15s": np.array([], dtype=np.int64),
                "tick_decel_last15s_ratio": np.array([], dtype=np.float64),
            }
        )

    m_bar = bar_ts[hit]
    m_off = ts[hit] - m_bar
    if int(np.min(m_off)) < 0 or int(np.max(m_off)) >= MS_PER_MIN:
        raise RuntimeError(f"[{context}] Intra-bar tick offset out of [0, 60000).")

    m_bid = bid[hit]
    m_ask = ask[hit]
    m_mid = 0.5 * (m_bid + m_ask)
    m_sp = (m_ask - m_bid) / float(pip_size)

    chg = np.flatnonzero(np.diff(m_bar) != 0) + 1
    starts = np.concatenate((np.array([0], dtype=np.int64), chg))
    ends = np.concatenate((chg, np.array([m_bar.size], dtype=np.int64)))

    n_grp = int(starts.size)
    out_ts = np.empty(n_grp, dtype=np.int64)
    out_cnt = np.empty(n_grp, dtype=np.int64)
    out_sp_med = np.empty(n_grp, dtype=np.float64)
    out_sp_now = np.empty(n_grp, dtype=np.float64)
    out_imb = np.empty(n_grp, dtype=np.float64)
    out_f45 = np.empty(n_grp, dtype=np.int64)
    out_l15 = np.empty(n_grp, dtype=np.int64)
    out_decel = np.full(n_grp, np.nan, dtype=np.float64)

    for g_i, (s_i, e_i) in enumerate(zip(starts.tolist(), ends.tolist())):
        out_ts[g_i] = int(m_bar[s_i])
        cnt = e_i - s_i
        out_cnt[g_i] = cnt

        sp_g = m_sp[s_i:e_i]
        out_sp_med[g_i] = float(np.median(sp_g))
        out_sp_now[g_i] = float(sp_g[-1])

        mid_g = m_mid[s_i:e_i]
        if cnt >= 2:
            dm = np.diff(mid_g)
            nu = int(np.sum(dm > 0.0))
            nd = int(np.sum(dm < 0.0))
            out_imb[g_i] = float(nu - nd) / float(max(nu + nd, 1))
        else:
            out_imb[g_i] = 0.0

        off_g = m_off[s_i:e_i]
        split_k = int(np.searchsorted(off_g, MS_FIRST45S, side="left"))
        n_f45 = split_k
        n_l15 = cnt - split_k
        out_f45[g_i] = n_f45
        out_l15[g_i] = n_l15
        # Strictly NaN when ticks_first45s == 0 (prevents 1e-9 spike!)
        if n_f45 > 0:
            out_decel[g_i] = (n_l15 / 15.0) / (n_f45 / 45.0)

    return pd.DataFrame(
        {
            "timestamp_ms": out_ts,
            "tick_count": out_cnt,
            "spread_median_pips": out_sp_med,
            "spread_now_pips": out_sp_now,
            "tick_imbalance": out_imb,
            "ticks_first45s": out_f45,
            "ticks_last15s": out_l15,
            "tick_decel_last15s_ratio": out_decel,
        }
    )


def build_evtopen_stage1_ledger_for_symbol(
    m1_df: pd.DataFrame,
    tick_bar_df: pd.DataFrame,
    *,
    symbol: str,
    pip_size: float,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure causal, strictly Label-Free Stage 1 feature & ledger engine for GSR-EVTOPEN-001 (one symbol).
    """
    m1 = m1_df[["timestamp_ms", "open", "high", "low", "close"]].copy()
    m1["timestamp_ms"] = m1["timestamp_ms"].astype(np.int64)
    for c in ("open", "high", "low", "close"):
        m1[c] = m1[c].astype(np.float64)
    if not m1["timestamp_ms"].is_monotonic_increasing:
        m1 = m1.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    ts = m1["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    o_arr = m1["open"].to_numpy(dtype=np.float64, copy=False)
    h_arr = m1["high"].to_numpy(dtype=np.float64, copy=False)
    l_arr = m1["low"].to_numpy(dtype=np.float64, copy=False)
    c_arr = m1["close"].to_numpy(dtype=np.float64, copy=False)
    assert_strict_is_ts(ts, context=f"evtopen_m1/{symbol}")

    # Strictly Label-Free timestamp set ONLY (ZERO future price access!)
    m1_ts_set = frozenset(ts.tolist())

    ev_df = identify_event_decision_bars(ts)
    total_event_bars = int(len(ev_df))

    # Build fast tick lookup map by timestamp_ms
    tk_map: Dict[int, Tuple[int, float, float, float, int, int, float]] = {}
    if len(tick_bar_df) > 0:
        for row_t in tick_bar_df.itertuples(index=False):
            tk_map[int(row_t.timestamp_ms)] = (
                int(row_t.tick_count),
                float(row_t.spread_median_pips),
                float(row_t.spread_now_pips),
                float(row_t.tick_imbalance),
                int(row_t.ticks_first45s),
                int(row_t.ticks_last15s),
                float(row_t.tick_decel_last15s_ratio),
            )

    normal_cap = NORMAL_SPREAD_CAPS_PIPS[symbol]
    inv_pip = 1.0 / float(pip_size)

    excl_insufficient_hist = 0
    excl_non_contiguous_15m = 0
    excl_zero_atr = 0
    excl_missing_ticks_or_spread = 0

    records: List[Dict[str, Any]] = []
    for ev_row in ev_df.itertuples(index=False):
        idx_t = int(ev_row.m1_idx)
        bar_t_ms = int(ev_row.bar_t_ms)
        entry_ts_ms = int(ev_row.entry_ts_ms)
        expiry_ts_ms = bar_t_ms + EXPIRY_OFFSET_MS

        if idx_t < 15:
            excl_insufficient_hist += 1
            continue

        # Strict 15-bar 1-minute continuity on [t-14..t] AND continuous prev bar t-15 for ATR14
        if (ts[idx_t] - ts[idx_t - 14]) != 14 * MS_PER_MIN or (ts[idx_t - 14] - ts[idx_t - 15]) != MS_PER_MIN:
            excl_non_contiguous_15m += 1
            continue

        # ATR14 strictly on bars [t-14 .. t-1] with continuous prevC [t-15 .. t-2]
        h_14 = h_arr[idx_t - 14 : idx_t]
        l_14 = l_arr[idx_t - 14 : idx_t]
        pc_14 = c_arr[idx_t - 15 : idx_t - 1]
        tr_14 = np.maximum(h_14 - l_14, np.maximum(np.abs(h_14 - pc_14), np.abs(l_14 - pc_14)))
        atr14_pips = float(np.mean(tr_14, dtype=np.float64)) * inv_pip
        if not np.isfinite(atr14_pips) or atr14_pips <= 0.0:
            excl_zero_atr += 1
            continue

        # Tick features on bar t and pre-15m bars [t-15 .. t-1]
        tk_t = tk_map.get(bar_t_ms)
        if tk_t is None or tk_t[0] <= 0:
            excl_missing_ticks_or_spread += 1
            continue

        pre15_counts: List[int] = []
        pre15_spreads: List[float] = []
        for j in range(idx_t - 15, idx_t):
            tk_j = tk_map.get(int(ts[j]))
            if tk_j is not None and tk_j[0] > 0:
                pre15_counts.append(tk_j[0])
                if np.isfinite(tk_j[1]) and tk_j[1] > 0.0:
                    pre15_spreads.append(tk_j[1])
            else:
                pre15_counts.append(0)

        if len(pre15_spreads) == 0:
            excl_missing_ticks_or_spread += 1
            continue

        tick_count_t, sp_med_t, sp_now_t, tick_imb_t, t_f45, t_l15, t_decel = tk_t
        if not (np.isfinite(sp_med_t) and np.isfinite(sp_now_t) and sp_now_t >= 0.0 and sp_med_t > 0.0):
            excl_missing_ticks_or_spread += 1
            continue

        tick_med_pre15 = float(np.median(np.asarray(pre15_counts, dtype=np.float64)))
        tick_surge_15m = float(tick_count_t) / max(tick_med_pre15, 1.0)
        sp_med_pre15 = float(np.median(np.asarray(pre15_spreads, dtype=np.float64)))
        if not np.isfinite(sp_med_pre15) or sp_med_pre15 <= 0.0:
            excl_missing_ticks_or_spread += 1
            continue
        sp_comp = sp_med_t / sp_med_pre15

        # M1 15-bar price structure strictly <= bar t
        pre_15m_move_pips = (float(c_arr[idx_t]) - float(o_arr[idx_t - 14])) * inv_pip
        pre_15m_abs_move_pips = abs(pre_15m_move_pips)

        h_15 = h_arr[idx_t - 14 : idx_t + 1]
        l_15 = l_arr[idx_t - 14 : idx_t + 1]
        max_h15 = float(np.max(h_15))
        min_l15 = float(np.min(l_15))
        range_15_px = max_h15 - min_l15
        pre_15m_range_pips = range_15_px * inv_pip

        pre_15m_move_atr = pre_15m_abs_move_pips / atr14_pips
        pre_15m_path_eff = min(1.0, max(0.0, pre_15m_abs_move_pips / max(pre_15m_range_pips, 1e-12)))

        h_5 = h_arr[idx_t - 4 : idx_t + 1]
        l_5 = l_arr[idx_t - 4 : idx_t + 1]
        w_twap_5m = min(1.0, max(0.0, (float(np.max(h_5)) - float(np.min(l_5))) / max(range_15_px, 1e-12)))

        # pre_15m_peak_age_ratio in [0, 1] (0 = extreme hit on bar t, 1 = hit 14 bars ago)
        if pre_15m_move_pips >= 0.0:
            peak_pos = int(np.flatnonzero(h_15 == max_h15)[-1])
        else:
            peak_pos = int(np.flatnonzero(l_15 == min_l15)[-1])
        peak_age_ratio = float(14 - peak_pos) / 14.0

        # bar_t_opp_wick_ratio
        ot, ht, lt, ct = float(o_arr[idx_t]), float(h_arr[idx_t]), float(l_arr[idx_t]), float(c_arr[idx_t])
        bar_rng = max(ht - lt, 1e-12)
        if pre_15m_move_pips > EPS:
            opp_wick = (ht - max(ot, ct)) / bar_rng
            drift_sign = 1
            dir_rev = "SELL"
            dir_cont = "BUY"
        elif pre_15m_move_pips < -EPS:
            opp_wick = (min(ot, ct) - lt) / bar_rng
            drift_sign = -1
            dir_rev = "BUY"
            dir_cont = "SELL"
        else:
            opp_wick = 0.0
            drift_sign = 0
            dir_rev = "FLAT"
            dir_cont = "FLAT"

        # Strictly Label-Free 6m continuity: timestamp set membership ONLY!
        cont_6m = (entry_ts_ms in m1_ts_set) and (expiry_ts_ms in m1_ts_set)
        norm_sp = bool(sp_now_t <= normal_cap)

        dt_bar = pd.Timestamp(bar_t_ms, unit="ms", tz="UTC")
        dt_entry = pd.Timestamp(entry_ts_ms, unit="ms", tz="UTC")

        records.append(
            {
                "week_id": WEEK_ID,
                "candidate_id": CANDIDATE_ID,
                "symbol": symbol,
                "event_id": str(ev_row.event_id),
                "event_tz": str(ev_row.event_tz),
                "bar_t_ms": bar_t_ms,
                "bar_t_utc": dt_bar.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "decision_ts_ms": entry_ts_ms,
                "entry_ts_ms": entry_ts_ms,
                "entry_ts_utc": dt_entry.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "entry_local_iso": str(ev_row.entry_local_iso),
                "expiry_ts_ms": expiry_ts_ms,
                "year_utc": int(dt_entry.year),
                "day_of_week": int(ev_row.day_of_week),
                "is_month_end_bday": bool(ev_row.is_month_end_bday),
                "is_dst_active": bool(ev_row.is_dst_active),
                "continuity_pass_6m": bool(cont_6m),
                "pre_15m_move_pips": pre_15m_move_pips,
                "pre_15m_abs_move_pips": pre_15m_abs_move_pips,
                "pre_15m_range_pips": pre_15m_range_pips,
                "atr14_m1_pips": atr14_pips,
                "pre_15m_move_atr": pre_15m_move_atr,
                "pre_15m_path_efficiency": pre_15m_path_eff,
                "w_twap_5m_ratio": w_twap_5m,
                "pre_15m_peak_age_ratio": peak_age_ratio,
                "bar_t_opp_wick_ratio": opp_wick,
                "tick_count_t": int(tick_count_t),
                "tick_median_pre15m": tick_med_pre15,
                "tick_surge_ratio_15m": tick_surge_15m,
                "ticks_first45s": int(t_f45),
                "ticks_last15s": int(t_l15),
                "tick_decel_last15s_ratio": t_decel,
                "spread_now_pips": sp_now_t,
                "spread_median_t_pips": sp_med_t,
                "spread_median_pre15m_pips": sp_med_pre15,
                "spread_compress_ratio": sp_comp,
                "normal_spread_flag": norm_sp,
                "tick_imbalance_t": tick_imb_t,
                "pre_event_drift_sign": int(drift_sign),
                "dir_reversion": dir_rev,
                "dir_continuation": dir_cont,
            }
        )

    n_excluded_total = (
        excl_insufficient_hist
        + excl_non_contiguous_15m
        + excl_zero_atr
        + excl_missing_ticks_or_spread
    )
    n_accepted = len(records)
    if n_excluded_total + n_accepted != total_event_bars:
        raise RuntimeError(
            f"[{symbol}] Population conservation error: {n_excluded_total} + {n_accepted} != {total_event_bars}"
        )

    if n_accepted > 0:
        ledger_df = pd.DataFrame(records)
        ledger_df["axis1_move_bin"] = assign_disjoint_bins(
            ledger_df["pre_15m_move_atr"].to_numpy(dtype=np.float64),
            AXIS1_MOVE_ATR_BINS,
            "axis1_pre_15m_move_atr",
        )
        ledger_df["axis2_twap_bin"] = assign_disjoint_bins(
            ledger_df["w_twap_5m_ratio"].to_numpy(dtype=np.float64),
            AXIS2_TWAP_BINS,
            "axis2_w_twap_5m_ratio",
        )
        ledger_df["axis3_spread_bin"] = np.where(
            ledger_df["normal_spread_flag"].to_numpy(dtype=bool),
            "NORMAL_SPREAD",
            "WIDE_SPREAD",
        )
        ledger_df["grid_9cell_id"] = ledger_df["axis1_move_bin"] + "|" + ledger_df["axis2_twap_bin"]
        ledger_df = ledger_df[list(LEDGER_COLUMNS)]
    else:
        ledger_df = pd.DataFrame(columns=list(LEDGER_COLUMNS))

    # Mandatory Label-Free & Anti-Overlap Runtime Assertions
    assert_label_free_columns(ledger_df.columns, context=f"evtopen_ledger/{symbol}")
    overlap_counts = assert_zero_overlap_with_frozen_bands(
        ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64) if n_accepted > 0 else np.array([], dtype=np.int64),
        context=f"evtopen_anti_overlap/{symbol}",
    )

    # Build Label-Free Profile Summary per event & overall
    n_cont6m = int(ledger_df["continuity_pass_6m"].astype(bool).sum()) if n_accepted > 0 else 0
    n_norm_sp = int(ledger_df["normal_spread_flag"].astype(bool).sum()) if n_accepted > 0 else 0
    n_stretched = int((ledger_df["pre_15m_move_atr"] >= 1.50).sum()) if n_accepted > 0 else 0

    by_event: Dict[str, Any] = {}
    for ev_id in EVENT_IDS:
        sub = ledger_df.loc[ledger_df["event_id"] == ev_id] if n_accepted > 0 else ledger_df
        n_ev = int(len(sub))
        sub_c6 = sub.loc[sub["continuity_pass_6m"].astype(bool)] if n_ev > 0 else sub
        n_ev_c6 = int(len(sub_c6))
        n_ev_norm = int(sub_c6["normal_spread_flag"].astype(bool).sum()) if n_ev_c6 > 0 else 0
        n_ev_stretch = int((sub_c6["pre_15m_move_atr"] >= 1.50).sum()) if n_ev_c6 > 0 else 0

        # 3x3 = 9-cell density on continuity_pass_6m == True
        cell_counts_9: Dict[str, int] = {}
        for b1, _, _, _ in AXIS1_MOVE_ATR_BINS:
            for b2, _, _, _ in AXIS2_TWAP_BINS:
                cid_9 = f"{b1}|{b2}"
                cell_counts_9[cid_9] = int((sub_c6["grid_9cell_id"] == cid_9).sum()) if n_ev_c6 > 0 else 0
        arr9 = np.array(list(cell_counts_9.values()), dtype=np.int64)

        by_event[ev_id] = {
            "accepted": n_ev,
            "continuity_pass_6m": n_ev_c6,
            "continuity_pass_6m_rate_pct": round((n_ev_c6 / n_ev) * 100.0, 4) if n_ev > 0 else 0.0,
            "normal_spread_count_c6": n_ev_norm,
            "normal_spread_rate_pct_c6": round((n_ev_norm / n_ev_c6) * 100.0, 4) if n_ev_c6 > 0 else 0.0,
            "stretched_ge_1_5_atr_c6": n_ev_stretch,
            "stretched_rate_pct_c6": round((n_ev_stretch / n_ev_c6) * 100.0, 4) if n_ev_c6 > 0 else 0.0,
            "dst_active_count_c6": int(sub_c6["is_dst_active"].astype(bool).sum()) if n_ev_c6 > 0 else 0,
            "month_end_bday_count_c6": int(sub_c6["is_month_end_bday"].astype(bool).sum()) if n_ev_c6 > 0 else 0,
            "drift_sign_counts_c6": {
                "UP_POS": int((sub_c6["pre_event_drift_sign"] == 1).sum()) if n_ev_c6 > 0 else 0,
                "DOWN_NEG": int((sub_c6["pre_event_drift_sign"] == -1).sum()) if n_ev_c6 > 0 else 0,
                "FLAT_ZERO": int((sub_c6["pre_event_drift_sign"] == 0).sum()) if n_ev_c6 > 0 else 0,
            },
            "yearly_counts_c6": {
                str(yr): int((sub_c6["year_utc"] == yr).sum()) if n_ev_c6 > 0 else 0
                for yr in IS_YEARS
            },
            "grid_9cell_c6": {
                "min_cell_n": int(np.min(arr9)),
                "median_cell_n": round(float(np.median(arr9)), 2),
                "max_cell_n": int(np.max(arr9)),
                "cells_n_eq_0": int(np.sum(arr9 == 0)),
                "cells_n_lt_30": int(np.sum(arr9 < 30)),
                "cells_n_ge_100": int(np.sum(arr9 >= 100)),
                "cell_counts": cell_counts_9,
            },
        }

    quantiles: Dict[str, Any] = {}
    for feat in DIAGNOSTIC_QUANTILE_FEATURES:
        vals = ledger_df[feat].to_numpy(dtype=np.float64) if n_accepted > 0 else np.array([], dtype=np.float64)
        fin = vals[np.isfinite(vals)]
        if fin.size == 0:
            quantiles[feat] = {"finite": 0, "missing": int(vals.size), "p05": None, "p25": None, "p50": None, "p75": None, "p95": None}
        else:
            qs = np.percentile(fin, [5.0, 25.0, 50.0, 75.0, 95.0])
            quantiles[feat] = {
                "finite": int(fin.size),
                "missing": int(vals.size - fin.size),
                "p05": round(float(qs[0]), 4),
                "p25": round(float(qs[1]), 4),
                "p50": round(float(qs[2]), 4),
                "p75": round(float(qs[3]), 4),
                "p95": round(float(qs[4]), 4),
            }

    profile = {
        "symbol": symbol,
        "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
        "pip_size": float(pip_size),
        "normal_spread_cap_pips": normal_cap,
        "is_max_m1_ts_ms": int(ts[-1]) if ts.size > 0 else None,
        "oos_verified_lt_2022": bool(ts.size == 0 or int(ts[-1]) < OOS_START_MS),
        "anti_overlap_frozen_bands": overlap_counts,
        "population_flow": {
            "total_m1_bars": int(ts.size),
            "total_event_bars_detected": total_event_bars,
            "excluded_total": n_excluded_total,
            "excluded_breakdown": {
                "insufficient_lookback_15m": excl_insufficient_hist,
                "non_contiguous_15m_m1": excl_non_contiguous_15m,
                "zero_or_invalid_atr14": excl_zero_atr,
                "missing_ticks_or_spread": excl_missing_ticks_or_spread,
            },
            "final_accepted": n_accepted,
            "continuity_pass_6m_true": n_cont6m,
            "continuity_pass_6m_false": n_accepted - n_cont6m,
            "continuity_pass_6m_rate_pct": round((n_cont6m / n_accepted) * 100.0, 4) if n_accepted > 0 else 0.0,
            "normal_spread_true": n_norm_sp,
            "normal_spread_rate_pct": round((n_norm_sp / n_accepted) * 100.0, 4) if n_accepted > 0 else 0.0,
            "stretched_ge_1_5_atr": n_stretched,
            "conservation_verified": True,
        },
        "by_event": by_event,
        "feature_quantiles": quantiles,
    }
    return ledger_df, profile


# =============================================================================
# 3. Per-Symbol IS Parquet Worker (Year-by-Year Targeted Tick Scan)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def profile_evtopen_symbol_from_parquet(
    *,
    symbol: str,
    parquet_is_root: str,
    temp_out_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = PIP_SIZES[symbol]
    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"evtopen_s1_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[evtopen/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("worker_start")

    # 1. Load IS M1 Parquets (2015..2021)
    m1_frames: List[pd.DataFrame] = []
    for yr in years:
        _chk(f"load_m1_{yr}")
        p = pq_root / "raw_m1" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS M1 Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        assert_strict_is_ts(ts_np, context=f"raw_m1/{symbol}/{yr}.parquet")
        m1_frames.append(tbl.to_pandas())
        del tbl

    m1_df = pd.concat(m1_frames, ignore_index=True)
    del m1_frames
    m1_df["timestamp_ms"] = m1_df["timestamp_ms"].astype(np.int64)
    if not m1_df["timestamp_ms"].is_monotonic_increasing:
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    # Pre-identify ONLY the target M1 bars [t-15 .. t] for event bars so tick scanning is tiny & super fast!
    ts_all = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    ev_preview = identify_event_decision_bars(ts_all)
    target_ts_list: List[np.ndarray] = []
    if len(ev_preview) > 0:
        ev_idx = ev_preview["m1_idx"].to_numpy(dtype=np.int64)
        ev_idx_valid = ev_idx[ev_idx >= 15]
        offsets = np.arange(-15, 1, dtype=np.int64)
        needed_idx = np.unique((ev_idx_valid[:, None] + offsets[None, :]).ravel())
        target_bars_all = ts_all[needed_idx]
    else:
        target_bars_all = np.array([], dtype=np.int64)

    target_years = pd.to_datetime(target_bars_all, unit="ms", utc=True).year.to_numpy(dtype=np.int32)

    # 2. Stream IS Tick Parquets year-by-year -> aggregate ONLY needed [t-15 .. t] bars
    tick_bar_frames: List[pd.DataFrame] = []
    total_ticks_scanned = 0
    ticks_max_ts = -1
    for yr in years:
        _chk(f"load_ticks_{yr}")
        p = pq_root / "ticks" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS Tick Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "bid", "ask"])
        t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        t_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        t_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        assert_strict_is_ts(t_ts, context=f"ticks/{symbol}/{yr}.parquet")
        total_ticks_scanned += int(t_ts.size)
        if t_ts.size > 0:
            ticks_max_ts = max(ticks_max_ts, int(np.max(t_ts)))

        yr_targets = target_bars_all[target_years == yr]
        if yr_targets.size > 0:
            bar_agg = aggregate_targeted_ticks_for_evtopen(
                yr_targets, t_ts, t_bid, t_ask, pip_size=pip_size, context=f"ticks/{symbol}/{yr}"
            )
            tick_bar_frames.append(bar_agg)

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    tick_bar_df = (
        pd.concat(tick_bar_frames, ignore_index=True)
        if tick_bar_frames
        else pd.DataFrame(
            columns=[
                "timestamp_ms", "tick_count", "spread_median_pips", "spread_now_pips",
                "tick_imbalance", "ticks_first45s", "ticks_last15s", "tick_decel_last15s_ratio",
            ]
        )
    )
    del tick_bar_frames
    gc.collect()

    _chk("build_evtopen_ledger")
    ledger_df, profile = build_evtopen_stage1_ledger_for_symbol(
        m1_df, tick_bar_df, symbol=symbol, pip_size=pip_size
    )
    del m1_df, tick_bar_df
    gc.collect()

    temp_pq_path = Path(temp_out_dir) / f"_tmp_evtopen_stage1_{symbol}.parquet"
    pq.write_table(pa.Table.from_pandas(ledger_df, preserve_index=False), temp_pq_path, compression="zstd")

    profile["total_ticks_scanned"] = total_ticks_scanned
    profile["ticks_max_ts_ms"] = ticks_max_ts
    profile["worker_elapsed_sec"] = round(time.perf_counter() - t0, 4)
    profile["worker_peak_rss_gib"] = round(local_guard.peak_process_tree_rss_gib, 4)

    return {
        "symbol": symbol,
        "temp_parquet_path": str(temp_pq_path),
        "rows": int(len(ledger_df)),
        "profile": profile,
    }


# =============================================================================
# 4. Report Renderer & Main Pipeline
# =============================================================================
def _write_lf_text(text: str, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    clean = text.replace("\r\n", "\n").replace("\r", "\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(clean)
    return compute_sha256(path)


def render_evtopen_stage1_report(manifest: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# GSR-2027W02 Stage 1 Label-Free 構造プロファイリング報告書 (`GSR-EVTOPEN-001`)")
    lines.append("")
    lines.append("> **純粋 Label-Free 宣言**: 本第1工程では勝敗・損益・期待値・未来リターンおよび未来バーの価格（`Open[t+1]`, `Open[t+6]` 等）を一切参照・計算・出力していない。`continuity_pass_6m` は M1 時刻集合への存在のみを検査している。")
    lines.append("")
    lines.append("## 1. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` | `{manifest['order_id']}` |")
    lines.append(f"| `week_id` / `candidate_id` | `{manifest['week_id']}` / `{manifest['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{manifest['strategy_track']}` / `{manifest['stage']}` |")
    lines.append(f"| 生成日時 (JST) | `{manifest['generated_at_jst']}` |")
    lines.append(f"| 実行マシン / Python / `gsr_audit_core` | `{manifest['machine']}` / `Python {manifest['python_version']}` / `v{manifest['gsr_audit_core_version']}` |")
    lines.append(f"| `oos_locked` / `oos_rows_inspected` | `{manifest['oos_locked']}` / **`{manifest['oos_rows_inspected']}`** |")
    lines.append(f"| `label_free_verified` / `forbidden_columns_present` | `{manifest['label_free_verified']}` / **`0`** |")
    lines.append(f"| 永久凍結・既閲覧 4 帯域との重複件数 | **`0`** 件（実行時アサート PASS） |")
    lines.append(f"| 入力マニフェスト v1.3 SHA-256 | `{manifest['input_parquet_manifest']['sha256']}` |")
    lines.append(f"| ローカル台帳 Parquet SHA-256 | `{manifest['local_ledgers']['parquet']['sha256']}` (`{manifest['local_ledgers']['parquet']['rows']:,}` 行) |")
    lines.append(f"| ローカル台帳 CSV SHA-256 | `{manifest['local_ledgers']['csv']['sha256']}` (`{manifest['local_ledgers']['csv']['rows']:,}` 行) |")
    lines.append("")

    lines.append("## 2. 通貨別 母数フロー（100% 保存則一致）")
    lines.append("")
    lines.append("| 通貨 (区分) | 検出イベント足 | 履歴/連続性/ティック除外 | 最終受理件数 | `continuity_pass_6m` | 6m連続率 | 平常SP件数 (比率) | 伸長 `>=1.5 ATR` 件数 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    tot_det = tot_ex = tot_acc = tot_c6 = tot_ns = tot_st = 0
    for sym in DEFAULT_SYMBOLS:
        p = manifest["symbols"][sym]
        pf = p["population_flow"]
        tot_det += pf["total_event_bars_detected"]
        tot_ex += pf["excluded_total"]
        tot_acc += pf["final_accepted"]
        tot_c6 += pf["continuity_pass_6m_true"]
        tot_ns += pf["normal_spread_true"]
        tot_st += pf["stretched_ge_1_5_atr"]
        lines.append(
            f"| `{sym}` ({p['tier']}) | {pf['total_event_bars_detected']:,} | {pf['excluded_total']:,} | "
            f"**{pf['final_accepted']:,}** | **{pf['continuity_pass_6m_true']:,}** | "
            f"{pf['continuity_pass_6m_rate_pct']:.2f}% | {pf['normal_spread_true']:,} ({pf['normal_spread_rate_pct']:.1f}%) | "
            f"{pf['stretched_ge_1_5_atr']:,} |"
        )
    lines.append(
        f"| **合計 (3通貨)** | **{tot_det:,}** | **{tot_ex:,}** | **{tot_acc:,}** | **{tot_c6:,}** | "
        f"**{(tot_c6/tot_acc*100.0 if tot_acc else 0.0):.2f}%** | **{tot_ns:,} ({(tot_ns/tot_acc*100.0 if tot_acc else 0.0):.1f}%)** | **{tot_st:,}** |"
    )
    lines.append("")

    lines.append("## 3. 4 イベント境界 × 3 通貨 Label-Free 母数・平常スプレッド比率・9 セル密度 (`continuity_pass_6m == True`)")
    lines.append("")
    lines.append("| 通貨 | イベント境界 | 受理 | `6m連続` (連続率) | 平常SP比率 | `>=1.5 ATR` | 夏時間件数 | 月末平日 | 9セル最小 `n` | 9セル中央 `n` | `n<30` セル | `n>=100` セル |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        be = manifest["symbols"][sym]["by_event"]
        for ev_id in EVENT_IDS:
            e = be[ev_id]
            g9 = e["grid_9cell_c6"]
            lines.append(
                f"| `{sym}` | `{ev_id}` | {e['accepted']:,} | {e['continuity_pass_6m']:,} ({e['continuity_pass_6m_rate_pct']:.2f}%) | "
                f"{e['normal_spread_rate_pct_c6']:.1f}% | {e['stretched_ge_1_5_atr_c6']:,} ({e['stretched_rate_pct_c6']:.1f}%) | "
                f"{e['dst_active_count_c6']:,} | {e['month_end_bday_count_c6']:,} | "
                f"**{g9['min_cell_n']}** | {g9['median_cell_n']:.1f} | {g9['cells_n_lt_30']} | {g9['cells_n_ge_100']} |"
            )
    lines.append("")

    lines.append("## 4. 因果特徴量 分位点サマリー（`p05 / p25 / p50 / p75 / p95`）")
    lines.append("")
    for sym in DEFAULT_SYMBOLS:
        lines.append(f"### 4.{DEFAULT_SYMBOLS.index(sym)+1} `{sym}`")
        lines.append("")
        lines.append("| 特徴量 | 有効件数 (欠損) | p05 | p25 | p50 | p75 | p95 |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        fq = manifest["symbols"][sym]["feature_quantiles"]
        for feat in DIAGNOSTIC_QUANTILE_FEATURES:
            q = fq[feat]
            if q["p50"] is None:
                lines.append(f"| `{feat}` | 0 ({q['missing']}) | N/A | N/A | N/A | N/A | N/A |")
            else:
                lines.append(
                    f"| `{feat}` | {q['finite']:,} ({q['missing']}) | {q['p05']:.4f} | {q['p25']:.4f} | "
                    f"{q['p50']:.4f} | {q['p75']:.4f} | {q['p95']:.4f} |"
                )
        lines.append("")

    rg = manifest["resource_guard_telemetry"]
    lines.append("## 5. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{manifest['config']['max_workers']}` (全内部スレッド 1 固定) |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s` |")
    lines.append(f"| ピーク親・子合算 RSS | `{rg['peak_process_tree_rss_gib']:.4f} GiB` (警戒 `22.0 GiB` / 上限 `24.0 GiB`) |")
    lines.append(f"| システム最小空き RAM | `{rg['min_system_avail_ram_gib']:.4f} GiB` (下限 `10.0 GiB`) |")
    lines.append(f"| ピーク CPU 使用率 | `{rg['peak_cpu_percent']:.2f}%` |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    return "\n".join(lines)


def run_evtopen_stage1_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    parquet_manifest_path: Path = DEFAULT_PARQUET_MANIFEST_PATH,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
    verify_manifest: bool = True,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    if workers > 4:
        raise ValueError(f"Order enforces max_workers <= 4, got {workers}")

    t_start = time.perf_counter()
    if verify_manifest:
        verify_sha256(parquet_manifest_path, EXPECTED_PARQUET_MANIFEST_SHA256, raise_on_mismatch=True)

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    mgr = multiprocessing.Manager()
    shared_stop_event = mgr.Event()
    commit_stop_lock = mgr.Lock()

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=repo_out_dir,
        label="gsr_evtopen_001_stage1",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    worker_results: Dict[str, Any] = {}
    eff_workers = min(workers, len(symbols))

    try:
        with guard:
            guard.check(stage="dispatch_workers")
            if eff_workers == 1:
                for sym in symbols:
                    guard.check_can_submit(stage=f"serial_{sym}")
                    worker_results[sym] = profile_evtopen_symbol_from_parquet(
                        symbol=sym,
                        parquet_is_root=str(parquet_is_root),
                        temp_out_dir=str(local_ledger_dir),
                        years=years,
                        shared_stop_event=shared_stop_event,
                        commit_stop_lock=commit_stop_lock,
                    )
            else:
                with ProcessPoolExecutor(max_workers=eff_workers, initializer=_worker_init) as executor:
                    pending = deque(symbols)
                    in_flight: Dict[Future[Dict[str, Any]], str] = {}
                    try:
                        while pending or in_flight:
                            while pending and len(in_flight) < eff_workers:
                                sym = pending[0]
                                guard.check_can_submit(stage=f"submit_{sym}")
                                pending.popleft()
                                fut = executor.submit(
                                    profile_evtopen_symbol_from_parquet,
                                    symbol=sym,
                                    parquet_is_root=str(parquet_is_root),
                                    temp_out_dir=str(local_ledger_dir),
                                    years=years,
                                    shared_stop_event=shared_stop_event,
                                    commit_stop_lock=commit_stop_lock,
                                )
                                in_flight[fut] = sym
                            if not in_flight:
                                break
                            done, _ = wait(in_flight.keys(), timeout=0.2, return_when=FIRST_COMPLETED)
                            guard.raise_if_breached()
                            for fut in done:
                                sym = in_flight.pop(fut)
                                worker_results[sym] = fut.result()
                            if done:
                                guard.check(stage="after_complete", halt_on_warning=bool(pending))
                    except ResourceLimitBreachError:
                        guard.signal_stop()
                        for f_rem in list(in_flight.keys()):
                            f_rem.cancel()
                        raise

            # Combine per-symbol temp Parquets into single canonical local SSD ledger
            guard.check(stage="merge_local_ledgers")
            frames = []
            for sym in symbols:
                tp = Path(worker_results[sym]["temp_parquet_path"])
                frames.append(pq.read_table(tp).to_pandas())
                tp.unlink(missing_ok=True)
            combined_df = pd.concat(frames, ignore_index=True)
            del frames
            assert_label_free_columns(combined_df.columns, context="combined_evtopen_ledger")
            assert_zero_overlap_with_frozen_bands(
                combined_df["entry_ts_ms"].to_numpy(dtype=np.int64),
                context="combined_anti_overlap",
            )

            p_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet"
            p_csv = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_evtopen_001.csv"
            pq.write_table(pa.Table.from_pandas(combined_df, preserve_index=False), p_pq, compression="zstd")
            with p_csv.open("w", encoding="utf-8", newline="\n") as f:
                f.write(combined_df.to_csv(index=False, lineterminator="\n"))

            sha_pq = compute_sha256(p_pq)
            sha_csv = compute_sha256(p_csv)
            total_rows = int(len(combined_df))
            del combined_df
            gc.collect()

        telemetry = guard.telemetry()
    finally:
        mgr.shutdown()

    telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    symbols_profiles = {sym: worker_results[sym]["profile"] for sym in symbols}
    generated_at_jst = datetime.now(JST).isoformat()

    manifest_payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "task_id": TASK_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": generated_at_jst,
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "label_free_verified": True,
        "forbidden_columns_checked": sorted(FORBIDDEN_STAGE1_COLUMNS),
        "anti_overlap_frozen_bands_verified_zero": True,
        "ledger_columns": list(LEDGER_COLUMNS),
        "input_parquet_manifest": {
            "verified": verify_manifest,
            "path": str(parquet_manifest_path),
            "sha256": EXPECTED_PARQUET_MANIFEST_SHA256 if verify_manifest else compute_sha256(parquet_manifest_path),
        },
        "config": {
            "symbols": list(symbols),
            "years": list(years),
            "max_workers": workers,
            "event_boundaries": list(EVENT_BOUNDARIES),
            "normal_spread_caps_pips": NORMAL_SPREAD_CAPS_PIPS,
            "coarse_9cell_axes": {
                "axis1_move_atr": [b[0] for b in AXIS1_MOVE_ATR_BINS],
                "axis2_twap_5m": [b[0] for b in AXIS2_TWAP_BINS],
                "axis3_spread": list(AXIS3_SPREAD_LEVELS),
            },
        },
        "local_ledgers": {
            "parquet": {"path": str(p_pq), "rows": total_rows, "size_bytes": p_pq.stat().st_size, "sha256": sha_pq},
            "csv": {"path": str(p_csv), "rows": total_rows, "size_bytes": p_csv.stat().st_size, "sha256": sha_csv},
        },
        "symbols": symbols_profiles,
        "resource_guard_telemetry": telemetry,
    }

    p_manifest_out = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_evtopen_001.json"
    p_report_out = repo_out_dir / "GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md"

    sha_report = _write_lf_text(render_evtopen_stage1_report(manifest_payload), p_report_out)
    manifest_payload["report_artifact"] = {
        "path": str(p_report_out),
        "size_bytes": p_report_out.stat().st_size,
        "sha256": sha_report,
    }
    sha_manifest = write_strict_json(p_manifest_out, manifest_payload)

    drive_sync: Dict[str, Any] = {}
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src_p, exp_sha in ((p_manifest_out, sha_manifest), (p_report_out, sha_report)):
            dst_p = drive_stage1_dir / src_p.name
            shutil.copyfile(src_p, dst_p)
            dst_sha = compute_sha256(dst_p)
            if dst_sha != exp_sha:
                raise RuntimeError(f"Drive Stage 1 sync mismatch for {src_p.name}: {exp_sha} != {dst_sha}")
            drive_sync[src_p.name] = {"path": str(dst_p), "size_bytes": dst_p.stat().st_size, "sha256": dst_sha}

    return {
        "task_id": TASK_ID,
        "candidate_id": CANDIDATE_ID,
        "total_rows": total_rows,
        "hashes": {
            p_manifest_out.name: sha_manifest,
            p_report_out.name: sha_report,
            p_pq.name: sha_pq,
            p_csv.name: sha_csv,
        },
        "drive_sync_count": len(drive_sync),
        "telemetry": telemetry,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="GSR-EVTOPEN-001 Stage 1 Pure Label-Free Profiler")
    p.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    p.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--drive-stage1-dir", type=Path, default=DEFAULT_DRIVE_STAGE1_DIR)
    p.add_argument("--no-drive-sync", action="store_true")
    p.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_evtopen_stage1_pipeline(
        parquet_is_root=args.parquet_is_root,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage1_dir=None if args.no_drive_sync else args.drive_stage1_dir,
        max_workers=args.max_workers,
    )
    print(dumps_strict_json(res))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
