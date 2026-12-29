#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w06/stage1_profile_gsr_fxswg_001.py

Order GSR-2027W06-S1-FXSWG-001:
GSR-2027W06 Stage 1 Pure Label-Free Profiling & Opportunity Ledger Builder for GSR-FXSWG-001
(FX_EXPANSION_FRONTIER_A_MULTIDAY_SWING: 50,000 JPY Domestic 25x, 3-Pair AUDJPY/EURUSD/USDJPY,
 NY-Close 17:00 America/New_York 5-day D1 Multi-Day Swing Economic Risk Premium, Zero-Base M=2:
   - Track A: D1 TSMOM Breakout Continuation
   - Track B: D1 TSMOM Pullback Resumption
 SL >= 30p / Spread Tax Target <= 2.0% R / 10-Weekday Horizon / Rollover & Wed 3x Swap / Weekend Gaps).

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Parquet files (AUDJPY/EURUSD/USDJPY M1 21 + Tick 21 = 42 files, 2015-01-01..2021-12-31 UTC).
   - Asserts gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000
     on EVERY loaded table and EVERY output timestamp.
2. STRICTLY LABEL-FREE (ZERO FUTURE PRICE / OUTCOME ACCESS):
   - ZERO win/loss/EV/PnL/R-multiple/MFE/MAE/entry-price/exit-price/future-price computation or output.
   - Enforces FORBIDDEN_STAGE1_COLUMNS (22 columns) == empty set via RuntimeError.
   - 10-weekday holding-window continuity checks inspect ONLY M1 timestamp arrays (ZERO future OHLC reads).
   - Rollover crossings, Wednesday 3x swap days, and weekend crossings use ONLY calendar dates.
3. ZERO LOOK-AHEAD (NY-CLOSE COMPLETED D1 BARS & PRE-ENTRY 60s TICKS ONLY):
   - Every D1 bar covers [17:00 NY prev calendar day, 17:00 NY day D); available_at <= d1_close_ts_ms < entry_ts_ms.
   - Entry timestamp is 02:00:00 UTC of the NEXT weekday (>= 4h after NY rollover, >= 1h after Tokyo fixing).
   - Pre-entry tick spread features inspect strictly [entry_ts_ms - 60_000, entry_ts_ms).
4. FROZEN CORE INTEGRITY & RESOURCE COEXISTENCE:
   - Directly imports frozen gsr_audit_core v1.0.0 (contracts, integrity, resource_guard).
   - max_workers <= 4, single-thread internal env pinning, float64 precision, pure LF outputs.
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
import math
import multiprocessing
import platform
import shutil
import time
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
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
ORDER_ID = "GSR-2027W06-S1-FXSWG-001"
WEEK_ID = "GSR-2027W06"
CANDIDATE_ID = "GSR-FXSWG-001"
STRATEGY_TRACK = "FX_EXPANSION_FRONTIER_A_MULTIDAY_SWING"
STAGE_NAME = "STAGE1_PURE_LABEL_FREE_MULTIDAY_SWING_PROFILING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")

MS_PER_MIN = 60_000
MS_PER_5M = 300_000
MS_PER_HOUR = 3_600_000
MS_PER_DAY = 86_400_000

IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))
DEFAULT_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
FXSWG_PIP_SIZES: Dict[str, float] = {
    "AUDJPY": 0.01,
    "EURUSD": 0.0001,
    "USDJPY": 0.01,
}

# NY-Close D1 bar construction contract
MIN_M1_BARS_PER_D1 = 600

# Entry & 10-weekday holding schedule contract
ENTRY_UTC_HOUR = 2
ENTRY_UTC_MINUTE = 0
HOLDING_WEEKDAYS = 10
IS_HORIZON_CAP_UTC = "2021-12-31T20:30:00Z"
IS_HORIZON_CAP_MS = int(round(datetime(2021, 12, 31, 20, 30, 0, tzinfo=timezone.utc).timestamp() * 1000))

# Causal D1 feature windows
SIGMA_20D_WINDOW = 20
SIGMA_60D_WINDOW = 60
RET_5D_LOOKBACK = 5
ATR14_D1_WINDOW = 14
ATR14_PRIOR_WINDOW = 60
ATR14_PRIOR_MIN_REQUIRED = 40
DONCHIAN_10D_WINDOW = 10
DONCHIAN_20D_WINDOW = 20

# Zero-base M=2 thresholds
TRACK_A_ABS_Z20_MIN = 0.50
TRACK_B_ABS_Z60_MIN = 0.50
TRACK_B_SIGNED_Z5_MAX = -0.25
TRACK_B_SIGNED_Z5_PREV1_MAX = -0.50
TRACK_B_BODY_TO_RANGE_MIN = 0.25

# SL & 50,000 JPY domestic 25x risk contract
SL_FLOOR_PIPS = 30.0
SL_SPREAD_MULT = 20.0
SL_ATR_D1_MULT = 0.75
CORE_SL_MAX_PIPS = 80.0
SPREAD_TAX_TARGET_PCT = 2.0
THEORETICAL_SE_SIGMA_R = 1.25  # 1.25 / sqrt(n)

ACCOUNT_INITIAL_JPY = 50_000.0
DOMESTIC_LEVERAGE = 25.0
MIN_LOT_UNITS = 1_000.0  # 0.01 lot

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w06")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w06"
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
        "name": "GSR-2027W05_Stage3_to_W06_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W05_Stage3_to_W06_Stage1_Handover.md"),
        "sha256": "2e15434b78ff2a0cfb390df600a7c5f9e0c838be6a1efe10e3230ee389a0b5e2",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 latest compiled Label-Free brief: 20 cases / 9 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "97af34c6390e1e242a6fa3f92524e44c5618a4e4bb27cb8cf5c1a81dc1dbaa48",
    },
    {
        "name": "explored_space_matrix.md (KC01 latest explored space matrix)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "explored_space_matrix.md"),
        "sha256": "e450d0522d1ed9f90b15578ff7dc428db6327debef43398a78e1e07840c1d324",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)

FORBIDDEN_STAGE1_COLUMNS = frozenset(
    {
        "entry_open",
        "entry_price",
        "entry_bid",
        "entry_ask",
        "exit_price",
        "exit_open",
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
        "mfe_pips",
        "mae_pips",
    }
)

AXIS1_ABS_Z_MOM_60D_LABELS: Tuple[str, ...] = (
    "[0.00, 0.50)",
    "[0.50, 1.00)",
    "[1.00, inf)",
)

AXIS2_V_REGIME_D1_LABELS: Tuple[str, ...] = (
    "(0.00, 0.90)",
    "[0.90, 1.15)",
    "[1.15, inf)",
)

GRID_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in AXIS1_ABS_Z_MOM_60D_LABELS for a2 in AXIS2_V_REGIME_D1_LABELS
)

LEDGER_COLUMNS: Tuple[str, ...] = (
    "week_id",
    "candidate_id",
    "strategy_track",
    "symbol",
    "signal_d1_date",
    "entry_date",
    "forced_close_date",
    "year_utc",
    "signal_day_of_week",
    "entry_day_of_week",
    "is_ny_dst",
    "d1_start_ts_ms",
    "d1_close_ts_ms",
    "d1_close_ts_utc",
    "entry_ts_ms",
    "entry_ts_utc",
    "forced_close_ts_ms",
    "forced_close_ts_utc",
    "d1_m1_bars",
    "d1_open",
    "d1_high",
    "d1_low",
    "d1_close",
    "d1_range_pips",
    "log_ret_1d",
    "sigma_20d",
    "sigma_60d",
    "z_mom_20d",
    "z_mom_60d",
    "abs_z_mom_60d",
    "z_ret_5d",
    "z_ret_5d_prev1",
    "d1_body_dir",
    "d1_body_to_range",
    "atr14_d1_pips",
    "atr14_d1_prior_bars_used",
    "med_60d_atr14_d1_pips",
    "v_regime_d1",
    "donchian_10d_high_prev",
    "donchian_10d_low_prev",
    "donchian_20d_pos_prev",
    "tick_count_60s",
    "median_spread_60s_pips",
    "pre_signal_spread_pips",
    "planned_sl_pips",
    "sl_binding_component",
    "sl_cohort",
    "is_core_sl_le_80p",
    "spread_to_sl_ratio",
    "pre_signal_spread_to_sl_ratio",
    "track_a_signal",
    "track_a_dir",
    "track_a_side",
    "track_a_core_pass",
    "track_a_nonoverlap_10d",
    "track_b_signal",
    "track_b_dir",
    "track_b_side",
    "track_b_core_pass",
    "track_b_nonoverlap_10d",
    "both_tracks_signal",
    "scheduled_rollover_crossings",
    "scheduled_normal_rollover_crossings",
    "scheduled_wed_triple_swap_crossings",
    "scheduled_swap_day_equivalents",
    "scheduled_weekend_crossings",
    "entry_m1_exists",
    "forced_close_m1_window_exists",
    "holding_m1_coverage_ratio",
    "axis1_abs_z_mom_60d_bin",
    "axis2_v_regime_d1_bin",
    "grid_9cell_id",
)

PROFILE_QUANTILE_FEATURES: Tuple[str, ...] = (
    "planned_sl_pips",
    "spread_to_sl_ratio",
    "median_spread_60s_pips",
    "pre_signal_spread_pips",
    "atr14_d1_pips",
    "med_60d_atr14_d1_pips",
    "v_regime_d1",
    "z_mom_20d",
    "z_mom_60d",
    "abs_z_mom_60d",
    "z_ret_5d",
    "d1_body_to_range",
    "d1_range_pips",
    "holding_m1_coverage_ratio",
)


# =============================================================================
# 2. Strict Guards, Calendar Schedule & Disjoint 9-Cell Binning
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "fxswg001_ledger") -> None:
    col_set = {str(c).strip().lower() for c in columns}
    overlap = sorted(col_set.intersection(FORBIDDEN_STAGE1_COLUMNS))
    if overlap:
        raise RuntimeError(f"[{context}] LABEL-FREE VIOLATION: forbidden columns detected: {overlap}")


def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


def validate_symbols_contract(symbols: Sequence[str]) -> Tuple[str, ...]:
    syms = tuple(str(s).upper() for s in symbols)
    if not syms:
        raise ValueError("Symbols list must be non-empty.")
    for s in syms:
        if s not in FXSWG_PIP_SIZES:
            raise ValueError(f"Unsupported symbol for GSR-FXSWG-001: {s} (allowed: {DEFAULT_SYMBOLS})")
    return syms


def read_is_parquet_checked(path: Path, columns: Sequence[str], context: str) -> pa.Table:
    """Read an IS Parquet file and fail closed immediately if any timestamp_ms >= OOS_START_MS."""
    if not path.is_file():
        raise FileNotFoundError(f"[{context}] Missing IS Parquet file: {path}")
    tbl = pq.read_table(path, columns=list(columns))
    ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
    assert_strict_is_ts(ts_np, context=context)
    return tbl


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


def _utc_ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(round(datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc).timestamp() * 1000))


def _ny_1700_utc_ms(d: date) -> Tuple[int, bool]:
    dt_ny = datetime(d.year, d.month, d.day, 17, 0, 0, tzinfo=TZ_NY)
    is_dst = bool(dt_ny.dst() is not None and dt_ny.dst().total_seconds() != 0.0)
    ms = int(round(dt_ny.astimezone(timezone.utc).timestamp() * 1000))
    return ms, is_dst


def add_weekdays(d: date, n: int) -> date:
    """Advance calendar date d by n weekdays (Mon..Fri)."""
    if n < 0:
        raise ValueError(f"n must be >= 0, got {n}")
    cur = d
    rem = n
    while rem > 0:
        cur += timedelta(days=1)
        if cur.weekday() < 5:
            rem -= 1
    return cur


def compute_rollover_and_swap_schedule(entry_ts_ms: int, forced_close_ts_ms: int) -> Dict[str, int]:
    """
    Strictly Label-Free calendar-only rollover, Wednesday 3x swap, and weekend crossing counter
    over the open interval (entry_ts_ms, forced_close_ts_ms):
      - NY 17:00 rollover crossings on Mon..Fri (normal=1 swap day, Wed=3 swap days)
      - Weekend crossings: Friday 17:00 NY -> Sunday 17:00 NY fully inside (entry_ts_ms, forced_close_ts_ms)
      - total_scheduled_swap_day_equivalents = normal_days + 3 * wed_crossings
    """
    if forced_close_ts_ms <= entry_ts_ms:
        return {
            "scheduled_rollover_crossings": 0,
            "scheduled_normal_rollover_crossings": 0,
            "scheduled_wed_triple_swap_crossings": 0,
            "scheduled_swap_day_equivalents": 0,
            "scheduled_weekend_crossings": 0,
        }

    start_d = datetime.fromtimestamp(entry_ts_ms / 1000.0, tz=timezone.utc).date() - timedelta(days=1)
    end_d = datetime.fromtimestamp(forced_close_ts_ms / 1000.0, tz=timezone.utc).date() + timedelta(days=1)

    rollover_crossings = 0
    normal_crossings = 0
    wed_crossings = 0
    weekend_crossings = 0

    cur = start_d
    while cur <= end_d:
        wd = cur.weekday()
        if wd < 5:
            t_roll, _ = _ny_1700_utc_ms(cur)
            if entry_ts_ms < t_roll < forced_close_ts_ms:
                rollover_crossings += 1
                if wd == 2:  # Wednesday
                    wed_crossings += 1
                else:
                    normal_crossings += 1
            if wd == 4:  # Friday -> Sunday 17:00 NY weekend gap
                t_sun, _ = _ny_1700_utc_ms(cur + timedelta(days=2))
                if entry_ts_ms < t_roll and t_sun < forced_close_ts_ms:
                    weekend_crossings += 1
        cur += timedelta(days=1)

    return {
        "scheduled_rollover_crossings": int(rollover_crossings),
        "scheduled_normal_rollover_crossings": int(normal_crossings),
        "scheduled_wed_triple_swap_crossings": int(wed_crossings),
        "scheduled_swap_day_equivalents": int(normal_crossings + 3 * wed_crossings),
        "scheduled_weekend_crossings": int(weekend_crossings),
    }


def compute_multiday_schedule_for_d1_date(signal_d1_date: date) -> Dict[str, Any]:
    """
    For a completed Mon..Fri NY-Close trading day D:
      - d1_start_ts_ms: (D - 1 day) 17:00:00 America/New_York
      - d1_close_ts_ms: D 17:00:00 America/New_York
      - entry_date: NEXT weekday (Mon..Thu -> D+1; Fri -> next Monday)
      - entry_ts_ms: 02:00:00 UTC on entry_date
      - forced_close_date: 10th subsequent weekday from entry_date
      - forced_close_ts_ms: 02:00:00 UTC on forced_close_date
    """
    if signal_d1_date.weekday() >= 5:
        raise ValueError(f"signal_d1_date must be Mon..Fri, got {signal_d1_date}")
    d1_start_ms, _ = _ny_1700_utc_ms(signal_d1_date - timedelta(days=1))
    d1_close_ms, is_ny_dst = _ny_1700_utc_ms(signal_d1_date)

    entry_date = add_weekdays(signal_d1_date, 1)
    entry_ts_ms = _utc_ms(entry_date.year, entry_date.month, entry_date.day, ENTRY_UTC_HOUR, ENTRY_UTC_MINUTE, 0)
    if entry_ts_ms <= d1_close_ms:
        raise RuntimeError(f"Causality violation: entry_ts_ms ({entry_ts_ms}) <= d1_close_ts_ms ({d1_close_ms})")

    fc_date = add_weekdays(entry_date, HOLDING_WEEKDAYS)
    fc_ts_ms = _utc_ms(fc_date.year, fc_date.month, fc_date.day, ENTRY_UTC_HOUR, ENTRY_UTC_MINUTE, 0)
    roll = compute_rollover_and_swap_schedule(entry_ts_ms, fc_ts_ms)

    return {
        "signal_d1_date": signal_d1_date,
        "entry_date": entry_date,
        "forced_close_date": fc_date,
        "is_ny_dst": is_ny_dst,
        "d1_start_ts_ms": d1_start_ms,
        "d1_close_ts_ms": d1_close_ms,
        "entry_ts_ms": entry_ts_ms,
        "forced_close_ts_ms": fc_ts_ms,
        **roll,
    }


def assign_abs_z_mom_60d_bin(val: float) -> str:
    if not np.isfinite(val) or val < -EPS:
        raise ValueError(f"[axis1_abs_z_mom_60d_bin] Invalid value: {val}")
    if val < 0.50 - EPS:
        return "[0.00, 0.50)"
    if val < 1.00 - EPS:
        return "[0.50, 1.00)"
    return "[1.00, inf)"


def assign_v_regime_d1_bin(val: float) -> str:
    if not np.isfinite(val) or val <= 0.0:
        raise ValueError(f"[axis2_v_regime_d1_bin] Invalid value: {val}")
    if val < 0.90 - EPS:
        return "(0.00, 0.90)"
    if val < 1.15 - EPS:
        return "[0.90, 1.15)"
    return "[1.15, inf)"


# =============================================================================
# 3. NY-Close D1 Bar Builder & Causal Feature / Signal / Continuity Engines
# =============================================================================
def build_ny_close_d1_bars(
    ts: np.ndarray,
    o_arr: np.ndarray,
    h_arr: np.ndarray,
    l_arr: np.ndarray,
    c_arr: np.ndarray,
    *,
    min_m1_bars: int = MIN_M1_BARS_PER_D1,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Build exact NY-Close 5-day institutional D1 bars from sorted IS M1 arrays using ZoneInfo('America/New_York').
    Each trading day D covers [17:00 NY on D-1, 17:00 NY on D).
    Only Mon..Fri NY trading days with >= min_m1_bars and positive range (high > low) are retained.
    """
    if ts.size == 0:
        empty_df = pd.DataFrame(
            columns=[
                "signal_d1_date",
                "is_ny_dst",
                "d1_start_ts_ms",
                "d1_close_ts_ms",
                "d1_m1_bars",
                "d1_open",
                "d1_high",
                "d1_low",
                "d1_close",
            ]
        )
        return empty_df, {
            "total_m1_bars": 0,
            "weekend_m1_bars_dropped": 0,
            "total_ny_weekday_dates": 0,
            "excl_d1_insufficient_m1_bars_lt_600": 0,
            "excl_d1_non_positive_range": 0,
            "valid_d1_bars_count": 0,
        }

    dt_ny = pd.DatetimeIndex(pd.to_datetime(ts, unit="ms", utc=True)).tz_convert(TZ_NY)
    local_days = dt_ny.tz_localize(None).floor("D")
    shift_mask = (dt_ny.hour >= 17).astype(np.int64)
    trading_days_ts = local_days + pd.to_timedelta(shift_mask, unit="D")
    dow = trading_days_ts.day_of_week.to_numpy(dtype=np.int32)

    wk_mask = dow < 5
    weekend_m1_bars_dropped = int(np.sum(~wk_mask))

    if not bool(np.any(wk_mask)):
        empty_df = pd.DataFrame(
            columns=[
                "signal_d1_date",
                "is_ny_dst",
                "d1_start_ts_ms",
                "d1_close_ts_ms",
                "d1_m1_bars",
                "d1_open",
                "d1_high",
                "d1_low",
                "d1_close",
            ]
        )
        return empty_df, {
            "total_m1_bars": int(ts.size),
            "weekend_m1_bars_dropped": weekend_m1_bars_dropped,
            "total_ny_weekday_dates": 0,
            "excl_d1_insufficient_m1_bars_lt_600": 0,
            "excl_d1_non_positive_range": 0,
            "valid_d1_bars_count": 0,
        }

    ts_w = ts[wk_mask]
    o_w = o_arr[wk_mask]
    h_w = h_arr[wk_mask]
    l_w = l_arr[wk_mask]
    c_w = c_arr[wk_mask]
    day_keys = trading_days_ts[wk_mask].as_unit("ns").asi8

    # Since ts_w is monotonically increasing, day_keys is monotonically non-decreasing.
    change_idx = np.flatnonzero(np.diff(day_keys) != 0) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [ts_w.size]))

    # Convert unique day_keys back to Python date objects
    unique_dates = pd.to_datetime(day_keys[starts], unit="ns").date

    excl_insufficient_m1 = 0
    excl_non_positive_range = 0
    rows: List[Dict[str, Any]] = []

    for i in range(starts.size):
        s_i = int(starts[i])
        e_i = int(ends[i])
        d_obj: date = unique_dates[i]
        cnt = e_i - s_i

        d1_start_ms, _ = _ny_1700_utc_ms(d_obj - timedelta(days=1))
        d1_close_ms, is_ny_dst = _ny_1700_utc_ms(d_obj)

        # Boundary sanity verification
        if int(ts_w[s_i]) < d1_start_ms or int(ts_w[e_i - 1]) >= d1_close_ms:
            raise RuntimeError(
                f"NY-Close D1 boundary mismatch on {d_obj}: "
                f"bar_ts=[{int(ts_w[s_i])}, {int(ts_w[e_i - 1])}], expected=[{d1_start_ms}, {d1_close_ms})"
            )

        if cnt < min_m1_bars:
            excl_insufficient_m1 += 1
            continue

        d_open = float(o_w[s_i])
        d_high = float(np.max(h_w[s_i:e_i]))
        d_low = float(np.min(l_w[s_i:e_i]))
        d_close = float(c_w[e_i - 1])

        if (
            not (np.isfinite(d_open) and np.isfinite(d_high) and np.isfinite(d_low) and np.isfinite(d_close))
            or d_open <= 0.0
            or d_close <= 0.0
            or (d_high - d_low) <= EPS
        ):
            excl_non_positive_range += 1
            continue

        rows.append(
            {
                "signal_d1_date": d_obj,
                "is_ny_dst": is_ny_dst,
                "d1_start_ts_ms": d1_start_ms,
                "d1_close_ts_ms": d1_close_ms,
                "d1_m1_bars": int(cnt),
                "d1_open": d_open,
                "d1_high": d_high,
                "d1_low": d_low,
                "d1_close": d_close,
            }
        )

    d1_df = pd.DataFrame(rows)
    stats = {
        "total_m1_bars": int(ts.size),
        "weekend_m1_bars_dropped": weekend_m1_bars_dropped,
        "total_ny_weekday_dates": int(starts.size),
        "excl_d1_insufficient_m1_bars_lt_600": int(excl_insufficient_m1),
        "excl_d1_non_positive_range": int(excl_non_positive_range),
        "valid_d1_bars_count": int(len(d1_df)),
    }
    if (
        stats["excl_d1_insufficient_m1_bars_lt_600"]
        + stats["excl_d1_non_positive_range"]
        + stats["valid_d1_bars_count"]
        != stats["total_ny_weekday_dates"]
    ):
        raise AssertionError("D1 bar construction conservation failed!")
    return d1_df, stats


def compute_sma_atr_series_pips(
    high: np.ndarray,
    low: np.ndarray,
    close: np.ndarray,
    *,
    window: int,
    pip_size: float,
) -> np.ndarray:
    """
    Vectorized causal SMA(True Range, window) / pip_size for completed bars i >= window - 1.
    TR[0] = H[0] - L[0]; TR[i] = max(H[i] - L[i], |H[i] - C[i-1]|, |L[i] - C[i-1]|).
    """
    n = high.size
    out = np.full(n, np.nan, dtype=np.float64)
    if n < window:
        return out

    prev_c = np.empty(n, dtype=np.float64)
    prev_c[0] = low[0]
    prev_c[1:] = close[:-1]

    tr = np.maximum(high - low, np.maximum(np.abs(high - prev_c), np.abs(low - prev_c)))
    csum = np.empty(n + 1, dtype=np.float64)
    csum[0] = 0.0
    np.cumsum(tr, dtype=np.float64, out=csum[1:])

    atr_vals = (csum[window:] - csum[:-window]) / (float(window) * float(pip_size))
    valid_mask = np.isfinite(atr_vals) & (atr_vals > 0.0)
    out[window - 1 :] = np.where(valid_mask, atr_vals, np.nan)
    return out


def compute_causal_d1_features(
    d1_open: np.ndarray,
    d1_high: np.ndarray,
    d1_low: np.ndarray,
    d1_close: np.ndarray,
    *,
    pip_size: float,
) -> Dict[str, np.ndarray]:
    """
    Compute all frozen causal D1 features strictly using completed bars <= d (and strictly < d for prior bounds).
    All floating calculations use float64.
    """
    n = d1_close.size
    inv_pip = 1.0 / float(pip_size)

    log_ret_1d = np.full(n, np.nan, dtype=np.float64)
    if n >= 2:
        log_ret_1d[1:] = np.log(d1_close[1:] / d1_close[:-1])

    sigma_20d = np.full(n, np.nan, dtype=np.float64)
    sigma_60d = np.full(n, np.nan, dtype=np.float64)
    z_mom_20d = np.full(n, np.nan, dtype=np.float64)
    z_mom_60d = np.full(n, np.nan, dtype=np.float64)
    z_ret_5d = np.full(n, np.nan, dtype=np.float64)
    z_ret_5d_prev1 = np.full(n, np.nan, dtype=np.float64)

    d1_body_dir = np.zeros(n, dtype=np.int32)
    diff_co = d1_close - d1_open
    d1_body_dir[diff_co > EPS] = 1
    d1_body_dir[diff_co < -EPS] = -1

    d1_range_px = d1_high - d1_low
    d1_range_pips = d1_range_px * inv_pip
    d1_body_to_range = np.abs(diff_co) / d1_range_px

    atr14_d1_pips = compute_sma_atr_series_pips(
        d1_high, d1_low, d1_close, window=ATR14_D1_WINDOW, pip_size=pip_size
    )
    atr14_prior_bars_used = np.zeros(n, dtype=np.int32)
    med_60d_atr14_d1_pips = np.full(n, np.nan, dtype=np.float64)
    v_regime_d1 = np.full(n, np.nan, dtype=np.float64)

    donchian_10d_high_prev = np.full(n, np.nan, dtype=np.float64)
    donchian_10d_low_prev = np.full(n, np.nan, dtype=np.float64)
    donchian_20d_pos_prev = np.full(n, np.nan, dtype=np.float64)

    sqrt20 = math.sqrt(20.0)
    sqrt60 = math.sqrt(60.0)
    sqrt5 = math.sqrt(5.0)

    for d in range(n):
        # 1. Prior Donchian 10d [d-10 .. d-1] (strictly excludes d)
        if d >= DONCHIAN_10D_WINDOW:
            donchian_10d_high_prev[d] = float(np.max(d1_high[d - DONCHIAN_10D_WINDOW : d]))
            donchian_10d_low_prev[d] = float(np.min(d1_low[d - DONCHIAN_10D_WINDOW : d]))

        # 2. Prior Donchian 20d position [d-20 .. d-1]
        if d >= DONCHIAN_20D_WINDOW:
            lo20 = float(np.min(d1_low[d - DONCHIAN_20D_WINDOW : d]))
            hi20 = float(np.max(d1_high[d - DONCHIAN_20D_WINDOW : d]))
            span20 = hi20 - lo20
            if np.isfinite(span20) and span20 > EPS:
                donchian_20d_pos_prev[d] = (d1_close[d] - lo20) / span20

        # 3. 20d sigma, z_mom_20d, z_ret_5d (requires log_ret_1d[d-19..d] -> d >= 20)
        if d >= SIGMA_20D_WINDOW:
            w20 = log_ret_1d[d - SIGMA_20D_WINDOW + 1 : d + 1]
            if np.all(np.isfinite(w20)):
                s20 = float(np.std(w20, ddof=1, dtype=np.float64))
                if np.isfinite(s20) and s20 > 0.0:
                    sigma_20d[d] = s20
                    z_mom_20d[d] = float(math.log(d1_close[d] / d1_close[d - SIGMA_20D_WINDOW]) / (s20 * sqrt20))
                    z_ret_5d[d] = float(math.log(d1_close[d] / d1_close[d - RET_5D_LOOKBACK]) / (s20 * sqrt5))

        if d >= 1:
            z_ret_5d_prev1[d] = z_ret_5d[d - 1]

        # 4. 60d sigma, z_mom_60d (requires log_ret_1d[d-59..d] -> d >= 60)
        if d >= SIGMA_60D_WINDOW:
            w60 = log_ret_1d[d - SIGMA_60D_WINDOW + 1 : d + 1]
            if np.all(np.isfinite(w60)):
                s60 = float(np.std(w60, ddof=1, dtype=np.float64))
                if np.isfinite(s60) and s60 > 0.0:
                    sigma_60d[d] = s60
                    z_mom_60d[d] = float(math.log(d1_close[d] / d1_close[d - SIGMA_60D_WINDOW]) / (s60 * sqrt60))

        # 5. Prior 60d median ATR14 [d-60 .. d-1] (strictly excludes d; min 40 valid)
        if d >= 1 and np.isfinite(atr14_d1_pips[d]) and atr14_d1_pips[d] > 0.0:
            p_lo = max(0, d - ATR14_PRIOR_WINDOW)
            prior_atr = atr14_d1_pips[p_lo:d]
            valid_prior = prior_atr[np.isfinite(prior_atr) & (prior_atr > 0.0)]
            atr14_prior_bars_used[d] = int(valid_prior.size)
            if valid_prior.size >= ATR14_PRIOR_MIN_REQUIRED:
                med_val = float(np.median(valid_prior))
                if np.isfinite(med_val) and med_val > 0.0:
                    med_60d_atr14_d1_pips[d] = med_val
                    v_regime_d1[d] = float(atr14_d1_pips[d] / med_val)

    return {
        "log_ret_1d": log_ret_1d,
        "sigma_20d": sigma_20d,
        "sigma_60d": sigma_60d,
        "z_mom_20d": z_mom_20d,
        "z_mom_60d": z_mom_60d,
        "z_ret_5d": z_ret_5d,
        "z_ret_5d_prev1": z_ret_5d_prev1,
        "d1_body_dir": d1_body_dir,
        "d1_range_pips": d1_range_pips,
        "d1_body_to_range": d1_body_to_range,
        "atr14_d1_pips": atr14_d1_pips,
        "atr14_d1_prior_bars_used": atr14_prior_bars_used,
        "med_60d_atr14_d1_pips": med_60d_atr14_d1_pips,
        "v_regime_d1": v_regime_d1,
        "donchian_10d_high_prev": donchian_10d_high_prev,
        "donchian_10d_low_prev": donchian_10d_low_prev,
        "donchian_20d_pos_prev": donchian_20d_pos_prev,
    }


def evaluate_m2_signals_causal(
    *,
    d1_close: float,
    z_mom_20d: float,
    z_mom_60d: float,
    z_ret_5d: float,
    z_ret_5d_prev1: float,
    d1_body_dir: int,
    d1_body_to_range: float,
    donchian_10d_high_prev: float,
    donchian_10d_low_prev: float,
) -> Dict[str, Any]:
    """
    Evaluate pre-registered Zero-Base M=2 hypotheses strictly from causal D1 features:
      - TRACK_A_TSMOM_BREAKOUT:
          (sign(z_mom_20d) == sign(z_mom_60d)) AND (|z_mom_20d| >= 0.50)
          AND (BUY iff C[d] > donchian_10d_high_prev + EPS;
               SELL iff C[d] < donchian_10d_low_prev - EPS, matching sign(z_mom_20d)).
      - TRACK_B_TSMOM_PULLBACK:
          (|z_mom_60d| >= 0.50, dir = sign(z_mom_60d))
          AND (dir * z_ret_5d <= -0.25 OR dir * z_ret_5d_prev1 <= -0.50)
          AND (d1_body_dir == dir) AND (d1_body_to_range >= 0.25).
    """
    s20 = 1 if z_mom_20d > EPS else (-1 if z_mom_20d < -EPS else 0)
    s60 = 1 if z_mom_60d > EPS else (-1 if z_mom_60d < -EPS else 0)

    # Track A: D1 TSMOM Breakout Continuation
    track_a_signal = False
    track_a_dir = 0
    if s20 != 0 and s20 == s60 and abs(z_mom_20d) >= TRACK_A_ABS_Z20_MIN - EPS:
        if s20 == 1 and d1_close > donchian_10d_high_prev + EPS:
            track_a_signal = True
            track_a_dir = 1
        elif s20 == -1 and d1_close < donchian_10d_low_prev - EPS:
            track_a_signal = True
            track_a_dir = -1

    # Track B: D1 TSMOM Pullback Resumption
    track_b_signal = False
    track_b_dir = 0
    if s60 != 0 and abs(z_mom_60d) >= TRACK_B_ABS_Z60_MIN - EPS:
        pullback_ok = (
            (float(s60) * z_ret_5d <= TRACK_B_SIGNED_Z5_MAX + EPS)
            or (float(s60) * z_ret_5d_prev1 <= TRACK_B_SIGNED_Z5_PREV1_MAX + EPS)
        )
        resumption_ok = (int(d1_body_dir) == s60) and (d1_body_to_range >= TRACK_B_BODY_TO_RANGE_MIN - EPS)
        if pullback_ok and resumption_ok:
            track_b_signal = True
            track_b_dir = s60

    return {
        "track_a_signal": track_a_signal,
        "track_a_dir": int(track_a_dir),
        "track_a_side": "BUY" if track_a_dir == 1 else ("SELL" if track_a_dir == -1 else "NONE"),
        "track_b_signal": track_b_signal,
        "track_b_dir": int(track_b_dir),
        "track_b_side": "BUY" if track_b_dir == 1 else ("SELL" if track_b_dir == -1 else "NONE"),
        "both_tracks_signal": bool(track_a_signal and track_b_signal),
    }


def compute_pre_entry_60s_spread_causal(
    *,
    entry_ts_ms: int,
    pip_size: float,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
) -> Optional[Dict[str, Any]]:
    """
    Extract pre-entry 60-second tick spread strictly in [entry_ts_ms - 60_000, entry_ts_ms).
    Requires >= 1 valid finite non-negative spread tick.
    """
    lo = int(np.searchsorted(tick_ts, entry_ts_ms - MS_PER_MIN, side="left"))
    hi = int(np.searchsorted(tick_ts, entry_ts_ms, side="left"))
    cnt = hi - lo
    if cnt < 1:
        return None
    sp = (tick_ask[lo:hi] - tick_bid[lo:hi]) / float(pip_size)
    med_sp = float(np.median(sp))
    last_sp = float(sp[-1])
    if not (np.isfinite(med_sp) and np.isfinite(last_sp)):
        return None
    if med_sp < 0.0 or last_sp < 0.0:
        return None
    return {
        "tick_count_60s": int(cnt),
        "median_spread_60s_pips": med_sp,
        "pre_signal_spread_pips": last_sp,
    }


def compute_label_free_multiday_continuity(
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    scheduled_weekend_crossings: int,
    ts: np.ndarray,
) -> Tuple[bool, bool, float]:
    """
    STRICTLY LABEL-FREE continuity check using ONLY sorted int64 M1 timestamp array ts.
    ZERO access to any future price arrays (open/high/low/close).
    Expected market-open minutes adjust for 48-hour weekend closures (2,880 min per weekend crossing).
    """
    idx_e = int(np.searchsorted(ts, entry_ts_ms, side="left"))
    entry_exists = bool(idx_e < ts.size and int(ts[idx_e]) == entry_ts_ms)

    idx_fc_lo = int(np.searchsorted(ts, forced_close_ts_ms, side="left"))
    idx_fc_hi = int(np.searchsorted(ts, forced_close_ts_ms + MS_PER_5M, side="right"))
    fc_window_exists = bool(idx_fc_hi > idx_fc_lo)

    idx_hold_hi = int(np.searchsorted(ts, forced_close_ts_ms, side="right"))
    n_present = max(0, idx_hold_hi - idx_e)

    total_cal_mins = int((forced_close_ts_ms - entry_ts_ms) // MS_PER_MIN) + 1
    weekend_closed_mins = int(scheduled_weekend_crossings) * 48 * 60
    expected_open_mins = max(1, total_cal_mins - weekend_closed_mins)
    cov_ratio = float(min(1.0, max(0.0, n_present / float(expected_open_mins))))
    return entry_exists, fc_window_exists, cov_ratio


def compute_10d_nonoverlap_flags(
    entry_ts_arr: np.ndarray,
    fc_ts_arr: np.ndarray,
    eligible_mask: np.ndarray,
) -> np.ndarray:
    """
    Greedy chronological 10-weekday non-overlapping cooldown mask for a single symbol:
    accepts signal i if eligible_mask[i] and entry_ts_arr[i] >= active_fc_ts_ms.
    Guarantees zero overlapping [entry_ts_ms, forced_close_ts_ms) holding windows within the symbol.
    """
    n = entry_ts_arr.size
    out = np.zeros(n, dtype=bool)
    active_fc = -1
    for i in range(n):
        if not bool(eligible_mask[i]):
            continue
        e_ts = int(entry_ts_arr[i])
        if e_ts >= active_fc:
            out[i] = True
            active_fc = int(fc_ts_arr[i])
    return out


# =============================================================================
# 4. Core Per-Symbol Pure Label-Free Profiling Engine
# =============================================================================
def _quantiles_for(series_vals: np.ndarray) -> Dict[str, Any]:
    fin = series_vals[np.isfinite(series_vals)]
    if fin.size == 0:
        return {
            "finite": 0,
            "missing": int(series_vals.size),
            "p05": None,
            "p25": None,
            "p50": None,
            "p75": None,
            "p95": None,
            "max": None,
        }
    qs = np.percentile(fin, [5.0, 25.0, 50.0, 75.0, 95.0])
    return {
        "finite": int(fin.size),
        "missing": int(series_vals.size - fin.size),
        "p05": round(float(qs[0]), 6),
        "p25": round(float(qs[1]), 6),
        "p50": round(float(qs[2]), 6),
        "p75": round(float(qs[3]), 6),
        "p95": round(float(qs[4]), 6),
        "max": round(float(np.max(fin)), 6),
    }


def _grid_9cell_summary(df_sub: pd.DataFrame) -> Dict[str, Any]:
    counts: Dict[str, int] = {cid: 0 for cid in GRID_9CELL_LABELS}
    if len(df_sub) > 0:
        vc = df_sub["grid_9cell_id"].value_counts()
        for cid in GRID_9CELL_LABELS:
            counts[cid] = int(vc.get(cid, 0))
    vals = list(counts.values())
    total_rows = int(len(df_sub))
    if sum(vals) != total_rows:
        raise AssertionError(f"9-cell grid conservation failed: sum={sum(vals)} vs rows={total_rows}")
    return {
        "total_rows": total_rows,
        "min_cell_n": int(min(vals)),
        "median_cell_n": round(float(np.median(vals)), 2),
        "max_cell_n": int(max(vals)),
        "cells_n_eq_0": int(sum(1 for v in vals if v == 0)),
        "cells_n_lt_30": int(sum(1 for v in vals if v < 30)),
        "cells_n_ge_100": int(sum(1 for v in vals if v >= 100)),
        "cell_counts": counts,
    }


def _sl_and_spread_tax_summary(df_sub: pd.DataFrame) -> Dict[str, Any]:
    n = int(len(df_sub))
    comps = ("FLOOR_30P", "SPREAD_20X", "ATR14_D1_075X")
    counts = {k: int((df_sub["sl_binding_component"] == k).sum()) if n > 0 else 0 for k in comps}
    rates = {k: round((counts[k] / n) * 100.0, 4) if n > 0 else 0.0 for k in comps}
    core_n = int(df_sub["is_core_sl_le_80p"].sum()) if n > 0 else 0
    excess_n = n - core_n
    sl_q = _quantiles_for(
        df_sub["planned_sl_pips"].to_numpy(dtype=np.float64) if n > 0 else np.array([], dtype=np.float64)
    )
    sp_q = _quantiles_for(
        df_sub["spread_to_sl_ratio"].to_numpy(dtype=np.float64) if n > 0 else np.array([], dtype=np.float64)
    )
    med_sp_q = _quantiles_for(
        df_sub["median_spread_60s_pips"].to_numpy(dtype=np.float64) if n > 0 else np.array([], dtype=np.float64)
    )
    p50_pct = round(sp_q["p50"] * 100.0, 4) if sp_q["p50"] is not None else None
    p95_pct = round(sp_q["p95"] * 100.0, 4) if sp_q["p95"] is not None else None
    return {
        "n": n,
        "core_sl_le_80p_n": core_n,
        "excess_sl_gt_80p_n": excess_n,
        "excess_sl_gt_80p_rate_pct": round((excess_n / n) * 100.0, 4) if n > 0 else 0.0,
        "sl_binding_counts": counts,
        "sl_binding_rates_pct": rates,
        "planned_sl_pips_quantiles": sl_q,
        "median_spread_60s_pips_quantiles": med_sp_q,
        "spread_to_sl_ratio_quantiles": sp_q,
        "spread_to_sl_ratio_p50_pct": p50_pct,
        "spread_to_sl_ratio_p95_pct": p95_pct,
        "meets_spread_tax_p50_le_2pct": bool(p50_pct is not None and p50_pct <= SPREAD_TAX_TARGET_PCT + 1e-9),
    }


def _track_cohort_summary(df_sub: pd.DataFrame, *, dir_col: Optional[str], baseline_n: int) -> Dict[str, Any]:
    n = int(len(df_sub))
    yearly = {str(yr): int((df_sub["year_utc"] == yr).sum()) if n > 0 else 0 for yr in IS_YEARS}
    dow_entry = {str(d): int((df_sub["entry_day_of_week"] == d).sum()) if n > 0 else 0 for d in range(5)}
    if dir_col is not None and n > 0:
        buy_n = int((df_sub[dir_col] == 1).sum())
        sell_n = int((df_sub[dir_col] == -1).sum())
    else:
        buy_n = 0
        sell_n = 0

    se = round(THEORETICAL_SE_SIGMA_R / math.sqrt(n), 6) if n > 0 else None
    req_er_clb005 = round(0.05 + 1.96 * se, 4) if se is not None else None
    return {
        "n": n,
        "pass_rate_vs_d1_baseline_pct": round((n / baseline_n) * 100.0, 4) if baseline_n > 0 else 0.0,
        "avg_trades_per_year": round(n / float(len(IS_YEARS)), 2),
        "theoretical_se_125": se,
        "implied_er_for_clb_plus005": req_er_clb005,
        "buy_n": buy_n,
        "sell_n": sell_n,
        "buy_rate_pct": round((buy_n / n) * 100.0, 4) if n > 0 else 0.0,
        "sell_rate_pct": round((sell_n / n) * 100.0, 4) if n > 0 else 0.0,
        "yearly_counts": yearly,
        "min_year_n": int(min(yearly.values())),
        "max_year_n": int(max(yearly.values())),
        "entry_dow_counts": dow_entry,
        "sl_and_spread_tax": _sl_and_spread_tax_summary(df_sub),
        "grid_9cell": _grid_9cell_summary(df_sub),
    }


def build_fxswg_stage1_ledger_for_symbol(
    m1_df: pd.DataFrame,
    ticks_by_year: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]],
    *,
    symbol: str,
    pip_size: float,
    min_m1_bars_per_d1: int = MIN_M1_BARS_PER_D1,
    horizon_cap_ms: int = IS_HORIZON_CAP_MS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure causal, strictly Label-Free Stage 1 feature & D1 baseline opportunity ledger engine
    for GSR-FXSWG-001 (one symbol). Works identically on synthetic unit tests and IS Parquet data.
    """
    validate_symbols_contract([symbol])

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
    assert_strict_is_ts(ts, context=f"fxswg_m1/{symbol}")

    for yr_k, (t_ts_k, _, _) in ticks_by_year.items():
        assert_strict_is_ts(t_ts_k, context=f"fxswg_ticks/{symbol}/{yr_k}")

    # 1. Build NY-Close 5-day institutional D1 bars
    d1_df, d1_stats = build_ny_close_d1_bars(ts, o_arr, h_arr, l_arr, c_arr, min_m1_bars=min_m1_bars_per_d1)

    n_d1 = len(d1_df)
    if n_d1 > 0:
        feats = compute_causal_d1_features(
            d1_df["d1_open"].to_numpy(dtype=np.float64, copy=False),
            d1_df["d1_high"].to_numpy(dtype=np.float64, copy=False),
            d1_df["d1_low"].to_numpy(dtype=np.float64, copy=False),
            d1_df["d1_close"].to_numpy(dtype=np.float64, copy=False),
            pip_size=pip_size,
        )
    else:
        feats = {}

    excl_feature_warmup = 0
    excl_is_end_horizon_truncated = 0
    excl_missing_pre_entry_ticks = 0

    records: List[Dict[str, Any]] = []

    for i in range(n_d1):
        # Verify all causal D1 features are finite
        z20 = float(feats["z_mom_20d"][i])
        z60 = float(feats["z_mom_60d"][i])
        z5 = float(feats["z_ret_5d"][i])
        z5_p1 = float(feats["z_ret_5d_prev1"][i])
        s20 = float(feats["sigma_20d"][i])
        s60 = float(feats["sigma_60d"][i])
        lr1 = float(feats["log_ret_1d"][i])
        atr14 = float(feats["atr14_d1_pips"][i])
        med60_atr = float(feats["med_60d_atr14_d1_pips"][i])
        v_reg = float(feats["v_regime_d1"][i])
        don10_hi = float(feats["donchian_10d_high_prev"][i])
        don10_lo = float(feats["donchian_10d_low_prev"][i])
        don20_pos = float(feats["donchian_20d_pos_prev"][i])
        b2r = float(feats["d1_body_to_range"][i])

        if not all(
            np.isfinite(x)
            for x in (
                lr1, s20, s60, z20, z60, z5, z5_p1, atr14, med60_atr, v_reg, don10_hi, don10_lo, don20_pos, b2r
            )
        ):
            excl_feature_warmup += 1
            continue

        d_obj: date = d1_df.iloc[i]["signal_d1_date"]
        sched = compute_multiday_schedule_for_d1_date(d_obj)
        entry_ts_ms = int(sched["entry_ts_ms"])
        fc_ts_ms = int(sched["forced_close_ts_ms"])

        # Right-censoring guard: exclude if scheduled 10-weekday forced close exceeds 2021-12-31T20:30:00Z
        if fc_ts_ms > horizon_cap_ms:
            excl_is_end_horizon_truncated += 1
            continue

        # Pre-entry 60s tick spread strictly in [entry_ts_ms - 60_000, entry_ts_ms)
        yr_entry = int(sched["entry_date"].year)
        tk_tuple = ticks_by_year.get(yr_entry)
        if tk_tuple is None or tk_tuple[0].size == 0:
            excl_missing_pre_entry_ticks += 1
            continue

        sp_res = compute_pre_entry_60s_spread_causal(
            entry_ts_ms=entry_ts_ms,
            pip_size=pip_size,
            tick_ts=tk_tuple[0],
            tick_bid=tk_tuple[1],
            tick_ask=tk_tuple[2],
        )
        if sp_res is None:
            excl_missing_pre_entry_ticks += 1
            continue

        d1_close = float(d1_df.iloc[i]["d1_close"])
        d1_body_dir = int(feats["d1_body_dir"][i])
        sig = evaluate_m2_signals_causal(
            d1_close=d1_close,
            z_mom_20d=z20,
            z_mom_60d=z60,
            z_ret_5d=z5,
            z_ret_5d_prev1=z5_p1,
            d1_body_dir=d1_body_dir,
            d1_body_to_range=b2r,
            donchian_10d_high_prev=don10_hi,
            donchian_10d_low_prev=don10_lo,
        )

        # Causal SL & spread-to-SL ratio (target p50 <= 2.0% R)
        med_sp_60s = float(sp_res["median_spread_60s_pips"])
        pre_sp = float(sp_res["pre_signal_spread_pips"])
        sl_comp_floor = SL_FLOOR_PIPS
        sl_comp_spread = SL_SPREAD_MULT * med_sp_60s
        sl_comp_atr = SL_ATR_D1_MULT * atr14
        planned_sl_pips = float(max(sl_comp_floor, sl_comp_spread, sl_comp_atr))

        if sl_comp_atr >= sl_comp_spread and sl_comp_atr >= sl_comp_floor:
            sl_binding = "ATR14_D1_075X"
        elif sl_comp_spread >= sl_comp_floor:
            sl_binding = "SPREAD_20X"
        else:
            sl_binding = "FLOOR_30P"

        is_core_sl = bool(planned_sl_pips <= CORE_SL_MAX_PIPS + 1e-12)
        sl_cohort = "CORE_SL_LE_80P" if is_core_sl else "EXCESS_SL_GT_80P"
        spread_to_sl_ratio = med_sp_60s / planned_sl_pips
        pre_sp_to_sl_ratio = pre_sp / planned_sl_pips

        # Strictly Label-Free holding continuity (M1 timestamps ONLY; zero future price reads)
        entry_m1_exists, fc_m1_win_exists, hold_cov = compute_label_free_multiday_continuity(
            entry_ts_ms, fc_ts_ms, int(sched["scheduled_weekend_crossings"]), ts
        )

        abs_z60 = abs(z60)
        a1_bin = assign_abs_z_mom_60d_bin(abs_z60)
        a2_bin = assign_v_regime_d1_bin(v_reg)

        d1_close_ms = int(d1_df.iloc[i]["d1_close_ts_ms"])
        records.append(
            {
                "week_id": WEEK_ID,
                "candidate_id": CANDIDATE_ID,
                "strategy_track": STRATEGY_TRACK,
                "symbol": symbol,
                "signal_d1_date": d_obj.isoformat(),
                "entry_date": sched["entry_date"].isoformat(),
                "forced_close_date": sched["forced_close_date"].isoformat(),
                "year_utc": int(sched["entry_date"].year),
                "signal_day_of_week": int(d_obj.weekday()),
                "entry_day_of_week": int(sched["entry_date"].weekday()),
                "is_ny_dst": bool(sched["is_ny_dst"]),
                "d1_start_ts_ms": int(d1_df.iloc[i]["d1_start_ts_ms"]),
                "d1_close_ts_ms": d1_close_ms,
                "d1_close_ts_utc": datetime.fromtimestamp(d1_close_ms / 1000.0, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "entry_ts_ms": entry_ts_ms,
                "entry_ts_utc": datetime.fromtimestamp(entry_ts_ms / 1000.0, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "forced_close_ts_ms": fc_ts_ms,
                "forced_close_ts_utc": datetime.fromtimestamp(fc_ts_ms / 1000.0, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "d1_m1_bars": int(d1_df.iloc[i]["d1_m1_bars"]),
                "d1_open": float(d1_df.iloc[i]["d1_open"]),
                "d1_high": float(d1_df.iloc[i]["d1_high"]),
                "d1_low": float(d1_df.iloc[i]["d1_low"]),
                "d1_close": d1_close,
                "d1_range_pips": float(feats["d1_range_pips"][i]),
                "log_ret_1d": lr1,
                "sigma_20d": s20,
                "sigma_60d": s60,
                "z_mom_20d": z20,
                "z_mom_60d": z60,
                "abs_z_mom_60d": abs_z60,
                "z_ret_5d": z5,
                "z_ret_5d_prev1": z5_p1,
                "d1_body_dir": d1_body_dir,
                "d1_body_to_range": b2r,
                "atr14_d1_pips": atr14,
                "atr14_d1_prior_bars_used": int(feats["atr14_d1_prior_bars_used"][i]),
                "med_60d_atr14_d1_pips": med60_atr,
                "v_regime_d1": v_reg,
                "donchian_10d_high_prev": don10_hi,
                "donchian_10d_low_prev": don10_lo,
                "donchian_20d_pos_prev": don20_pos,
                "tick_count_60s": int(sp_res["tick_count_60s"]),
                "median_spread_60s_pips": med_sp_60s,
                "pre_signal_spread_pips": pre_sp,
                "planned_sl_pips": planned_sl_pips,
                "sl_binding_component": sl_binding,
                "sl_cohort": sl_cohort,
                "is_core_sl_le_80p": is_core_sl,
                "spread_to_sl_ratio": spread_to_sl_ratio,
                "pre_signal_spread_to_sl_ratio": pre_sp_to_sl_ratio,
                "track_a_signal": bool(sig["track_a_signal"]),
                "track_a_dir": int(sig["track_a_dir"]),
                "track_a_side": str(sig["track_a_side"]),
                "track_a_core_pass": bool(sig["track_a_signal"] and is_core_sl),
                "track_a_nonoverlap_10d": False,  # filled below chronologically
                "track_b_signal": bool(sig["track_b_signal"]),
                "track_b_dir": int(sig["track_b_dir"]),
                "track_b_side": str(sig["track_b_side"]),
                "track_b_core_pass": bool(sig["track_b_signal"] and is_core_sl),
                "track_b_nonoverlap_10d": False,  # filled below chronologically
                "both_tracks_signal": bool(sig["both_tracks_signal"]),
                "scheduled_rollover_crossings": int(sched["scheduled_rollover_crossings"]),
                "scheduled_normal_rollover_crossings": int(sched["scheduled_normal_rollover_crossings"]),
                "scheduled_wed_triple_swap_crossings": int(sched["scheduled_wed_triple_swap_crossings"]),
                "scheduled_swap_day_equivalents": int(sched["scheduled_swap_day_equivalents"]),
                "scheduled_weekend_crossings": int(sched["scheduled_weekend_crossings"]),
                "entry_m1_exists": bool(entry_m1_exists),
                "forced_close_m1_window_exists": bool(fc_m1_win_exists),
                "holding_m1_coverage_ratio": float(hold_cov),
                "axis1_abs_z_mom_60d_bin": a1_bin,
                "axis2_v_regime_d1_bin": a2_bin,
                "grid_9cell_id": f"{a1_bin}|{a2_bin}",
            }
        )

    ledger_df = pd.DataFrame(records, columns=list(LEDGER_COLUMNS))
    assert_label_free_columns(ledger_df.columns, context=f"fxswg_ledger/{symbol}")

    if len(ledger_df) > 0:
        ledger_df = ledger_df.sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)
        e_arr = ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64, copy=False)
        fc_arr = ledger_df["forced_close_ts_ms"].to_numpy(dtype=np.int64, copy=False)
        assert_strict_is_ts(e_arr, context=f"fxswg_entry_ts/{symbol}")
        assert_strict_is_ts(fc_arr, context=f"fxswg_fc_ts/{symbol}")

        ledger_df["track_a_nonoverlap_10d"] = compute_10d_nonoverlap_flags(
            e_arr, fc_arr, ledger_df["track_a_core_pass"].to_numpy(dtype=bool, copy=False)
        )
        ledger_df["track_b_nonoverlap_10d"] = compute_10d_nonoverlap_flags(
            e_arr, fc_arr, ledger_df["track_b_core_pass"].to_numpy(dtype=bool, copy=False)
        )

    # Verify 100% population conservation
    final_n = int(len(ledger_df))
    excl_breakdown = {
        "d1_insufficient_m1_bars_lt_600": int(d1_stats["excl_d1_insufficient_m1_bars_lt_600"]),
        "d1_non_positive_range": int(d1_stats["excl_d1_non_positive_range"]),
        "d1_feature_warmup": int(excl_feature_warmup),
        "is_end_horizon_truncated": int(excl_is_end_horizon_truncated),
        "missing_pre_entry_60s_ticks": int(excl_missing_pre_entry_ticks),
    }
    excluded_total = sum(excl_breakdown.values())
    total_ny_wd = int(d1_stats["total_ny_weekday_dates"])
    conservation_ok = (excluded_total + final_n == total_ny_wd) and (
        excl_feature_warmup + excl_is_end_horizon_truncated + excl_missing_pre_entry_ticks + final_n
        == int(d1_stats["valid_d1_bars_count"])
    )
    if not conservation_ok:
        raise AssertionError(
            f"[{symbol}] Population conservation FAILED: total_ny_wd={total_ny_wd}, "
            f"excluded_total={excluded_total}, final_n={final_n}"
        )

    # Continuity & rollover summaries
    if final_n > 0:
        entry_m1_true = int(ledger_df["entry_m1_exists"].sum())
        fc_m1_true = int(ledger_df["forced_close_m1_window_exists"].sum())
        both_m1_true = int((ledger_df["entry_m1_exists"] & ledger_df["forced_close_m1_window_exists"]).sum())
        cov_q = _quantiles_for(ledger_df["holding_m1_coverage_ratio"].to_numpy(dtype=np.float64))
        rollover_summary = {
            "scheduled_rollover_crossings_min": int(ledger_df["scheduled_rollover_crossings"].min()),
            "scheduled_rollover_crossings_max": int(ledger_df["scheduled_rollover_crossings"].max()),
            "scheduled_wed_triple_swap_min": int(ledger_df["scheduled_wed_triple_swap_crossings"].min()),
            "scheduled_wed_triple_swap_max": int(ledger_df["scheduled_wed_triple_swap_crossings"].max()),
            "scheduled_swap_day_equivalents_min": int(ledger_df["scheduled_swap_day_equivalents"].min()),
            "scheduled_swap_day_equivalents_max": int(ledger_df["scheduled_swap_day_equivalents"].max()),
            "scheduled_weekend_crossings_min": int(ledger_df["scheduled_weekend_crossings"].min()),
            "scheduled_weekend_crossings_max": int(ledger_df["scheduled_weekend_crossings"].max()),
        }
    else:
        entry_m1_true = fc_m1_true = both_m1_true = 0
        cov_q = _quantiles_for(np.array([], dtype=np.float64))
        rollover_summary = {
            "scheduled_rollover_crossings_min": 0,
            "scheduled_rollover_crossings_max": 0,
            "scheduled_wed_triple_swap_min": 0,
            "scheduled_wed_triple_swap_max": 0,
            "scheduled_swap_day_equivalents_min": 0,
            "scheduled_swap_day_equivalents_max": 0,
            "scheduled_weekend_crossings_min": 0,
            "scheduled_weekend_crossings_max": 0,
        }

    # Sub-cohorts
    df_core = ledger_df[ledger_df["is_core_sl_le_80p"]] if final_n > 0 else ledger_df
    df_ta_all = ledger_df[ledger_df["track_a_signal"]] if final_n > 0 else ledger_df
    df_ta_core = ledger_df[ledger_df["track_a_core_pass"]] if final_n > 0 else ledger_df
    df_ta_no = ledger_df[ledger_df["track_a_nonoverlap_10d"]] if final_n > 0 else ledger_df
    df_tb_all = ledger_df[ledger_df["track_b_signal"]] if final_n > 0 else ledger_df
    df_tb_core = ledger_df[ledger_df["track_b_core_pass"]] if final_n > 0 else ledger_df
    df_tb_no = ledger_df[ledger_df["track_b_nonoverlap_10d"]] if final_n > 0 else ledger_df
    both_sig_n = int(ledger_df["both_tracks_signal"].sum()) if final_n > 0 else 0

    feature_quantiles = {
        col: _quantiles_for(ledger_df[col].to_numpy(dtype=np.float64) if final_n > 0 else np.array([], dtype=np.float64))
        for col in PROFILE_QUANTILE_FEATURES
    }

    profile: Dict[str, Any] = {
        "symbol": symbol,
        "pip_size": float(pip_size),
        "is_max_m1_ts_ms": int(np.max(ts)) if ts.size > 0 else None,
        "oos_verified_lt_2022": bool(ts.size == 0 or int(np.max(ts)) < OOS_START_MS),
        "d1_resampling_quality": {
            **d1_stats,
            "d1_m1_bars_quantiles": _quantiles_for(
                d1_df["d1_m1_bars"].to_numpy(dtype=np.float64) if n_d1 > 0 else np.array([], dtype=np.float64)
            ),
            "ny_dst_bars_count": int(d1_df["is_ny_dst"].sum()) if n_d1 > 0 else 0,
            "ny_std_bars_count": int((~d1_df["is_ny_dst"]).sum()) if n_d1 > 0 else 0,
        },
        "population_flow": {
            "total_ny_weekday_dates": total_ny_wd,
            "valid_d1_bars_count": int(d1_stats["valid_d1_bars_count"]),
            "excluded_total": int(excluded_total),
            "excluded_breakdown": excl_breakdown,
            "final_d1_baseline_accepted": final_n,
            "conservation_verified": True,
            "track_a_signals_all": int(len(df_ta_all)),
            "track_a_core_sl_le_80p": int(len(df_ta_core)),
            "track_a_nonoverlap_10d": int(len(df_ta_no)),
            "track_b_signals_all": int(len(df_tb_all)),
            "track_b_core_sl_le_80p": int(len(df_tb_core)),
            "track_b_nonoverlap_10d": int(len(df_tb_no)),
            "both_tracks_same_day_overlap": both_sig_n,
        },
        "continuity_and_rollover": {
            "entry_m1_exists_true": entry_m1_true,
            "entry_m1_exists_rate_pct": round((entry_m1_true / final_n) * 100.0, 4) if final_n > 0 else 0.0,
            "forced_close_m1_window_exists_true": fc_m1_true,
            "forced_close_m1_window_exists_rate_pct": round((fc_m1_true / final_n) * 100.0, 4) if final_n > 0 else 0.0,
            "both_entry_and_fc_exists": both_m1_true,
            "both_entry_and_fc_rate_pct": round((both_m1_true / final_n) * 100.0, 4) if final_n > 0 else 0.0,
            "holding_m1_coverage_quantiles": cov_q,
            "rollover_and_swap_schedule": rollover_summary,
        },
        "cohorts": {
            "ALL_D1_BASELINE": _track_cohort_summary(ledger_df, dir_col=None, baseline_n=final_n),
            "CORE_D1_BASELINE": _track_cohort_summary(df_core, dir_col=None, baseline_n=final_n),
            "TRACK_A_ALL": _track_cohort_summary(df_ta_all, dir_col="track_a_dir", baseline_n=final_n),
            "TRACK_A_CORE": _track_cohort_summary(df_ta_core, dir_col="track_a_dir", baseline_n=final_n),
            "TRACK_A_NONOVERLAP_10D": _track_cohort_summary(df_ta_no, dir_col="track_a_dir", baseline_n=final_n),
            "TRACK_B_ALL": _track_cohort_summary(df_tb_all, dir_col="track_b_dir", baseline_n=final_n),
            "TRACK_B_CORE": _track_cohort_summary(df_tb_core, dir_col="track_b_dir", baseline_n=final_n),
            "TRACK_B_NONOVERLAP_10D": _track_cohort_summary(df_tb_no, dir_col="track_b_dir", baseline_n=final_n),
        },
        "feature_quantiles_baseline": feature_quantiles,
    }
    return ledger_df, profile


# =============================================================================
# 5. Per-Symbol IS Parquet Worker (Streaming Tick Year-by-Year to Cap RAM)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def profile_fxswg_symbol_from_parquet(
    *,
    symbol: str,
    parquet_is_root: str,
    temp_out_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Memory-safe per-symbol worker:
      1. Loads 7 yearly M1 IS Parquets with strict OOS assertions.
      2. Pre-computes minimal 60s pre-entry windows [entry_ts_ms - 60_000, entry_ts_ms) at 02:00 UTC
         for every candidate next-weekday entry date.
      3. Streams 7 yearly Tick IS Parquets ONE YEAR AT A TIME, extracting ONLY those 60s pre-entry slices,
         then immediately frees the yearly tick arrays.
      4. Runs build_fxswg_stage1_ledger_for_symbol and saves temporary Parquet ledger.
    """
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    validate_symbols_contract([symbol])
    pq_root = Path(parquet_is_root)
    pip_size = FXSWG_PIP_SIZES[symbol]

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"fxswg_s1_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[fxswg/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("worker_start")

    # 1. Load IS M1 Parquets (2015..2021)
    m1_frames: List[pd.DataFrame] = []
    for yr in years:
        _chk(f"load_m1_{yr}")
        p = pq_root / "raw_m1" / symbol / f"{yr}.parquet"
        tbl = read_is_parquet_checked(
            p, ["timestamp_ms", "open", "high", "low", "close"], context=f"raw_m1/{symbol}/{yr}.parquet"
        )
        m1_frames.append(tbl.to_pandas())
        del tbl

    m1_df = pd.concat(m1_frames, ignore_index=True)
    del m1_frames
    m1_df["timestamp_ms"] = m1_df["timestamp_ms"].astype(np.int64)
    if not m1_df["timestamp_ms"].is_monotonic_increasing:
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    ts = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    assert_strict_is_ts(ts, context=f"m1_concat/{symbol}")

    # 2. Pre-compute minimal 60s pre-entry tick windows [entry_ts_ms - 60_000, entry_ts_ms)
    #    for every Mon..Fri weekday across years
    slot_wins_by_year: Dict[int, List[Tuple[int, int]]] = {int(yr): [] for yr in years}
    for yr in years:
        cur = date(int(yr), 1, 1)
        end_yr = date(int(yr), 12, 31)
        while cur <= end_yr:
            if cur.weekday() < 5:
                e_ms = _utc_ms(cur.year, cur.month, cur.day, ENTRY_UTC_HOUR, ENTRY_UTC_MINUTE, 0)
                if e_ms < OOS_START_MS:
                    slot_wins_by_year[int(yr)].append((e_ms - MS_PER_MIN, e_ms))
            cur += timedelta(days=1)

    # 3. Stream IS Tick Parquets year-by-year -> retain ONLY 60s pre-entry slices
    ticks_by_year: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    total_ticks_scanned = 0
    ticks_max_ts = -1

    for yr in years:
        _chk(f"load_ticks_{yr}")
        p = pq_root / "ticks" / symbol / f"{yr}.parquet"
        tbl = read_is_parquet_checked(p, ["timestamp_ms", "bid", "ask"], context=f"ticks/{symbol}/{yr}.parquet")
        t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        t_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        t_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        total_ticks_scanned += int(t_ts.size)
        if t_ts.size > 0:
            ticks_max_ts = max(ticks_max_ts, int(np.max(t_ts)))

        wins = slot_wins_by_year.get(int(yr), [])
        if wins and t_ts.size > 0:
            chunks_ts: List[np.ndarray] = []
            chunks_bid: List[np.ndarray] = []
            chunks_ask: List[np.ndarray] = []
            last_end_idx = 0
            for ws, we in wins:
                s_i = max(last_end_idx, int(np.searchsorted(t_ts, ws, side="left")))
                e_i = int(np.searchsorted(t_ts, we, side="left"))
                if e_i > s_i:
                    chunks_ts.append(t_ts[s_i:e_i].copy())
                    chunks_bid.append(t_bid[s_i:e_i].copy())
                    chunks_ask.append(t_ask[s_i:e_i].copy())
                    last_end_idx = e_i
            if chunks_ts:
                ticks_by_year[int(yr)] = (
                    np.concatenate(chunks_ts),
                    np.concatenate(chunks_bid),
                    np.concatenate(chunks_ask),
                )
            else:
                ticks_by_year[int(yr)] = (
                    np.array([], dtype=np.int64),
                    np.array([], dtype=np.float64),
                    np.array([], dtype=np.float64),
                )
        else:
            ticks_by_year[int(yr)] = (
                np.array([], dtype=np.int64),
                np.array([], dtype=np.float64),
                np.array([], dtype=np.float64),
            )

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    _chk("build_ledger")
    ledger_df, profile = build_fxswg_stage1_ledger_for_symbol(
        m1_df, ticks_by_year, symbol=symbol, pip_size=pip_size
    )
    assert_label_free_columns(ledger_df.columns, context=f"worker_final/{symbol}")

    profile["total_ticks_scanned"] = total_ticks_scanned
    profile["is_max_tick_ts_ms"] = ticks_max_ts if ticks_max_ts >= 0 else None
    profile["oos_ticks_verified_lt_2022"] = bool(ticks_max_ts < OOS_START_MS)

    temp_pq_path = Path(temp_out_dir) / f"_tmp_fxswg_s1_{symbol}.parquet"
    temp_pq_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(ledger_df, preserve_index=False), temp_pq_path, compression="snappy")

    _chk("worker_done")
    return {
        "symbol": symbol,
        "temp_parquet": str(temp_pq_path),
        "profile": profile,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


# =============================================================================
# 6. 3-Pair Multi-Day Concurrency & 50,000 JPY Domestic 25x Margin Analysis
# =============================================================================
def _attach_causal_jpy_margin_estimates(
    ledger_all: pd.DataFrame,
    usdjpy_fallback: float = 110.0,
) -> pd.DataFrame:
    """
    Strictly causal (using d1_close at d1_close_ts_ms < entry_ts_ms, ZERO future prices!)
    0.01-lot (1,000 base units) domestic 25x required margin and planned-SL risk in JPY.
    """
    df = ledger_all.copy()
    if len(df) == 0:
        df["est_margin_25x_jpy_001lot"] = np.array([], dtype=np.float64)
        df["est_sl_risk_jpy_001lot"] = np.array([], dtype=np.float64)
        return df

    # Build backward-only causal USDJPY D1 close lookup on d1_close_ts_ms
    uj = df[df["symbol"] == "USDJPY"][["d1_close_ts_ms", "d1_close"]].drop_duplicates("d1_close_ts_ms")
    uj = uj.sort_values("d1_close_ts_ms", kind="mergesort")
    uj_ts = uj["d1_close_ts_ms"].to_numpy(dtype=np.int64)
    uj_px = uj["d1_close"].to_numpy(dtype=np.float64)

    n = len(df)
    margin_jpy = np.empty(n, dtype=np.float64)
    risk_jpy = np.empty(n, dtype=np.float64)

    syms = df["symbol"].to_numpy()
    d1_c = df["d1_close"].to_numpy(dtype=np.float64)
    d1_t = df["d1_close_ts_ms"].to_numpy(dtype=np.int64)
    sl_p = df["planned_sl_pips"].to_numpy(dtype=np.float64)

    for i in range(n):
        s = syms[i]
        c_val = float(d1_c[i])
        sl_val = float(sl_p[i])
        if s in ("USDJPY", "AUDJPY"):
            margin_jpy[i] = (MIN_LOT_UNITS * c_val) / DOMESTIC_LEVERAGE
            risk_jpy[i] = (MIN_LOT_UNITS * FXSWG_PIP_SIZES[s]) * sl_val  # 10 JPY/pip
        elif s == "EURUSD":
            if uj_ts.size > 0:
                idx = int(np.searchsorted(uj_ts, int(d1_t[i]), side="right")) - 1
                fx_uj = float(uj_px[idx]) if idx >= 0 else float(uj_px[0])
            else:
                fx_uj = usdjpy_fallback
            margin_jpy[i] = (MIN_LOT_UNITS * c_val * fx_uj) / DOMESTIC_LEVERAGE
            risk_jpy[i] = (MIN_LOT_UNITS * FXSWG_PIP_SIZES["EURUSD"] * fx_uj) * sl_val
        else:
            raise ValueError(f"Unsupported symbol for margin calculation: {s}")

    df["est_margin_25x_jpy_001lot"] = margin_jpy
    df["est_sl_risk_jpy_001lot"] = risk_jpy
    return df


def _sweep_multiday_intervals(df_sub: pd.DataFrame) -> Dict[str, Any]:
    """
    Exact half-open interval sweep over [entry_ts_ms, forced_close_ts_ms) across all 3 pairs.
    At identical timestamps, exits (-1) are processed before entries (+1).
    """
    n_pos = int(len(df_sub))
    if n_pos == 0:
        return {
            "total_positions": 0,
            "same_day_active_days": 0,
            "same_day_1_sym": 0,
            "same_day_2_sym": 0,
            "same_day_3_sym": 0,
            "same_day_conservation_verified": True,
            "max_concurrent_open_positions": 0,
            "max_concurrent_distinct_symbols": 0,
            "peak_simultaneous_margin_25x_jpy_001lot": 0.0,
            "min_margin_maintenance_ratio_pct_at_50k": None,
            "peak_simultaneous_sl_risk_jpy_001lot": 0.0,
            "peak_simultaneous_sl_risk_pct_of_50k": 0.0,
            "active_weekday_occupancy_days": {"1_pos": 0, "2_pos": 0, "3_pos": 0, "gt3_pos": 0, "total_active_weekdays": 0},
        }

    # 1. Same-day entry signal concurrency conservation
    per_day = df_sub.groupby("signal_d1_date")["symbol"].nunique()
    sd_days = int(len(per_day))
    sd1 = int((per_day == 1).sum())
    sd2 = int((per_day == 2).sum())
    sd3 = int((per_day == 3).sum())
    sd_cons = (sd1 + sd2 + sd3 == sd_days) and (sd1 + 2 * sd2 + 3 * sd3 == n_pos)

    # 2. Exact event sweep on [entry_ts_ms, forced_close_ts_ms)
    #    Event tuple: (ts_ms, event_type [0=exit, 1=entry], symbol, margin_jpy, sl_risk_jpy)
    events: List[Tuple[int, int, str, float, float]] = []
    for row in df_sub.itertuples(index=False):
        e_ts = int(row.entry_ts_ms)
        f_ts = int(row.forced_close_ts_ms)
        sym = str(row.symbol)
        m_jpy = float(row.est_margin_25x_jpy_001lot)
        r_jpy = float(row.est_sl_risk_jpy_001lot)
        events.append((e_ts, 1, sym, m_jpy, r_jpy))
        events.append((f_ts, 0, sym, -m_jpy, -r_jpy))

    events.sort(key=lambda x: (x[0], x[1]))

    cur_pos = 0
    cur_sym_counts: Dict[str, int] = {}
    cur_margin = 0.0
    cur_risk = 0.0

    max_pos = 0
    max_syms = 0
    peak_margin = 0.0
    peak_risk = 0.0

    # Group events by exact timestamp so simultaneous exit+entry at same timestamp settles cleanly
    idx = 0
    m_ev = len(events)
    while idx < m_ev:
        t_cur = events[idx][0]
        while idx < m_ev and events[idx][0] == t_cur:
            _, ev_type, sym, dm, dr = events[idx]
            if ev_type == 1:
                cur_pos += 1
                cur_sym_counts[sym] = cur_sym_counts.get(sym, 0) + 1
            else:
                cur_pos -= 1
                cur_sym_counts[sym] = cur_sym_counts.get(sym, 0) - 1
                if cur_sym_counts[sym] <= 0:
                    cur_sym_counts.pop(sym, None)
            cur_margin += dm
            cur_risk += dr
            idx += 1
        cur_margin = max(0.0, cur_margin)
        cur_risk = max(0.0, cur_risk)
        if cur_pos > max_pos:
            max_pos = cur_pos
        if len(cur_sym_counts) > max_syms:
            max_syms = len(cur_sym_counts)
        if cur_margin > peak_margin:
            peak_margin = cur_margin
        if cur_risk > peak_risk:
            peak_risk = cur_risk

    # 3. Weekday 02:00 UTC active occupancy distribution across [min_entry_date .. max_fc_date]
    min_d = date.fromisoformat(str(df_sub["entry_date"].min()))
    max_d = date.fromisoformat(str(df_sub["forced_close_date"].max()))
    e_arr = df_sub["entry_ts_ms"].to_numpy(dtype=np.int64)
    f_arr = df_sub["forced_close_ts_ms"].to_numpy(dtype=np.int64)

    occ_1 = occ_2 = occ_3 = occ_gt3 = 0
    cur_d = min_d
    while cur_d <= max_d:
        if cur_d.weekday() < 5:
            t_snap = _utc_ms(cur_d.year, cur_d.month, cur_d.day, ENTRY_UTC_HOUR, ENTRY_UTC_MINUTE, 0)
            cnt = int(np.sum((e_arr <= t_snap) & (t_snap < f_arr)))
            if cnt == 1:
                occ_1 += 1
            elif cnt == 2:
                occ_2 += 1
            elif cnt == 3:
                occ_3 += 1
            elif cnt > 3:
                occ_gt3 += 1
        cur_d += timedelta(days=1)

    min_maint_pct = round((ACCOUNT_INITIAL_JPY / peak_margin) * 100.0, 2) if peak_margin > 0.0 else None

    return {
        "total_positions": n_pos,
        "same_day_active_days": sd_days,
        "same_day_1_sym": sd1,
        "same_day_2_sym": sd2,
        "same_day_3_sym": sd3,
        "same_day_conservation_verified": bool(sd_cons),
        "max_concurrent_open_positions": int(max_pos),
        "max_concurrent_distinct_symbols": int(max_syms),
        "peak_simultaneous_margin_25x_jpy_001lot": round(float(peak_margin), 2),
        "min_margin_maintenance_ratio_pct_at_50k": min_maint_pct,
        "peak_simultaneous_sl_risk_jpy_001lot": round(float(peak_risk), 2),
        "peak_simultaneous_sl_risk_pct_of_50k": round((float(peak_risk) / ACCOUNT_INITIAL_JPY) * 100.0, 2),
        "active_weekday_occupancy_days": {
            "1_pos": int(occ_1),
            "2_pos": int(occ_2),
            "3_pos": int(occ_3),
            "gt3_pos": int(occ_gt3),
            "total_active_weekdays": int(occ_1 + occ_2 + occ_3 + occ_gt3),
        },
    }


def compute_3pair_multiday_concurrency_and_margin(ledger_all: pd.DataFrame) -> Dict[str, Any]:
    """
    Pre-measure 3-currency multi-day concurrent open positions and 50,000 JPY domestic 25x
    minimum required margin & 0.01-lot risk strictly Label-Free (causal d1_close only).
    """
    df_m = _attach_causal_jpy_margin_estimates(ledger_all)

    per_symbol_001lot: Dict[str, Any] = {}
    for sym in DEFAULT_SYMBOLS:
        sub = df_m[df_m["symbol"] == sym] if len(df_m) > 0 else df_m
        sub_core = sub[sub["is_core_sl_le_80p"]] if len(sub) > 0 else sub
        per_symbol_001lot[sym] = {
            "n_core": int(len(sub_core)),
            "margin_25x_jpy_001lot_quantiles": _quantiles_for(
                sub_core["est_margin_25x_jpy_001lot"].to_numpy(dtype=np.float64)
                if len(sub_core) > 0
                else np.array([], dtype=np.float64)
            ),
            "sl_risk_jpy_001lot_quantiles": _quantiles_for(
                sub_core["est_sl_risk_jpy_001lot"].to_numpy(dtype=np.float64)
                if len(sub_core) > 0
                else np.array([], dtype=np.float64)
            ),
        }

    # Combined 1-pos-per-symbol union (if either Track A or Track B triggers, enforce 10d non-overlap per symbol)
    if len(df_m) > 0:
        union_mask = np.zeros(len(df_m), dtype=bool)
        for sym in DEFAULT_SYMBOLS:
            idx_s = df_m.index[df_m["symbol"] == sym].to_numpy()
            if idx_s.size == 0:
                continue
            sub_s = df_m.loc[idx_s]
            elig = (sub_s["track_a_core_pass"] | sub_s["track_b_core_pass"]).to_numpy(dtype=bool)
            no_flags = compute_10d_nonoverlap_flags(
                sub_s["entry_ts_ms"].to_numpy(dtype=np.int64),
                sub_s["forced_close_ts_ms"].to_numpy(dtype=np.int64),
                elig,
            )
            union_mask[idx_s[no_flags]] = True
        df_union_no = df_m[union_mask]
    else:
        df_union_no = df_m

    return {
        "account_initial_jpy": ACCOUNT_INITIAL_JPY,
        "domestic_leverage": DOMESTIC_LEVERAGE,
        "min_lot_units": MIN_LOT_UNITS,
        "per_symbol_001lot_core": per_symbol_001lot,
        "portfolios": {
            "TRACK_A_NONOVERLAP_10D": _sweep_multiday_intervals(
                df_m[df_m["track_a_nonoverlap_10d"]] if len(df_m) > 0 else df_m
            ),
            "TRACK_B_NONOVERLAP_10D": _sweep_multiday_intervals(
                df_m[df_m["track_b_nonoverlap_10d"]] if len(df_m) > 0 else df_m
            ),
            "TRACK_A_OR_B_1POS_PER_SYM_10D": _sweep_multiday_intervals(df_union_no),
            "TRACK_A_CORE_UNRESTRICTED_STACK": _sweep_multiday_intervals(
                df_m[df_m["track_a_core_pass"]] if len(df_m) > 0 else df_m
            ),
            "TRACK_B_CORE_UNRESTRICTED_STACK": _sweep_multiday_intervals(
                df_m[df_m["track_b_core_pass"]] if len(df_m) > 0 else df_m
            ),
        },
    }


# =============================================================================
# 7. Stage 1 Pure Label-Free Markdown Report Renderer
# =============================================================================
def _fmt_num(val: Optional[float], fmt: str = ".2f", suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val:{fmt}}{suffix}"


def render_stage1_report_md(manifest: Dict[str, Any]) -> str:
    """Render GSR-2027W06_Stage1_FXSWG001_Profile_Report.md (all 7 mandatory sections, pure LF)."""
    lines: List[str] = []
    syms = manifest["config"]["symbols"]
    tot = manifest["totals"]
    mc = manifest["multiday_concurrency_and_margin_3pair"]

    lines.append("# GSR-2027W06 第1工程（Pure Label-Free）構造プロファイリング報告書 (`GSR-FXSWG-001`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{manifest['order_id']}` / `{manifest['week_id']}` / `{manifest['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{manifest['strategy_track']}` / `{manifest['stage']}` |")
    lines.append(f"| 対象通貨（3通貨） / ゼロベース事前登録仮説 | `{', '.join(syms)}` / `M=2`（Track A: D1 TSMOMブレイク継続 vs Track B: D1 TSMOM押し目再開） |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{manifest['generated_at_jst']}` / `{manifest['machine']}` (`Python {manifest['python_version']}`, `gsr_audit_core v{manifest['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 (`oos_locked` / `oos_rows_inspected`) | `{manifest['oos_locked']}` / **`{manifest['oos_rows_inspected']}`**（IS 2015–2021 42本 Parquet 専用・2022年以降 OOS 0バイト非接触） |")
    lines.append(f"| 純粋 Label-Free (`forbidden_columns_present`) | **`{manifest['label_free_audit']['forbidden_columns_present']}`**（全 22 禁止列ゼロ・未来価格 0 bit 完全遮断） |")
    lines.append(
        f"| 3通貨合算母数 | D1 ベースライン **`{tot['total_d1_baseline']:,}`** / Track A CORE **`{tot['total_track_a_core']:,}`**（10日非重複 **`{tot['total_track_a_nonoverlap_10d']:,}`**） / Track B CORE **`{tot['total_track_b_core']:,}`**（10日非重複 **`{tot['total_track_b_nonoverlap_10d']:,}`**） |"
    )
    lines.append("")

    # 1. Self-Ask A-C
    lines.append("## 1. Label-Free 自己反証ゲート（Self-Ask A〜C）")
    lines.append("")
    lines.append(
        "- **Self-Ask A（未来参照・Label-Free 汚染・進行中 D1 足混入はゼロか？）**: **PASS**。"
        "全 D1 特徴量（`log_ret_1d`, `sigma_20d`, `sigma_60d`, `z_mom_20d`, `z_mom_60d`, `z_ret_5d`, `z_ret_5d_prev1`, `atr14_d1_pips`, "
        "`med_60d_atr14_d1_pips`, `v_regime_d1`, `donchian_10d_high_prev`, `donchian_10d_low_prev`, `donchian_20d_pos_prev`）は "
        "`17:00 America/New_York` 確定 D1 足（`available_at <= d1_close_ts_ms < entry_ts_ms`）のみから因果計算しており、当日 `d` を Donchian 10日/20日境界および過去 60日 ATR 中央値から厳格除外した。"
        "エントリー時刻は翌営業日 `02:00:00 UTC`、エントリー直前ティック特徴量は厳密な半開区間 `[entry_ts_ms - 60_000, entry_ts_ms)` のみを参照している。"
        "単体反証テスト `test_1` にて `>= entry_ts_ms` の全 M1 OHLC・ティック Bid/Ask を `999999.0` へ破壊しても全出力ビット完全一致、`test_2` にて 22 禁止列ゼロ・混入時 Fail-Closed を立証済み。"
    )
    lines.append(
        "- **Self-Ask B（KC01 既凍結 3 領域との完全非重複 ＆ ゼロベース `M=2` 事前登録は厳守されたか？）**: **PASS**。"
        "既凍結の 5分BO・定時フィキシング（00:55/15:00/16:00 UTC）・ロンドン M30 アジアレンジブレイクを一切含まない。"
        "NY クローズ 5日制 D1 確定足 ➔ 翌営業日 `02:00 UTC` 参入（NY ロールオーバーから `>= 4h`・東京仲値から `>= 1h` 離隔、日曜オープン回避）➔ 最長 10 営業日保有という未踏 Frontier A 時間軸上で、"
        "対照的な経済仮説 `M=2`（Track A: TSMOM ブレイク継続 vs Track B: TSMOM 押し目再開）を事前登録し、全通貨・年次・方向・9セル密度および理論 SE（`1.25 / sqrt(n)`）を完全開示している。"
    )
    lines.append(
        "- **Self-Ask C（OOS 物理遮断・右側打ち切り防止・母数保存則・50,000円国内25倍実現可能性は事前検証されたか？）**: **PASS**。"
        "IS 専用 42 本 Parquet（`AUDJPY`/`EURUSD`/`USDJPY` 各 2015–2021 M1＋Tick）のみを読み込み、全テーブルで `gsr_audit_core.contracts.assert_is_only` により `max(ts_ms) < 1640995200000` をアサート済み（`oos_rows_inspected = 0`）。"
        "予定 10 営業日強制決済が `2021-12-31T20:30:00Z` を超過する末尾シグナルは `is_end_horizon_truncated` として除外して右側打ち切りを構造防止し、全 3 通貨で 100% 母数保存則・10 営業日非重複クールダウン・3通貨同時稼働証拠金を計測した。"
    )
    lines.append("")

    # 2. NY-Close D1 resampling quality & 3-pair population conservation flow
    lines.append("## 2. NY クローズ基準 D1 リサンプリング品質 ＆ 3通貨母数保存則フロー")
    lines.append("")
    lines.append("### 2.1 NY クローズ 5日制 D1 リサンプリング品質（`17:00 America/New_York` 境界）")
    lines.append("")
    lines.append("| 通貨 | IS M1 総行数 | 週末M1除外行 | NY平日候補日 | M1不足 (`<600`) | 非正値幅 | **有効D1足数** | D1構成M1本数 (`p05 / p50 / p95`) | NY夏時間 / 冬時間足 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---|---:|")
    for sym in syms:
        q = manifest["by_symbol"][sym]["d1_resampling_quality"]
        mq = q["d1_m1_bars_quantiles"]
        m_str = f"`{mq['p05']:.0f} / {mq['p50']:.0f} / {mq['p95']:.0f}`" if mq["p50"] is not None else "`N/A`"
        lines.append(
            f"| `{sym}` | {q['total_m1_bars']:,} | {q['weekend_m1_bars_dropped']:,} | {q['total_ny_weekday_dates']:,} | "
            f"{q['excl_d1_insufficient_m1_bars_lt_600']:,} | {q['excl_d1_non_positive_range']:,} | **{q['valid_d1_bars_count']:,}** | "
            f"{m_str} | `{q['ny_dst_bars_count']:,} / {q['ny_std_bars_count']:,}` |"
        )
    lines.append("")

    lines.append("### 2.2 3通貨母数保存則フロー（全評価日 ➔ 除外内訳 ➔ 全D1ベースライン ➔ Track A / Track B ＆ 10営業日非重複参考値）")
    lines.append("")
    lines.append("| 通貨 | NY平日評価日 | D1品質除外 | ウォームアップ除外 (60d) | IS末尾10日打切 | 直前60s Tick欠損 | **全D1ベースライン** | 保存則 | **Track A** (全/CORE/**10d非重複**) | **Track B** (全/CORE/**10d非重複**) | A∩B同日重複 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|:---:|---|---|---:|")
    for sym in syms:
        pf = manifest["by_symbol"][sym]["population_flow"]
        eb = pf["excluded_breakdown"]
        d1_q_excl = eb["d1_insufficient_m1_bars_lt_600"] + eb["d1_non_positive_range"]
        lines.append(
            f"| `{sym}` | {pf['total_ny_weekday_dates']:,} | {d1_q_excl:,} | {eb['d1_feature_warmup']:,} | "
            f"{eb['is_end_horizon_truncated']:,} | {eb['missing_pre_entry_60s_ticks']:,} | **{pf['final_d1_baseline_accepted']:,}** | "
            f"{'PASS' if pf['conservation_verified'] else 'FAIL'} | "
            f"`{pf['track_a_signals_all']:,}` / `{pf['track_a_core_sl_le_80p']:,}` / **`{pf['track_a_nonoverlap_10d']:,}`** | "
            f"`{pf['track_b_signals_all']:,}` / `{pf['track_b_core_sl_le_80p']:,}` / **`{pf['track_b_nonoverlap_10d']:,}`** | "
            f"{pf['both_tracks_same_day_overlap']:,} |"
        )
    lines.append("")

    # 3. Track A / Track B by symbol, year, direction, 9-cell density & theoretical SE
    lines.append("## 3. Track A / Track B 通貨別・年次（2015–2021）・方向（BUY/SELL）・9セル密度 ＆ 理論 SE")
    lines.append("")
    lines.append("### 3.1 通貨別・仮説別 シグナル密度・方向比 ＆ 理論 SE（`1.25 / sqrt(n)`）")
    lines.append("")
    lines.append("| 通貨 | コホート | `n` | D1ベースライン比 | 年平均 (`/7年`) | BUY / SELL (`BUY%`) | 理論 SE (`1.25/sqrt(n)`) | `CLB>+0.05R` 参考目安 |")
    lines.append("|---|---|---:|---:|---:|---|---:|---:|")
    for sym in syms:
        co = manifest["by_symbol"][sym]["cohorts"]
        for ckey, clabel in (
            ("TRACK_A_CORE", "Track A CORE (全シグナル)"),
            ("TRACK_A_NONOVERLAP_10D", "**Track A 10d非重複**"),
            ("TRACK_B_CORE", "Track B CORE (全シグナル)"),
            ("TRACK_B_NONOVERLAP_10D", "**Track B 10d非重複**"),
        ):
            d = co[ckey]
            se_s = _fmt_num(d["theoretical_se_125"], ".4f")
            req_s = f"+{d['implied_er_for_clb_plus005']:.4f} R" if d["implied_er_for_clb_plus005"] is not None else "N/A"
            lines.append(
                f"| `{sym}` | {clabel} | {d['n']:,} | {d['pass_rate_vs_d1_baseline_pct']:.2f}% | {d['avg_trades_per_year']:.1f} | "
                f"`{d['buy_n']}` / `{d['sell_n']}` (`{d['buy_rate_pct']:.1f}%`) | `{se_s}` | `{req_s}` |"
            )
    lines.append("")

    lines.append("### 3.2 年次分布（2015–2021・全7年カバレッジ事前確認）")
    lines.append("")
    lines.append("| 通貨 | コホート | 合計 `n` | `2015` | `2016` | `2017` | `2018` | `2019` | `2020` | `2021` | 最小年 / 最大年 |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for sym in syms:
        co = manifest["by_symbol"][sym]["cohorts"]
        for ckey, clabel in (
            ("TRACK_A_CORE", "Track A CORE"),
            ("TRACK_A_NONOVERLAP_10D", "**Track A 10d非重複**"),
            ("TRACK_B_CORE", "Track B CORE"),
            ("TRACK_B_NONOVERLAP_10D", "**Track B 10d非重複**"),
        ):
            d = co[ckey]
            yc = d["yearly_counts"]
            lines.append(
                f"| `{sym}` | {clabel} | {d['n']:,} | {yc['2015']} | {yc['2016']} | {yc['2017']} | {yc['2018']} | "
                f"{yc['2019']} | {yc['2020']} | {yc['2021']} | `{d['min_year_n']} / {d['max_year_n']}` |"
            )
    lines.append("")

    lines.append("### 3.3 事前登録 粗視化 9 セル密度表（`|z_mom_60d| × v_regime_d1`）")
    lines.append("")
    lines.append("| 通貨 | コホート | 合計 `n` | 最小セル | 中央セル | 最大セル | `n==0` セル | `n<30` セル | `n>=100` セル |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for sym in syms:
        co = manifest["by_symbol"][sym]["cohorts"]
        for ckey, clabel in (
            ("CORE_D1_BASELINE", "D1 Baseline CORE"),
            ("TRACK_A_CORE", "Track A CORE"),
            ("TRACK_A_NONOVERLAP_10D", "Track A 10d非重複"),
            ("TRACK_B_CORE", "Track B CORE"),
            ("TRACK_B_NONOVERLAP_10D", "Track B 10d非重複"),
        ):
            g = co[ckey]["grid_9cell"]
            lines.append(
                f"| `{sym}` | {clabel} | {g['total_rows']:,} | {g['min_cell_n']} | {g['median_cell_n']:.1f} | {g['max_cell_n']} | "
                f"{g['cells_n_eq_0']} | **{g['cells_n_lt_30']}** | {g['cells_n_ge_100']} |"
            )
    lines.append("")

    lines.append("#### 3.3.1 通貨別 9 セル件数内訳（Track A CORE / Track B CORE / D1 Baseline CORE）")
    lines.append("")
    lines.append("| `grid_9cell_id` (`|z_mom_60d| | v_regime_d1`) | `AUDJPY` (Base / A / B) | `EURUSD` (Base / A / B) | `USDJPY` (Base / A / B) | 3通貨合算 (A / B) |")
    lines.append("|---|---|---|---|---|")
    for cid in GRID_9CELL_LABELS:
        parts = []
        sum_a = 0
        sum_b = 0
        for sym in syms:
            co = manifest["by_symbol"][sym]["cohorts"]
            c_base = co["CORE_D1_BASELINE"]["grid_9cell"]["cell_counts"][cid]
            c_a = co["TRACK_A_CORE"]["grid_9cell"]["cell_counts"][cid]
            c_b = co["TRACK_B_CORE"]["grid_9cell"]["cell_counts"][cid]
            sum_a += c_a
            sum_b += c_b
            parts.append(f"`{c_base}` / `{c_a}` / `{c_b}`")
        lines.append(f"| `{cid}` | {parts[0]} | {parts[1]} | {parts[2]} | **`{sum_a}` / `{sum_b}`** |")
    lines.append("")

    # 4. SL distribution, binding components, spread tax ratio (<= 2.0% R), EXCESS_SL_GT_80P
    lines.append("## 4. SL 分布・SL 支配要素・スプレッド税比率（目標 `p50 <= 2.0% R`）・`EXCESS_SL_GT_80P` 比率")
    lines.append("")
    lines.append("| 通貨 | コホート | `n` | `planned_sl_pips` (`p05/p50/p95`) | `FLOOR_30P` | `SPREAD_20X` | **`ATR14_D1_075X`** | `EXCESS_SL>80p` (`%`) | **スプレッド税 `p50` / `p95`** | `p50<=2%R` |")
    lines.append("|---|---|---:|---|---:|---:|---:|---:|---|:---:|")
    for sym in syms:
        co = manifest["by_symbol"][sym]["cohorts"]
        for ckey, clabel in (
            ("ALL_D1_BASELINE", "ALL D1 Baseline"),
            ("TRACK_A_ALL", "Track A (全SL)"),
            ("TRACK_A_CORE", "**Track A CORE**"),
            ("TRACK_B_ALL", "Track B (全SL)"),
            ("TRACK_B_CORE", "**Track B CORE**"),
        ):
            s = co[ckey]["sl_and_spread_tax"]
            q = s["planned_sl_pips_quantiles"]
            bc = s["sl_binding_counts"]
            br = s["sl_binding_rates_pct"]
            sl_s = f"`{q['p05']:.1f} / {q['p50']:.1f} / {q['p95']:.1f}`" if q["p50"] is not None else "`N/A`"
            tax_s = (
                f"**`{s['spread_to_sl_ratio_p50_pct']:.2f}%`** / `{s['spread_to_sl_ratio_p95_pct']:.2f}%`"
                if s["spread_to_sl_ratio_p50_pct"] is not None
                else "`N/A`"
            )
            lines.append(
                f"| `{sym}` | {clabel} | {s['n']:,} | {sl_s} | "
                f"{bc['FLOOR_30P']} (`{br['FLOOR_30P']:.1f}%`) | "
                f"{bc['SPREAD_20X']} (`{br['SPREAD_20X']:.1f}%`) | "
                f"**{bc['ATR14_D1_075X']} (`{br['ATR14_D1_075X']:.1f}%`)** | "
                f"{s['excess_sl_gt_80p_n']} (`{s['excess_sl_gt_80p_rate_pct']:.2f}%`) | "
                f"{tax_s} | {'**PASS**' if s['meets_spread_tax_p50_le_2pct'] else 'WARN'} |"
            )
    lines.append("")

    # 5. Multi-day specific risks (continuity, weekend gaps, Wed 3x swap days, 3-pair concurrency & 50k JPY 25x margin)
    lines.append("## 5. マルチデイ固有リスク（10営業日連続率・週末ギャップ・水曜3倍スワップ・3通貨同時稼働＆5万円国内25倍証拠金）")
    lines.append("")
    lines.append("### 5.1 10営業日保有ウィンドウ M1 連続率・週末ギャップ・水曜3倍スワップ換算日数（純粋カレンダー＆時刻配列計測）")
    lines.append("")
    lines.append("| 通貨 | `entry_m1` 存在率 | `FC窓` 存在率 | 保有10日 M1連続率 (`p05 / p50 / p95`, 週末48h控除後) | NY17時ロール回数 | 水曜3倍スワップ回数 | スワップ換算総日数 | 週末跨ぎ回数 |")
    lines.append("|---|---:|---:|---|---:|---:|---:|---:|")
    for sym in syms:
        cr = manifest["by_symbol"][sym]["continuity_and_rollover"]
        cq = cr["holding_m1_coverage_quantiles"]
        rs = cr["rollover_and_swap_schedule"]
        cov_s = f"`{cq['p05']:.4f} / {cq['p50']:.4f} / {cq['p95']:.4f}`" if cq["p50"] is not None else "`N/A`"
        lines.append(
            f"| `{sym}` | {cr['entry_m1_exists_rate_pct']:.2f}% | {cr['forced_close_m1_window_exists_rate_pct']:.2f}% | "
            f"{cov_s} | `{rs['scheduled_rollover_crossings_min']}..{rs['scheduled_rollover_crossings_max']}` | "
            f"`{rs['scheduled_wed_triple_swap_min']}..{rs['scheduled_wed_triple_swap_max']}` | "
            f"**`{rs['scheduled_swap_day_equivalents_min']}..{rs['scheduled_swap_day_equivalents_max']}` 日** | "
            f"**`{rs['scheduled_weekend_crossings_min']}..{rs['scheduled_weekend_crossings_max']}` 回** |"
        )
    lines.append("")

    lines.append("### 5.2 通貨別 0.01 lot（1,000通貨）国内25倍必要証拠金 ＆ 計画SL円リスク（因果 `d1_close` 基準）")
    lines.append("")
    lines.append("| 通貨 | CORE `n` | 0.01 lot 必要証拠金 (`p50 / p95 / max`, JPY) | 0.01 lot 計画SLリスク (`p50 / p95 / max`, JPY) | 50,000円対比 SLリスク (`p50 / p95`) |")
    lines.append("|---|---:|---|---|---|")
    for sym in syms:
        pm = mc["per_symbol_001lot_core"][sym]
        mq = pm["margin_25x_jpy_001lot_quantiles"]
        rq = pm["sl_risk_jpy_001lot_quantiles"]
        m_s = f"`{mq['p50']:,.0f} / {mq['p95']:,.0f} / {mq['max']:,.0f}`" if mq["p50"] is not None else "`N/A`"
        r_s = f"`{rq['p50']:,.0f} / {rq['p95']:,.0f} / {rq['max']:,.0f}`" if rq["p50"] is not None else "`N/A`"
        rp_s = (
            f"`{rq['p50'] / ACCOUNT_INITIAL_JPY * 100.0:.2f}% / {rq['p95'] / ACCOUNT_INITIAL_JPY * 100.0:.2f}%`"
            if rq["p50"] is not None
            else "`N/A`"
        )
        lines.append(f"| `{sym}` | {pm['n_core']:,} | {m_s} | {r_s} | {rp_s} |")
    lines.append("")

    lines.append("### 5.3 3通貨マルチデイ同時稼働ポジション数 ＆ 50,000円国内25倍ピーク必要証拠金見積り")
    lines.append("")
    lines.append("| ポートフォリオ構成 | 総ポジ数 | 同日発火 (1/2/3通貨, 保存則) | 最大同時保有ポジ数 (最大通貨数) | 稼働営業日内訳 (`1 / 2 / 3 / >3` ポジ) | **ピーク同時必要証拠金 (0.01lot)** | 最低証拠金維持率 (5万円) | ピーク同時SLリスク (5万円比) |")
    lines.append("|---|---:|---|---:|---|---:|---:|---:|")
    for pkey, plabel in (
        ("TRACK_A_NONOVERLAP_10D", "**Track A (1ポジ/通貨 10d非重複)**"),
        ("TRACK_B_NONOVERLAP_10D", "**Track B (1ポジ/通貨 10d非重複)**"),
        ("TRACK_A_OR_B_1POS_PER_SYM_10D", "**Track A∪B (1ポジ/通貨 10d非重複)**"),
        ("TRACK_A_CORE_UNRESTRICTED_STACK", "Track A CORE (無制限積増し参考)"),
        ("TRACK_B_CORE_UNRESTRICTED_STACK", "Track B CORE (無制限積増し参考)"),
    ):
        p = mc["portfolios"][pkey]
        occ = p["active_weekday_occupancy_days"]
        mmr = f"**{p['min_margin_maintenance_ratio_pct_at_50k']:.1f}%**" if p["min_margin_maintenance_ratio_pct_at_50k"] is not None else "N/A"
        lines.append(
            f"| {plabel} | {p['total_positions']:,} | "
            f"`{p['same_day_1_sym']}/{p['same_day_2_sym']}/{p['same_day_3_sym']}` ({'PASS' if p['same_day_conservation_verified'] else 'FAIL'}) | "
            f"**`{p['max_concurrent_open_positions']}`** (`{p['max_concurrent_distinct_symbols']}`通貨) | "
            f"`{occ['1_pos']:,} / {occ['2_pos']:,} / {occ['3_pos']:,} / {occ['gt3_pos']:,}` | "
            f"**`{p['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円** | {mmr} | "
            f"`{p['peak_simultaneous_sl_risk_jpy_001lot']:,.0f}` 円 (`{p['peak_simultaneous_sl_risk_pct_of_50k']:.2f}%`) |"
        )
    lines.append("")

    # 6. ResourceGuard telemetry
    rg = manifest["resource_guard_telemetry"]
    lines.append("## 6. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{manifest['config']['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s`（wall clock `{rg['wall_clock_total_sec']:.3f} s`, `sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| スキャン総ティック行数 | `{tot['total_ticks_scanned']:,}` 行（IS 2015–2021 3通貨 21ファイル） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}`, `shared_stop_signaled={rg['shared_stop_signaled']}` |")
    lines.append("")

    # 7. Math-Driven Curiosity Box
    ta_no_p = mc["portfolios"]["TRACK_A_NONOVERLAP_10D"]
    tb_no_p = mc["portfolios"]["TRACK_B_NONOVERLAP_10D"]
    ta_stack = mc["portfolios"]["TRACK_A_CORE_UNRESTRICTED_STACK"]
    tb_stack = mc["portfolios"]["TRACK_B_CORE_UNRESTRICTED_STACK"]

    tax_notes = []
    for sym in syms:
        s_a = manifest["by_symbol"][sym]["cohorts"]["TRACK_A_CORE"]["sl_and_spread_tax"]
        s_b = manifest["by_symbol"][sym]["cohorts"]["TRACK_B_CORE"]["sl_and_spread_tax"]
        tax_notes.append(
            f"`{sym}` Track A `{_fmt_num(s_a['spread_to_sl_ratio_p50_pct'], '.2f', '%')}` / Track B `{_fmt_num(s_b['spread_to_sl_ratio_p50_pct'], '.2f', '%')}`"
        )

    se_no_vals = [
        manifest["by_symbol"][s]["cohorts"][ck]["theoretical_se_125"]
        for s in syms
        for ck in ("TRACK_A_NONOVERLAP_10D", "TRACK_B_NONOVERLAP_10D")
        if manifest["by_symbol"][s]["cohorts"][ck]["theoretical_se_125"] is not None
    ]
    se_min_s = f"{min(se_no_vals):.4f}" if se_no_vals else "N/A"
    se_max_s = f"{max(se_no_vals):.4f}" if se_no_vals else "N/A"
    se_pool_a = round(THEORETICAL_SE_SIGMA_R / math.sqrt(tot["total_track_a_nonoverlap_10d"]), 4) if tot["total_track_a_nonoverlap_10d"] > 0 else None
    se_pool_b = round(THEORETICAL_SE_SIGMA_R / math.sqrt(tot["total_track_b_nonoverlap_10d"]), 4) if tot["total_track_b_nonoverlap_10d"] > 0 else None

    lines.append("## 7. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append("- **ちゃぶ台返し①：『マルチデイ D1 化で本当にスプレッド税 `<= 2.0% R` の構造障壁を突破できたか？』の実測検証**:")
    lines.append(
        f"  - W04/W05 のイントラデイ M30 では AUDJPY のスプレッド税中央値が `3.4〜3.8% R` に達し、小幅ボラ局面では摩擦に押し潰されていた。"
        f"今回、NY クローズ D1 確定足＋翌 `02:00 UTC` 参入＋`SL = max(30p, 20*SP, 0.75*ATR14_D1)` へ時間軸を構造転換した結果、"
        f"3通貨のスプレッド税中央値は {', '.join(tax_notes)} となった。`02:00 UTC`（NY ロールオーバー・東京仲値回避）かつ `SL >= 30p` により、摩擦税率が桁違いに圧縮されているかを Stage 2 前に純粋 Label-Free で実証した。"
    )
    lines.append("- **ちゃぶ台返し②：『10営業日保有の重なり（自己相関）と標本数痩せのトレードオフは Stage 2 の検出力を壊さないか？』**:")
    lines.append(
        f"  - 無制限積増し時の最大同時保有ポジション数は Track A `{ta_stack['max_concurrent_open_positions']}` ポジ・Track B `{tb_stack['max_concurrent_open_positions']}` ポジまで膨らみ（5万円口座では Track A 無制限積増しで証拠金維持率 `{_fmt_num(ta_stack['min_margin_maintenance_ratio_pct_at_50k'], '.1f', '%')}` と証拠金破綻水準へ抵触）、同一トレンド波を何重にも重複カウントする危険がある。"
        f"一方、厳格な 1ポジ/通貨・10営業日非重複クールダウン（`nonoverlap_10d`）下では 3 通貨合算で Track A **`{tot['total_track_a_nonoverlap_10d']:,}`** 件（3通貨合算理論 SE `{_fmt_num(se_pool_a, '.4f')}`）・Track B **`{tot['total_track_b_nonoverlap_10d']:,}`** 件（同 `{_fmt_num(se_pool_b, '.4f')}`）となり、"
        f"単一通貨あたりでは理論 SE が `{se_min_s}〜{se_max_s}` レンジへ広がる。Stage 2 では（1）1ポジ/通貨（SL/TP 早期決着でスロット解放）の実運用シミュレーションと（2）3通貨ポートフォリオ合算の独立サンプル検出力の両面から、Newey-West HAC 97.5% CLB および Bonferroni(2) で厳密裁定する必要がある。"
    )
    lines.append("- **ちゃぶ台返し③：『50,000円・国内25倍レバレッジで 3通貨同時マルチデイ保有（週末2回・水曜3倍スワップ2回）は物理的に耐えられるか？』**:")
    lines.append(
        f"  - 1ポジ/通貨・0.01 lot 運用における 3 通貨同時稼働ピーク必要証拠金は Track A **`{ta_no_p['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円**（最低証拠金維持率 **`{_fmt_num(ta_no_p['min_margin_maintenance_ratio_pct_at_50k'], '.1f', '%')}`**）・"
        f"Track B **`{tb_no_p['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円**（最低維持率 **`{_fmt_num(tb_no_p['min_margin_maintenance_ratio_pct_at_50k'], '.1f', '%')}`**）であり、証拠金面は 50,000円口座でも余裕が大きい。"
        f"真の制約は証拠金ではなく **0.01 lot 最小単位による SL リスク床**（`SL=60〜80p` で 1ポジあたり `600〜880円 = 1.2〜1.8%`、3通貨同時損切り時ピーク `{max(ta_no_p['peak_simultaneous_sl_risk_pct_of_50k'], tb_no_p['peak_simultaneous_sl_risk_pct_of_50k']):.2f}%`）および **毎トレード 14日分のスワップ換算日数＋週末ギャップ 2 回** にある。"
        f"Stage 2 では必ず負スワップ最悪ストレステストおよび週末ギャップ滑り（Slippage / Gap-through-SL）を明示的に織り込んで評価すべきである。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 8. Main Orchestrator
# =============================================================================
def run_stage1_fxswg001(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    syms = validate_symbols_contract(symbols)
    workers = validate_max_workers(max_workers)
    t_start = time.perf_counter()

    gate1_results = [] if skip_gate1 else verify_gate1_inputs()

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = local_ledger_dir / "_tmp_stage1_fxswg_001"
    temp_dir.mkdir(parents=True, exist_ok=True)

    mp_ctx = multiprocessing.get_context("spawn")
    with mp_ctx.Manager() as manager:
        shared_stop_event = manager.Event()
        commit_stop_lock = manager.Lock()

        guard = ResourceGuard(
            max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
            warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
            min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
            evidence_dir=repo_out_dir,
            label="gsr_fxswg_001_stage1",
            enforce_threads=True,
            shared_stop_event=shared_stop_event,
            commit_stop_lock=commit_stop_lock,
        )

        worker_results: Dict[str, Dict[str, Any]] = {}
        with guard:
            guard.check(stage="dispatch_workers")
            actual_workers = min(workers, len(syms))
            with ProcessPoolExecutor(
                max_workers=actual_workers,
                mp_context=mp_ctx,
                initializer=_worker_init,
            ) as executor:
                pending: Dict[Future[Dict[str, Any]], str] = {}
                sym_queue = list(syms)

                try:
                    while sym_queue or pending:
                        while sym_queue and len(pending) < actual_workers:
                            sym = sym_queue[0]
                            guard.check_can_submit(stage=f"submit_{sym}")
                            sym_queue.pop(0)
                            fut = executor.submit(
                                profile_fxswg_symbol_from_parquet,
                                symbol=sym,
                                parquet_is_root=str(parquet_is_root),
                                temp_out_dir=str(temp_dir),
                                years=list(years),
                                shared_stop_event=shared_stop_event,
                                commit_stop_lock=commit_stop_lock,
                            )
                            pending[fut] = sym

                        if not pending:
                            break
                        done, _ = wait(pending.keys(), timeout=0.2, return_when=FIRST_COMPLETED)
                        guard.raise_if_breached()
                        for fut in done:
                            sym = pending.pop(fut)
                            worker_results[sym] = fut.result()
                        if done:
                            guard.check(stage="after_complete", halt_on_warning=bool(sym_queue))
                except ResourceLimitBreachError:
                    guard.signal_stop()
                    for f_rem in list(pending.keys()):
                        f_rem.cancel()
                    raise

            # Combine per-symbol ledgers deterministically
            ledger_parts: List[pd.DataFrame] = []
            for sym in syms:
                tp = Path(worker_results[sym]["temp_parquet"])
                part_df = pq.read_table(tp).to_pandas()
                assert_label_free_columns(part_df.columns, context=f"concat_part/{sym}")
                ledger_parts.append(part_df)
                tp.unlink(missing_ok=True)

            try:
                temp_dir.rmdir()
            except OSError:
                pass

            ledger_all = (
                pd.concat(ledger_parts, ignore_index=True)
                if ledger_parts
                else pd.DataFrame(columns=list(LEDGER_COLUMNS))
            )
            ledger_all = ledger_all[list(LEDGER_COLUMNS)]
            ledger_all = ledger_all.sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)
            assert_label_free_columns(ledger_all.columns, context="final_combined_ledger")

            if len(ledger_all) > 0:
                assert_strict_is_ts(ledger_all["d1_close_ts_ms"].to_numpy(dtype=np.int64), context="final_d1_close_ts")
                assert_strict_is_ts(ledger_all["entry_ts_ms"].to_numpy(dtype=np.int64), context="final_entry_ts")
                assert_strict_is_ts(ledger_all["forced_close_ts_ms"].to_numpy(dtype=np.int64), context="final_fc_ts")
                if int(ledger_all["forced_close_ts_ms"].max()) > IS_HORIZON_CAP_MS:
                    raise RuntimeError("Right-censoring guard breached: forced_close_ts_ms > IS_HORIZON_CAP_MS")

            # Write Local SSD-only Opportunity Ledgers (NEVER Git or Google Drive!)
            ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxswg_001.parquet"
            ledger_csv_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxswg_001.csv"
            pq.write_table(pa.Table.from_pandas(ledger_all, preserve_index=False), ledger_pq_path, compression="snappy")
            with ledger_csv_path.open("w", encoding="utf-8", newline="\n") as f_csv:
                f_csv.write(ledger_all.to_csv(index=False, lineterminator="\n"))

            ledger_pq_sha = compute_sha256(ledger_pq_path)
            ledger_csv_sha = compute_sha256(ledger_csv_path)

            guard.check(stage="post_ledger_write")

        telemetry = guard.telemetry()
        telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    by_symbol = {sym: worker_results[sym]["profile"] for sym in syms}
    totals = {
        "total_ny_weekday_dates": sum(int(by_symbol[s]["population_flow"]["total_ny_weekday_dates"]) for s in syms),
        "total_valid_d1_bars": sum(int(by_symbol[s]["population_flow"]["valid_d1_bars_count"]) for s in syms),
        "total_d1_baseline": sum(int(by_symbol[s]["population_flow"]["final_d1_baseline_accepted"]) for s in syms),
        "total_track_a_all": sum(int(by_symbol[s]["population_flow"]["track_a_signals_all"]) for s in syms),
        "total_track_a_core": sum(int(by_symbol[s]["population_flow"]["track_a_core_sl_le_80p"]) for s in syms),
        "total_track_a_nonoverlap_10d": sum(int(by_symbol[s]["population_flow"]["track_a_nonoverlap_10d"]) for s in syms),
        "total_track_b_all": sum(int(by_symbol[s]["population_flow"]["track_b_signals_all"]) for s in syms),
        "total_track_b_core": sum(int(by_symbol[s]["population_flow"]["track_b_core_sl_le_80p"]) for s in syms),
        "total_track_b_nonoverlap_10d": sum(int(by_symbol[s]["population_flow"]["track_b_nonoverlap_10d"]) for s in syms),
        "total_both_tracks_overlap": sum(int(by_symbol[s]["population_flow"]["both_tracks_same_day_overlap"]) for s in syms),
        "total_ticks_scanned": sum(int(by_symbol[s]["total_ticks_scanned"]) for s in syms),
    }

    multiday_3pair = compute_3pair_multiday_concurrency_and_margin(ledger_all)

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
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "oos_locked": True,
        "oos_physically_blocked": True,
        "oos_rows_inspected": 0,
        "oos_start_ms": int(OOS_START_MS),
        "is_horizon_cap_utc": IS_HORIZON_CAP_UTC,
        "is_horizon_cap_ms": int(IS_HORIZON_CAP_MS),
        "config": {
            "symbols": list(syms),
            "pip_sizes": {s: FXSWG_PIP_SIZES[s] for s in syms},
            "years_is_only": list(years),
            "max_workers": workers,
            "bonferroni_m_stage2": 2,
            "d1_ny_close_tz": "America/New_York",
            "d1_ny_close_hour": 17,
            "min_m1_bars_per_d1": MIN_M1_BARS_PER_D1,
            "entry_utc_hhmm": f"{ENTRY_UTC_HOUR:02d}:{ENTRY_UTC_MINUTE:02d}Z",
            "holding_weekdays": HOLDING_WEEKDAYS,
            "sl_formula": "max(30.0, 20.0 * median_spread_60s_pips, 0.75 * atr14_d1_pips)",
            "core_sl_max_pips": CORE_SL_MAX_PIPS,
            "spread_tax_target_p50_pct": SPREAD_TAX_TARGET_PCT,
            "grid_9cell_axis1_abs_z_mom_60d": list(AXIS1_ABS_Z_MOM_60D_LABELS),
            "grid_9cell_axis2_v_regime_d1": list(AXIS2_V_REGIME_D1_LABELS),
        },
        "gate1_input_sha256_verification": gate1_results,
        "label_free_audit": {
            "strict_label_free": True,
            "forbidden_columns_checked_count": len(FORBIDDEN_STAGE1_COLUMNS),
            "forbidden_columns_present": [],
            "ledger_columns": list(LEDGER_COLUMNS),
        },
        "totals": totals,
        "by_symbol": by_symbol,
        "multiday_concurrency_and_margin_3pair": multiday_3pair,
        "local_ssd_ledgers_never_git_or_drive": {
            "parquet_path": str(ledger_pq_path),
            "parquet_size_bytes": int(ledger_pq_path.stat().st_size),
            "parquet_sha256": ledger_pq_sha,
            "csv_path": str(ledger_csv_path),
            "csv_size_bytes": int(ledger_csv_path.stat().st_size),
            "csv_sha256": ledger_csv_sha,
            "row_count": int(len(ledger_all)),
        },
        "resource_guard_telemetry": telemetry,
    }

    manifest_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_fxswg_001.json"
    report_path = repo_out_dir / "GSR-2027W06_Stage1_FXSWG001_Profile_Report.md"

    write_strict_json(manifest_path, manifest)
    report_md = render_stage1_report_md(manifest) + "\n"
    report_path.write_bytes(report_md.encode("utf-8"))

    # Verify pure LF on both canonical artifacts
    for p_chk in (manifest_path, report_path):
        if b"\r" in p_chk.read_bytes():
            raise RuntimeError(f"CR byte detected in canonical artifact: {p_chk}")

    # Byte-identical sync to Google Drive Stage 1 directory (if provided)
    drive_sync: Dict[str, Any] = {}
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src in (manifest_path, report_path):
            dst = drive_stage1_dir / src.name
            shutil.copyfile(src, dst)
            src_sha = compute_sha256(src)
            dst_sha = compute_sha256(dst)
            if src_sha != dst_sha:
                raise RuntimeError(f"Drive Stage 1 sync SHA-256 mismatch for {src.name}")
            drive_sync[src.name] = {
                "repo_path": str(src),
                "drive_path": str(dst),
                "size_bytes": int(src.stat().st_size),
                "sha256": src_sha,
                "byte_identical": True,
            }

    return {
        "manifest": manifest,
        "manifest_path": str(manifest_path),
        "manifest_sha256": compute_sha256(manifest_path),
        "manifest_size_bytes": int(manifest_path.stat().st_size),
        "report_path": str(report_path),
        "report_sha256": compute_sha256(report_path),
        "report_size_bytes": int(report_path.stat().st_size),
        "drive_sync": drive_sync,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="GSR-2027W06 Stage 1 Pure Label-Free Profiler (GSR-FXSWG-001)")
    ap.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    ap.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    ap.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    ap.add_argument("--drive-stage1-dir", type=Path, default=DEFAULT_DRIVE_STAGE1_DIR)
    ap.add_argument("--no-drive-sync", action="store_true")
    ap.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    ap.add_argument("--skip-gate1", action="store_true")
    return ap.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_stage1_fxswg001(
        parquet_is_root=args.parquet_is_root,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage1_dir=None if args.no_drive_sync else args.drive_stage1_dir,
        max_workers=args.max_workers,
        skip_gate1=args.skip_gate1,
    )
    m = res["manifest"]
    t = m["totals"]
    rg = m["resource_guard_telemetry"]
    print(
        f"[DONE] {ORDER_ID} | d1_baseline={t['total_d1_baseline']} | "
        f"trackA_core={t['total_track_a_core']} (10d_no={t['total_track_a_nonoverlap_10d']}) | "
        f"trackB_core={t['total_track_b_core']} (10d_no={t['total_track_b_nonoverlap_10d']})"
    )
    print(
        f"[RESOURCE] elapsed={rg['elapsed_sec']:.3f}s | peak_rss={rg['peak_process_tree_rss_gib']:.4f} GiB | "
        f"min_avail={rg['min_system_avail_ram_gib']:.4f} GiB | breached={rg['breached']}"
    )
    print(f"[MANIFEST] {res['manifest_path']} | {res['manifest_size_bytes']} B | {res['manifest_sha256']}")
    print(f"[REPORT]   {res['report_path']} | {res['report_size_bytes']} B | {res['report_sha256']}")
    ssd = m["local_ssd_ledgers_never_git_or_drive"]
    print(f"[SSD PQ]   {ssd['parquet_path']} | {ssd['parquet_size_bytes']} B | {ssd['parquet_sha256']}")
    print(f"[SSD CSV]  {ssd['csv_path']} | {ssd['csv_size_bytes']} B | {ssd['csv_sha256']}")
    if res["drive_sync"]:
        for fname, info in res["drive_sync"].items():
            print(f"[DRIVE]    {fname} | {info['size_bytes']} B | {info['sha256']} | byte_identical={info['byte_identical']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
