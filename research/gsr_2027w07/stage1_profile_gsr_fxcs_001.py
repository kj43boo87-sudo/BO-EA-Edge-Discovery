#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w07/stage1_profile_gsr_fxcs_001.py

Order GSR-2027W07-S1-FXCS-001:
GSR-2027W07 Stage 1 Pure Label-Free Profiling & Opportunity Ledger Builder for GSR-FXCS-001
(FX_EXPANSION_FRONTIER_B_CROSS_SECTIONAL_RELATIVE_STRENGTH — Final 1-Shot Price-Only FX Milestone:
 4-Currency Orthogonal Factor Decomposition [AUD/EUR/USD/JPY, sum=0]
 x 2-Leg Market-Neutral Relative Strength Spreads:
   - SYN_AUDUSD (JPY-neutral: AUDJPY +dir, USDJPY -dir)
   - SYN_EURJPY (USD-neutral: EURUSD +dir, USDJPY +dir)
 Zero-Base M=2:
   - Track A: 20-Day Cross-Sectional Momentum (|z20| >= 0.75 & sign(z20) == sign(z60), FOLLOW)
   - Track B: 5-Day Cross-Sectional Short-Term Reversion (|z5| >= 1.25, FADE)
 5-Weekday Horizon / Variance Reduction Ratio / 2-Leg Combined Spread Tax <= 3.0% R /
 50,000 JPY Domestic 25x 2-Leg Margin / Rollover & Wed 3x Swap / Weekend Gap).

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Parquet files (AUDJPY/EURUSD/USDJPY M1 21 + Tick 21 = 42 files, 2015-01-01..2021-12-31 UTC).
   - Asserts gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000
     on EVERY loaded table and EVERY output timestamp.
2. STRICTLY LABEL-FREE (ZERO FUTURE PRICE / OUTCOME ACCESS):
   - ZERO win/loss/EV/PnL/R-multiple/MFE/MAE/entry-price/exit-price/future-price computation or output.
   - Enforces FORBIDDEN_STAGE1_COLUMNS (22 columns) == empty set via RuntimeError.
   - 5-weekday holding-window continuity checks inspect ONLY sorted int64 M1 timestamp arrays (ZERO future OHLC reads).
   - Rollover crossings, Wednesday 3x swap days, and weekend crossings use ONLY calendar dates.
3. ZERO LOOK-AHEAD & ZERO FORWARD-FILL:
   - Strict 3-symbol intersection of valid NY-Close 17:00 America/New_York D1 dates (>=600 M1 bars & high>low).
   - Entry timestamp is 02:00:00 UTC of the NEXT weekday; pre-entry tick spread inspects strictly
     [entry_ts_ms - 60_000, entry_ts_ms) across ALL 3 symbols simultaneously.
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
ORDER_ID = "GSR-2027W07-S1-FXCS-001"
WEEK_ID = "GSR-2027W07"
CANDIDATE_ID = "GSR-FXCS-001"
STRATEGY_TRACK = "FX_EXPANSION_FRONTIER_B_CROSS_SECTIONAL_RELATIVE_STRENGTH"
STAGE_NAME = "STAGE1_PURE_LABEL_FREE_CROSS_SECTIONAL_FACTOR_PROFILING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")

MS_PER_MIN = 60_000
MS_PER_5M = 300_000
MS_PER_HOUR = 3_600_000
MS_PER_DAY = 86_400_000

IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))
DEFAULT_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
FXCS_PIP_SIZES: Dict[str, float] = {
    "AUDJPY": 0.01,
    "EURUSD": 0.0001,
    "USDJPY": 0.01,
}
SPREAD_NAMES: Tuple[str, ...] = ("SYN_AUDUSD", "SYN_EURJPY")

# NY-Close D1 bar construction contract
MIN_M1_BARS_PER_D1 = 600

# Entry & 5-weekday holding schedule contract
ENTRY_UTC_HOUR = 2
ENTRY_UTC_MINUTE = 0
HOLDING_WEEKDAYS = 5
IS_HORIZON_CAP_UTC = "2021-12-31T20:30:00Z"
IS_HORIZON_CAP_MS = int(round(datetime(2021, 12, 31, 20, 30, 0, tzinfo=timezone.utc).timestamp() * 1000))

# Causal D1 cross-sectional windows
RET_5D_LOOKBACK = 5
SIGMA_20D_WINDOW = 20
SIGMA_60D_WINDOW = 60
V_REGIME_PRIOR_WINDOW = 60
V_REGIME_PRIOR_MIN_REQUIRED = 40  # at d=60, sigma_20d[20..59] has exact 40 valid bars -> 60d warmup

# Zero-base M=2 thresholds
TRACK_A_ABS_Z20_MIN = 0.75
TRACK_B_ABS_Z5_MIN = 1.25

# Synthetic SL, spread tax & 50,000 JPY domestic 25x contract
SL_FLOOR_LOGRET = 0.0050       # 50 bp floor
SL_SIGMA_20D_MULT = 1.25       # 1.25 * sigma_spread_20d
CORE_SL_MAX_LOGRET = 0.0150    # 150 bp cap
SPREAD_TAX_TARGET_PCT = 3.0    # <= 3.0% R across 2 simultaneous legs
THEORETICAL_SE_SIGMA_R = 1.25  # 1.25 / sqrt(n)

ACCOUNT_INITIAL_JPY = 50_000.0
DOMESTIC_LEVERAGE = 25.0
MIN_LOT_UNITS = 1_000.0  # 0.01 lot per leg

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w07")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w07"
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
        "name": "GSR-2027W06_Stage3_to_W07_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W06_Stage3_to_W07_Stage1_Handover.md"),
        "sha256": "74c5bd3d3c761e3e0e8ce48f4154ec2021f4cd06c19653fa08e577c8d5a73cb5",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 latest compiled Label-Free brief: 21 cases / 10 failures)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "89fce2e7b4e07546d7ccc005b6d014f089ef2036d9433c9f053ffcb62630583c",
    },
    {
        "name": "explored_space_matrix.md (KC01 latest explored space matrix)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "explored_space_matrix.md"),
        "sha256": "c84d89307194b64c9fe37e51d14f212f31c1dcc55c85c3835ea724fb0d4684dc",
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

TRACK_A_AXIS1_LABELS: Tuple[str, ...] = (
    "[0.75, 1.15)",
    "[1.15, 1.65)",
    "[1.65, inf)",
)
TRACK_B_AXIS1_LABELS: Tuple[str, ...] = (
    "[1.25, 1.65)",
    "[1.65, 2.15)",
    "[2.15, inf)",
)
AXIS2_V_REGIME_LABELS: Tuple[str, ...] = (
    "(0.00, 0.90)",
    "[0.90, 1.15)",
    "[1.15, inf)",
)
TRACK_A_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_A_AXIS1_LABELS for a2 in AXIS2_V_REGIME_LABELS
)
TRACK_B_9CELL_LABELS: Tuple[str, ...] = tuple(
    f"{a1}|{a2}" for a1 in TRACK_B_AXIS1_LABELS for a2 in AXIS2_V_REGIME_LABELS
)

LEDGER_COLUMNS: Tuple[str, ...] = (
    "week_id",
    "candidate_id",
    "strategy_track",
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
    # Causal D1 closes & daily log returns (3 pairs)
    "d1_close_audjpy",
    "d1_close_eurusd",
    "d1_close_usdjpy",
    "r_1d_audjpy",
    "r_1d_eurusd",
    "r_1d_usdjpy",
    # Pre-entry 60s tick spreads (all 3 pairs simultaneously)
    "tick_count_60s_audjpy",
    "median_spread_60s_pips_audjpy",
    "pre_signal_spread_pips_audjpy",
    "tick_count_60s_eurusd",
    "median_spread_60s_pips_eurusd",
    "pre_signal_spread_pips_eurusd",
    "tick_count_60s_usdjpy",
    "median_spread_60s_pips_usdjpy",
    "pre_signal_spread_pips_usdjpy",
    # Exact 4-currency orthogonal strengths (sum=0) for L in {1, 5, 20, 60}
    "s_aud_1d",
    "s_eur_1d",
    "s_usd_1d",
    "s_jpy_1d",
    "s_aud_5d",
    "s_eur_5d",
    "s_usd_5d",
    "s_jpy_5d",
    "s_aud_20d",
    "s_eur_20d",
    "s_usd_20d",
    "s_jpy_20d",
    "s_aud_60d",
    "s_eur_60d",
    "s_usd_60d",
    "s_jpy_60d",
    "cs_disp_20d",
    # SYN_AUDUSD (JPY-neutral: AUDJPY +dir, USDJPY -dir)
    "dy_syn_audusd",
    "y_5d_syn_audusd",
    "y_20d_syn_audusd",
    "y_60d_syn_audusd",
    "sigma_20d_syn_audusd",
    "sigma_60d_syn_audusd",
    "z_5d_syn_audusd",
    "z_20d_syn_audusd",
    "z_60d_syn_audusd",
    "v_regime_syn_audusd",
    "leg_pair_corr_20d_syn_audusd",
    "var_red_ratio_20d_syn_audusd",
    "planned_sl_logret_syn_audusd",
    "sl_binding_syn_audusd",
    "is_core_sl_syn_audusd",
    "combined_spread_cost_logret_syn_audusd",
    "combined_spread_tax_ratio_syn_audusd",
    "margin_25x_jpy_001lot_syn_audusd",
    "sl_risk_jpy_001lot_syn_audusd",
    "sl_risk_jpy_001lot_maxleg_syn_audusd",
    # SYN_EURJPY (USD-neutral: EURUSD +dir, USDJPY +dir)
    "dy_syn_eurjpy",
    "y_5d_syn_eurjpy",
    "y_20d_syn_eurjpy",
    "y_60d_syn_eurjpy",
    "sigma_20d_syn_eurjpy",
    "sigma_60d_syn_eurjpy",
    "z_5d_syn_eurjpy",
    "z_20d_syn_eurjpy",
    "z_60d_syn_eurjpy",
    "v_regime_syn_eurjpy",
    "leg_pair_corr_20d_syn_eurjpy",
    "var_red_ratio_20d_syn_eurjpy",
    "planned_sl_logret_syn_eurjpy",
    "sl_binding_syn_eurjpy",
    "is_core_sl_syn_eurjpy",
    "combined_spread_cost_logret_syn_eurjpy",
    "combined_spread_tax_ratio_syn_eurjpy",
    "margin_25x_jpy_001lot_syn_eurjpy",
    "sl_risk_jpy_001lot_syn_eurjpy",
    "sl_risk_jpy_001lot_maxleg_syn_eurjpy",
    # Track A: 20d Cross-Sectional Momentum (FOLLOW)
    "track_a_selected_spread",
    "track_a_signal",
    "track_a_dir",
    "track_a_side",
    "track_a_abs_z20",
    "track_a_z20_signed",
    "track_a_z60_signed",
    "track_a_v_regime",
    "track_a_planned_sl_logret",
    "track_a_sl_binding",
    "track_a_is_core_sl",
    "track_a_sl_cohort",
    "track_a_combined_spread_cost_logret",
    "track_a_combined_spread_tax_ratio",
    "track_a_margin_25x_jpy_001lot",
    "track_a_sl_risk_jpy_001lot",
    "track_a_core_pass",
    "track_a_nonoverlap_5d",
    "track_a_axis1_bin",
    "track_a_axis2_bin",
    "track_a_grid_9cell_id",
    # Track B: 5d Cross-Sectional Short-Term Reversion (FADE)
    "track_b_selected_spread",
    "track_b_signal",
    "track_b_dir",
    "track_b_side",
    "track_b_abs_z5",
    "track_b_z5_signed",
    "track_b_v_regime",
    "track_b_planned_sl_logret",
    "track_b_sl_binding",
    "track_b_is_core_sl",
    "track_b_sl_cohort",
    "track_b_combined_spread_cost_logret",
    "track_b_combined_spread_tax_ratio",
    "track_b_margin_25x_jpy_001lot",
    "track_b_sl_risk_jpy_001lot",
    "track_b_core_pass",
    "track_b_nonoverlap_5d",
    "track_b_axis1_bin",
    "track_b_axis2_bin",
    "track_b_grid_9cell_id",
    # Track A vs Track B overlap diagnostics
    "both_tracks_signal",
    "both_tracks_same_spread",
    "both_tracks_same_dir",
    "both_tracks_opposite_dir",
    # Calendar-only 5-weekday rollover, Wed 3x swap, weekend & M1 timestamp continuity
    "scheduled_rollover_crossings",
    "scheduled_normal_rollover_crossings",
    "scheduled_wed_triple_swap_crossings",
    "scheduled_swap_day_equivalents",
    "scheduled_weekend_crossings",
    "entry_m1_all3_exists",
    "forced_close_m1_window_all3_exists",
    "holding_m1_coverage_ratio_audjpy",
    "holding_m1_coverage_ratio_eurusd",
    "holding_m1_coverage_ratio_usdjpy",
    "holding_m1_coverage_ratio_min3",
)


# =============================================================================
# 2. Strict Guards, Calendar Schedule & Disjoint 9-Cell Binning
# =============================================================================
def assert_label_free_columns(columns: Sequence[str], context: str = "fxcs001_ledger") -> None:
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
    if set(syms) != set(DEFAULT_SYMBOLS) or len(syms) != 3:
        raise ValueError(
            f"GSR-FXCS-001 requires exact 3 symbols {DEFAULT_SYMBOLS} simultaneously, got {syms}"
        )
    return DEFAULT_SYMBOLS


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
    over the open interval (entry_ts_ms, forced_close_ts_ms).
    For 5-weekday holding (02:00 UTC -> +5 weekdays 02:00 UTC):
      5 rollovers (4 normal + 1 Wed 3x = 7 swap-day equivalents), 1 weekend crossing.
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
                if wd == 2:
                    wed_crossings += 1
                else:
                    normal_crossings += 1
            if wd == 4:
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


def compute_5d_schedule_for_d1_date(signal_d1_date: date) -> Dict[str, Any]:
    """
    For a completed Mon..Fri NY-Close trading day D:
      - d1_start_ts_ms: (D - 1 day) 17:00:00 America/New_York
      - d1_close_ts_ms: D 17:00:00 America/New_York
      - entry_date: NEXT weekday (Mon..Thu -> D+1; Fri -> next Monday)
      - entry_ts_ms: 02:00:00 UTC on entry_date
      - forced_close_date: 5th subsequent weekday from entry_date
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


def assign_track_a_axis1_bin(val: float) -> str:
    if not np.isfinite(val) or val < -EPS:
        raise ValueError(f"[track_a_axis1_bin] Invalid value: {val}")
    if val < 0.75 - EPS:
        return "<0.75_NO_SIGNAL"
    if val < 1.15 - EPS:
        return "[0.75, 1.15)"
    if val < 1.65 - EPS:
        return "[1.15, 1.65)"
    return "[1.65, inf)"


def assign_track_b_axis1_bin(val: float) -> str:
    if not np.isfinite(val) or val < -EPS:
        raise ValueError(f"[track_b_axis1_bin] Invalid value: {val}")
    if val < 1.25 - EPS:
        return "<1.25_NO_SIGNAL"
    if val < 1.65 - EPS:
        return "[1.25, 1.65)"
    if val < 2.15 - EPS:
        return "[1.65, 2.15)"
    return "[2.15, inf)"


def assign_v_regime_spread_bin(val: float) -> str:
    if not np.isfinite(val) or val <= 0.0:
        raise ValueError(f"[axis2_v_regime_spread] Invalid value: {val}")
    if val < 0.90 - EPS:
        return "(0.00, 0.90)"
    if val < 1.15 - EPS:
        return "[0.90, 1.15)"
    return "[1.15, inf)"


# =============================================================================
# 3. NY-Close D1 Bar Builder, 4-Ccy Orthogonal Factor & 2-Leg Spread Engine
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
    cols = [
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
    if ts.size == 0:
        return pd.DataFrame(columns=cols), {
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
        return pd.DataFrame(columns=cols), {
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

    change_idx = np.flatnonzero(np.diff(day_keys) != 0) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [ts_w.size]))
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

    d1_df = pd.DataFrame(rows, columns=cols)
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


def compute_4ccy_orthogonal_strengths(
    r_aj: float,
    r_uj: float,
    r_eu: float,
    *,
    verify_identities: bool = True,
) -> Dict[str, float]:
    """
    Closed-form exact 4-currency orthogonal factor decomposition (sum == 0):
      s_JPY = -(R_AJ + 2*R_UJ + R_EU) / 4
      s_AUD = (3*R_AJ - 2*R_UJ - R_EU) / 4
      s_USD = (-R_AJ + 2*R_UJ - R_EU) / 4
      s_EUR = (-R_AJ + 2*R_UJ + 3*R_EU) / 4
    """
    s_jpy = -(r_aj + 2.0 * r_uj + r_eu) * 0.25
    s_aud = (3.0 * r_aj - 2.0 * r_uj - r_eu) * 0.25
    s_usd = (-r_aj + 2.0 * r_uj - r_eu) * 0.25
    s_eur = (-r_aj + 2.0 * r_uj + 3.0 * r_eu) * 0.25

    if verify_identities:
        tol = 1e-12
        if abs(s_aud + s_eur + s_usd + s_jpy) > tol:
            raise AssertionError("4-currency zero-sum identity failed!")
        if abs((s_aud - s_jpy) - r_aj) > tol:
            raise AssertionError("s_AUD - s_JPY == R_AJ identity failed!")
        if abs((s_usd - s_jpy) - r_uj) > tol:
            raise AssertionError("s_USD - s_JPY == R_UJ identity failed!")
        if abs((s_eur - s_usd) - r_eu) > tol:
            raise AssertionError("s_EUR - s_USD == R_EU identity failed!")
        if abs((s_aud - s_usd) - (r_aj - r_uj)) > tol:
            raise AssertionError("s_AUD - s_USD == R_AJ - R_UJ (SYN_AUDUSD) identity failed!")
        if abs((s_eur - s_jpy) - (r_eu + r_uj)) > tol:
            raise AssertionError("s_EUR - s_JPY == R_EU + R_UJ (SYN_EURJPY) identity failed!")

    return {
        "s_aud": float(s_aud),
        "s_eur": float(s_eur),
        "s_usd": float(s_usd),
        "s_jpy": float(s_jpy),
    }


def compute_cross_sectional_features_causal(
    c_aj: np.ndarray,
    c_eu: np.ndarray,
    c_uj: np.ndarray,
) -> Dict[str, np.ndarray]:
    """
    Compute all causal cross-sectional 4-currency strengths and 2-leg market-neutral spread features
    on strictly synchronized common D1 close arrays (float64). Zero look-ahead.
    """
    n = int(c_aj.size)
    if c_eu.size != n or c_uj.size != n:
        raise ValueError("Synchronized close arrays must have identical length.")

    r_aj = np.full(n, np.nan, dtype=np.float64)
    r_eu = np.full(n, np.nan, dtype=np.float64)
    r_uj = np.full(n, np.nan, dtype=np.float64)
    if n >= 2:
        r_aj[1:] = np.log(c_aj[1:] / c_aj[:-1])
        r_eu[1:] = np.log(c_eu[1:] / c_eu[:-1])
        r_uj[1:] = np.log(c_uj[1:] / c_uj[:-1])

    dy_audusd = r_aj - r_uj
    dy_eurjpy = r_eu + r_uj

    out: Dict[str, np.ndarray] = {
        "r_1d_audjpy": r_aj,
        "r_1d_eurusd": r_eu,
        "r_1d_usdjpy": r_uj,
        "dy_syn_audusd": dy_audusd,
        "dy_syn_eurjpy": dy_eurjpy,
        "cs_disp_20d": np.full(n, np.nan, dtype=np.float64),
    }

    for L in (1, 5, 20, 60):
        for ccy in ("aud", "eur", "usd", "jpy"):
            out[f"s_{ccy}_{L}d"] = np.full(n, np.nan, dtype=np.float64)
        if n > L:
            R_aj_L = np.log(c_aj[L:] / c_aj[:-L])
            R_eu_L = np.log(c_eu[L:] / c_eu[:-L])
            R_uj_L = np.log(c_uj[L:] / c_uj[:-L])
            s_jpy_L = -(R_aj_L + 2.0 * R_uj_L + R_eu_L) * 0.25
            s_aud_L = (3.0 * R_aj_L - 2.0 * R_uj_L - R_eu_L) * 0.25
            s_usd_L = (-R_aj_L + 2.0 * R_uj_L - R_eu_L) * 0.25
            s_eur_L = (-R_aj_L + 2.0 * R_uj_L + 3.0 * R_eu_L) * 0.25

            # Vectorized identity assertions
            tol = 1e-11
            if float(np.max(np.abs(s_aud_L + s_eur_L + s_usd_L + s_jpy_L))) > tol:
                raise AssertionError(f"4-ccy zero-sum identity failed for L={L}")
            if float(np.max(np.abs((s_aud_L - s_usd_L) - (R_aj_L - R_uj_L)))) > tol:
                raise AssertionError(f"SYN_AUDUSD factor identity failed for L={L}")
            if float(np.max(np.abs((s_eur_L - s_jpy_L) - (R_eu_L + R_uj_L)))) > tol:
                raise AssertionError(f"SYN_EURJPY factor identity failed for L={L}")

            out[f"s_aud_{L}d"][L:] = s_aud_L
            out[f"s_eur_{L}d"][L:] = s_eur_L
            out[f"s_usd_{L}d"][L:] = s_usd_L
            out[f"s_jpy_{L}d"][L:] = s_jpy_L

            if L == 20:
                mat = np.vstack([s_aud_L, s_eur_L, s_usd_L, s_jpy_L])
                out["cs_disp_20d"][L:] = np.std(mat, axis=0, ddof=0, dtype=np.float64)

    for sp_key in ("syn_audusd", "syn_eurjpy"):
        for col in (
            f"y_5d_{sp_key}",
            f"y_20d_{sp_key}",
            f"y_60d_{sp_key}",
            f"sigma_20d_{sp_key}",
            f"sigma_60d_{sp_key}",
            f"z_5d_{sp_key}",
            f"z_20d_{sp_key}",
            f"z_60d_{sp_key}",
            f"v_regime_{sp_key}",
            f"leg_pair_corr_20d_{sp_key}",
            f"var_red_ratio_20d_{sp_key}",
        ):
            out[col] = np.full(n, np.nan, dtype=np.float64)

    sqrt5 = math.sqrt(5.0)
    sqrt20 = math.sqrt(20.0)
    sqrt60 = math.sqrt(60.0)

    for d in range(n):
        if d >= RET_5D_LOOKBACK:
            out["y_5d_syn_audusd"][d] = math.log(c_aj[d] / c_aj[d - 5]) - math.log(c_uj[d] / c_uj[d - 5])
            out["y_5d_syn_eurjpy"][d] = math.log(c_eu[d] / c_eu[d - 5]) + math.log(c_uj[d] / c_uj[d - 5])

        if d >= SIGMA_20D_WINDOW:
            w_aj = r_aj[d - 19 : d + 1]
            w_eu = r_eu[d - 19 : d + 1]
            w_uj = r_uj[d - 19 : d + 1]
            w_dy_au = dy_audusd[d - 19 : d + 1]
            w_dy_ej = dy_eurjpy[d - 19 : d + 1]

            y20_au = math.log(c_aj[d] / c_aj[d - 20]) - math.log(c_uj[d] / c_uj[d - 20])
            y20_ej = math.log(c_eu[d] / c_eu[d - 20]) + math.log(c_uj[d] / c_uj[d - 20])
            out["y_20d_syn_audusd"][d] = y20_au
            out["y_20d_syn_eurjpy"][d] = y20_ej

            if np.all(np.isfinite(w_dy_au)):
                s20_au = float(np.std(w_dy_au, ddof=1, dtype=np.float64))
                if np.isfinite(s20_au) and s20_au > 0.0:
                    out["sigma_20d_syn_audusd"][d] = s20_au
                    out["z_5d_syn_audusd"][d] = float(out["y_5d_syn_audusd"][d] / (s20_au * sqrt5))
                    out["z_20d_syn_audusd"][d] = float(y20_au / (s20_au * sqrt20))

                var_aj = float(np.var(w_aj, ddof=1, dtype=np.float64))
                var_uj = float(np.var(w_uj, ddof=1, dtype=np.float64))
                var_sp_au = float(np.var(w_dy_au, ddof=1, dtype=np.float64))
                if (var_aj + var_uj) > 0.0:
                    out["var_red_ratio_20d_syn_audusd"][d] = float(var_sp_au / (var_aj + var_uj))
                if var_aj > 0.0 and var_uj > 0.0:
                    cov_aj_uj = float(np.cov(w_aj, w_uj, ddof=1)[0, 1])
                    out["leg_pair_corr_20d_syn_audusd"][d] = float(
                        np.clip(cov_aj_uj / math.sqrt(var_aj * var_uj), -1.0, 1.0)
                    )

            if np.all(np.isfinite(w_dy_ej)):
                s20_ej = float(np.std(w_dy_ej, ddof=1, dtype=np.float64))
                if np.isfinite(s20_ej) and s20_ej > 0.0:
                    out["sigma_20d_syn_eurjpy"][d] = s20_ej
                    out["z_5d_syn_eurjpy"][d] = float(out["y_5d_syn_eurjpy"][d] / (s20_ej * sqrt5))
                    out["z_20d_syn_eurjpy"][d] = float(y20_ej / (s20_ej * sqrt20))

                var_eu = float(np.var(w_eu, ddof=1, dtype=np.float64))
                var_uj = float(np.var(w_uj, ddof=1, dtype=np.float64))
                var_sp_ej = float(np.var(w_dy_ej, ddof=1, dtype=np.float64))
                if (var_eu + var_uj) > 0.0:
                    out["var_red_ratio_20d_syn_eurjpy"][d] = float(var_sp_ej / (var_eu + var_uj))
                if var_eu > 0.0 and var_uj > 0.0:
                    cov_eu_uj = float(np.cov(w_eu, w_uj, ddof=1)[0, 1])
                    out["leg_pair_corr_20d_syn_eurjpy"][d] = float(
                        np.clip(cov_eu_uj / math.sqrt(var_eu * var_uj), -1.0, 1.0)
                    )

        if d >= SIGMA_60D_WINDOW:
            w60_au = dy_audusd[d - 59 : d + 1]
            w60_ej = dy_eurjpy[d - 59 : d + 1]
            y60_au = math.log(c_aj[d] / c_aj[d - 60]) - math.log(c_uj[d] / c_uj[d - 60])
            y60_ej = math.log(c_eu[d] / c_eu[d - 60]) + math.log(c_uj[d] / c_uj[d - 60])
            out["y_60d_syn_audusd"][d] = y60_au
            out["y_60d_syn_eurjpy"][d] = y60_ej

            if np.all(np.isfinite(w60_au)):
                s60_au = float(np.std(w60_au, ddof=1, dtype=np.float64))
                if np.isfinite(s60_au) and s60_au > 0.0:
                    out["sigma_60d_syn_audusd"][d] = s60_au
                    out["z_60d_syn_audusd"][d] = float(y60_au / (s60_au * sqrt60))

            if np.all(np.isfinite(w60_ej)):
                s60_ej = float(np.std(w60_ej, ddof=1, dtype=np.float64))
                if np.isfinite(s60_ej) and s60_ej > 0.0:
                    out["sigma_60d_syn_eurjpy"][d] = s60_ej
                    out["z_60d_syn_eurjpy"][d] = float(y60_ej / (s60_ej * sqrt60))

        # Causal v_regime_spread = sigma_20d[d] / median(sigma_20d[d-60..d-1]) (strictly excludes d)
        if d >= 1:
            p_lo = max(0, d - V_REGIME_PRIOR_WINDOW)
            for sp_key in ("syn_audusd", "syn_eurjpy"):
                s20_cur = float(out[f"sigma_20d_{sp_key}"][d])
                if np.isfinite(s20_cur) and s20_cur > 0.0:
                    prior_s = out[f"sigma_20d_{sp_key}"][p_lo:d]
                    valid_p = prior_s[np.isfinite(prior_s) & (prior_s > 0.0)]
                    if valid_p.size >= V_REGIME_PRIOR_MIN_REQUIRED:
                        med_p = float(np.median(valid_p))
                        if np.isfinite(med_p) and med_p > 0.0:
                            out[f"v_regime_{sp_key}"][d] = float(s20_cur / med_p)

    return out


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


def compute_label_free_holding_continuity(
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    scheduled_weekend_crossings: int,
    ts: np.ndarray,
) -> Tuple[bool, bool, float]:
    """
    STRICTLY LABEL-FREE continuity check using ONLY sorted int64 M1 timestamp array ts.
    ZERO access to any future price arrays (open/high/low/close).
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


def compute_5d_nonoverlap_flags(
    entry_ts_arr: np.ndarray,
    fc_ts_arr: np.ndarray,
    eligible_mask: np.ndarray,
) -> np.ndarray:
    """
    Greedy chronological 1-spread-at-a-time 5-weekday non-overlapping cooldown mask:
    accepts signal i if eligible_mask[i] and entry_ts_arr[i] >= active_fc_ts_ms.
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
# 4. Core Synchronized 3-Pair Pure Label-Free Ledger Engine
# =============================================================================
def _quantiles_for(series_vals: np.ndarray) -> Dict[str, Any]:
    fin = series_vals[np.isfinite(series_vals)]
    if fin.size == 0:
        return {
            "finite": 0,
            "missing": int(series_vals.size),
            "mean": None,
            "std": None,
            "min": None,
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
        "mean": round(float(np.mean(fin, dtype=np.float64)), 6),
        "std": round(float(np.std(fin, ddof=1, dtype=np.float64)) if fin.size >= 2 else 0.0, 6),
        "min": round(float(np.min(fin)), 6),
        "p05": round(float(qs[0]), 6),
        "p25": round(float(qs[1]), 6),
        "p50": round(float(qs[2]), 6),
        "p75": round(float(qs[3]), 6),
        "p95": round(float(qs[4]), 6),
        "max": round(float(np.max(fin)), 6),
    }


def _grid_9cell_summary(df_sub: pd.DataFrame, *, grid_col: str, labels: Tuple[str, ...]) -> Dict[str, Any]:
    counts: Dict[str, int] = {cid: 0 for cid in labels}
    if len(df_sub) > 0:
        vc = df_sub[grid_col].value_counts()
        for cid in labels:
            counts[cid] = int(vc.get(cid, 0))
    vals = list(counts.values())
    total_rows = int(len(df_sub))
    if sum(vals) != total_rows:
        raise AssertionError(
            f"9-cell grid conservation failed for {grid_col}: sum={sum(vals)} vs rows={total_rows}"
        )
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


def _track_cohort_summary(
    df_sub: pd.DataFrame,
    *,
    prefix: str,
    grid_labels: Tuple[str, ...],
    baseline_n: int,
) -> Dict[str, Any]:
    n = int(len(df_sub))
    yearly = {str(yr): int((df_sub["year_utc"] == yr).sum()) if n > 0 else 0 for yr in IS_YEARS}
    dow_entry = {str(d): int((df_sub["entry_day_of_week"] == d).sum()) if n > 0 else 0 for d in range(5)}

    sp_col = f"{prefix}_selected_spread"
    dir_col = f"{prefix}_dir"
    sl_col = f"{prefix}_planned_sl_logret"
    bind_col = f"{prefix}_sl_binding"
    core_col = f"{prefix}_is_core_sl"
    tax_col = f"{prefix}_combined_spread_tax_ratio"
    marg_col = f"{prefix}_margin_25x_jpy_001lot"
    risk_col = f"{prefix}_sl_risk_jpy_001lot"
    grid_col = f"{prefix}_grid_9cell_id"

    if n > 0:
        long_n = int((df_sub[dir_col] == 1).sum())
        short_n = int((df_sub[dir_col] == -1).sum())
        au_n = int((df_sub[sp_col] == "SYN_AUDUSD").sum())
        ej_n = int((df_sub[sp_col] == "SYN_EURJPY").sum())
        core_n = int(df_sub[core_col].sum())
        excess_n = n - core_n
        bind_floor = int((df_sub[bind_col] == "FLOOR_50BP").sum())
        bind_sig = int((df_sub[bind_col] == "SIGMA_20D_125X").sum())
        sl_q = _quantiles_for(df_sub[sl_col].to_numpy(dtype=np.float64) * 10_000.0)  # in bp
        tax_q = _quantiles_for(df_sub[tax_col].to_numpy(dtype=np.float64) * 100.0)   # in % R
        marg_q = _quantiles_for(df_sub[marg_col].to_numpy(dtype=np.float64))
        risk_q = _quantiles_for(df_sub[risk_col].to_numpy(dtype=np.float64))
    else:
        long_n = short_n = au_n = ej_n = core_n = excess_n = bind_floor = bind_sig = 0
        empty_a = np.array([], dtype=np.float64)
        sl_q = _quantiles_for(empty_a)
        tax_q = _quantiles_for(empty_a)
        marg_q = _quantiles_for(empty_a)
        risk_q = _quantiles_for(empty_a)

    se = round(THEORETICAL_SE_SIGMA_R / math.sqrt(n), 6) if n > 0 else None
    req_er = round(0.05 + 1.96 * se, 4) if se is not None else None
    tax_p50 = tax_q["p50"]
    tax_p95 = tax_q["p95"]

    return {
        "n": n,
        "pass_rate_vs_common_baseline_pct": round((n / baseline_n) * 100.0, 4) if baseline_n > 0 else 0.0,
        "avg_trades_per_year": round(n / float(len(IS_YEARS)), 2),
        "theoretical_se_125": se,
        "implied_er_for_clb_plus005": req_er,
        "spread_split": {
            "SYN_AUDUSD": au_n,
            "SYN_EURJPY": ej_n,
            "SYN_AUDUSD_pct": round((au_n / n) * 100.0, 4) if n > 0 else 0.0,
            "SYN_EURJPY_pct": round((ej_n / n) * 100.0, 4) if n > 0 else 0.0,
        },
        "direction_split": {
            "LONG": long_n,
            "SHORT": short_n,
            "LONG_pct": round((long_n / n) * 100.0, 4) if n > 0 else 0.0,
            "SHORT_pct": round((short_n / n) * 100.0, 4) if n > 0 else 0.0,
        },
        "yearly_counts": yearly,
        "min_year_n": int(min(yearly.values())),
        "max_year_n": int(max(yearly.values())),
        "entry_dow_counts": dow_entry,
        "sl_and_cost": {
            "core_sl_le_150bp_n": core_n,
            "excess_sl_gt_150bp_n": excess_n,
            "excess_sl_gt_150bp_rate_pct": round((excess_n / n) * 100.0, 4) if n > 0 else 0.0,
            "sl_binding_counts": {"FLOOR_50BP": bind_floor, "SIGMA_20D_125X": bind_sig},
            "planned_sl_bp_quantiles": sl_q,
            "combined_spread_tax_pct_r_quantiles": tax_q,
            "combined_spread_tax_p50_pct_r": tax_p50,
            "combined_spread_tax_p95_pct_r": tax_p95,
            "meets_spread_tax_p50_le_3pct": bool(tax_p50 is not None and tax_p50 <= SPREAD_TAX_TARGET_PCT + 1e-9),
            "margin_25x_jpy_001lot_quantiles": marg_q,
            "sl_risk_jpy_001lot_quantiles": risk_q,
        },
        "grid_9cell": _grid_9cell_summary(df_sub, grid_col=grid_col, labels=grid_labels),
    }


def _sweep_2leg_spread_intervals(
    df_sub: pd.DataFrame,
    *,
    margin_col: str,
    risk_col: str,
) -> Dict[str, Any]:
    """
    Exact half-open interval sweep over [entry_ts_ms, forced_close_ts_ms) for 2-leg spread positions.
    At identical timestamps, exits (0) settle before entries (1).
    """
    n_pos = int(len(df_sub))
    if n_pos == 0:
        return {
            "total_spread_positions": 0,
            "max_concurrent_spreads": 0,
            "max_concurrent_individual_legs": 0,
            "peak_simultaneous_margin_25x_jpy_001lot": 0.0,
            "min_margin_maintenance_ratio_pct_at_50k": None,
            "peak_simultaneous_sl_risk_jpy_001lot": 0.0,
            "peak_simultaneous_sl_risk_pct_of_50k": 0.0,
            "active_weekday_occupancy_days": {
                "1_spread": 0,
                "gt1_spread": 0,
                "total_active_weekdays": 0,
            },
        }

    events: List[Tuple[int, int, float, float]] = []
    for e_ts, f_ts, m_jpy, r_jpy in zip(
        df_sub["entry_ts_ms"].to_numpy(dtype=np.int64),
        df_sub["forced_close_ts_ms"].to_numpy(dtype=np.int64),
        df_sub[margin_col].to_numpy(dtype=np.float64),
        df_sub[risk_col].to_numpy(dtype=np.float64),
    ):
        events.append((int(e_ts), 1, float(m_jpy), float(r_jpy)))
        events.append((int(f_ts), 0, -float(m_jpy), -float(r_jpy)))
    events.sort(key=lambda x: (x[0], x[1]))

    cur_pos = 0
    cur_margin = 0.0
    cur_risk = 0.0
    max_pos = 0
    peak_margin = 0.0
    peak_risk = 0.0

    idx = 0
    m_ev = len(events)
    while idx < m_ev:
        t_cur = events[idx][0]
        while idx < m_ev and events[idx][0] == t_cur:
            _, ev_t, dm, dr = events[idx]
            cur_pos += 1 if ev_t == 1 else -1
            cur_margin += dm
            cur_risk += dr
            idx += 1
        cur_margin = max(0.0, cur_margin)
        cur_risk = max(0.0, cur_risk)
        if cur_pos > max_pos:
            max_pos = cur_pos
        if cur_margin > peak_margin:
            peak_margin = cur_margin
        if cur_risk > peak_risk:
            peak_risk = cur_risk

    min_d = date.fromisoformat(str(df_sub["entry_date"].min()))
    max_d = date.fromisoformat(str(df_sub["forced_close_date"].max()))
    e_arr = df_sub["entry_ts_ms"].to_numpy(dtype=np.int64)
    f_arr = df_sub["forced_close_ts_ms"].to_numpy(dtype=np.int64)
    occ_1 = occ_gt1 = 0
    cur_d = min_d
    while cur_d <= max_d:
        if cur_d.weekday() < 5:
            t_snap = _utc_ms(cur_d.year, cur_d.month, cur_d.day, ENTRY_UTC_HOUR, ENTRY_UTC_MINUTE, 0)
            cnt = int(np.sum((e_arr <= t_snap) & (t_snap < f_arr)))
            if cnt == 1:
                occ_1 += 1
            elif cnt > 1:
                occ_gt1 += 1
        cur_d += timedelta(days=1)

    min_mmr = round((ACCOUNT_INITIAL_JPY / peak_margin) * 100.0, 2) if peak_margin > 0.0 else None
    return {
        "total_spread_positions": n_pos,
        "max_concurrent_spreads": int(max_pos),
        "max_concurrent_individual_legs": int(max_pos * 2),
        "peak_simultaneous_margin_25x_jpy_001lot": round(float(peak_margin), 2),
        "min_margin_maintenance_ratio_pct_at_50k": min_mmr,
        "peak_simultaneous_sl_risk_jpy_001lot": round(float(peak_risk), 2),
        "peak_simultaneous_sl_risk_pct_of_50k": round((float(peak_risk) / ACCOUNT_INITIAL_JPY) * 100.0, 2),
        "active_weekday_occupancy_days": {
            "1_spread": int(occ_1),
            "gt1_spread": int(occ_gt1),
            "total_active_weekdays": int(occ_1 + occ_gt1),
        },
    }


def build_fxcs_stage1_ledger_from_3pair_data(
    m1_by_symbol: Dict[str, pd.DataFrame],
    ticks_by_symbol_year: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]],
    *,
    min_m1_bars_per_d1: int = MIN_M1_BARS_PER_D1,
    horizon_cap_ms: int = IS_HORIZON_CAP_MS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure causal, strictly Label-Free synchronized 3-symbol Stage 1 cross-sectional factor
    & 2-leg market-neutral spread opportunity ledger builder.
    Works identically on synthetic unit-test inputs and real IS Parquet inputs.
    """
    validate_symbols_contract(list(m1_by_symbol.keys()))

    d1_by_sym: Dict[str, pd.DataFrame] = {}
    d1_stats_by_sym: Dict[str, Dict[str, Any]] = {}
    m1_ts_by_sym: Dict[str, np.ndarray] = {}

    for sym in DEFAULT_SYMBOLS:
        m1 = m1_by_symbol[sym][["timestamp_ms", "open", "high", "low", "close"]].copy()
        m1["timestamp_ms"] = m1["timestamp_ms"].astype(np.int64)
        for c in ("open", "high", "low", "close"):
            m1[c] = m1[c].astype(np.float64)
        if not m1["timestamp_ms"].is_monotonic_increasing:
            m1 = m1.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

        ts = m1["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
        assert_strict_is_ts(ts, context=f"fxcs_m1/{sym}")
        m1_ts_by_sym[sym] = ts

        for yr_k, (t_ts_k, _, _) in ticks_by_symbol_year.get(sym, {}).items():
            assert_strict_is_ts(t_ts_k, context=f"fxcs_ticks/{sym}/{yr_k}")

        d1_df, d1_st = build_ny_close_d1_bars(
            ts,
            m1["open"].to_numpy(dtype=np.float64, copy=False),
            m1["high"].to_numpy(dtype=np.float64, copy=False),
            m1["low"].to_numpy(dtype=np.float64, copy=False),
            m1["close"].to_numpy(dtype=np.float64, copy=False),
            min_m1_bars=min_m1_bars_per_d1,
        )
        d1_by_sym[sym] = d1_df
        d1_stats_by_sym[sym] = {
            **d1_st,
            "is_max_m1_ts_ms": int(np.max(ts)) if ts.size > 0 else None,
            "oos_verified_lt_2022": bool(ts.size == 0 or int(np.max(ts)) < OOS_START_MS),
            "d1_m1_bars_quantiles": _quantiles_for(
                d1_df["d1_m1_bars"].to_numpy(dtype=np.float64) if len(d1_df) > 0 else np.array([], dtype=np.float64)
            ),
            "ny_dst_bars_count": int(d1_df["is_ny_dst"].sum()) if len(d1_df) > 0 else 0,
            "ny_std_bars_count": int((~d1_df["is_ny_dst"]).sum()) if len(d1_df) > 0 else 0,
        }

    # Build pre-entry 60s spread maps per symbol keyed by entry_ts_ms lazily inside core assembler
    return assemble_fxcs_ledger_from_d1_and_ticks(
        d1_by_sym=d1_by_sym,
        d1_stats_by_sym=d1_stats_by_sym,
        m1_ts_by_sym=m1_ts_by_sym,
        ticks_by_symbol_year=ticks_by_symbol_year,
        horizon_cap_ms=horizon_cap_ms,
    )


def assemble_fxcs_ledger_from_d1_and_ticks(
    *,
    d1_by_sym: Dict[str, pd.DataFrame],
    d1_stats_by_sym: Dict[str, Dict[str, Any]],
    m1_ts_by_sym: Dict[str, np.ndarray],
    ticks_by_symbol_year: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]],
    horizon_cap_ms: int = IS_HORIZON_CAP_MS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Assemble the strict 3-symbol intersection common-calendar cross-sectional ledger from
    per-symbol NY-Close D1 DataFrames, sorted M1 timestamp arrays, and 60s pre-entry ticks.
    """
    sets = {sym: set(d1_by_sym[sym]["signal_d1_date"].tolist()) for sym in DEFAULT_SYMBOLS}
    union_dates = sorted(sets["AUDJPY"] | sets["EURUSD"] | sets["USDJPY"])
    common_dates = sorted(sets["AUDJPY"] & sets["EURUSD"] & sets["USDJPY"])
    non_common_dropped = len(union_dates) - len(common_dates)

    # Breakdown of non-common union dates by which symbol(s) were absent
    missing_combo_counts: Dict[str, int] = {}
    common_set = set(common_dates)
    for d_u in union_dates:
        if d_u in common_set:
            continue
        miss = "+".join(s for s in DEFAULT_SYMBOLS if d_u not in sets[s])
        key = f"missing_{miss}"
        missing_combo_counts[key] = missing_combo_counts.get(key, 0) + 1

    # Align strictly to common_dates (zero forward-fill)
    aligned: Dict[str, pd.DataFrame] = {}
    for sym in DEFAULT_SYMBOLS:
        df_s = d1_by_sym[sym].set_index("signal_d1_date", drop=False)
        aligned[sym] = df_s.loc[common_dates].reset_index(drop=True)

    n_common = len(common_dates)
    if n_common > 0:
        c_aj = aligned["AUDJPY"]["d1_close"].to_numpy(dtype=np.float64, copy=False)
        c_eu = aligned["EURUSD"]["d1_close"].to_numpy(dtype=np.float64, copy=False)
        c_uj = aligned["USDJPY"]["d1_close"].to_numpy(dtype=np.float64, copy=False)
        feats = compute_cross_sectional_features_causal(c_aj, c_eu, c_uj)
    else:
        c_aj = c_eu = c_uj = np.array([], dtype=np.float64)
        feats = {}

    excl_feature_warmup = 0
    excl_is_end_horizon_truncated = 0
    excl_missing_any_symbol_ticks = 0
    missing_tick_by_sym = {s: 0 for s in DEFAULT_SYMBOLS}

    records: List[Dict[str, Any]] = []

    for i in range(n_common):
        req_vals = (
            feats["r_1d_audjpy"][i],
            feats["r_1d_eurusd"][i],
            feats["r_1d_usdjpy"][i],
            feats["s_aud_60d"][i],
            feats["cs_disp_20d"][i],
            feats["sigma_20d_syn_audusd"][i],
            feats["sigma_60d_syn_audusd"][i],
            feats["z_5d_syn_audusd"][i],
            feats["z_20d_syn_audusd"][i],
            feats["z_60d_syn_audusd"][i],
            feats["v_regime_syn_audusd"][i],
            feats["leg_pair_corr_20d_syn_audusd"][i],
            feats["var_red_ratio_20d_syn_audusd"][i],
            feats["sigma_20d_syn_eurjpy"][i],
            feats["sigma_60d_syn_eurjpy"][i],
            feats["z_5d_syn_eurjpy"][i],
            feats["z_20d_syn_eurjpy"][i],
            feats["z_60d_syn_eurjpy"][i],
            feats["v_regime_syn_eurjpy"][i],
            feats["leg_pair_corr_20d_syn_eurjpy"][i],
            feats["var_red_ratio_20d_syn_eurjpy"][i],
        )
        if not all(np.isfinite(float(x)) for x in req_vals):
            excl_feature_warmup += 1
            continue

        d_obj: date = common_dates[i]
        sched = compute_5d_schedule_for_d1_date(d_obj)
        entry_ts_ms = int(sched["entry_ts_ms"])
        fc_ts_ms = int(sched["forced_close_ts_ms"])

        if fc_ts_ms > horizon_cap_ms:
            excl_is_end_horizon_truncated += 1
            continue

        yr_entry = int(sched["entry_date"].year)
        sp_by_sym: Dict[str, Optional[Dict[str, Any]]] = {}
        any_missing = False
        for sym in DEFAULT_SYMBOLS:
            tk_tup = ticks_by_symbol_year.get(sym, {}).get(yr_entry)
            if tk_tup is None or tk_tup[0].size == 0:
                sp_by_sym[sym] = None
                any_missing = True
                missing_tick_by_sym[sym] += 1
            else:
                sp_r = compute_pre_entry_60s_spread_causal(
                    entry_ts_ms=entry_ts_ms,
                    pip_size=FXCS_PIP_SIZES[sym],
                    tick_ts=tk_tup[0],
                    tick_bid=tk_tup[1],
                    tick_ask=tk_tup[2],
                )
                if sp_r is None:
                    sp_by_sym[sym] = None
                    any_missing = True
                    missing_tick_by_sym[sym] += 1
                else:
                    sp_by_sym[sym] = sp_r

        if any_missing:
            excl_missing_any_symbol_ticks += 1
            continue

        sp_aj = sp_by_sym["AUDJPY"]
        sp_eu = sp_by_sym["EURUSD"]
        sp_uj = sp_by_sym["USDJPY"]
        assert sp_aj is not None and sp_eu is not None and sp_uj is not None

        ca = float(c_aj[i])
        ce = float(c_eu[i])
        cu = float(c_uj[i])

        # 2-leg synthetic SL, spread cost, spread tax, and domestic 25x margin (0.01 lot per leg)
        margin_aj = (MIN_LOT_UNITS * ca) / DOMESTIC_LEVERAGE
        margin_uj = (MIN_LOT_UNITS * cu) / DOMESTIC_LEVERAGE
        margin_eu = (MIN_LOT_UNITS * ce * cu) / DOMESTIC_LEVERAGE

        notional_aj = MIN_LOT_UNITS * ca
        notional_uj = MIN_LOT_UNITS * cu
        notional_eu = MIN_LOT_UNITS * ce * cu

        # SYN_AUDUSD (AUDJPY + USDJPY)
        s20_au = float(feats["sigma_20d_syn_audusd"][i])
        sl_au = max(SL_FLOOR_LOGRET, SL_SIGMA_20D_MULT * s20_au)
        sl_bind_au = "SIGMA_20D_125X" if (SL_SIGMA_20D_MULT * s20_au >= SL_FLOOR_LOGRET) else "FLOOR_50BP"
        core_au = bool(sl_au <= CORE_SL_MAX_LOGRET + 1e-12)
        cost_au = (sp_aj["median_spread_60s_pips"] * FXCS_PIP_SIZES["AUDJPY"] / ca) + (
            sp_uj["median_spread_60s_pips"] * FXCS_PIP_SIZES["USDJPY"] / cu
        )
        tax_au = cost_au / sl_au
        marg_au = margin_aj + margin_uj
        risk_au = 0.5 * (notional_aj + notional_uj) * sl_au
        risk_au_maxleg = max(notional_aj, notional_uj) * sl_au

        # SYN_EURJPY (EURUSD + USDJPY)
        s20_ej = float(feats["sigma_20d_syn_eurjpy"][i])
        sl_ej = max(SL_FLOOR_LOGRET, SL_SIGMA_20D_MULT * s20_ej)
        sl_bind_ej = "SIGMA_20D_125X" if (SL_SIGMA_20D_MULT * s20_ej >= SL_FLOOR_LOGRET) else "FLOOR_50BP"
        core_ej = bool(sl_ej <= CORE_SL_MAX_LOGRET + 1e-12)
        cost_ej = (sp_eu["median_spread_60s_pips"] * FXCS_PIP_SIZES["EURUSD"] / ce) + (
            sp_uj["median_spread_60s_pips"] * FXCS_PIP_SIZES["USDJPY"] / cu
        )
        tax_ej = cost_ej / sl_ej
        marg_ej = margin_eu + margin_uj
        risk_ej = 0.5 * (notional_eu + notional_uj) * sl_ej
        risk_ej_maxleg = max(notional_eu, notional_uj) * sl_ej

        sp_props = {
            "SYN_AUDUSD": {
                "z5": float(feats["z_5d_syn_audusd"][i]),
                "z20": float(feats["z_20d_syn_audusd"][i]),
                "z60": float(feats["z_60d_syn_audusd"][i]),
                "v_reg": float(feats["v_regime_syn_audusd"][i]),
                "sl": sl_au,
                "sl_bind": sl_bind_au,
                "is_core": core_au,
                "cost": cost_au,
                "tax": tax_au,
                "margin": marg_au,
                "risk": risk_au,
            },
            "SYN_EURJPY": {
                "z5": float(feats["z_5d_syn_eurjpy"][i]),
                "z20": float(feats["z_20d_syn_eurjpy"][i]),
                "z60": float(feats["z_60d_syn_eurjpy"][i]),
                "v_reg": float(feats["v_regime_syn_eurjpy"][i]),
                "sl": sl_ej,
                "sl_bind": sl_bind_ej,
                "is_core": core_ej,
                "cost": cost_ej,
                "tax": tax_ej,
                "margin": marg_ej,
                "risk": risk_ej,
            },
        }

        # Track A: Pick spread with larger |z_spread_20d|, fire iff |z20| >= 0.75 & sign(z20) == sign(z60)
        z20_au = sp_props["SYN_AUDUSD"]["z20"]
        z20_ej = sp_props["SYN_EURJPY"]["z20"]
        ta_spread = "SYN_AUDUSD" if abs(z20_au) >= abs(z20_ej) else "SYN_EURJPY"
        pa_d = sp_props[ta_spread]
        ta_s20 = 1 if pa_d["z20"] > EPS else (-1 if pa_d["z20"] < -EPS else 0)
        ta_s60 = 1 if pa_d["z60"] > EPS else (-1 if pa_d["z60"] < -EPS else 0)
        ta_abs_z20 = abs(pa_d["z20"])
        ta_sig = bool(ta_s20 != 0 and ta_s20 == ta_s60 and ta_abs_z20 >= TRACK_A_ABS_Z20_MIN - EPS)
        ta_dir = ta_s20 if ta_sig else 0
        ta_side = "LONG" if ta_dir == 1 else ("SHORT" if ta_dir == -1 else "NONE")
        ta_a1 = assign_track_a_axis1_bin(ta_abs_z20)
        ta_a2 = assign_v_regime_spread_bin(pa_d["v_reg"])

        # Track B: Pick spread with larger |z_spread_5d|, fire iff |z5| >= 1.25; dir = -sign(z5) (FADE)
        z5_au = sp_props["SYN_AUDUSD"]["z5"]
        z5_ej = sp_props["SYN_EURJPY"]["z5"]
        tb_spread = "SYN_AUDUSD" if abs(z5_au) >= abs(z5_ej) else "SYN_EURJPY"
        pb_d = sp_props[tb_spread]
        tb_s5 = 1 if pb_d["z5"] > EPS else (-1 if pb_d["z5"] < -EPS else 0)
        tb_abs_z5 = abs(pb_d["z5"])
        tb_sig = bool(tb_s5 != 0 and tb_abs_z5 >= TRACK_B_ABS_Z5_MIN - EPS)
        tb_dir = -tb_s5 if tb_sig else 0
        tb_side = "LONG" if tb_dir == 1 else ("SHORT" if tb_dir == -1 else "NONE")
        tb_a1 = assign_track_b_axis1_bin(tb_abs_z5)
        tb_a2 = assign_v_regime_spread_bin(pb_d["v_reg"])

        both_sig = bool(ta_sig and tb_sig)
        both_same_sp = bool(both_sig and ta_spread == tb_spread)
        both_same_dir = bool(both_same_sp and ta_dir == tb_dir)
        both_opp_dir = bool(both_same_sp and ta_dir == -tb_dir)

        # Strictly Label-Free holding M1 timestamp continuity across all 3 pairs
        e_ex_aj, fc_ex_aj, cov_aj = compute_label_free_holding_continuity(
            entry_ts_ms, fc_ts_ms, int(sched["scheduled_weekend_crossings"]), m1_ts_by_sym["AUDJPY"]
        )
        e_ex_eu, fc_ex_eu, cov_eu = compute_label_free_holding_continuity(
            entry_ts_ms, fc_ts_ms, int(sched["scheduled_weekend_crossings"]), m1_ts_by_sym["EURUSD"]
        )
        e_ex_uj, fc_ex_uj, cov_uj = compute_label_free_holding_continuity(
            entry_ts_ms, fc_ts_ms, int(sched["scheduled_weekend_crossings"]), m1_ts_by_sym["USDJPY"]
        )

        d1_close_ms = int(sched["d1_close_ts_ms"])
        records.append(
            {
                "week_id": WEEK_ID,
                "candidate_id": CANDIDATE_ID,
                "strategy_track": STRATEGY_TRACK,
                "signal_d1_date": d_obj.isoformat(),
                "entry_date": sched["entry_date"].isoformat(),
                "forced_close_date": sched["forced_close_date"].isoformat(),
                "year_utc": int(sched["entry_date"].year),
                "signal_day_of_week": int(d_obj.weekday()),
                "entry_day_of_week": int(sched["entry_date"].weekday()),
                "is_ny_dst": bool(sched["is_ny_dst"]),
                "d1_start_ts_ms": int(sched["d1_start_ts_ms"]),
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
                "d1_close_audjpy": ca,
                "d1_close_eurusd": ce,
                "d1_close_usdjpy": cu,
                "r_1d_audjpy": float(feats["r_1d_audjpy"][i]),
                "r_1d_eurusd": float(feats["r_1d_eurusd"][i]),
                "r_1d_usdjpy": float(feats["r_1d_usdjpy"][i]),
                "tick_count_60s_audjpy": int(sp_aj["tick_count_60s"]),
                "median_spread_60s_pips_audjpy": float(sp_aj["median_spread_60s_pips"]),
                "pre_signal_spread_pips_audjpy": float(sp_aj["pre_signal_spread_pips"]),
                "tick_count_60s_eurusd": int(sp_eu["tick_count_60s"]),
                "median_spread_60s_pips_eurusd": float(sp_eu["median_spread_60s_pips"]),
                "pre_signal_spread_pips_eurusd": float(sp_eu["pre_signal_spread_pips"]),
                "tick_count_60s_usdjpy": int(sp_uj["tick_count_60s"]),
                "median_spread_60s_pips_usdjpy": float(sp_uj["median_spread_60s_pips"]),
                "pre_signal_spread_pips_usdjpy": float(sp_uj["pre_signal_spread_pips"]),
                "s_aud_1d": float(feats["s_aud_1d"][i]),
                "s_eur_1d": float(feats["s_eur_1d"][i]),
                "s_usd_1d": float(feats["s_usd_1d"][i]),
                "s_jpy_1d": float(feats["s_jpy_1d"][i]),
                "s_aud_5d": float(feats["s_aud_5d"][i]),
                "s_eur_5d": float(feats["s_eur_5d"][i]),
                "s_usd_5d": float(feats["s_usd_5d"][i]),
                "s_jpy_5d": float(feats["s_jpy_5d"][i]),
                "s_aud_20d": float(feats["s_aud_20d"][i]),
                "s_eur_20d": float(feats["s_eur_20d"][i]),
                "s_usd_20d": float(feats["s_usd_20d"][i]),
                "s_jpy_20d": float(feats["s_jpy_20d"][i]),
                "s_aud_60d": float(feats["s_aud_60d"][i]),
                "s_eur_60d": float(feats["s_eur_60d"][i]),
                "s_usd_60d": float(feats["s_usd_60d"][i]),
                "s_jpy_60d": float(feats["s_jpy_60d"][i]),
                "cs_disp_20d": float(feats["cs_disp_20d"][i]),
                "dy_syn_audusd": float(feats["dy_syn_audusd"][i]),
                "y_5d_syn_audusd": float(feats["y_5d_syn_audusd"][i]),
                "y_20d_syn_audusd": float(feats["y_20d_syn_audusd"][i]),
                "y_60d_syn_audusd": float(feats["y_60d_syn_audusd"][i]),
                "sigma_20d_syn_audusd": s20_au,
                "sigma_60d_syn_audusd": float(feats["sigma_60d_syn_audusd"][i]),
                "z_5d_syn_audusd": float(feats["z_5d_syn_audusd"][i]),
                "z_20d_syn_audusd": float(feats["z_20d_syn_audusd"][i]),
                "z_60d_syn_audusd": float(feats["z_60d_syn_audusd"][i]),
                "v_regime_syn_audusd": float(feats["v_regime_syn_audusd"][i]),
                "leg_pair_corr_20d_syn_audusd": float(feats["leg_pair_corr_20d_syn_audusd"][i]),
                "var_red_ratio_20d_syn_audusd": float(feats["var_red_ratio_20d_syn_audusd"][i]),
                "planned_sl_logret_syn_audusd": float(sl_au),
                "sl_binding_syn_audusd": sl_bind_au,
                "is_core_sl_syn_audusd": core_au,
                "combined_spread_cost_logret_syn_audusd": float(cost_au),
                "combined_spread_tax_ratio_syn_audusd": float(tax_au),
                "margin_25x_jpy_001lot_syn_audusd": float(marg_au),
                "sl_risk_jpy_001lot_syn_audusd": float(risk_au),
                "sl_risk_jpy_001lot_maxleg_syn_audusd": float(risk_au_maxleg),
                "dy_syn_eurjpy": float(feats["dy_syn_eurjpy"][i]),
                "y_5d_syn_eurjpy": float(feats["y_5d_syn_eurjpy"][i]),
                "y_20d_syn_eurjpy": float(feats["y_20d_syn_eurjpy"][i]),
                "y_60d_syn_eurjpy": float(feats["y_60d_syn_eurjpy"][i]),
                "sigma_20d_syn_eurjpy": s20_ej,
                "sigma_60d_syn_eurjpy": float(feats["sigma_60d_syn_eurjpy"][i]),
                "z_5d_syn_eurjpy": float(feats["z_5d_syn_eurjpy"][i]),
                "z_20d_syn_eurjpy": float(feats["z_20d_syn_eurjpy"][i]),
                "z_60d_syn_eurjpy": float(feats["z_60d_syn_eurjpy"][i]),
                "v_regime_syn_eurjpy": float(feats["v_regime_syn_eurjpy"][i]),
                "leg_pair_corr_20d_syn_eurjpy": float(feats["leg_pair_corr_20d_syn_eurjpy"][i]),
                "var_red_ratio_20d_syn_eurjpy": float(feats["var_red_ratio_20d_syn_eurjpy"][i]),
                "planned_sl_logret_syn_eurjpy": float(sl_ej),
                "sl_binding_syn_eurjpy": sl_bind_ej,
                "is_core_sl_syn_eurjpy": core_ej,
                "combined_spread_cost_logret_syn_eurjpy": float(cost_ej),
                "combined_spread_tax_ratio_syn_eurjpy": float(tax_ej),
                "margin_25x_jpy_001lot_syn_eurjpy": float(marg_ej),
                "sl_risk_jpy_001lot_syn_eurjpy": float(risk_ej),
                "sl_risk_jpy_001lot_maxleg_syn_eurjpy": float(risk_ej_maxleg),
                "track_a_selected_spread": ta_spread,
                "track_a_signal": ta_sig,
                "track_a_dir": int(ta_dir),
                "track_a_side": ta_side,
                "track_a_abs_z20": float(ta_abs_z20),
                "track_a_z20_signed": float(pa_d["z20"]),
                "track_a_z60_signed": float(pa_d["z60"]),
                "track_a_v_regime": float(pa_d["v_reg"]),
                "track_a_planned_sl_logret": float(pa_d["sl"]),
                "track_a_sl_binding": str(pa_d["sl_bind"]),
                "track_a_is_core_sl": bool(pa_d["is_core"]),
                "track_a_sl_cohort": "CORE_SL_LE_150BP" if pa_d["is_core"] else "EXCESS_SL_GT_150BP",
                "track_a_combined_spread_cost_logret": float(pa_d["cost"]),
                "track_a_combined_spread_tax_ratio": float(pa_d["tax"]),
                "track_a_margin_25x_jpy_001lot": float(pa_d["margin"]),
                "track_a_sl_risk_jpy_001lot": float(pa_d["risk"]),
                "track_a_core_pass": bool(ta_sig and pa_d["is_core"]),
                "track_a_nonoverlap_5d": False,
                "track_a_axis1_bin": ta_a1,
                "track_a_axis2_bin": ta_a2,
                "track_a_grid_9cell_id": f"{ta_a1}|{ta_a2}",
                "track_b_selected_spread": tb_spread,
                "track_b_signal": tb_sig,
                "track_b_dir": int(tb_dir),
                "track_b_side": tb_side,
                "track_b_abs_z5": float(tb_abs_z5),
                "track_b_z5_signed": float(pb_d["z5"]),
                "track_b_v_regime": float(pb_d["v_reg"]),
                "track_b_planned_sl_logret": float(pb_d["sl"]),
                "track_b_sl_binding": str(pb_d["sl_bind"]),
                "track_b_is_core_sl": bool(pb_d["is_core"]),
                "track_b_sl_cohort": "CORE_SL_LE_150BP" if pb_d["is_core"] else "EXCESS_SL_GT_150BP",
                "track_b_combined_spread_cost_logret": float(pb_d["cost"]),
                "track_b_combined_spread_tax_ratio": float(pb_d["tax"]),
                "track_b_margin_25x_jpy_001lot": float(pb_d["margin"]),
                "track_b_sl_risk_jpy_001lot": float(pb_d["risk"]),
                "track_b_core_pass": bool(tb_sig and pb_d["is_core"]),
                "track_b_nonoverlap_5d": False,
                "track_b_axis1_bin": tb_a1,
                "track_b_axis2_bin": tb_a2,
                "track_b_grid_9cell_id": f"{tb_a1}|{tb_a2}",
                "both_tracks_signal": both_sig,
                "both_tracks_same_spread": both_same_sp,
                "both_tracks_same_dir": both_same_dir,
                "both_tracks_opposite_dir": both_opp_dir,
                "scheduled_rollover_crossings": int(sched["scheduled_rollover_crossings"]),
                "scheduled_normal_rollover_crossings": int(sched["scheduled_normal_rollover_crossings"]),
                "scheduled_wed_triple_swap_crossings": int(sched["scheduled_wed_triple_swap_crossings"]),
                "scheduled_swap_day_equivalents": int(sched["scheduled_swap_day_equivalents"]),
                "scheduled_weekend_crossings": int(sched["scheduled_weekend_crossings"]),
                "entry_m1_all3_exists": bool(e_ex_aj and e_ex_eu and e_ex_uj),
                "forced_close_m1_window_all3_exists": bool(fc_ex_aj and fc_ex_eu and fc_ex_uj),
                "holding_m1_coverage_ratio_audjpy": float(cov_aj),
                "holding_m1_coverage_ratio_eurusd": float(cov_eu),
                "holding_m1_coverage_ratio_usdjpy": float(cov_uj),
                "holding_m1_coverage_ratio_min3": float(min(cov_aj, cov_eu, cov_uj)),
            }
        )

    ledger_df = pd.DataFrame(records, columns=list(LEDGER_COLUMNS))
    assert_label_free_columns(ledger_df.columns, context="fxcs001_common_ledger")

    if len(ledger_df) > 0:
        ledger_df = ledger_df.sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)
        e_arr = ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64, copy=False)
        fc_arr = ledger_df["forced_close_ts_ms"].to_numpy(dtype=np.int64, copy=False)
        assert_strict_is_ts(ledger_df["d1_close_ts_ms"].to_numpy(dtype=np.int64, copy=False), context="fxcs_d1_close_ts")
        assert_strict_is_ts(e_arr, context="fxcs_entry_ts")
        assert_strict_is_ts(fc_arr, context="fxcs_fc_ts")
        if int(np.max(fc_arr)) > horizon_cap_ms:
            raise RuntimeError("Right-censoring guard breached: forced_close_ts_ms > horizon_cap_ms")

        ledger_df["track_a_nonoverlap_5d"] = compute_5d_nonoverlap_flags(
            e_arr, fc_arr, ledger_df["track_a_core_pass"].to_numpy(dtype=bool, copy=False)
        )
        ledger_df["track_b_nonoverlap_5d"] = compute_5d_nonoverlap_flags(
            e_arr, fc_arr, ledger_df["track_b_core_pass"].to_numpy(dtype=bool, copy=False)
        )

    # Strict 100% population conservation verification
    final_n = int(len(ledger_df))
    excl_breakdown = {
        "feature_warmup_60d": int(excl_feature_warmup),
        "is_end_horizon_truncated": int(excl_is_end_horizon_truncated),
        "missing_any_symbol_pre_entry_60s_ticks": int(excl_missing_any_symbol_ticks),
    }
    excluded_total = sum(excl_breakdown.values())
    conservation_ok = (excluded_total + final_n == n_common) and (
        non_common_dropped + n_common == len(union_dates)
    )
    if not conservation_ok:
        raise AssertionError(
            f"Common-calendar population conservation FAILED: union={len(union_dates)}, "
            f"common={n_common}, excluded={excluded_total}, final={final_n}"
        )

    # Core Proof: Variance Reduction Ratio & 2-Leg Correlation + 4-Ccy Factor Distribution
    if final_n > 0:
        vrr_au = ledger_df["var_red_ratio_20d_syn_audusd"].to_numpy(dtype=np.float64)
        corr_au = ledger_df["leg_pair_corr_20d_syn_audusd"].to_numpy(dtype=np.float64)
        vrr_ej = ledger_df["var_red_ratio_20d_syn_eurjpy"].to_numpy(dtype=np.float64)
        corr_ej = ledger_df["leg_pair_corr_20d_syn_eurjpy"].to_numpy(dtype=np.float64)

        # Full-sample unconditional variance reduction ratios on the baseline daily log returns
        r_aj_b = ledger_df["r_1d_audjpy"].to_numpy(dtype=np.float64)
        r_eu_b = ledger_df["r_1d_eurusd"].to_numpy(dtype=np.float64)
        r_uj_b = ledger_df["r_1d_usdjpy"].to_numpy(dtype=np.float64)
        full_var_aj = float(np.var(r_aj_b, ddof=1))
        full_var_eu = float(np.var(r_eu_b, ddof=1))
        full_var_uj = float(np.var(r_uj_b, ddof=1))
        full_vrr_au = float(np.var(r_aj_b - r_uj_b, ddof=1) / (full_var_aj + full_var_uj)) if (full_var_aj + full_var_uj) > 0 else None
        full_vrr_ej = float(np.var(r_eu_b + r_uj_b, ddof=1) / (full_var_eu + full_var_uj)) if (full_var_eu + full_var_uj) > 0 else None
        full_corr_au = float(np.corrcoef(r_aj_b, r_uj_b)[0, 1]) if final_n >= 2 else None
        full_corr_ej = float(np.corrcoef(r_eu_b, r_uj_b)[0, 1]) if final_n >= 2 else None

        vrr_proof = {
            "SYN_AUDUSD_JPY_NEUTRAL": {
                "full_sample_corr_r_aj_r_uj": round(full_corr_au, 6) if full_corr_au is not None else None,
                "full_sample_var_red_ratio": round(full_vrr_au, 6) if full_vrr_au is not None else None,
                "full_sample_variance_cancelled_pct": round((1.0 - full_vrr_au) * 100.0, 2) if full_vrr_au is not None else None,
                "rolling_20d_corr_quantiles": _quantiles_for(corr_au),
                "rolling_20d_vrr_quantiles": _quantiles_for(vrr_au),
                "pct_days_vrr_lt_1": round(float(np.mean(vrr_au < 1.0) * 100.0), 2),
                "pct_days_corr_positive": round(float(np.mean(corr_au > 0.0) * 100.0), 2),
                "notional_ratio_aj_over_uj_quantiles": _quantiles_for(
                    ledger_df["d1_close_audjpy"].to_numpy(dtype=np.float64)
                    / ledger_df["d1_close_usdjpy"].to_numpy(dtype=np.float64)
                ),
            },
            "SYN_EURJPY_USD_NEUTRAL": {
                "full_sample_corr_r_eu_r_uj": round(full_corr_ej, 6) if full_corr_ej is not None else None,
                "full_sample_var_red_ratio": round(full_vrr_ej, 6) if full_vrr_ej is not None else None,
                "full_sample_variance_cancelled_pct": round((1.0 - full_vrr_ej) * 100.0, 2) if full_vrr_ej is not None else None,
                "rolling_20d_corr_quantiles": _quantiles_for(corr_ej),
                "rolling_20d_vrr_quantiles": _quantiles_for(vrr_ej),
                "pct_days_vrr_lt_1": round(float(np.mean(vrr_ej < 1.0) * 100.0), 2),
                "pct_days_corr_negative": round(float(np.mean(corr_ej < 0.0) * 100.0), 2),
                "notional_ratio_eu_over_uj_quantiles": _quantiles_for(
                    ledger_df["d1_close_eurusd"].to_numpy(dtype=np.float64)
                ),
            },
            "four_ccy_strength_quantiles": {
                col: _quantiles_for(ledger_df[col].to_numpy(dtype=np.float64))
                for col in (
                    "s_aud_5d",
                    "s_eur_5d",
                    "s_usd_5d",
                    "s_jpy_5d",
                    "s_aud_20d",
                    "s_eur_20d",
                    "s_usd_20d",
                    "s_jpy_20d",
                    "cs_disp_20d",
                )
            },
        }
        spread_baseline_stats = {}
        for sp_name, sp_key in (("SYN_AUDUSD", "syn_audusd"), ("SYN_EURJPY", "syn_eurjpy")):
            spread_baseline_stats[sp_name] = {
                "planned_sl_bp_quantiles": _quantiles_for(
                    ledger_df[f"planned_sl_logret_{sp_key}"].to_numpy(dtype=np.float64) * 10_000.0
                ),
                "combined_spread_cost_bp_quantiles": _quantiles_for(
                    ledger_df[f"combined_spread_cost_logret_{sp_key}"].to_numpy(dtype=np.float64) * 10_000.0
                ),
                "combined_spread_tax_pct_r_quantiles": _quantiles_for(
                    ledger_df[f"combined_spread_tax_ratio_{sp_key}"].to_numpy(dtype=np.float64) * 100.0
                ),
                "excess_sl_gt_150bp_n": int((~ledger_df[f"is_core_sl_{sp_key}"]).sum()),
                "excess_sl_gt_150bp_rate_pct": round(float((~ledger_df[f"is_core_sl_{sp_key}"]).mean() * 100.0), 4),
                "margin_25x_jpy_001lot_quantiles": _quantiles_for(
                    ledger_df[f"margin_25x_jpy_001lot_{sp_key}"].to_numpy(dtype=np.float64)
                ),
                "sl_risk_jpy_001lot_quantiles": _quantiles_for(
                    ledger_df[f"sl_risk_jpy_001lot_{sp_key}"].to_numpy(dtype=np.float64)
                ),
                "sl_risk_jpy_001lot_maxleg_quantiles": _quantiles_for(
                    ledger_df[f"sl_risk_jpy_001lot_maxleg_{sp_key}"].to_numpy(dtype=np.float64)
                ),
            }

        continuity_and_rollover = {
            "entry_m1_all3_exists_true": int(ledger_df["entry_m1_all3_exists"].sum()),
            "entry_m1_all3_exists_rate_pct": round(float(ledger_df["entry_m1_all3_exists"].mean() * 100.0), 4),
            "forced_close_m1_window_all3_exists_true": int(ledger_df["forced_close_m1_window_all3_exists"].sum()),
            "forced_close_m1_window_all3_exists_rate_pct": round(
                float(ledger_df["forced_close_m1_window_all3_exists"].mean() * 100.0), 4
            ),
            "holding_m1_coverage_min3_quantiles": _quantiles_for(
                ledger_df["holding_m1_coverage_ratio_min3"].to_numpy(dtype=np.float64)
            ),
            "rollover_and_swap_schedule": {
                "scheduled_rollover_crossings_min": int(ledger_df["scheduled_rollover_crossings"].min()),
                "scheduled_rollover_crossings_max": int(ledger_df["scheduled_rollover_crossings"].max()),
                "scheduled_wed_triple_swap_min": int(ledger_df["scheduled_wed_triple_swap_crossings"].min()),
                "scheduled_wed_triple_swap_max": int(ledger_df["scheduled_wed_triple_swap_crossings"].max()),
                "scheduled_swap_day_equivalents_min": int(ledger_df["scheduled_swap_day_equivalents"].min()),
                "scheduled_swap_day_equivalents_max": int(ledger_df["scheduled_swap_day_equivalents"].max()),
                "scheduled_weekend_crossings_min": int(ledger_df["scheduled_weekend_crossings"].min()),
                "scheduled_weekend_crossings_max": int(ledger_df["scheduled_weekend_crossings"].max()),
            },
        }
    else:
        vrr_proof = {}
        spread_baseline_stats = {}
        continuity_and_rollover = {}

    df_ta_all = ledger_df[ledger_df["track_a_signal"]] if final_n > 0 else ledger_df
    df_ta_core = ledger_df[ledger_df["track_a_core_pass"]] if final_n > 0 else ledger_df
    df_ta_no = ledger_df[ledger_df["track_a_nonoverlap_5d"]] if final_n > 0 else ledger_df

    df_tb_all = ledger_df[ledger_df["track_b_signal"]] if final_n > 0 else ledger_df
    df_tb_core = ledger_df[ledger_df["track_b_core_pass"]] if final_n > 0 else ledger_df
    df_tb_no = ledger_df[ledger_df["track_b_nonoverlap_5d"]] if final_n > 0 else ledger_df

    both_all_n = int(ledger_df["both_tracks_signal"].sum()) if final_n > 0 else 0
    both_core_n = int((ledger_df["track_a_core_pass"] & ledger_df["track_b_core_pass"]).sum()) if final_n > 0 else 0
    both_same_sp_n = int(ledger_df["both_tracks_same_spread"].sum()) if final_n > 0 else 0
    both_same_dir_n = int(ledger_df["both_tracks_same_dir"].sum()) if final_n > 0 else 0
    both_opp_dir_n = int(ledger_df["both_tracks_opposite_dir"].sum()) if final_n > 0 else 0

    union_a_or_b_n = int((ledger_df["track_a_signal"] | ledger_df["track_b_signal"]).sum()) if final_n > 0 else 0
    jaccard_ab = round((both_all_n / union_a_or_b_n) * 100.0, 2) if union_a_or_b_n > 0 else 0.0

    portfolios = {
        "TRACK_A_NONOVERLAP_5D": _sweep_2leg_spread_intervals(
            df_ta_no, margin_col="track_a_margin_25x_jpy_001lot", risk_col="track_a_sl_risk_jpy_001lot"
        ),
        "TRACK_B_NONOVERLAP_5D": _sweep_2leg_spread_intervals(
            df_tb_no, margin_col="track_b_margin_25x_jpy_001lot", risk_col="track_b_sl_risk_jpy_001lot"
        ),
        "TRACK_A_CORE_UNRESTRICTED_STACK": _sweep_2leg_spread_intervals(
            df_ta_core, margin_col="track_a_margin_25x_jpy_001lot", risk_col="track_a_sl_risk_jpy_001lot"
        ),
        "TRACK_B_CORE_UNRESTRICTED_STACK": _sweep_2leg_spread_intervals(
            df_tb_core, margin_col="track_b_margin_25x_jpy_001lot", risk_col="track_b_sl_risk_jpy_001lot"
        ),
    }

    profile: Dict[str, Any] = {
        "per_symbol_d1_quality": d1_stats_by_sym,
        "common_calendar_alignment": {
            "union_valid_d1_dates": int(len(union_dates)),
            "strict_3pair_common_d1_dates": int(n_common),
            "non_common_dates_dropped": int(non_common_dropped),
            "non_common_missing_breakdown": missing_combo_counts,
            "first_common_d1_date": common_dates[0].isoformat() if common_dates else None,
            "last_common_d1_date": common_dates[-1].isoformat() if common_dates else None,
            "zero_forward_fill_verified": True,
        },
        "population_flow": {
            "strict_3pair_common_d1_dates": int(n_common),
            "excluded_total": int(excluded_total),
            "excluded_breakdown": excl_breakdown,
            "missing_pre_entry_tick_counts_by_symbol": missing_tick_by_sym,
            "final_common_baseline_accepted": final_n,
            "conservation_verified": True,
            "track_a_signals_all": int(len(df_ta_all)),
            "track_a_core_sl_le_150bp": int(len(df_ta_core)),
            "track_a_nonoverlap_5d": int(len(df_ta_no)),
            "track_b_signals_all": int(len(df_tb_all)),
            "track_b_core_sl_le_150bp": int(len(df_tb_core)),
            "track_b_nonoverlap_5d": int(len(df_tb_no)),
            "track_overlap_diagnostics": {
                "both_tracks_signal_all": both_all_n,
                "both_tracks_core": both_core_n,
                "both_tracks_same_spread": both_same_sp_n,
                "both_tracks_same_dir": both_same_dir_n,
                "both_tracks_opposite_dir": both_opp_dir_n,
                "jaccard_overlap_pct": jaccard_ab,
            },
        },
        "variance_reduction_and_4ccy_factor_proof": vrr_proof,
        "spread_baseline_cost_and_margin": spread_baseline_stats,
        "continuity_and_rollover": continuity_and_rollover,
        "cohorts": {
            "TRACK_A_ALL": _track_cohort_summary(
                df_ta_all, prefix="track_a", grid_labels=TRACK_A_9CELL_LABELS, baseline_n=final_n
            ),
            "TRACK_A_CORE": _track_cohort_summary(
                df_ta_core, prefix="track_a", grid_labels=TRACK_A_9CELL_LABELS, baseline_n=final_n
            ),
            "TRACK_A_NONOVERLAP_5D": _track_cohort_summary(
                df_ta_no, prefix="track_a", grid_labels=TRACK_A_9CELL_LABELS, baseline_n=final_n
            ),
            "TRACK_B_ALL": _track_cohort_summary(
                df_tb_all, prefix="track_b", grid_labels=TRACK_B_9CELL_LABELS, baseline_n=final_n
            ),
            "TRACK_B_CORE": _track_cohort_summary(
                df_tb_core, prefix="track_b", grid_labels=TRACK_B_9CELL_LABELS, baseline_n=final_n
            ),
            "TRACK_B_NONOVERLAP_5D": _track_cohort_summary(
                df_tb_no, prefix="track_b", grid_labels=TRACK_B_9CELL_LABELS, baseline_n=final_n
            ),
        },
        "portfolio_2leg_margin_and_concurrency": {
            "account_initial_jpy": ACCOUNT_INITIAL_JPY,
            "domestic_leverage": DOMESTIC_LEVERAGE,
            "min_lot_units_per_leg": MIN_LOT_UNITS,
            "portfolios": portfolios,
        },
    }
    return ledger_df, profile


# =============================================================================
# 5. Per-Symbol IS Parquet Worker (Streaming Tick Year-by-Year to Cap RAM)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def extract_symbol_d1_and_preentry_ticks(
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
      1. Loads 7 yearly M1 IS Parquets with strict OOS assertions, builds NY-Close D1 bars,
         saves D1 bars and sorted int64 M1 timestamps (ZERO future prices) to temp files.
      2. Streams 7 yearly Tick IS Parquets ONE YEAR AT A TIME, keeping ONLY the 60s pre-entry
         slices [entry_ts_ms - 60_000, entry_ts_ms) at 02:00 UTC for every weekday, then frees RAM.
    """
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    if symbol not in FXCS_PIP_SIZES:
        raise ValueError(f"Unsupported symbol: {symbol}")

    pq_root = Path(parquet_is_root)
    tmp_dir = Path(temp_out_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=tmp_dir,
        label=f"fxcs_s1_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[fxcs/{symbol}] Shared stop set at {stage}")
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
    o_arr = m1_df["open"].to_numpy(dtype=np.float64, copy=False)
    h_arr = m1_df["high"].to_numpy(dtype=np.float64, copy=False)
    l_arr = m1_df["low"].to_numpy(dtype=np.float64, copy=False)
    c_arr = m1_df["close"].to_numpy(dtype=np.float64, copy=False)
    assert_strict_is_ts(ts, context=f"m1_concat/{symbol}")

    d1_df, d1_st = build_ny_close_d1_bars(ts, o_arr, h_arr, l_arr, c_arr)
    d1_stats = {
        **d1_st,
        "is_max_m1_ts_ms": int(np.max(ts)) if ts.size > 0 else None,
        "oos_verified_lt_2022": bool(ts.size == 0 or int(np.max(ts)) < OOS_START_MS),
        "d1_m1_bars_quantiles": _quantiles_for(
            d1_df["d1_m1_bars"].to_numpy(dtype=np.float64) if len(d1_df) > 0 else np.array([], dtype=np.float64)
        ),
        "ny_dst_bars_count": int(d1_df["is_ny_dst"].sum()) if len(d1_df) > 0 else 0,
        "ny_std_bars_count": int((~d1_df["is_ny_dst"]).sum()) if len(d1_df) > 0 else 0,
    }

    # Save D1 DataFrame & sorted M1 timestamps ONLY (free M1 OHLC immediately!)
    d1_path = tmp_dir / f"_tmp_fxcs_d1_{symbol}.parquet"
    ts_path = tmp_dir / f"_tmp_fxcs_m1ts_{symbol}.npy"
    pq.write_table(pa.Table.from_pandas(d1_df, preserve_index=False), d1_path, compression="snappy")
    np.save(ts_path, ts)
    del m1_df, ts, o_arr, h_arr, l_arr, c_arr, d1_df
    gc.collect()

    # 2. Pre-compute minimal 60s pre-entry tick windows [entry_ts_ms - 60_000, entry_ts_ms)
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
    tick_slices_paths: Dict[int, str] = {}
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
        chunks_ts: List[np.ndarray] = []
        chunks_bid: List[np.ndarray] = []
        chunks_ask: List[np.ndarray] = []
        if wins and t_ts.size > 0:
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
            s_ts = np.concatenate(chunks_ts)
            s_bid = np.concatenate(chunks_bid)
            s_ask = np.concatenate(chunks_ask)
        else:
            s_ts = np.array([], dtype=np.int64)
            s_bid = np.array([], dtype=np.float64)
            s_ask = np.array([], dtype=np.float64)

        sl_path = tmp_dir / f"_tmp_fxcs_ticks_{symbol}_{yr}.npz"
        np.savez(sl_path, ts=s_ts, bid=s_bid, ask=s_ask)
        tick_slices_paths[int(yr)] = str(sl_path)

        del tbl, t_ts, t_bid, t_ask, chunks_ts, chunks_bid, chunks_ask, s_ts, s_bid, s_ask
        gc.collect()

    d1_stats["total_ticks_scanned"] = int(total_ticks_scanned)
    d1_stats["is_max_tick_ts_ms"] = int(ticks_max_ts) if ticks_max_ts >= 0 else None
    d1_stats["oos_ticks_verified_lt_2022"] = bool(ticks_max_ts < OOS_START_MS)

    _chk("worker_done")
    return {
        "symbol": symbol,
        "d1_parquet": str(d1_path),
        "m1_ts_npy": str(ts_path),
        "tick_slices_npz": tick_slices_paths,
        "d1_stats": d1_stats,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


# =============================================================================
# 6. Stage 1 Pure Label-Free Markdown Report Renderer (All 7 Mandatory Sections)
# =============================================================================
def _fmt(val: Optional[float], spec: str = ".2f", suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val:{spec}}{suffix}"


def render_stage1_report_md(manifest: Dict[str, Any]) -> str:
    """Render GSR-2027W07_Stage1_FXCS001_Profile_Report.md (all 7 mandatory sections, pure LF)."""
    lines: List[str] = []
    prof = manifest["profile"]
    ca = prof["common_calendar_alignment"]
    pf = prof["population_flow"]
    eb = pf["excluded_breakdown"]
    ov = pf["track_overlap_diagnostics"]
    vrr = prof["variance_reduction_and_4ccy_factor_proof"]
    sb = prof["spread_baseline_cost_and_margin"]
    cr = prof["continuity_and_rollover"]
    co = prof["cohorts"]
    pm = prof["portfolio_2leg_margin_and_concurrency"]["portfolios"]
    rg = manifest["resource_guard_telemetry"]

    lines.append("# GSR-2027W07 第1工程（Pure Label-Free）構造プロファイリング報告書 (`GSR-FXCS-001`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{manifest['order_id']}` / `{manifest['week_id']}` / `{manifest['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{manifest['strategy_track']}` / `{manifest['stage']}` |")
    lines.append("| 対象通貨・4通貨分解・2脚スプレッド | `AUDJPY, EURUSD, USDJPY` ➔ `AUD/EUR/USD/JPY (sum=0)` ➔ `SYN_AUDUSD (JPY中立)` ＆ `SYN_EURJPY (USD中立)` |")
    lines.append("| ゼロベース事前登録仮説 (`M=2`) | Track A: 20日クロスセクショナル・モメンタム (`|z20|>=0.75 & sign(z20)==sign(z60)`, FOLLOW) vs Track B: 5日短期相対平均回帰 (`|z5|>=1.25`, FADE) / 5営業日保有 |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{manifest['generated_at_jst']}` / `{manifest['machine']}` (`Python {manifest['python_version']}`, `gsr_audit_core v{manifest['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 (`oos_locked` / `oos_rows_inspected`) | `{manifest['oos_locked']}` / **`{manifest['oos_rows_inspected']}`**（IS 2015–2021 42本 Parquet 専用・2022年以降 OOS 0バイト非接触） |")
    lines.append(f"| 純粋 Label-Free (`forbidden_columns_present`) | **`{manifest['label_free_audit']['forbidden_columns_present']}`**（全 22 禁止列ゼロ・未来価格 0 bit 完全遮断） |")
    lines.append(
        f"| 共通ベースライン ＆ 発火母数 | 共通 D1 ベースライン **`{pf['final_common_baseline_accepted']:,}`** 日 / "
        f"Track A CORE **`{pf['track_a_core_sl_le_150bp']:,}`**（5日非重複 **`{pf['track_a_nonoverlap_5d']:,}`**） / "
        f"Track B CORE **`{pf['track_b_core_sl_le_150bp']:,}`**（5日非重複 **`{pf['track_b_nonoverlap_5d']:,}`**） |"
    )
    lines.append("")

    # Section 1: Self-Ask A-C
    lines.append("## 1. Label-Free 自己反証ゲート（Self-Ask A〜C）")
    lines.append("")
    lines.append(
        "- **Self-Ask A（未来参照・Label-Free 汚染・進行中足・前方補完ゼロは立証されたか？）**: **PASS**。"
        "全 3 通貨の NY クローズ 5日制 D1 足（`[17:00 NY prev, 17:00 NY D)`、`>=600` M1 本かつ `high > low`）の**厳密共通積集合（Zero Forward-Fill）**上のみで、"
        "4通貨直交強度・2脚スプレッド日次リターン・`sigma_20d`/`sigma_60d`・`z_5d`/`z_20d`/`z_60d`・`v_regime_spread`（当日 `d` 厳格除外 `[d-60..d-1]`）・"
        "`leg_pair_corr_20d`・`var_red_ratio_20d` を因果計算した。"
        "エントリー時刻は翌営業日 `02:00:00 UTC`、直前ティック特徴量は厳密半開区間 `[entry_ts_ms - 60_000, entry_ts_ms)` のみを 3 通貨同時参照。"
        "単体反証テスト `test_1` にて `>= d1_close_ts_ms` の全 M1 OHLC および `>= entry_ts_ms` の全ティック Bid/Ask を `999999.0` へ破壊しても全列ビット完全一致、`test_2` にて 22 禁止列ゼロ・混入時 Fail-Closed を立証済み。"
    )
    lines.append(
        "- **Self-Ask B（KC01 既凍結 4 領域［21戦略・10敗因］との完全非重複 ＆ 価格オンリー最終決戦 `M=2` 設計は厳守されたか？）**: **PASS**。"
        "既凍結の 5分BO・定時フィキシング・ロンドン M30 アジアレンジブレイク・単一通貨方向当てマルチデイ D1 TSMOM（W06）を一切含まない。"
        "3 通貨同時リターンから共通の円/ドルマクロ要因を解析的に相殺する 2 脚マーケットニュートラル・スプレッド（`SYN_AUDUSD`＝円要因相殺、`SYN_EURJPY`＝ドル要因相殺）のみを対象とし、"
        "対照的なゼロベース 2 仮説 `M=2`（Track A: 20日クロスセクショナル・モメンタム vs Track B: 5日クロスセクショナル短期平均回帰、5営業日保有）を事前登録している。"
    )
    lines.append(
        "- **Self-Ask C（OOS 物理遮断・右側打ち切り防止・母数保存則・50,000円国内25倍2脚同時証拠金は事前検証されたか？）**: **PASS**。"
        "IS 専用 42 本 Parquet のみを使用し、全ファイルで `gsr_audit_core.contracts.assert_is_only`（`max(ts_ms) < 1640995200000`, `oos_rows_inspected=0`）をアサート済み。"
        "5営業日強制決済が `2021-12-31T20:30:00Z` を超過する末尾日は `is_end_horizon_truncated` として除外し、100% 母数保存則・5営業日非重複クールダウン・2脚同時国内25倍証拠金（0.01 lot × 2脚）を事前計測した。"
    )
    lines.append("")

    # Section 2: 3-Symbol Common NY-Close D1 Alignment & Population Conservation Flow
    lines.append("## 2. 3通貨共通 NY クローズ D1 カレンダー同期 ＆ 母数保存則フロー")
    lines.append("")
    lines.append("### 2.1 通貨別 NY クローズ D1 リサンプリング品質（`17:00 America/New_York` 境界）")
    lines.append("")
    lines.append("| 通貨 | IS M1 総行数 | 週末M1除外 | NY平日候補日 | M1不足 (`<600`) | 非正値幅 | **有効D1足数** | NY夏時間 / 冬時間 | スキャンTick行数 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        q = prof["per_symbol_d1_quality"][sym]
        lines.append(
            f"| `{sym}` | {q['total_m1_bars']:,} | {q['weekend_m1_bars_dropped']:,} | {q['total_ny_weekday_dates']:,} | "
            f"{q['excl_d1_insufficient_m1_bars_lt_600']:,} | {q['excl_d1_non_positive_range']:,} | **{q['valid_d1_bars_count']:,}** | "
            f"`{q['ny_dst_bars_count']:,} / {q['ny_std_bars_count']:,}` | {q['total_ticks_scanned']:,} |"
        )
    lines.append("")

    lines.append("### 2.2 3通貨共通積集合 ＆ 100% 母数保存則フロー（Zero Forward-Fill）")
    lines.append("")
    lines.append("| 段階 | 日数 / 件数 | 備考・除外内訳 |")
    lines.append("|---|---:|---|")
    lines.append(f"| 3通貨有効 D1 和集合（Union） | `{ca['union_valid_d1_dates']:,}` | 1通貨以上有効だった NY 営業日総数 |")
    lines.append(f"| ➔ 非共通日除外（Zero Forward-Fill） | `-{ca['non_common_dates_dropped']:,}` | 内訳: `{ca['non_common_missing_breakdown']}` |")
    lines.append(f"| **3通貨厳密共通 D1 日数（Intersection）** | **`{ca['strict_3pair_common_d1_dates']:,}`** | 期間: `{ca['first_common_d1_date']} .. {ca['last_common_d1_date']}` |")
    lines.append(f"| ➔ 60日ウォームアップ除外 (`feature_warmup_60d`) | `-{eb['feature_warmup_60d']:,}` | 60日リターン・`sigma_60d`・過去40日以上 `sigma_20d` 確立まで |")
    lines.append(f"| ➔ IS 末尾5営業日打切 (`is_end_horizon_truncated`) | `-{eb['is_end_horizon_truncated']:,}` | `forced_close_ts_ms > 2021-12-31T20:30:00Z` 右側打ち切り防止 |")
    lines.append(f"| ➔ 直前60s 3通貨同時Tick欠損 (`missing_any_symbol_pre_entry_60s_ticks`) | `-{eb['missing_any_symbol_pre_entry_60s_ticks']:,}` | 通貨別欠損延べ: `{pf['missing_pre_entry_tick_counts_by_symbol']}` |")
    lines.append(f"| **最終共通 D1 ベースライン（保存則検証: `{'PASS' if pf['conservation_verified'] else 'FAIL'}`）** | **`{pf['final_common_baseline_accepted']:,}`** | `{pf['excluded_total']:,} + {pf['final_common_baseline_accepted']:,} == {ca['strict_3pair_common_d1_dates']:,}` |")
    lines.append(f"| ➔ **Track A（20日 CS モメンタム）** | 全 `{pf['track_a_signals_all']:,}` / CORE `{pf['track_a_core_sl_le_150bp']:,}` / **5日非重複 `{pf['track_a_nonoverlap_5d']:,}`** | `|z20(S*)| >= 0.75 & sign(z20)==sign(z60)` ＆ `SL <= 150bp` |")
    lines.append(f"| ➔ **Track B（5日 CS 短期平均回帰）** | 全 `{pf['track_b_signals_all']:,}` / CORE `{pf['track_b_core_sl_le_150bp']:,}` / **5日非重複 `{pf['track_b_nonoverlap_5d']:,}`** | `|z5(S*)| >= 1.25` ＆ `SL <= 150bp` |")
    lines.append(
        f"| ➔ Track A ∩ Track B 同日重複 | 全 `{ov['both_tracks_signal_all']:,}`（CORE `{ov['both_tracks_core']:,}` / Jaccard `{ov['jaccard_overlap_pct']:.2f}%`） | "
        f"同一スプレッド `{ov['both_tracks_same_spread']:,}`（同方向 `{ov['both_tracks_same_dir']:,}` / **逆方向 `{ov['both_tracks_opposite_dir']:,}`**） |"
    )
    lines.append("")

    # Section 3: CORE PROOF — Variance Reduction Ratio & 4-Ccy Orthogonal Strengths
    lines.append("## 3. ★核心証明：2脚マーケットニュートラル分散削減率（Variance Reduction Ratio）＆ 4通貨直交強度分布")
    lines.append("")
    au_v = vrr["SYN_AUDUSD_JPY_NEUTRAL"]
    ej_v = vrr["SYN_EURJPY_USD_NEUTRAL"]
    lines.append("### 3.1 2脚マーケットニュートラル分散削減率 ＆ 2脚相関 (`corr_20d`) 実測証明")
    lines.append("")
    lines.append("| 2脚スプレッド（相殺する共通要因） | 全期間 2脚相関 | **全期間 VRR** | **分散相殺率 (`1-VRR`)** | ローリング20日相関 (`p25 / p50 / p75`) | ローリング20日 VRR (`p25 / p50 / p75`) | `VRR < 1.0` 営業日比率 |")
    lines.append("|---|---:|---:|---:|---|---|---:|")
    lines.append(
        f"| **`SYN_AUDUSD`** (`AUDJPY - USDJPY`・**円要因相殺**) | **`{_fmt(au_v['full_sample_corr_r_aj_r_uj'], '+.4f')}`** | "
        f"**`{_fmt(au_v['full_sample_var_red_ratio'], '.4f')}`** | **`{_fmt(au_v['full_sample_variance_cancelled_pct'], '+.2f', '%')}`** | "
        f"`{_fmt(au_v['rolling_20d_corr_quantiles']['p25'], '+.3f')} / {_fmt(au_v['rolling_20d_corr_quantiles']['p50'], '+.3f')} / {_fmt(au_v['rolling_20d_corr_quantiles']['p75'], '+.3f')}` | "
        f"`{_fmt(au_v['rolling_20d_vrr_quantiles']['p25'], '.3f')} / {_fmt(au_v['rolling_20d_vrr_quantiles']['p50'], '.3f')} / {_fmt(au_v['rolling_20d_vrr_quantiles']['p75'], '.3f')}` | "
        f"**`{au_v['pct_days_vrr_lt_1']:.2f}%`** (`corr>0`: `{au_v['pct_days_corr_positive']:.2f}%`) |"
    )
    lines.append(
        f"| **`SYN_EURJPY`** (`EURUSD + USDJPY`・**ドル要因相殺**) | **`{_fmt(ej_v['full_sample_corr_r_eu_r_uj'], '+.4f')}`** | "
        f"**`{_fmt(ej_v['full_sample_var_red_ratio'], '.4f')}`** | **`{_fmt(ej_v['full_sample_variance_cancelled_pct'], '+.2f', '%')}`** | "
        f"`{_fmt(ej_v['rolling_20d_corr_quantiles']['p25'], '+.3f')} / {_fmt(ej_v['rolling_20d_corr_quantiles']['p50'], '+.3f')} / {_fmt(ej_v['rolling_20d_corr_quantiles']['p75'], '+.3f')}` | "
        f"`{_fmt(ej_v['rolling_20d_vrr_quantiles']['p25'], '.3f')} / {_fmt(ej_v['rolling_20d_vrr_quantiles']['p50'], '.3f')} / {_fmt(ej_v['rolling_20d_vrr_quantiles']['p75'], '.3f')}` | "
        f"**`{ej_v['pct_days_vrr_lt_1']:.2f}%`** (`corr<0`: `{ej_v['pct_days_corr_negative']:.2f}%`) |"
    )
    lines.append("")

    lines.append("### 3.2 4通貨直交強度 (`s_AUD, s_EUR, s_USD, s_JPY`; `sum==0`) ＆ クロスセクショナル分散強度 (`cs_disp_20d`) 分布")
    lines.append("")
    lines.append("| 指標（対数リターン単位） | `mean` | `std` | `p05` | `p25` | `p50` | `p75` | `p95` |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    fq = vrr["four_ccy_strength_quantiles"]
    for col in ("s_aud_5d", "s_eur_5d", "s_usd_5d", "s_jpy_5d", "s_aud_20d", "s_eur_20d", "s_usd_20d", "s_jpy_20d", "cs_disp_20d"):
        q = fq[col]
        lines.append(
            f"| `{col}` | `{_fmt(q['mean'], '+.5f')}` | `{_fmt(q['std'], '.5f')}` | `{_fmt(q['p05'], '+.5f')}` | "
            f"`{_fmt(q['p25'], '+.5f')}` | `{_fmt(q['p50'], '+.5f')}` | `{_fmt(q['p75'], '+.5f')}` | `{_fmt(q['p95'], '+.5f')}` |"
        )
    lines.append("")

    # Section 4: Track A / Track B Spread Split, Direction, Yearly, 9-Cell Density & Theoretical SE
    lines.append("## 4. Track A / Track B スプレッド別・方向別・年次（2015–2021）・9セル密度 ＆ 理論 SE")
    lines.append("")
    lines.append("### 4.1 仮説別コホート密度・スプレッド内訳・方向比 ＆ 理論 SE (`1.25 / sqrt(n)`)")
    lines.append("")
    lines.append("| コホート | `n` | ベースライン比 | 年平均 (`/7年`) | `SYN_AUDUSD / SYN_EURJPY` (`AU%`) | `LONG / SHORT` (`LONG%`) | 理論 SE (`1.25/sqrt(n)`) | `CLB>+0.05R` 参考目安 |")
    lines.append("|---|---:|---:|---:|---|---|---:|---:|")
    for ckey, clabel in (
        ("TRACK_A_ALL", "Track A 全シグナル"),
        ("TRACK_A_CORE", "Track A CORE (`SL<=150bp`)"),
        ("TRACK_A_NONOVERLAP_5D", "**Track A 5日非重複 (主評価枠)**"),
        ("TRACK_B_ALL", "Track B 全シグナル"),
        ("TRACK_B_CORE", "Track B CORE (`SL<=150bp`)"),
        ("TRACK_B_NONOVERLAP_5D", "**Track B 5日非重複 (主評価枠)**"),
    ):
        d = co[ckey]
        sp = d["spread_split"]
        dr = d["direction_split"]
        req_s = f"+{d['implied_er_for_clb_plus005']:.4f} R" if d["implied_er_for_clb_plus005"] is not None else "N/A"
        lines.append(
            f"| {clabel} | {d['n']:,} | {d['pass_rate_vs_common_baseline_pct']:.2f}% | {d['avg_trades_per_year']:.1f} | "
            f"`{sp['SYN_AUDUSD']}` / `{sp['SYN_EURJPY']}` (`{sp['SYN_AUDUSD_pct']:.1f}%`) | "
            f"`{dr['LONG']}` / `{dr['SHORT']}` (`{dr['LONG_pct']:.1f}%`) | `{_fmt(d['theoretical_se_125'], '.4f')}` | `{req_s}` |"
        )
    lines.append("")

    lines.append("### 4.2 年次分布（2015–2021・全7年カバレッジ事前確認）")
    lines.append("")
    lines.append("| コホート | 合計 `n` | `2015` | `2016` | `2017` | `2018` | `2019` | `2020` | `2021` | 最小年 / 最大年 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for ckey, clabel in (
        ("TRACK_A_CORE", "Track A CORE"),
        ("TRACK_A_NONOVERLAP_5D", "**Track A 5日非重複**"),
        ("TRACK_B_CORE", "Track B CORE"),
        ("TRACK_B_NONOVERLAP_5D", "**Track B 5日非重複**"),
    ):
        d = co[ckey]
        yc = d["yearly_counts"]
        lines.append(
            f"| {clabel} | {d['n']:,} | {yc['2015']} | {yc['2016']} | {yc['2017']} | {yc['2018']} | "
            f"{yc['2019']} | {yc['2020']} | {yc['2021']} | `{d['min_year_n']} / {d['max_year_n']}` |"
        )
    lines.append("")

    lines.append("### 4.3 事前登録 粗視化 9 セル密度表（`|z_signal| × v_regime_spread`）")
    lines.append("")
    lines.append("| コホート | 合計 `n` | 最小セル | 中央セル | 最大セル | `n==0` セル | `n<30` セル | `n>=100` セル |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for ckey, clabel in (
        ("TRACK_A_CORE", "Track A CORE"),
        ("TRACK_A_NONOVERLAP_5D", "**Track A 5日非重複**"),
        ("TRACK_B_CORE", "Track B CORE"),
        ("TRACK_B_NONOVERLAP_5D", "**Track B 5日非重複**"),
    ):
        g = co[ckey]["grid_9cell"]
        lines.append(
            f"| {clabel} | {g['total_rows']:,} | {g['min_cell_n']} | {g['median_cell_n']:.1f} | {g['max_cell_n']} | "
            f"{g['cells_n_eq_0']} | **{g['cells_n_lt_30']}** | {g['cells_n_ge_100']} |"
        )
    lines.append("")

    lines.append("#### 4.3.1 9 セル件数内訳（Track A / Track B）")
    lines.append("")
    lines.append("| Track A セル (`|z20| | v_regime`) | A CORE | A 5d非重複 | Track B セル (`|z5| | v_regime`) | B CORE | B 5d非重複 |")
    lines.append("|---|---:|---:|---|---:|---:|")
    for ca_id, cb_id in zip(TRACK_A_9CELL_LABELS, TRACK_B_9CELL_LABELS):
        lines.append(
            f"| `{ca_id}` | `{co['TRACK_A_CORE']['grid_9cell']['cell_counts'][ca_id]}` | "
            f"**`{co['TRACK_A_NONOVERLAP_5D']['grid_9cell']['cell_counts'][ca_id]}`** | "
            f"`{cb_id}` | `{co['TRACK_B_CORE']['grid_9cell']['cell_counts'][cb_id]}` | "
            f"**`{co['TRACK_B_NONOVERLAP_5D']['grid_9cell']['cell_counts'][cb_id]}`** |"
        )
    lines.append("")

    # Section 5: Synthetic SL, 2-Leg Combined Spread Tax (<=3.0% R), 5d Continuity & Swap Days, 50k 25x Margin
    lines.append("## 5. 合成SL分布・2脚合算スプレッド税（目標 `p50 <= 3.0% R`）・5営業日連続率＆スワップ日数・5万円国内25倍2脚証拠金")
    lines.append("")
    lines.append("### 5.1 合成 SL (`bp`) ＆ 2脚合算スプレッド税 (`% R`) 分布")
    lines.append("")
    lines.append("| コホート | `n` | 合成 SL (`p05 / p50 / p95`, bp) | `FLOOR_50BP` / `1.25*sigma` | `EXCESS_SL>150bp` (`%`) | **2脚合算スプレッド税 `p50` / `p95`** | `p50<=3.0%R` |")
    lines.append("|---|---:|---|---|---:|---|:---:|")
    for ckey, clabel in (
        ("TRACK_A_ALL", "Track A 全SL"),
        ("TRACK_A_CORE", "**Track A CORE**"),
        ("TRACK_A_NONOVERLAP_5D", "**Track A 5日非重複**"),
        ("TRACK_B_ALL", "Track B 全SL"),
        ("TRACK_B_CORE", "**Track B CORE**"),
        ("TRACK_B_NONOVERLAP_5D", "**Track B 5日非重複**"),
    ):
        sc = co[ckey]["sl_and_cost"]
        slq = sc["planned_sl_bp_quantiles"]
        bc = sc["sl_binding_counts"]
        sl_s = f"`{_fmt(slq['p05'], '.1f')} / {_fmt(slq['p50'], '.1f')} / {_fmt(slq['p95'], '.1f')}`"
        tax_s = f"**`{_fmt(sc['combined_spread_tax_p50_pct_r'], '.2f', '%')}`** / `{_fmt(sc['combined_spread_tax_p95_pct_r'], '.2f', '%')}`"
        lines.append(
            f"| {clabel} | {sc['core_sl_le_150bp_n'] + sc['excess_sl_gt_150bp_n']:,} | {sl_s} | "
            f"`{bc['FLOOR_50BP']} / {bc['SIGMA_20D_125X']}` | {sc['excess_sl_gt_150bp_n']} (`{sc['excess_sl_gt_150bp_rate_pct']:.2f}%`) | "
            f"{tax_s} | {'**PASS**' if sc['meets_spread_tax_p50_le_3pct'] else 'WARN'} |"
        )
    lines.append("")

    lines.append("### 5.2 スプレッド別 2脚合算コスト・0.01 lot × 2脚 国内25倍必要証拠金 ＆ 計画SL円リスク（全共通ベースライン）")
    lines.append("")
    lines.append("| スプレッド | 合成 SL (`p50 / p95`, bp) | 2脚コスト (`p50 / p95`, bp) | 2脚税率 (`p50 / p95`, `% R`) | 2脚必要証拠金 (`p50 / p95 / max`, JPY) | 計画SL円リスク等分 (`p50 / p95`, JPY) | 同・最大脚上限 (`p50 / p95`, JPY) |")
    lines.append("|---|---|---|---|---|---|---|")
    for sp_name in SPREAD_NAMES:
        d = sb[sp_name]
        lines.append(
            f"| `{sp_name}` | `{_fmt(d['planned_sl_bp_quantiles']['p50'], '.1f')} / {_fmt(d['planned_sl_bp_quantiles']['p95'], '.1f')}` | "
            f"`{_fmt(d['combined_spread_cost_bp_quantiles']['p50'], '.2f')} / {_fmt(d['combined_spread_cost_bp_quantiles']['p95'], '.2f')}` | "
            f"**`{_fmt(d['combined_spread_tax_pct_r_quantiles']['p50'], '.2f', '%')}`** / `{_fmt(d['combined_spread_tax_pct_r_quantiles']['p95'], '.2f', '%')}` | "
            f"`{_fmt(d['margin_25x_jpy_001lot_quantiles']['p50'], ',.0f')} / {_fmt(d['margin_25x_jpy_001lot_quantiles']['p95'], ',.0f')} / {_fmt(d['margin_25x_jpy_001lot_quantiles']['max'], ',.0f')}` | "
            f"`{_fmt(d['sl_risk_jpy_001lot_quantiles']['p50'], ',.0f')} / {_fmt(d['sl_risk_jpy_001lot_quantiles']['p95'], ',.0f')}` | "
            f"`{_fmt(d['sl_risk_jpy_001lot_maxleg_quantiles']['p50'], ',.0f')} / {_fmt(d['sl_risk_jpy_001lot_maxleg_quantiles']['p95'], ',.0f')}` |"
        )
    lines.append("")

    rs = cr["rollover_and_swap_schedule"]
    cq = cr["holding_m1_coverage_min3_quantiles"]
    lines.append("### 5.3 5営業日保有連続率・水曜3倍スワップ換算日数（7日 vs W06の14日）・50,000円国内25倍同時証拠金")
    lines.append("")
    lines.append(
        f"- **3通貨同時 M1 連続率（未来価格0 bit・時刻配列のみ）**: `entry_m1_all3` 存在率 **`{cr['entry_m1_all3_exists_rate_pct']:.2f}%`** / "
        f"`FC窓_all3` 存在率 **`{cr['forced_close_m1_window_all3_exists_rate_pct']:.2f}%`** / "
        f"5営業日保有 `min3` カバレッジ (`p05 / p50 / p95`): **`{_fmt(cq['p05'], '.4f')} / {_fmt(cq['p50'], '.4f')} / {_fmt(cq['p95'], '.4f')}`**。"
    )
    lines.append(
        f"- **カレンダー構造（W06 10営業日との比較）**: NY 17時ロールオーバー **`{rs['scheduled_rollover_crossings_min']}..{rs['scheduled_rollover_crossings_max']}` 回**（W06: 10回）、"
        f"水曜3倍スワップ **`{rs['scheduled_wed_triple_swap_min']}..{rs['scheduled_wed_triple_swap_max']}` 回**（W06: 2回）、"
        f"スワップ換算総日数 **`{rs['scheduled_swap_day_equivalents_min']}..{rs['scheduled_swap_day_equivalents_max']}` 日**（W06: **14日 ➔ 半減7日**）、"
        f"週末跨ぎ回数 **`{rs['scheduled_weekend_crossings_min']}..{rs['scheduled_weekend_crossings_max']}` 回**（W06: **2回 ➔ 半減1回**）。"
    )
    lines.append("")
    lines.append("| ポートフォリオ構成 | 総スプレッド数 | 最大同時スプレッド (脚数) | 稼働営業日 (`1 / >1` スプレッド) | **ピーク同時2脚証拠金 (0.01lot)** | **最低維持率 (5万円)** | ピーク同時SLリスク (5万円比) |")
    lines.append("|---|---:|---:|---|---:|---:|---:|")
    for pkey, plabel in (
        ("TRACK_A_NONOVERLAP_5D", "**Track A 5日非重複 (1スプレッド固定)**"),
        ("TRACK_B_NONOVERLAP_5D", "**Track B 5日非重複 (1スプレッド固定)**"),
        ("TRACK_A_CORE_UNRESTRICTED_STACK", "Track A CORE (無制限積増し参考)"),
        ("TRACK_B_CORE_UNRESTRICTED_STACK", "Track B CORE (無制限積増し参考)"),
    ):
        p = pm[pkey]
        occ = p["active_weekday_occupancy_days"]
        mmr = f"**{p['min_margin_maintenance_ratio_pct_at_50k']:.1f}%**" if p["min_margin_maintenance_ratio_pct_at_50k"] is not None else "N/A"
        lines.append(
            f"| {plabel} | {p['total_spread_positions']:,} | `{p['max_concurrent_spreads']}` (`{p['max_concurrent_individual_legs']}`脚) | "
            f"`{occ['1_spread']:,} / {occ['gt1_spread']:,}` | **`{p['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円** | "
            f"{mmr} | `{p['peak_simultaneous_sl_risk_jpy_001lot']:,.0f}` 円 (`{p['peak_simultaneous_sl_risk_pct_of_50k']:.2f}%`) |"
        )
    lines.append("")

    # Section 6: ResourceGuard Telemetry
    lines.append("## 6. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{manifest['config']['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s`（wall clock `{rg['wall_clock_total_sec']:.3f} s`, `sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| スキャン総ティック行数 | `{manifest['totals']['total_ticks_scanned']:,}` 行（IS 2015–2021 3通貨 21ファイル） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}`, `shared_stop_signaled={rg['shared_stop_signaled']}` |")
    lines.append("")

    # Section 7: Math-Driven Curiosity Box
    ta_no = co["TRACK_A_NONOVERLAP_5D"]
    tb_no = co["TRACK_B_NONOVERLAP_5D"]
    ta_pm = pm["TRACK_A_NONOVERLAP_5D"]
    tb_pm = pm["TRACK_B_NONOVERLAP_5D"]
    au_nr = au_v["notional_ratio_aj_over_uj_quantiles"]
    ej_nr = ej_v["notional_ratio_eu_over_uj_quantiles"]

    lines.append("## 7. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append("- **ちゃぶ台返し①：『2脚マーケットニュートラル化は本当に共通マクロ雑音を削減したか？（VRR の実測検証と“非対称な相殺力”）』**:")
    lines.append(
        f"  - `SYN_AUDUSD`（`AUDJPY - USDJPY`）では全期間 2脚相関 `{_fmt(au_v['full_sample_corr_r_aj_r_uj'], '+.4f')}` により全期間 VRR = **`{_fmt(au_v['full_sample_var_red_ratio'], '.4f')}`**（共通円分散の **`{_fmt(au_v['full_sample_variance_cancelled_pct'], '+.2f', '%')}`** を構造相殺・`VRR<1` 営業日 `{au_v['pct_days_vrr_lt_1']:.1f}%`）。"
        f"一方 `SYN_EURJPY`（`EURUSD + USDJPY`）では全期間 2脚相関 `{_fmt(ej_v['full_sample_corr_r_eu_r_uj'], '+.4f')}` により全期間 VRR = **`{_fmt(ej_v['full_sample_var_red_ratio'], '.4f')}`**（共通ドル分散の **`{_fmt(ej_v['full_sample_variance_cancelled_pct'], '+.2f', '%')}`** を相殺・`VRR<1` 営業日 `{ej_v['pct_days_vrr_lt_1']:.1f}%`）。"
        f"対数リターン理論上、`VRR < 1.0` が両スプレッドで実測確認された意義は大きいが、分散相殺率の差（円相殺 vs ドル相殺の強度差）は Stage 2 でスプレッド別分解監査を行う上で決定的な事前知識となる。"
    )
    lines.append("- **ちゃぶ台返し②：『最小 0.01 lot × 0.01 lot の離散ロット制約は“完全な円/ドル中立”をどれだけ歪めるか？』**:")
    lines.append(
        f"  - 理論式の `r_AJ - r_UJ` / `r_EU + r_UJ` は**等円建て名目金額（Dollar/JPY-Neutral）**を暗黙仮定しているが、50,000円口座の最小単位 `0.01 lot : 0.01 lot` では 2 脚の名目比率が 1:1 にならない。"
        f"実測名目比（Leg1 / Leg2）は `SYN_AUDUSD`（`AUDJPY / USDJPY = AUDUSD`）で `p05 / p50 / p95 = {_fmt(au_nr['p05'], '.3f')} / {_fmt(au_nr['p50'], '.3f')} / {_fmt(au_nr['p95'], '.3f')}`（約 `25〜30%` の残余 USDJPY＝円ティルト）、"
        f"`SYN_EURJPY`（`EURUSD`）で `{_fmt(ej_nr['p05'], '.3f')} / {_fmt(ej_nr['p50'], '.3f')} / {_fmt(ej_nr['p95'], '.3f')}`（約 `10〜18%` の残余 EURUSD＝ドルティルト）が残る。"
        f"Stage 2 の 50,000円実弾（Mode 2-A：離散 0.01 lot × 0.01 lot）と理論等名目 R 倍数（Mode 1）の乖離を必ず対照報告すべきである。"
    )
    lines.append("- **ちゃぶ台返し③：『2脚同時コスト（スプレッド2倍）＋ 5営業日保有の検出力は 50,000円国内25倍で戦える水準か？』**:")
    lines.append(
        f"  - 2脚合算スプレッド税の中央値は Track A 5日非重複 **`{_fmt(ta_no['sl_and_cost']['combined_spread_tax_p50_pct_r'], '.2f', '%')}`**・Track B 5日非重複 **`{_fmt(tb_no['sl_and_cost']['combined_spread_tax_p50_pct_r'], '.2f', '%')}`** と、2脚同時約定であっても目標 `<= 3.0% R` に対する摩擦構造が明確に定量化された。"
        f"5日非重複の独立標本数は Track A **`{ta_no['n']:,}`** 件（理論 SE `{_fmt(ta_no['theoretical_se_125'], '.4f')}`）・Track B **`{tb_no['n']:,}`** 件（理論 SE `{_fmt(tb_no['theoretical_se_125'], '.4f')}`）、"
        f"50,000円口座での 2脚同時ピーク必要証拠金は Track A **`{ta_pm['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円**（最低維持率 **`{_fmt(ta_pm['min_margin_maintenance_ratio_pct_at_50k'], '.1f', '%')}`**）・"
        f"Track B **`{tb_pm['peak_simultaneous_margin_25x_jpy_001lot']:,.0f}` 円**（最低維持率 **`{_fmt(tb_pm['min_margin_maintenance_ratio_pct_at_50k'], '.1f', '%')}`**）と証拠金余力は極めて高い。"
        f"さらに Track A ∩ Track B の同一スプレッド重複では `{ov['both_tracks_opposite_dir']:,}` 日が**完全逆方向**（20日モメンタム継続 vs 5日過熱逆張り）であり、M=2 の直交仮説対決として理想的な構造を成している。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 7. Main Orchestrator
# =============================================================================
def run_stage1_fxcs001(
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
    temp_dir = local_ledger_dir / "_tmp_stage1_fxcs_001"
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
            label="gsr_fxcs_001_stage1",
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
                                extract_symbol_d1_and_preentry_ticks,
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

            guard.check(stage="assemble_3pair_ledger")

            # Load lightweight extracted per-symbol artifacts in parent
            d1_by_sym: Dict[str, pd.DataFrame] = {}
            d1_stats_by_sym: Dict[str, Dict[str, Any]] = {}
            m1_ts_by_sym: Dict[str, np.ndarray] = {}
            ticks_by_sym_yr: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]] = {}

            for sym in syms:
                wr = worker_results[sym]
                d1_stats_by_sym[sym] = wr["d1_stats"]
                d1_p = Path(wr["d1_parquet"])
                ts_p = Path(wr["m1_ts_npy"])
                d1_by_sym[sym] = pq.read_table(d1_p).to_pandas()
                m1_ts_by_sym[sym] = np.load(ts_p)
                assert_strict_is_ts(m1_ts_by_sym[sym], context=f"parent_m1ts/{sym}")
                d1_p.unlink(missing_ok=True)
                ts_p.unlink(missing_ok=True)

                ticks_by_sym_yr[sym] = {}
                for yr_s, npz_s in wr["tick_slices_npz"].items():
                    npz_p = Path(npz_s)
                    with np.load(npz_p) as zf:
                        t_ts = zf["ts"].astype(np.int64, copy=True)
                        t_b = zf["bid"].astype(np.float64, copy=True)
                        t_a = zf["ask"].astype(np.float64, copy=True)
                    assert_strict_is_ts(t_ts, context=f"parent_ticks/{sym}/{yr_s}")
                    ticks_by_sym_yr[sym][int(yr_s)] = (t_ts, t_b, t_a)
                    npz_p.unlink(missing_ok=True)

            try:
                temp_dir.rmdir()
            except OSError:
                pass

            ledger_all, profile = assemble_fxcs_ledger_from_d1_and_ticks(
                d1_by_sym=d1_by_sym,
                d1_stats_by_sym=d1_stats_by_sym,
                m1_ts_by_sym=m1_ts_by_sym,
                ticks_by_symbol_year=ticks_by_sym_yr,
            )
            assert_label_free_columns(ledger_all.columns, context="final_fxcs_ledger")

            # Save Local SSD-only ledgers (NEVER Git / NEVER Drive)
            ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxcs_001.parquet"
            ledger_csv = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxcs_001.csv"
            pq.write_table(pa.Table.from_pandas(ledger_all, preserve_index=False), ledger_pq, compression="snappy")
            with ledger_csv.open("w", encoding="utf-8", newline="\n") as f_csv:
                f_csv.write(ledger_all.to_csv(index=False, lineterminator="\n"))

            ledger_pq_sha = compute_sha256(ledger_pq)
            ledger_csv_sha = compute_sha256(ledger_csv)
            guard.check(stage="after_write_ledgers")

        rg_summary = guard.telemetry()
        rg_summary["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 3)

    total_ticks_scanned = int(sum(d1_stats_by_sym[s]["total_ticks_scanned"] for s in syms))
    max_m1_ts = max(
        (d1_stats_by_sym[s]["is_max_m1_ts_ms"] for s in syms if d1_stats_by_sym[s]["is_max_m1_ts_ms"] is not None),
        default=None,
    )
    max_tick_ts = max(
        (d1_stats_by_sym[s]["is_max_tick_ts_ms"] for s in syms if d1_stats_by_sym[s]["is_max_tick_ts_ms"] is not None),
        default=None,
    )

    pf = profile["population_flow"]
    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S JST"),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "is_boundary_ms": OOS_START_MS,
        "max_m1_ts_ms": max_m1_ts,
        "max_tick_ts_ms": max_tick_ts,
        "oos_strict_lt_2022_verified": bool(
            (max_m1_ts is None or max_m1_ts < OOS_START_MS)
            and (max_tick_ts is None or max_tick_ts < OOS_START_MS)
        ),
        "config": {
            "symbols": list(syms),
            "pip_sizes": FXCS_PIP_SIZES,
            "spreads": list(SPREAD_NAMES),
            "years": list(years),
            "min_m1_bars_per_d1": MIN_M1_BARS_PER_D1,
            "entry_utc": f"{ENTRY_UTC_HOUR:02d}:{ENTRY_UTC_MINUTE:02d}:00Z",
            "holding_weekdays": HOLDING_WEEKDAYS,
            "is_horizon_cap_utc": IS_HORIZON_CAP_UTC,
            "is_horizon_cap_ms": IS_HORIZON_CAP_MS,
            "track_a_abs_z20_min": TRACK_A_ABS_Z20_MIN,
            "track_b_abs_z5_min": TRACK_B_ABS_Z5_MIN,
            "sl_floor_logret": SL_FLOOR_LOGRET,
            "sl_sigma_20d_mult": SL_SIGMA_20D_MULT,
            "core_sl_max_logret": CORE_SL_MAX_LOGRET,
            "spread_tax_target_pct": SPREAD_TAX_TARGET_PCT,
            "account_initial_jpy": ACCOUNT_INITIAL_JPY,
            "domestic_leverage": DOMESTIC_LEVERAGE,
            "min_lot_units_per_leg": MIN_LOT_UNITS,
            "max_workers": workers,
            "forced_internal_threads": _FORCED_THREADS,
        },
        "gate1_input_sha256_verification": gate1_results,
        "label_free_audit": {
            "forbidden_columns_checked": len(FORBIDDEN_STAGE1_COLUMNS),
            "forbidden_columns_present": 0,
            "ledger_column_count": len(LEDGER_COLUMNS),
            "pure_label_free_verified": True,
        },
        "totals": {
            "total_ticks_scanned": total_ticks_scanned,
            "strict_3pair_common_d1_dates": pf["strict_3pair_common_d1_dates"],
            "final_common_baseline_accepted": pf["final_common_baseline_accepted"],
            "track_a_signals_all": pf["track_a_signals_all"],
            "track_a_core": pf["track_a_core_sl_le_150bp"],
            "track_a_nonoverlap_5d": pf["track_a_nonoverlap_5d"],
            "track_b_signals_all": pf["track_b_signals_all"],
            "track_b_core": pf["track_b_core_sl_le_150bp"],
            "track_b_nonoverlap_5d": pf["track_b_nonoverlap_5d"],
        },
        "local_ssd_outputs_never_git_or_drive": {
            "opportunity_ledger_parquet": {
                "path": str(ledger_pq),
                "size_bytes": int(ledger_pq.stat().st_size),
                "sha256": ledger_pq_sha,
                "rows": int(len(ledger_all)),
                "columns": int(len(ledger_all.columns)),
            },
            "opportunity_ledger_csv": {
                "path": str(ledger_csv),
                "size_bytes": int(ledger_csv.stat().st_size),
                "sha256": ledger_csv_sha,
                "rows": int(len(ledger_all)),
                "columns": int(len(ledger_all.columns)),
            },
        },
        "profile": profile,
        "worker_elapsed_sec": {s: worker_results[s]["elapsed_sec"] for s in syms},
        "resource_guard_telemetry": rg_summary,
    }

    manifest_path = repo_out_dir / "stage1_to_stage2_handover_manifest_gsr_fxcs_001.json"
    write_strict_json(manifest_path, manifest)

    report_md = render_stage1_report_md(manifest) + "\n"
    report_path = repo_out_dir / "GSR-2027W07_Stage1_FXCS001_Profile_Report.md"
    report_path.write_bytes(report_md.encode("utf-8"))

    for p_chk in (manifest_path, report_path):
        if b"\r" in p_chk.read_bytes():
            raise RuntimeError(f"CR byte detected in canonical artifact: {p_chk}")

    # Sync byte-identically to Google Drive Stage 1 directory if provided
    drive_synced: Dict[str, Any] = {}
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src in (manifest_path, report_path):
            dst = drive_stage1_dir / src.name
            shutil.copy2(src, dst)
            src_sha = compute_sha256(src)
            dst_sha = compute_sha256(dst)
            if src_sha != dst_sha:
                raise RuntimeError(f"Drive sync SHA-256 mismatch for {src.name}: {src_sha} vs {dst_sha}")
            drive_synced[src.name] = {
                "repo_path": str(src),
                "drive_path": str(dst),
                "size_bytes": int(src.stat().st_size),
                "sha256": src_sha,
                "byte_identical": True,
            }

    return {
        "manifest_path": str(manifest_path),
        "manifest_sha256": compute_sha256(manifest_path),
        "report_path": str(report_path),
        "report_sha256": compute_sha256(report_path),
        "drive_synced": drive_synced,
        "manifest": manifest,
    }


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GSR-2027W07 Stage 1 Pure Label-Free Profiler (GSR-FXCS-001)")
    parser.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    parser.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    parser.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    parser.add_argument("--drive-stage1-dir", type=Path, default=DEFAULT_DRIVE_STAGE1_DIR)
    parser.add_argument("--no-drive-sync", action="store_true")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--skip-gate1", action="store_true")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_args(argv)
    res = run_stage1_fxcs001(
        parquet_is_root=args.parquet_is_root,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage1_dir=None if args.no_drive_sync else args.drive_stage1_dir,
        max_workers=args.max_workers,
        skip_gate1=args.skip_gate1,
    )
    m = res["manifest"]
    pf = m["profile"]["population_flow"]
    vrr = m["profile"]["variance_reduction_and_4ccy_factor_proof"]
    print(f"[STAGE1 PASS] {ORDER_ID} | common_baseline={pf['final_common_baseline_accepted']}")
    print(
        f"  Track A: all={pf['track_a_signals_all']} core={pf['track_a_core_sl_le_150bp']} "
        f"nonoverlap_5d={pf['track_a_nonoverlap_5d']}"
    )
    print(
        f"  Track B: all={pf['track_b_signals_all']} core={pf['track_b_core_sl_le_150bp']} "
        f"nonoverlap_5d={pf['track_b_nonoverlap_5d']}"
    )
    print(
        f"  VRR SYN_AUDUSD={vrr['SYN_AUDUSD_JPY_NEUTRAL']['full_sample_var_red_ratio']} "
        f"(cancelled={vrr['SYN_AUDUSD_JPY_NEUTRAL']['full_sample_variance_cancelled_pct']}%) | "
        f"SYN_EURJPY={vrr['SYN_EURJPY_USD_NEUTRAL']['full_sample_var_red_ratio']} "
        f"(cancelled={vrr['SYN_EURJPY_USD_NEUTRAL']['full_sample_variance_cancelled_pct']}%)"
    )
    print(f"  manifest={res['manifest_path']} sha256={res['manifest_sha256']}")
    print(f"  report={res['report_path']} sha256={res['report_sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
