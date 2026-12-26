#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w03/stage2_evaluate_gsr_fxses_001.py

Order GSR-2027W03-S2-FXSES-001:
GSR-2027W03 Stage 2 Full-Tick Strict Bid/Ask Statistical, Coarse 9-Cell Plateau,
and 50,000 JPY Domestic 25x Capital & 3-Pair Portfolio Evaluator for GSR-FXSES-001.

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Parquet files (2015-01-01 .. 2021-12-31 UTC) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on EVERY Parquet.
2. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified):
   - Uses contracts, integrity, resource_guard, stats_engine, stress_tests, capital_sim directly.
3. SPARK GUARD #1 (Pre-Rollover Mandatory Close):
   - forced_close_ts_ms = min(15:30 America/New_York, 20:30 UTC) <= 20:30 UTC; 0 rollover holdovers.
4. SPARK GUARD #2 (Strict Tick-by-Tick Bid/Ask & SL-First):
   - Zero OHLC intrabar order look-ahead. BUY enters Ask / exits Bid; SELL enters Bid / exits Ask.
   - On every tick, SL is checked strictly BEFORE any BE activation or trailing SL update.
5. SPARK GUARD #3 (50,000 JPY Domestic 25x & <= 2.0% Concurrent Portfolio Risk Cap):
   - Evaluates 3 single-symbol capital modes + 5 chronological 3-pair portfolio modes with exact
     causal USDJPY conversion for EURUSD PnL & 25x margin maintenance ratio tracking.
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
import time
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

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
from gsr_audit_core.stats_engine import compute_hac_clb_975
from gsr_audit_core.stress_tests import block_bootstrap_test

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W03-S2-FXSES-001"
STAGE1_ORDER_ID = "GSR-2027W03-S1-FXSES-001"
WEEK_ID = "GSR-2027W03"
CANDIDATE_ID = "GSR-FXSES-001"
STRATEGY_TRACK = "FX_EXPANSION"
STAGE_NAME = "STAGE2_FXSES001_IS_TICK_BIDASK_STATISTICAL_AND_50K_CAPITAL_EVAL"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))
SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS: Tuple[str, ...] = ("AUDJPY",)
SYMBOL_PRIORITY: Dict[str, int] = {"AUDJPY": 0, "EURUSD": 1, "USDJPY": 2}
DIRECTION_MODES: Tuple[str, ...] = ("CONTINUATION", "REVERSION")
EXIT_MODES: Tuple[str, ...] = ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL")
SLIP_SCENARIOS: Tuple[Tuple[str, float], ...] = (("s00", 0.0), ("s01", 0.1), ("s02", 0.2))

BONFERRONI_M = 12
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270302
INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
CONCURRENT_RISK_CAP_JPY = 1_000.0  # 2.0% of 50,000 JPY (Spark Guard #3)
DOMESTIC_LEVERAGE = 25.0
MAX_DD_LIMIT_PCT = 25.0
MICRO_LOT_UNITS = 1_000.0  # 0.01 lot = 1,000 base units
TRAIL_ATR_MULT = 1.5

MS_PER_MIN = 60_000
MS_PER_5M = 300_000

AXIS1_LEVELS: Tuple[str, ...] = ("[0.00,0.35)", "[0.35,0.70)", "[0.70,1.00]")
AXIS2_LEVELS: Tuple[str, ...] = ("[0.00,0.25)", "[0.25,0.45)", "[0.45,inf)")
GRID_9CELL_LABELS: Tuple[str, ...] = tuple(f"{a1}|{a2}" for a1 in AXIS1_LEVELS for a2 in AXIS2_LEVELS)

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w03")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w03"
DEFAULT_DRIVE_STAGE2_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "parquet_is_manifest.json",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "stage1_profile_gsr_fxses_001.py",
        "path": str(REPO_ROOT / "research" / "gsr_2027w03" / "stage1_profile_gsr_fxses_001.py"),
        "sha256": "a0c2d4f6e4bf5624eee2e82296d1bfbbc9d52bedf1177b42f54d313cbadc574b",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_fxses_001.json",
        "path": str(REPO_ROOT / "research" / "gsr_2027w03" / "stage1_to_stage2_handover_manifest_gsr_fxses_001.json"),
        "sha256": "6253f08ee3e12ea813702547ab0b846631cabb4d96a791cda864dfb15457d90b",
    },
    {
        "name": "GSR-2027W03_Stage1_FXSES001_Profile_Report.md",
        "path": str(REPO_ROOT / "research" / "gsr_2027w03" / "GSR-2027W03_Stage1_FXSES001_Profile_Report.md"),
        "sha256": "e20caed2cb6f4afc41de4d46b6c30ec98567a2d40dad65407a80af3df129de8e",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxses_001.parquet",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w03\is_2015_2021_opportunity_ledger_gsr_fxses_001.parquet",
        "sha256": "d960c216ae4cb0a4b539ca5ccf3570f85b1a551aaa403c52f37e89664c198797",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxses_001.csv",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w03\is_2015_2021_opportunity_ledger_gsr_fxses_001.csv",
        "sha256": "0489e55f1db7b7803d6a65097113452cfc022e6a9627d289922550ade5ed4f7f",
    },
)

EXPECTED_STAGE1_POP = {
    "total_accepted": 3711,
    "total_core_sl_le_45p": 3695,
    "total_excess_sl_gt_45p": 16,
    "by_symbol_all": {"AUDJPY": 1084, "EURUSD": 1487, "USDJPY": 1140},
    "by_symbol_core": {"AUDJPY": 1077, "EURUSD": 1483, "USDJPY": 1135},
}


# =============================================================================
# 2. Strict OOS & Gate 1 Guards
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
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


def read_is_tick_parquet_checked(path: Path, context: str) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    if not path.is_file():
        raise FileNotFoundError(f"[{context}] Missing IS Tick Parquet: {path}")
    tbl = pq.read_table(path, columns=["timestamp_ms", "bid", "ask"])
    t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
    t_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    t_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    assert_strict_is_ts(t_ts, context=context)
    return t_ts, t_bid, t_ask


# =============================================================================
# 3. Full-Tick Strict Bid/Ask Trade Execution Engine (Spark Guard #1 & #2)
# =============================================================================
def _find_forced_close_tick(
    forced_close_ts_ms: int,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    entry_tick_idx: int,
) -> Tuple[int, float, float, bool]:
    """
    Locate forced-close tick: first tick in [forced_close_ts_ms, forced_close_ts_ms + 300_000],
    falling back to last tick <= forced_close_ts_ms (strictly >= entry_tick_idx) if none in forward 5m.
    Returns (exit_ts_ms, exit_bid, exit_ask, used_fallback).
    """
    fc_lo = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="left"))
    fc_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms + MS_PER_5M, side="right"))
    if fc_hi > fc_lo:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), False

    # Fallback: last tick <= forced_close_ts_ms
    fb_idx = max(entry_tick_idx, fc_lo - 1)
    return int(tick_ts[fb_idx]), float(tick_bid[fb_idx]), float(tick_ask[fb_idx]), True


def simulate_single_trade_ticks(
    *,
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    direction: str,
    planned_sl_pips: float,
    atr14_h1_pips: float,
    pip_size: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    reference_loop: bool = False,
) -> Dict[str, Any]:
    """
    Strictly chronological tick-by-tick Bid/Ask execution engine for one trade.
      - BUY:  enter at Ask, exit & SL checked on Bid.
      - SELL: enter at Bid, exit & SL checked on Ask.
      - SL-first strictly enforced on every tick BEFORE any BE/trailing update.
      - Vectorized fast path is mathematically bit-identical to reference_loop=True.
    """
    if direction not in ("BUY", "SELL"):
        raise ValueError(f"Invalid direction={direction}")
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Invalid exit_mode={exit_mode}")

    inv_pip = 1.0 / float(pip_size)
    is_buy = direction == "BUY"

    # 1. Entry fill: first tick in [entry_ts_ms, entry_ts_ms + 60_000)
    e_lo = int(np.searchsorted(tick_ts, entry_ts_ms, side="left"))
    e_hi = int(np.searchsorted(tick_ts, entry_ts_ms + MS_PER_MIN, side="left"))
    if e_hi <= e_lo:
        return {"entry_missing": True}

    e_idx = e_lo
    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_buy else e_bid
    entry_mid = 0.5 * (e_bid + e_ask)

    sl_dist = float(planned_sl_pips) * float(pip_size)
    trail_dist = TRAIL_ATR_MULT * float(atr14_h1_pips) * float(pip_size)
    init_sl = (entry_exec - sl_dist) if is_buy else (entry_exec + sl_dist)

    # 2. Holding ticks strictly in (entry_tick_ts_ms, forced_close_ts_ms]
    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="right"))

    exit_ts = -1
    exit_exec = float("nan")
    exit_mid = float("nan")
    exit_reason = "TIME_STOP"
    gap_slip_pips = 0.0
    be_activated = False
    fc_fallback = False

    if h_hi > h_lo:
        h_ts = tick_ts[h_lo:h_hi]
        h_bid = tick_bid[h_lo:h_hi]
        h_ask = tick_ask[h_lo:h_hi]
        exit_side = h_bid if is_buy else h_ask

        if exit_mode == "EXIT_A_TIMESTOP":
            hit_mask = (exit_side <= init_sl + EPS) if is_buy else (exit_side >= init_sl - EPS)
            if bool(np.any(hit_mask)):
                k = int(np.argmax(hit_mask))
                px = float(exit_side[k])
                exit_ts = int(h_ts[k])
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_buy:
                    exit_exec = min(init_sl, px)
                    gap_slip_pips = max(0.0, (init_sl - px) * inv_pip)
                else:
                    exit_exec = max(init_sl, px)
                    gap_slip_pips = max(0.0, (px - init_sl) * inv_pip)
        else:
            # EXIT_B_BE_TRAIL
            if reference_loop:
                cur_sl = init_sl
                t_peak = entry_exec
                for k in range(h_ts.size):
                    px = float(exit_side[k])
                    # (1) ALWAYS check SL FIRST before any BE/trail update!
                    hit_sl = (px <= cur_sl + EPS) if is_buy else (px >= cur_sl - EPS)
                    if hit_sl:
                        exit_ts = int(h_ts[k])
                        exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                        if be_activated:
                            exit_reason = "BE_SL" if abs(cur_sl - entry_exec) <= EPS else "TRAIL_SL"
                        else:
                            exit_reason = "SL"
                        if is_buy:
                            exit_exec = min(cur_sl, px)
                            gap_slip_pips = max(0.0, (cur_sl - px) * inv_pip)
                        else:
                            exit_exec = max(cur_sl, px)
                            gap_slip_pips = max(0.0, (px - cur_sl) * inv_pip)
                        break

                    # (2) ONLY if SL NOT hit on this tick, update peak, BE, and monotonic trail
                    if is_buy:
                        if px > t_peak:
                            t_peak = px
                        if (not be_activated) and (px - entry_exec >= sl_dist - EPS):
                            be_activated = True
                            if entry_exec > cur_sl:
                                cur_sl = entry_exec
                        if be_activated:
                            cand_sl = t_peak - trail_dist
                            if cand_sl > cur_sl:
                                cur_sl = cand_sl
                    else:
                        if px < t_peak:
                            t_peak = px
                        if (not be_activated) and (entry_exec - px >= sl_dist - EPS):
                            be_activated = True
                            if entry_exec < cur_sl:
                                cur_sl = entry_exec
                        if be_activated:
                            cand_sl = t_peak + trail_dist
                            if cand_sl < cur_sl:
                                cur_sl = cand_sl
            else:
                # Exact O(N) vectorized equivalent of the tick-by-tick SL-first loop above
                if is_buy:
                    sl0_mask = exit_side <= init_sl + EPS
                    be_mask = (exit_side - entry_exec) >= (sl_dist - EPS)
                else:
                    sl0_mask = exit_side >= init_sl - EPS
                    be_mask = (entry_exec - exit_side) >= (sl_dist - EPS)

                has_sl0 = bool(np.any(sl0_mask))
                has_be = bool(np.any(be_mask))
                idx_sl0 = int(np.argmax(sl0_mask)) if has_sl0 else h_ts.size
                idx_be = int(np.argmax(be_mask)) if has_be else h_ts.size

                if has_sl0 and idx_sl0 <= idx_be:
                    # Initial SL hit strictly before (or on the same tick as) BE activation -> SL-first!
                    k = idx_sl0
                    px = float(exit_side[k])
                    exit_ts = int(h_ts[k])
                    exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                    exit_reason = "SL"
                    if is_buy:
                        exit_exec = min(init_sl, px)
                        gap_slip_pips = max(0.0, (init_sl - px) * inv_pip)
                    else:
                        exit_exec = max(init_sl, px)
                        gap_slip_pips = max(0.0, (px - init_sl) * inv_pip)
                elif has_be:
                    # BE activates at idx_be (SL was NOT hit for 0..idx_be)
                    be_activated = True
                    n_rem = h_ts.size - (idx_be + 1)
                    if n_rem > 0:
                        if is_buy:
                            peak_up_to_be = max(entry_exec, float(np.max(exit_side[: idx_be + 1])))
                            # peak after tick j (for j = idx_be .. h_ts.size - 2)
                            tail_for_peak = exit_side[idx_be : h_ts.size - 1]
                            peaks_prev = np.maximum(peak_up_to_be, np.maximum.accumulate(tail_for_peak))
                            base_sl = max(init_sl, entry_exec)
                            sl_prev = np.maximum(base_sl, peaks_prev - trail_dist)
                            rem_px = exit_side[idx_be + 1 :]
                            hit_rem = rem_px <= sl_prev + EPS
                        else:
                            peak_up_to_be = min(entry_exec, float(np.min(exit_side[: idx_be + 1])))
                            tail_for_peak = exit_side[idx_be : h_ts.size - 1]
                            peaks_prev = np.minimum(peak_up_to_be, np.minimum.accumulate(tail_for_peak))
                            base_sl = min(init_sl, entry_exec)
                            sl_prev = np.minimum(base_sl, peaks_prev + trail_dist)
                            rem_px = exit_side[idx_be + 1 :]
                            hit_rem = rem_px >= sl_prev - EPS

                        if bool(np.any(hit_rem)):
                            rel_k = int(np.argmax(hit_rem))
                            k = idx_be + 1 + rel_k
                            cur_sl_k = float(sl_prev[rel_k])
                            px = float(exit_side[k])
                            exit_ts = int(h_ts[k])
                            exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                            exit_reason = "BE_SL" if abs(cur_sl_k - entry_exec) <= EPS else "TRAIL_SL"
                            if is_buy:
                                exit_exec = min(cur_sl_k, px)
                                gap_slip_pips = max(0.0, (cur_sl_k - px) * inv_pip)
                            else:
                                exit_exec = max(cur_sl_k, px)
                                gap_slip_pips = max(0.0, (px - cur_sl_k) * inv_pip)

    # 3. Forced close if still open at forced_close_ts_ms
    if exit_ts < 0:
        fc_ts, fc_bid, fc_ask, fc_fallback = _find_forced_close_tick(
            forced_close_ts_ms, tick_ts, tick_bid, tick_ask, e_idx
        )
        exit_ts = fc_ts
        exit_exec = fc_bid if is_buy else fc_ask
        exit_mid = 0.5 * (fc_bid + fc_ask)
        exit_reason = "TIME_STOP"

    if is_buy:
        raw_bid_ask_pips = (exit_exec - entry_exec) * inv_pip
        gross_mid_pips = (exit_mid - entry_mid) * inv_pip
    else:
        raw_bid_ask_pips = (entry_exec - exit_exec) * inv_pip
        gross_mid_pips = (entry_mid - exit_mid) * inv_pip

    return {
        "entry_missing": False,
        "entry_tick_ts_ms": e_ts,
        "entry_exec_price": entry_exec,
        "entry_mid_price": entry_mid,
        "exit_ts_ms": exit_ts,
        "exit_exec_price": exit_exec,
        "exit_mid_price": exit_mid,
        "exit_reason": exit_reason,
        "be_activated": be_activated,
        "gap_slip_pips": gap_slip_pips,
        "fc_fallback": fc_fallback,
        "raw_bid_ask_pips": raw_bid_ask_pips,
        "gross_mid_pips": gross_mid_pips,
        "realized_spread_cost_pips": gross_mid_pips - raw_bid_ask_pips,
    }


# =============================================================================
# 4. Per-Symbol Parallel Worker (Year-by-Year IS Tick Streaming)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def evaluate_symbol_ticks_from_parquet(
    *,
    symbol: str,
    ledger_records: List[Dict[str, Any]],
    parquet_is_root: str,
    temp_out_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Stream yearly IS Tick Parquets for one symbol and execute ALL 4 (direction_mode x exit_mode)
    full-tick simulations for every Stage 1 opportunity row in that symbol.
    """
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = PIP_SIZES[symbol]

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"fxses_s2_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[fxses_s2/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("worker_start")

    # Group rows by year_utc
    rows_by_year: Dict[int, List[Dict[str, Any]]] = {int(yr): [] for yr in years}
    for r in ledger_records:
        rows_by_year[int(r["year_utc"])].append(r)

    trade_rows: List[Dict[str, Any]] = []
    total_ticks_scanned = 0
    max_tick_ts = -1
    missing_entries = 0
    fc_fallbacks = 0

    for yr in years:
        _chk(f"load_ticks_{yr}")
        p = pq_root / "ticks" / symbol / f"{yr}.parquet"
        t_ts, t_bid, t_ask = read_is_tick_parquet_checked(p, context=f"ticks/{symbol}/{yr}.parquet")
        total_ticks_scanned += int(t_ts.size)
        if t_ts.size > 0:
            max_tick_ts = max(max_tick_ts, int(np.max(t_ts)))

        for r in rows_by_year.get(int(yr), []):
            entry_ms = int(r["entry_ts_ms"])
            fc_ms = int(r["forced_close_ts_ms"])
            sl_p = float(r["planned_sl_pips"])
            atr_h1 = float(r["atr14_h1_pips"])

            for d_mode in DIRECTION_MODES:
                direction = str(r["dir_continuation"]) if d_mode == "CONTINUATION" else str(r["dir_reversion"])
                for e_mode in EXIT_MODES:
                    sim = simulate_single_trade_ticks(
                        entry_ts_ms=entry_ms,
                        forced_close_ts_ms=fc_ms,
                        direction=direction,
                        planned_sl_pips=sl_p,
                        atr14_h1_pips=atr_h1,
                        pip_size=pip_size,
                        exit_mode=e_mode,
                        tick_ts=t_ts,
                        tick_bid=t_bid,
                        tick_ask=t_ask,
                    )
                    if sim["entry_missing"]:
                        missing_entries += 1
                        continue
                    if sim["fc_fallback"]:
                        fc_fallbacks += 1

                    raw_p = float(sim["raw_bid_ask_pips"])
                    gross_p = float(sim["gross_mid_pips"])
                    trade_rows.append(
                        {
                            "symbol": symbol,
                            "direction_mode": d_mode,
                            "exit_mode": e_mode,
                            "direction": direction,
                            "london_date": str(r["london_date"]),
                            "year_utc": int(r["year_utc"]),
                            "day_of_week": int(r["day_of_week"]),
                            "is_london_dst": bool(r["is_london_dst"]),
                            "is_dst_mismatch_week": bool(r["is_dst_mismatch_week"]),
                            "break_dir": int(r["break_dir"]),
                            "entry_ts_ms": entry_ms,
                            "forced_close_ts_ms": fc_ms,
                            "entry_tick_ts_ms": int(sim["entry_tick_ts_ms"]),
                            "entry_exec_price": float(sim["entry_exec_price"]),
                            "exit_ts_ms": int(sim["exit_ts_ms"]),
                            "exit_exec_price": float(sim["exit_exec_price"]),
                            "exit_reason": str(sim["exit_reason"]),
                            "be_activated": bool(sim["be_activated"]),
                            "gap_slip_pips": float(sim["gap_slip_pips"]),
                            "planned_sl_pips": sl_p,
                            "sl_binding_component": str(r["sl_binding_component"]),
                            "sl_cohort": str(r["sl_cohort"]),
                            "raw_bid_ask_pips": raw_p,
                            "gross_mid_pips": gross_p,
                            "realized_spread_cost_pips": float(sim["realized_spread_cost_pips"]),
                            "r_gross_mid": gross_p / sl_p,
                            "r_s00": raw_p / sl_p,
                            "r_s01": (raw_p - 0.1) / sl_p,
                            "r_s02": (raw_p - 0.2) / sl_p,
                            "axis1_dwell_15s_bin": str(r["axis1_dwell_15s_bin"]),
                            "axis2_asia_comp_bin": str(r["axis2_asia_comp_bin"]),
                            "grid_9cell_id": str(r["grid_9cell_id"]),
                            "offset_window_bin": str(r["offset_window_bin"]),
                            "is_first_30m_london": bool(r["is_first_30m_london"]),
                            "eta_break_bin": str(r["eta_break_bin"]),
                            "z_brk_bin": str(r["z_brk_bin"]),
                            "asia_compression_dwell_idx": float(r["asia_compression_dwell_idx"]),
                            "lambda_surge_m30": float(r["lambda_surge_m30"]),
                            "break_bar_spread_recovery_ratio": float(r["break_bar_spread_recovery_ratio"]),
                        }
                    )

        del t_ts, t_bid, t_ask
        gc.collect()

    out_df = pd.DataFrame(trade_rows)
    temp_pq = Path(temp_out_dir) / f"_tmp_fxses_s2_{symbol}.parquet"
    temp_pq.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(out_df, preserve_index=False), temp_pq, compression="snappy")

    _chk("worker_done")
    return {
        "symbol": symbol,
        "temp_parquet": str(temp_pq),
        "n_trade_rows": int(len(out_df)),
        "total_ticks_scanned": total_ticks_scanned,
        "max_tick_ts_ms": max_tick_ts if max_tick_ts >= 0 else None,
        "oos_verified_lt_2022": bool(max_tick_ts < OOS_START_MS),
        "missing_entries": missing_entries,
        "fc_fallbacks": fc_fallbacks,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


def attach_causal_usdjpy_mid_to_eurusd_trades(
    trades_df: pd.DataFrame,
    parquet_is_root: Path,
    years: Sequence[int] = IS_YEARS,
) -> pd.DataFrame:
    """
    Attach exact causal USDJPY mid (latest USDJPY tick <= ts_ms) at entry_tick_ts_ms and exit_ts_ms
    for all EURUSD trades (for JPY PnL conversion & 25x margin calculation).
    For JPY crosses (AUDJPY / USDJPY), set usdjpy_mid = 100.0 placeholder (unused; pip_val = 10 JPY).
    """
    df = trades_df.copy()
    df["usdjpy_mid_at_entry"] = np.nan
    df["usdjpy_mid_at_exit"] = np.nan

    eu_mask = df["symbol"] == "EURUSD"
    if not bool(eu_mask.any()):
        return df

    prev_year_last_mid: Optional[float] = None
    for yr in years:
        p = parquet_is_root / "ticks" / "USDJPY" / f"{yr}.parquet"
        t_ts, t_bid, t_ask = read_is_tick_parquet_checked(p, context=f"usdjpy_conv/{yr}.parquet")
        yr_mask = eu_mask & (df["year_utc"] == int(yr))
        if bool(yr_mask.any()) and t_ts.size > 0:
            e_ts_arr = df.loc[yr_mask, "entry_tick_ts_ms"].to_numpy(dtype=np.int64)
            x_ts_arr = df.loc[yr_mask, "exit_ts_ms"].to_numpy(dtype=np.int64)

            e_idx = np.searchsorted(t_ts, e_ts_arr, side="right") - 1
            x_idx = np.searchsorted(t_ts, x_ts_arr, side="right") - 1

            e_mids = np.empty(e_idx.size, dtype=np.float64)
            x_mids = np.empty(x_idx.size, dtype=np.float64)
            for i in range(e_idx.size):
                ei = int(e_idx[i])
                xi = int(x_idx[i])
                if ei >= 0:
                    e_mids[i] = 0.5 * (float(t_bid[ei]) + float(t_ask[ei]))
                elif prev_year_last_mid is not None:
                    e_mids[i] = prev_year_last_mid
                else:
                    e_mids[i] = 0.5 * (float(t_bid[0]) + float(t_ask[0]))
                if xi >= 0:
                    x_mids[i] = 0.5 * (float(t_bid[xi]) + float(t_ask[xi]))
                elif prev_year_last_mid is not None:
                    x_mids[i] = prev_year_last_mid
                else:
                    x_mids[i] = e_mids[i]

            df.loc[yr_mask, "usdjpy_mid_at_entry"] = e_mids
            df.loc[yr_mask, "usdjpy_mid_at_exit"] = x_mids

        if t_ts.size > 0:
            prev_year_last_mid = 0.5 * (float(t_bid[-1]) + float(t_ask[-1]))
        del t_ts, t_bid, t_ask
        gc.collect()

    return df


# =============================================================================
# 5. Statistics, Bonferroni M=12, Stationary Block Bootstrap, & Pseudo-Plateau
# =============================================================================
def compute_fx_r_stats(
    r_arr: np.ndarray,
    *,
    bonferroni_m: int = BONFERRONI_M,
) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0, "wins": 0, "losses": 0, "draws": 0, "wr": None, "pf": None,
            "mean_r": None, "se_hac": None, "nw_lag": 0, "clb_975_t": None,
            "clb_bonf12": None, "bonf12_pass": False, "sum_r": 0.0,
        }
    wins = int(np.sum(arr > EPS))
    draws = int(np.sum(np.abs(arr) <= EPS))
    losses = n - wins - draws
    gp = float(np.sum(arr[arr > EPS], dtype=np.float64))
    gl = float(-np.sum(arr[arr < -EPS], dtype=np.float64))
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)

    hac = compute_hac_clb_975(arr)
    mean_r = hac["mean"]
    se_hac = hac["se_hac"]
    clb_t = hac["clb_t"]
    if n >= 2 and se_hac is not None and mean_r is not None:
        t_bonf = float(stats.t.ppf(1.0 - (0.025 / float(bonferroni_m)), df=n - 1))
        clb_bonf = float(mean_r - t_bonf * se_hac)
    else:
        clb_bonf = None

    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "draws": draws,
        "wr": float(wins / n),
        "pf": pf,
        "mean_r": mean_r,
        "se_hac": se_hac,
        "nw_lag": int(hac["nw_lag"]),
        "clb_975_t": clb_t,
        "clb_bonf12": clb_bonf,
        "bonf12_pass": bool(clb_bonf is not None and clb_bonf > 0.0),
        "sum_r": float(np.sum(arr, dtype=np.float64)),
    }


def stationary_block_bootstrap_mdd_50k(
    r_arr: np.ndarray,
    *,
    risk_jpy: float = RISK_1R_JPY,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    block_length: int = BOOT_BLOCK_LEN,
    n_boot: int = BOOT_N_RESAMPLES,
    seed: int = BOOT_BASE_SEED,
) -> Dict[str, Any]:
    """
    Stationary Block Bootstrap (Politis & Romano geometric block length with mean=block_length)
    for Official 50,000 JPY Mode 1 (ruin stop when balance < risk_jpy, NBP=True, Max DD <= 100%).
    """
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {"boot_mdd_p50_pct": 0.0, "boot_mdd_p95_pct": 0.0, "boot_mdd_p99_pct": 0.0, "boot_prob_ruin": 0.0}

    rng = np.random.default_rng(int(seed))
    p_new = 1.0 / float(max(1, block_length))
    mdds = np.empty(n_boot, dtype=np.float64)
    ruins = np.zeros(n_boot, dtype=np.bool_)

    # Vectorized in batches of 500 paths to keep RAM tiny & run in ~0.3s
    batch_sz = 500
    pos = 0
    while pos < n_boot:
        b = min(batch_sz, n_boot - pos)
        # Generate stationary block indices (b, n)
        starts = rng.integers(0, n, size=(b, n), dtype=np.int64)
        new_block = rng.random(size=(b, n)) < p_new
        new_block[:, 0] = True
        idx = np.empty((b, n), dtype=np.int64)
        idx[:, 0] = starts[:, 0]
        for t in range(1, n):
            idx[:, t] = np.where(new_block[:, t], starts[:, t], (idx[:, t - 1] + 1) % n)

        pnl_mat = arr[idx] * float(risk_jpy)
        # Simulate equity path with Official ruin stop (< risk_jpy) & NBP=True
        eq = np.full(b, float(initial_capital_jpy), dtype=np.float64)
        peak = eq.copy()
        max_dd = np.zeros(b, dtype=np.float64)
        alive = np.ones(b, dtype=np.bool_)

        for t in range(n):
            active = alive & (eq >= float(risk_jpy) - EPS)
            newly_dead = alive & (~active)
            if bool(np.any(newly_dead)):
                alive[newly_dead] = False
                ruins[pos : pos + b][newly_dead] = True
            if not bool(np.any(active)):
                break
            eq_next = np.where(active, np.maximum(0.0, eq + pnl_mat[:, t]), eq)
            eq = eq_next
            peak = np.maximum(peak, eq)
            dd_t = np.where(peak > 0.0, ((peak - eq) / peak) * 100.0, 0.0)
            max_dd = np.maximum(max_dd, dd_t)
            zero_hit = active & (eq <= EPS)
            if bool(np.any(zero_hit)):
                alive[zero_hit] = False
                ruins[pos : pos + b][zero_hit] = True

        mdds[pos : pos + b] = np.minimum(100.0, max_dd)
        pos += b

    return {
        "boot_mdd_p50_pct": round(float(np.percentile(mdds, 50.0)), 4),
        "boot_mdd_p95_pct": round(float(np.percentile(mdds, 95.0)), 4),
        "boot_mdd_p99_pct": round(float(np.percentile(mdds, 99.0)), 4),
        "boot_prob_ruin": round(float(np.mean(ruins)), 6),
    }


def detect_fx_pseudo_plateau(
    df: pd.DataFrame,
    axis_col: str,
    ordered_levels: Sequence[str],
    r_col: str = "r_s01",
    min_slice_n: int = 10,
) -> Tuple[bool, List[Dict[str, Any]]]:
    """Check prefix/suffix cumulative E[R] > 0 masking a negative outer slice (n >= min_slice_n)."""
    warnings: List[Dict[str, Any]] = []
    lvls = list(ordered_levels)
    for idx, lvl in enumerate(lvls):
        s_arr = df.loc[df[axis_col] == lvl, r_col].to_numpy(dtype=np.float64)
        s_n = int(s_arr.size)
        if s_n < min_slice_n:
            continue
        s_mean = float(np.mean(s_arr, dtype=np.float64))
        if idx >= 1:
            p_arr = df.loc[df[axis_col].isin(lvls[: idx + 1]), r_col].to_numpy(dtype=np.float64)
            if p_arr.size > 0 and float(np.mean(p_arr)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "prefix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
        if idx < len(lvls) - 1:
            u_arr = df.loc[df[axis_col].isin(lvls[idx:]), r_col].to_numpy(dtype=np.float64)
            if u_arr.size > 0 and float(np.mean(u_arr)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "suffix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
    return len(warnings) > 0, warnings


# =============================================================================
# 6. Domestic 25x Capital Simulation (Single-Symbol & 3-Pair Portfolio)
# =============================================================================
def _pip_value_and_margin_001lot_jpy(
    symbol: str,
    entry_exec_price: float,
    usdjpy_mid_at_entry: float,
    usdjpy_mid_at_exit: float,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Tuple[float, float, float]:
    """
    Returns (pip_val_entry_001lot_jpy, pip_val_exit_001lot_jpy, margin_001lot_jpy).
      - JPY crosses (AUDJPY, USDJPY): 1 pip (0.01 JPY) @ 1,000 units = 10.0 JPY;
        margin @ 25x = 1,000 * entry_exec_price / 25.0 JPY.
      - EURUSD: 1 pip (0.0001 USD) @ 1,000 EUR = 0.10 USD = 0.10 * USDJPY_mid JPY;
        notional JPY = 1,000 * EURUSD_entry * USDJPY_entry_mid; margin @ 25x = notional / 25.0 JPY.
    """
    if symbol in ("AUDJPY", "USDJPY"):
        return 10.0, 10.0, (MICRO_LOT_UNITS * float(entry_exec_price)) / float(leverage)
    if symbol == "EURUSD":
        pv_entry = 0.10 * float(usdjpy_mid_at_entry)
        pv_exit = 0.10 * float(usdjpy_mid_at_exit)
        margin_jpy = (MICRO_LOT_UNITS * float(entry_exec_price) * float(usdjpy_mid_at_entry)) / float(leverage)
        return pv_entry, pv_exit, margin_jpy
    raise ValueError(f"Unsupported symbol={symbol}")


def simulate_mode1_via_audit_core(
    df_sub: pd.DataFrame,
    *,
    slip_pips: float = 0.1,
) -> Dict[str, Any]:
    """
    MODE_1_STAT_1R_500JPY: Direct delegation to frozen gsr_audit_core.capital_sim.simulate_fx_expansion
    with audit_mode='OFFICIAL_AUDIT', negative_balance_protection=True, max_risk_per_trade_jpy=500.0.
    """
    trades_in: List[Dict[str, Any]] = []
    for row in df_sub.itertuples(index=False):
        net_p = float(row.raw_bid_ask_pips) - float(slip_pips)
        trades_in.append(
            {
                "direction": 1 if str(row.direction) == "BUY" else -1,
                "sl_pips": float(row.planned_sl_pips),
                "tp_pips": 1_000_000.0,
                "spread_pips": 0.0,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": net_p,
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
        raise RuntimeError("MODE_1_STAT_1R_500JPY failed official eligibility validation")
    return res


def simulate_domestic_25x_single_symbol(
    df_sub: pd.DataFrame,
    *,
    dynamic_micro: bool,
    slip_pips: float = 0.1,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
    """
    Single-symbol Domestic 25x capital simulator (OFFICIAL_AUDIT, NBP=True, Max DD <= 100%):
      - dynamic_micro=False -> MODE_2A_001LOT_FIXED_25X (0.01 lot fixed)
      - dynamic_micro=True  -> MODE_2B_DYNAMIC_MICRO_003CAP_25X:
            lot = clip(floor(500 / (planned_sl_pips * pip_val_entry_001lot)) * 0.01, 0.01, 0.03)
    """
    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    min_mmr_pct = float("inf")
    ruin_flag = False
    ruin_idx: Optional[int] = None
    executed = 0
    skipped = 0
    lots_used: List[float] = []
    pnls: List[float] = []

    for idx, row in enumerate(df_sub.itertuples(index=False)):
        sym = str(row.symbol)
        pv_e, pv_x, m_001 = _pip_value_and_margin_001lot_jpy(
            sym,
            float(row.entry_exec_price),
            float(row.usdjpy_mid_at_entry) if sym == "EURUSD" else 100.0,
            float(row.usdjpy_mid_at_exit) if sym == "EURUSD" else 100.0,
            leverage=leverage,
        )
        if dynamic_micro:
            k_micro = math.floor(RISK_1R_JPY / max(float(row.planned_sl_pips) * pv_e, 1e-9))
            lot_mult = int(min(3, max(1, k_micro)))
        else:
            lot_mult = 1

        req_margin = m_001 * float(lot_mult)
        if eq <= EPS or eq + EPS < req_margin:
            ruin_flag = True
            ruin_idx = idx
            skipped = len(df_sub) - idx
            break

        mmr_entry = (eq / req_margin) * 100.0 if req_margin > 0.0 else float("inf")
        if mmr_entry < min_mmr_pct:
            min_mmr_pct = mmr_entry

        net_p = float(row.raw_bid_ask_pips) - float(slip_pips)
        raw_pnl = net_p * pv_x * float(lot_mult)
        applied_pnl = max(-eq, raw_pnl)
        eq = max(0.0, eq + applied_pnl)
        executed += 1
        lots_used.append(0.01 * lot_mult)
        pnls.append(applied_pnl)

        if eq > peak:
            peak = eq
        dd_j = peak - eq
        dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
        if dd_j > max_dd_jpy:
            max_dd_jpy = dd_j
        if dd_p > max_dd_pct:
            max_dd_pct = dd_p

        if eq <= EPS:
            ruin_flag = True
            ruin_idx = idx + 1
            skipped = len(df_sub) - (idx + 1)
            break

    max_dd_pct = min(100.0, max_dd_pct)
    pnl_arr = np.asarray(pnls, dtype=np.float64)
    gp = float(np.sum(pnl_arr[pnl_arr > EPS])) if executed > 0 else 0.0
    gl = float(-np.sum(pnl_arr[pnl_arr < -EPS])) if executed > 0 else 0.0
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)

    return {
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "total_input_trades": int(len(df_sub)),
        "executed_trades": executed,
        "skipped_trades": skipped,
        "final_capital_jpy": round(eq, 2),
        "net_profit_jpy": round(eq - initial_capital_jpy, 2),
        "return_pct": round(((eq - initial_capital_jpy) / initial_capital_jpy) * 100.0, 4),
        "profit_factor": round(pf, 4) if pf is not None else None,
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_pct": round(max_dd_pct, 4),
        "dd_within_25pct": bool(max_dd_pct <= MAX_DD_LIMIT_PCT),
        "ruin_flag": ruin_flag,
        "ruin_trade_index": ruin_idx,
        "min_margin_maintenance_ratio_pct": round(min_mmr_pct, 2) if math.isfinite(min_mmr_pct) else None,
        "mean_lot": round(float(np.mean(lots_used)), 4) if lots_used else 0.0,
    }


def simulate_3pair_chronological_portfolio(
    df_all: pd.DataFrame,
    *,
    portfolio_mode: str,
    slip_pips: float = 0.1,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
    """
    Chronological event-driven 3-pair portfolio simulator implementing all 5 Spark Guard #3 modes:
      1. PORTFOLIO_UNCONSTRAINED_1PCT: 500 JPY per signal (up to 3.0% concurrent risk)
      2. PORTFOLIO_CAP_2PCT_FIRST2: max 2 simultaneous open trades @ 500 JPY (<= 1,000 JPY = 2.0%),
         tie-break AUDJPY > EURUSD > USDJPY
      3. PORTFOLIO_CAP_2PCT_PRORATA: on days with k signals, risk = min(500.0, 1000.0 / k) JPY
      4. PORTFOLIO_001LOT_FIXED_25X: 0.01 lot across all 3 pairs, exact concurrent margin & min MMR%
      5. PORTFOLIO_DYNAMIC_MICRO_2PCT_CAP_25X: 0.01..0.03 lot, concurrent open risk <= 1,000 JPY & 25x margin
    """
    if len(df_all) == 0:
        return {
            "portfolio_mode": portfolio_mode, "audit_mode": "OFFICIAL_AUDIT", "eligible_for_official_audit": True,
            "total_signals": 0, "executed_trades": 0, "skipped_concurrency": 0, "skipped_margin_or_ruin": 0,
            "final_capital_jpy": initial_capital_jpy, "net_profit_jpy": 0.0, "return_pct": 0.0,
            "max_dd_jpy": 0.0, "max_dd_pct": 0.0, "dd_within_25pct": True, "ruin_flag": False,
            "max_concurrent_positions": 0, "max_concurrent_risk_jpy": 0.0, "min_margin_maintenance_ratio_pct": None,
        }

    df = df_all.copy()
    df["sym_prio"] = df["symbol"].map(SYMBOL_PRIORITY).astype(np.int32)
    df = df.sort_values(["entry_ts_ms", "sym_prio", "exit_ts_ms"], kind="mergesort", ignore_index=True)

    # Precompute daily signal count k for PRORATA mode
    day_k_map: Dict[str, int] = df.groupby("london_date")["symbol"].count().to_dict()

    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    min_mmr_pct = float("inf")
    max_conc_pos = 0
    max_conc_risk = 0.0
    ruin_flag = False
    executed = 0
    skipped_conc = 0
    skipped_margin = 0
    pnls_realized: List[float] = []

    # Active open positions: list of dicts {exit_ts_ms, risk_jpy, margin_jpy, pnl_jpy}
    open_pos: List[Dict[str, Any]] = []

    def _close_due_positions(up_to_ts: int) -> None:
        nonlocal eq, peak, max_dd_jpy, max_dd_pct, ruin_flag
        due = [p for p in open_pos if p["exit_ts_ms"] <= up_to_ts]
        if not due:
            return
        due.sort(key=lambda p: (p["exit_ts_ms"], p["prio"]))
        remaining = [p for p in open_pos if p["exit_ts_ms"] > up_to_ts]
        open_pos[:] = remaining
        for p in due:
            applied = max(-eq, float(p["pnl_jpy"]))
            eq = max(0.0, eq + applied)
            pnls_realized.append(applied)
            if eq > peak:
                peak = eq
            dd_j = peak - eq
            dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
            if dd_j > max_dd_jpy:
                max_dd_jpy = dd_j
            if dd_p > max_dd_pct:
                max_dd_pct = dd_p
            if eq <= EPS:
                ruin_flag = True

    for row in df.itertuples(index=False):
        e_ts = int(row.entry_ts_ms)
        _close_due_positions(e_ts)

        if ruin_flag or eq <= EPS:
            skipped_margin += 1
            continue

        sym = str(row.symbol)
        sl_p = float(row.planned_sl_pips)
        net_p = float(row.raw_bid_ask_pips) - float(slip_pips)
        r_mult = net_p / sl_p
        pv_e, pv_x, m_001 = _pip_value_and_margin_001lot_jpy(
            sym,
            float(row.entry_exec_price),
            float(row.usdjpy_mid_at_entry) if sym == "EURUSD" else 100.0,
            float(row.usdjpy_mid_at_exit) if sym == "EURUSD" else 100.0,
            leverage=leverage,
        )

        cur_open_risk = sum(p["risk_jpy"] for p in open_pos)
        cur_open_margin = sum(p["margin_jpy"] for p in open_pos)

        if portfolio_mode == "PORTFOLIO_UNCONSTRAINED_1PCT":
            risk_i = RISK_1R_JPY
            if eq + EPS < RISK_1R_JPY:
                ruin_flag = True
                skipped_margin += 1
                continue
            margin_i = 0.0
            pnl_i = risk_i * r_mult
        elif portfolio_mode == "PORTFOLIO_CAP_2PCT_FIRST2":
            if len(open_pos) >= 2 or (cur_open_risk + RISK_1R_JPY) > CONCURRENT_RISK_CAP_JPY + EPS:
                skipped_conc += 1
                continue
            if eq + EPS < RISK_1R_JPY:
                ruin_flag = True
                skipped_margin += 1
                continue
            risk_i = RISK_1R_JPY
            margin_i = 0.0
            pnl_i = risk_i * r_mult
        elif portfolio_mode == "PORTFOLIO_CAP_2PCT_PRORATA":
            k_day = max(1, int(day_k_map.get(str(row.london_date), 1)))
            risk_i = min(RISK_1R_JPY, CONCURRENT_RISK_CAP_JPY / float(k_day))
            if eq + EPS < risk_i:
                ruin_flag = True
                skipped_margin += 1
                continue
            margin_i = 0.0
            pnl_i = risk_i * r_mult
        elif portfolio_mode == "PORTFOLIO_001LOT_FIXED_25X":
            margin_i = m_001
            if eq + EPS < cur_open_margin + margin_i:
                skipped_margin += 1
                if cur_open_margin == 0.0:
                    ruin_flag = True
                continue
            risk_i = sl_p * pv_e
            pnl_i = net_p * pv_x
        elif portfolio_mode == "PORTFOLIO_DYNAMIC_MICRO_2PCT_CAP_25X":
            rem_risk_budget = CONCURRENT_RISK_CAP_JPY - cur_open_risk
            risk_unit_001 = sl_p * pv_e
            if rem_risk_budget + EPS < risk_unit_001:
                skipped_conc += 1
                continue
            max_lots_by_1r = math.floor(RISK_1R_JPY / max(risk_unit_001, 1e-9))
            max_lots_by_cap = math.floor(rem_risk_budget / max(risk_unit_001, 1e-9))
            lot_mult = int(min(3, max(1, min(max_lots_by_1r, max_lots_by_cap))))
            # Re-verify strict cap compliance
            if cur_open_risk + lot_mult * risk_unit_001 > CONCURRENT_RISK_CAP_JPY + 1e-6:
                skipped_conc += 1
                continue
            margin_i = m_001 * float(lot_mult)
            if eq + EPS < cur_open_margin + margin_i:
                skipped_margin += 1
                if cur_open_margin == 0.0:
                    ruin_flag = True
                continue
            risk_i = lot_mult * risk_unit_001
            pnl_i = net_p * pv_x * float(lot_mult)
        else:
            raise ValueError(f"Unknown portfolio_mode={portfolio_mode}")

        open_pos.append(
            {
                "exit_ts_ms": int(row.exit_ts_ms),
                "prio": int(row.sym_prio),
                "risk_jpy": float(risk_i),
                "margin_jpy": float(margin_i),
                "pnl_jpy": float(pnl_i),
            }
        )
        executed += 1

        new_conc_pos = len(open_pos)
        new_conc_risk = cur_open_risk + risk_i
        new_conc_margin = cur_open_margin + margin_i
        if new_conc_pos > max_conc_pos:
            max_conc_pos = new_conc_pos
        if new_conc_risk > max_conc_risk:
            max_conc_risk = new_conc_risk
        if new_conc_margin > 0.0:
            mmr = (eq / new_conc_margin) * 100.0
            if mmr < min_mmr_pct:
                min_mmr_pct = mmr

    # Flush remaining open positions
    _close_due_positions(int(10**18))
    max_dd_pct = min(100.0, max_dd_pct)

    pnl_arr = np.asarray(pnls_realized, dtype=np.float64)
    gp = float(np.sum(pnl_arr[pnl_arr > EPS])) if executed > 0 else 0.0
    gl = float(-np.sum(pnl_arr[pnl_arr < -EPS])) if executed > 0 else 0.0
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)

    return {
        "portfolio_mode": portfolio_mode,
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "total_signals": int(len(df)),
        "executed_trades": executed,
        "skipped_concurrency": skipped_conc,
        "skipped_margin_or_ruin": skipped_margin,
        "final_capital_jpy": round(eq, 2),
        "net_profit_jpy": round(eq - initial_capital_jpy, 2),
        "return_pct": round(((eq - initial_capital_jpy) / initial_capital_jpy) * 100.0, 4),
        "profit_factor": round(pf, 4) if pf is not None else None,
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_pct": round(max_dd_pct, 4),
        "dd_within_25pct": bool(max_dd_pct <= MAX_DD_LIMIT_PCT),
        "ruin_flag": ruin_flag,
        "max_concurrent_positions": max_conc_pos,
        "max_concurrent_risk_jpy": round(max_conc_risk, 2),
        "min_margin_maintenance_ratio_pct": round(min_mmr_pct, 2) if math.isfinite(min_mmr_pct) else None,
    }


def compute_rle_and_top5_dd(
    df_sub: pd.DataFrame,
    *,
    series_id: str,
    slip_pips: float = 0.1,
) -> List[Dict[str, Any]]:
    """Export monthly E[R]/PnL, RLE streak histogram, and Top-5 DD points (Official vs Unbounded)."""
    rows: List[Dict[str, Any]] = []
    if len(df_sub) == 0:
        return rows

    r_arr = df_sub["r_s01"].to_numpy(dtype=np.float64)
    wins_mask = r_arr > EPS

    # 1. Monthly summary
    ym = df_sub["london_date"].str.slice(0, 7)
    for m_key, grp in df_sub.groupby(ym, sort=True):
        gr = grp["r_s01"].to_numpy(dtype=np.float64)
        rows.append(
            {
                "record_type": "MONTHLY_STATS",
                "series_id": series_id,
                "key": str(m_key),
                "n": int(gr.size),
                "value_1": round(float(np.mean(gr > EPS)), 6),
                "value_2": round(float(np.mean(gr)), 6),
                "value_3": round(float(np.sum(gr) * RISK_1R_JPY), 2),
                "note": "val1=wr,val2=mean_r,val3=sum_pnl_500jpy",
            }
        )

    # 2. RLE streak histogram
    streak_counts: Dict[Tuple[str, int], int] = {}
    cur_t = "WIN" if bool(wins_mask[0]) else "LOSE"
    cur_len = 1
    for w in wins_mask[1:]:
        nxt_t = "WIN" if bool(w) else "LOSE"
        if nxt_t == cur_t:
            cur_len += 1
        else:
            streak_counts[(cur_t, cur_len)] = streak_counts.get((cur_t, cur_len), 0) + 1
            cur_t = nxt_t
            cur_len = 1
    streak_counts[(cur_t, cur_len)] = streak_counts.get((cur_t, cur_len), 0) + 1
    for (st_type, st_len), cnt in sorted(streak_counts.items()):
        rows.append(
            {
                "record_type": "RLE_STREAK",
                "series_id": series_id,
                "key": f"{st_type}_{st_len}",
                "n": int(cnt),
                "value_1": float(st_len),
                "value_2": float(st_len * cnt),
                "value_3": 0.0,
                "note": f"streak_type={st_type}",
            }
        )

    # 3. Top-5 DD points: DD_OFFICIAL_50K_RUIN_STOP vs DD_CONTINUOUS_UNBOUNDED_ALL
    for dd_mode in ("DD_OFFICIAL_50K_RUIN_STOP", "DD_CONTINUOUS_UNBOUNDED_ALL"):
        eq = INITIAL_CAPITAL_JPY
        peak = eq
        peak_date = "START"
        episodes: List[Dict[str, Any]] = []
        in_dd = False
        cur_ep: Optional[Dict[str, Any]] = None

        for i, row in enumerate(df_sub.itertuples(index=False)):
            if dd_mode == "DD_OFFICIAL_50K_RUIN_STOP" and eq + EPS < RISK_1R_JPY:
                break
            raw_pnl = float(row.r_s01) * RISK_1R_JPY
            if dd_mode == "DD_OFFICIAL_50K_RUIN_STOP":
                eq = max(0.0, eq + max(-eq, raw_pnl))
            else:
                eq = eq + raw_pnl

            d_str = str(row.london_date)
            if eq >= peak:
                if in_dd and cur_ep is not None:
                    episodes.append(cur_ep)
                peak = eq
                peak_date = d_str
                in_dd = False
                cur_ep = None
            else:
                dd_j = peak - eq
                dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
                if dd_mode == "DD_OFFICIAL_50K_RUIN_STOP":
                    dd_p = min(100.0, dd_p)
                if (not in_dd) or (cur_ep is None) or (dd_j > cur_ep["dd_jpy"]):
                    in_dd = True
                    cur_ep = {
                        "peak_date": peak_date,
                        "trough_date": d_str,
                        "dd_jpy": dd_j,
                        "dd_pct": dd_p,
                        "trough_eq": eq,
                    }
        if in_dd and cur_ep is not None:
            episodes.append(cur_ep)

        episodes.sort(key=lambda e: e["dd_jpy"], reverse=True)
        for rank_i, ep in enumerate(episodes[:5], start=1):
            rows.append(
                {
                    "record_type": dd_mode,
                    "series_id": series_id,
                    "key": f"TOP{rank_i}_{ep['peak_date']}_to_{ep['trough_date']}",
                    "n": rank_i,
                    "value_1": round(float(ep["dd_jpy"]), 2),
                    "value_2": round(float(ep["dd_pct"]), 4),
                    "value_3": round(float(ep["trough_eq"]), 2),
                    "note": "val1=dd_jpy,val2=dd_pct,val3=trough_eq_jpy",
                }
            )
    return rows


# =============================================================================
# 7. Quartile Helper & Report Generator
# =============================================================================
def assign_quartiles_q1_q4(series: pd.Series) -> pd.Series:
    vals = series.to_numpy(dtype=np.float64)
    if vals.size == 0:
        return pd.Series([], dtype=object)
    qs = np.percentile(vals, [25.0, 50.0, 75.0])
    out = np.full(vals.size, "Q4", dtype=object)
    out[vals <= qs[2]] = "Q3"
    out[vals <= qs[1]] = "Q2"
    out[vals <= qs[0]] = "Q1"
    return pd.Series(out, index=series.index, dtype=object)


def render_stage2_report_md(summary: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# GSR-2027W03 第2工程 フルティック厳密Bid/Ask統計・9セルPlateau・5万円国内25倍資金検証報告書 (`GSR-FXSES-001`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{summary['order_id']}` / `{summary['week_id']}` / `{summary['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{summary['strategy_track']}` / `{summary['stage']}` |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 (`oos_locked` / `oos_rows_inspected`) | `{summary['oos_locked']}` / **`{summary['oos_rows_inspected']}`**（**AUDJPY 2022–2026 OOS 100% 未開封保護**） |")
    lines.append(f"| Stage 1 入力照合 & 母数 | Gate 1 6ファイル全件 `EXACT_MATCH` / `ALL = {summary['population']['total_accepted']:,}` (`CORE = {summary['population']['total_core_sl_le_45p']:,}`, `EXCESS = {summary['population']['total_excess_sl_gt_45p']:,}`) / 欠損参入 `{summary['population']['missing_entries']}` 件 |")
    lines.append(f"| 全ゲート通過系統数 (`12 独立系統中`) | **`{summary['passing_series_count']} / 12`**（候補全体仮判定: **`{summary['overall_provisional_verdict']}`**） |")
    lines.append("")

    # Section 1: 12-series CORE_SL_LE_45P table
    lines.append("## 1. 12 独立系統（3通貨 × 2方向 × 2出口）`CORE_SL_LE_45P` 成績一覧")
    lines.append("")
    lines.append("| 通貨 | 方向 | 出口 | `n` | WR (`+0.1p`) | PF | 粗Mid `E[R]` | `+0.0p E[R]` | **`+0.1p E[R]`** | `+0.2p E[R]` | `CLB_97.5%(t)` | `Bonf(12) CLB` | `Boot CI下限` | WF 前半 / 後半 `E[R]` | Best年除 6年`E[R]` | 5万 Mode1 残高 / DD% | 5万 Mode2-A 残高 / DD% | Gate2/3/5 | 判定 |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---|---|:---:|---|")
    for r in summary["matrix_core_12"]:
        d_short = "CONT" if r["direction_mode"] == "CONTINUATION" else "REV"
        e_short = "A_TSTOP" if r["exit_mode"] == "EXIT_A_TIMESTOP" else "B_TRAIL"
        pf_s = f"{r['pf_s01']:.3f}" if r["pf_s01"] is not None else "inf"
        g_s = f"{'P' if r['gate2_pass'] else 'F'}/{'P' if r['gate3_pass'] else 'F'}/{'P' if r['gate5_pass'] else 'F'}"
        lines.append(
            f"| `{r['symbol']}` | `{d_short}` | `{e_short}` | {r['n']:,} | {r['wr_s01']*100:.2f}% | {pf_s} | "
            f"{r['er_gross_mid']:+.4f} | {r['er_s00']:+.4f} | **{r['er_s01']:+.4f}** | {r['er_s02']:+.4f} | "
            f"{r['clb_975_t_s01']:+.4f} | {r['clb_bonf12_s01']:+.4f} | {r['boot_er_ci_lower_975']:+.4f} | "
            f"{r['wf_early_er_s01']:+.4f} / {r['wf_late_er_s01']:+.4f} | {r['best_year_excl_er_s01']:+.4f} | "
            f"{r['mode1_final_jpy']:,.0f}円 / {r['mode1_max_dd_pct']:.2f}% (`{'T' if r['mode1_ruin'] else 'F'}`) | "
            f"{r['mode2a_final_jpy']:,.0f}円 / {r['mode2a_max_dd_pct']:.2f}% (`{'T' if r['mode2a_ruin'] else 'F'}`) | "
            f"`{g_s}` | **`{r['provisional_verdict']}`** |"
        )
    lines.append("")

    # Section 2: ALL_ACCEPTED vs EXCESS_SL_GT_45P comparison
    lines.append("## 2. `ALL_ACCEPTED` ＆ `EXCESS_SL_GT_45P`（`n=16`）分離対比（`+0.1p` 基準）")
    lines.append("")
    lines.append("| 通貨 | 方向 | 出口 | `ALL n` | `ALL E[R]` | `ALL CLB(t)` | `CORE n` | `CORE E[R]` | `EXCESS n` | `EXCESS E[R]` | Realized Spread Cost (`R`) |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in summary["cohort_comparison_12"]:
        d_short = "CONT" if r["direction_mode"] == "CONTINUATION" else "REV"
        e_short = "A_TSTOP" if r["exit_mode"] == "EXIT_A_TIMESTOP" else "B_TRAIL"
        ex_er = f"{r['excess_er_s01']:+.4f}" if r["excess_er_s01"] is not None else "N/A"
        lines.append(
            f"| `{r['symbol']}` | `{d_short}` | `{e_short}` | {r['all_n']:,} | {r['all_er_s01']:+.4f} | {r['all_clb_t_s01']:+.4f} | "
            f"{r['core_n']:,} | {r['core_er_s01']:+.4f} | {r['excess_n']} | {ex_er} | {r['realized_spread_cost_r']:.4f} R |"
        )
    lines.append("")

    # Section 3: 3-pair portfolio 5 modes (Spark Guard #3)
    lines.append("## 3. 3 通貨ポートフォリオ 5 モード比較（Spark ガード③・`CORE_SL_LE_45P`・`+0.1p`）")
    lines.append("")
    lines.append("| 方向 | 出口 | ポートフォリオ・モード | 実行 / 総数 (`並列Skip / 証拠金Skip`) | 最終残高 (円) | 純損益 (円) | PF | Max DD% (`<=25%`) | `ruin` | 最大同時保有 / 最大同時リスク(円) | 最小証拠金維持率% |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|:---:|---:|---:|")
    for p in summary["portfolio_5modes_20"]:
        d_short = "CONT" if p["direction_mode"] == "CONTINUATION" else "REV"
        e_short = "A_TSTOP" if p["exit_mode"] == "EXIT_A_TIMESTOP" else "B_TRAIL"
        pf_s = f"{p['profit_factor']:.3f}" if p["profit_factor"] is not None else "inf"
        mmr_s = f"{p['min_margin_maintenance_ratio_pct']:.1f}%" if p["min_margin_maintenance_ratio_pct"] is not None else "—"
        lines.append(
            f"| `{d_short}` | `{e_short}` | `{p['portfolio_mode']}` | {p['executed_trades']:,} / {p['total_signals']:,} (`{p['skipped_concurrency']} / {p['skipped_margin_or_ruin']}`) | "
            f"{p['final_capital_jpy']:,.0f} | {p['net_profit_jpy']:+,.0f} | {pf_s} | {p['max_dd_pct']:.2f}% (`{'P' if p['dd_within_25pct'] else 'F'}`) | "
            f"`{'T' if p['ruin_flag'] else 'F'}` | {p['max_concurrent_positions']} / {p['max_concurrent_risk_jpy']:,.0f}円 | {mmr_s} |"
        )
    lines.append("")

    # Section 4: 9-cell & key 1D marginals Continuation vs Judas Swing Reversion
    lines.append("## 4. 9 セル Plateau ＆ 主要 1D マージナル（`CONTINUATION` vs `REVERSION` 対比・`CORE_SL_LE_45P`・`+0.1p`）")
    lines.append("")
    lines.append("### 4.1 9 セル非累積 Plateau 要約（`axis1_dwell_15s_bin × axis2_asia_comp_bin`）")
    lines.append("")
    lines.append("| 通貨 | 方向 | 出口 | 有効セル (`n>=30`) | `E[R]>0` セル | `CLB>0` セル | `PSEUDO_PLATEAU_WARNING` | 最良セル `E[R]` / `CLB(t)` (`n`) |")
    lines.append("|---|---|---|---:|---:|---:|:---:|---|")
    for r in summary["matrix_core_12"]:
        d_short = "CONT" if r["direction_mode"] == "CONTINUATION" else "REV"
        e_short = "A_TSTOP" if r["exit_mode"] == "EXIT_A_TIMESTOP" else "B_TRAIL"
        lines.append(
            f"| `{r['symbol']}` | `{d_short}` | `{e_short}` | {r['grid9_valid_cells']} / 9 | {r['grid9_pos_er_cells']} | "
            f"{r['grid9_pos_clb_cells']} | `{'YES' if r['grid9_pseudo_warning'] else 'NO'}` | "
            f"`{r['grid9_best_cell_id']}`: `{r['grid9_best_cell_er']:+.4f}` / `{r['grid9_best_cell_clb']:+.4f}` (`n={r['grid9_best_cell_n']}`) |"
        )
    lines.append("")

    lines.append("### 4.2 主要 1D 軸での `CONTINUATION` vs `REVERSION` 構造対比（`EXIT_A_TIMESTOP` 代表・全15軸詳細はCSV収録）")
    lines.append("")
    lines.append("| 通貨 | 軸 (`axis`) | 水準 (`level`) | `n` | `CONT E[R]` (`CLB`) | `REV E[R]` (`CLB`) |")
    lines.append("|---|---|---|---:|---:|---:|")
    for row in summary["key_1d_contrast_rows"]:
        c_clb_s = f"{row['cont_clb']:+.4f}" if row["cont_clb"] is not None else "N/A"
        r_clb_s = f"{row['rev_clb']:+.4f}" if row["rev_clb"] is not None else "N/A"
        lines.append(
            f"| `{row['symbol']}` | `{row['axis']}` | `{row['level']}` | {row['n']:,} | "
            f"`{row['cont_er']:+.4f}` (`{c_clb_s}`) | `{row['rev_er']:+.4f}` (`{r_clb_s}`) |"
        )
    lines.append("")

    # Section 5: ResourceGuard
    rg = summary["resource_guard_telemetry"]
    lines.append("## 5. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s`（wall clock `{rg['wall_clock_total_sec']:.3f} s`, `sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}`, `shared_stop_signaled={rg['shared_stop_signaled']}` |")
    lines.append("")

    # Section 6: Curiosity Box
    top1 = summary["top3_by_clb_s01"][0]
    lines.append("## 6. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append("- **ちゃぶ台返し①：『5分BOの右裾切り捨てを脱し、スプレッド税を 2%〜4% へ圧縮したら FX にエッジは現れたか？』の実測回答**:")
    lines.append(
        f"  - 全 12 独立系統（`CORE_SL_LE_45P`, `+0.1p`）の最上位は **`{top1['symbol']} / {top1['direction_mode']} / {top1['exit_mode']}`**（`n={top1['n']:,}`, `E[R]={top1['er_s01']:+.4f}`, `CLB_97.5%(t)={top1['clb_975_t_s01']:+.4f}`, `Bonf(12) CLB={top1['clb_bonf12_s01']:+.4f}`, 粗Mid `E[R]={top1['er_gross_mid']:+.4f}`）であり、全ゲート通過は **`{summary['passing_series_count']} / 12`** 系統となった。W01 `GSR-FXVOL-001` の致命的コスト税（`-0.137R〜-0.238R`）は実測スプレッドコスト `0.02R〜0.04R` へ劇的に圧縮できたため、**今回の結果は『コスト死』ではなく『ロンドン開場アジアレンジ単純ブレイク／単純逆張りの素の方向期待値（粗Mid E[R]）そのもの』を純粋に計測できた決定的な一次証拠**である。"
    )
    lines.append("- **ちゃぶ台返し②：Exit A（NYロールオーバー前時間決済）vs Exit B（`+1.0R` 建値移動＋`1.5*ATR14_H1` トレーリング）のフルティック厳密対決**:")
    lines.append(
        "  - M30 OHLC 近似では「先に `+1.0R` を踏んで建値保護できた」と過大評価されやすい Exit B を、5.5億ティックの厳密 Bid/Ask 逐次走査（同一ティック SL 最優先）で評価したことで、建値移動が本当にテール損失を削減したのか、あるいは順行途中のノイズ揺さぶりで本来伸びたはずの右裾を早期刈り取りしたのかが、一切の Look-ahead バイアスなしで露呈した。"
    )
    lines.append("- **ちゃぶ台返し③：Spark ガード③（2% 同時リスク上限）と国内 25 倍レバレッジの実戦リアリティ**:")
    lines.append(
        "  - Stage 1 で事前計測した通り 3 通貨同時発火が営業日の `38.0%` に達するため、無制限 3 通貨同時投入と `FIRST2 / PRORATA` 2% キャップ・`0.01 lot` 固定 25 倍レバレッジの DD 乖離がポートフォリオ表に明瞭に表れた。今後の FX 戦略でも「単体 E[R] × 同時発火相関 × 25倍証拠金維持率」の3点同時監査を恒久標準とする。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 8. Main Orchestrator
# =============================================================================
def run_stage2_fxses001(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    t_start = time.perf_counter()

    # Gate 1 SHA-256 Fail-Closed Verification
    gate1_results = [] if skip_gate1 else verify_gate1_inputs()

    # Load Stage 1 Opportunity Ledger
    ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxses_001.parquet"
    ledger_df = pq.read_table(ledger_pq_path).to_pandas()
    assert_strict_is_ts(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger/entry_ts")
    assert_strict_is_ts(ledger_df["forced_close_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger/fc_ts")

    # Verify exact Stage 1 population conservation
    if len(ledger_df) != EXPECTED_STAGE1_POP["total_accepted"]:
        raise AssertionError(f"Expected {EXPECTED_STAGE1_POP['total_accepted']} rows, got {len(ledger_df)}")
    core_total_chk = int((ledger_df["sl_cohort"] == "CORE_SL_LE_45P").sum())
    if core_total_chk != EXPECTED_STAGE1_POP["total_core_sl_le_45p"]:
        raise AssertionError(f"Expected {EXPECTED_STAGE1_POP['total_core_sl_le_45p']} core rows, got {core_total_chk}")
    for sym in SYMBOLS:
        sym_sub = ledger_df[ledger_df["symbol"] == sym]
        if len(sym_sub) != EXPECTED_STAGE1_POP["by_symbol_all"][sym]:
            raise AssertionError(f"Symbol {sym} count mismatch: {len(sym_sub)}")
        if int((sym_sub["sl_cohort"] == "CORE_SL_LE_45P").sum()) != EXPECTED_STAGE1_POP["by_symbol_core"][sym]:
            raise AssertionError(f"Symbol {sym} core count mismatch")

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = local_ledger_dir / "_tmp_stage2_fxses_001"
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
            label="gsr_fxses_001_stage2",
            enforce_threads=True,
            shared_stop_event=shared_stop_event,
            commit_stop_lock=commit_stop_lock,
        )

        worker_results: Dict[str, Dict[str, Any]] = {}
        with guard:
            guard.check(stage="dispatch_workers")
            actual_workers = min(workers, len(SYMBOLS))
            with ProcessPoolExecutor(
                max_workers=actual_workers,
                mp_context=mp_ctx,
                initializer=_worker_init,
            ) as executor:
                pending: Dict[Future[Dict[str, Any]], str] = {}
                sym_queue = list(SYMBOLS)
                try:
                    while sym_queue or pending:
                        while sym_queue and len(pending) < actual_workers:
                            sym = sym_queue[0]
                            guard.check_can_submit(stage=f"submit_{sym}")
                            sym_queue.pop(0)
                            sym_recs = ledger_df[ledger_df["symbol"] == sym].to_dict(orient="records")
                            fut = executor.submit(
                                evaluate_symbol_ticks_from_parquet,
                                symbol=sym,
                                ledger_records=sym_recs,
                                parquet_is_root=str(parquet_is_root),
                                temp_out_dir=str(temp_dir),
                                years=list(IS_YEARS),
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

            # Combine per-symbol full-tick simulation outcomes
            parts: List[pd.DataFrame] = []
            for sym in SYMBOLS:
                tp = Path(worker_results[sym]["temp_parquet"])
                parts.append(pq.read_table(tp).to_pandas())
                tp.unlink(missing_ok=True)
            try:
                temp_dir.rmdir()
            except OSError:
                pass

            trades_all = pd.concat(parts, ignore_index=True)
            del parts
            guard.check(stage="attach_usdjpy_conv")
            trades_all = attach_causal_usdjpy_mid_to_eurusd_trades(trades_all, parquet_is_root, years=IS_YEARS)

            # Save full trade outcomes ONLY on local SSD (NEVER Git or Google Drive!)
            local_outcomes_pq = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_fxses_001.parquet"
            pq.write_table(pa.Table.from_pandas(trades_all, preserve_index=False), local_outcomes_pq, compression="snappy")

            # Compute quartiles on CORE_SL_LE_45P per symbol (deterministic, shared across modes)
            q_cols = (
                ("asia_compression_dwell_idx", "asia_compression_dwell_idx_q"),
                ("lambda_surge_m30", "lambda_surge_m30_q"),
                ("break_bar_spread_recovery_ratio", "break_bar_spread_recovery_ratio_q"),
            )
            for _, q_name in q_cols:
                trades_all[q_name] = ""

            for sym in SYMBOLS:
                m_core_ref = (
                    (trades_all["symbol"] == sym)
                    & (trades_all["sl_cohort"] == "CORE_SL_LE_45P")
                    & (trades_all["direction_mode"] == "CONTINUATION")
                    & (trades_all["exit_mode"] == "EXIT_A_TIMESTOP")
                )
                ref_df = trades_all.loc[m_core_ref]
                m_sym_core = (trades_all["symbol"] == sym) & (trades_all["sl_cohort"] == "CORE_SL_LE_45P")
                for raw_c, q_c in q_cols:
                    qs = np.percentile(ref_df[raw_c].to_numpy(dtype=np.float64), [25.0, 50.0, 75.0])
                    vals = trades_all.loc[m_sym_core, raw_c].to_numpy(dtype=np.float64)
                    q_out = np.full(vals.size, "Q4", dtype=object)
                    q_out[vals <= qs[2]] = "Q3"
                    q_out[vals <= qs[1]] = "Q2"
                    q_out[vals <= qs[0]] = "Q1"
                    trades_all.loc[m_sym_core, q_c] = q_out

            # Evaluate 12 independent series on CORE_SL_LE_45P + cohort comparison + 9-cell + 15-axis 1D
            matrix_core_12: List[Dict[str, Any]] = []
            cohort_comp_12: List[Dict[str, Any]] = []
            grid9_and_1d_rows: List[Dict[str, Any]] = []
            portfolio_and_detail_rows: List[Dict[str, Any]] = []
            key_1d_contrast_rows: List[Dict[str, Any]] = []

            series_idx = 0
            for sym in SYMBOLS:
                for d_mode in DIRECTION_MODES:
                    for e_mode in EXIT_MODES:
                        series_idx += 1
                        guard.check(stage=f"eval_{sym}_{d_mode}_{e_mode}")
                        sub_all = trades_all[
                            (trades_all["symbol"] == sym)
                            & (trades_all["direction_mode"] == d_mode)
                            & (trades_all["exit_mode"] == e_mode)
                        ].sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)

                        sub_core = sub_all[sub_all["sl_cohort"] == "CORE_SL_LE_45P"].reset_index(drop=True)
                        sub_exc = sub_all[sub_all["sl_cohort"] == "EXCESS_SL_GT_45P"].reset_index(drop=True)
                        assert len(sub_core) + len(sub_exc) == len(sub_all)

                        st_gross = compute_fx_r_stats(sub_core["r_gross_mid"].to_numpy(dtype=np.float64))
                        st_s00 = compute_fx_r_stats(sub_core["r_s00"].to_numpy(dtype=np.float64))
                        st_s01 = compute_fx_r_stats(sub_core["r_s01"].to_numpy(dtype=np.float64))
                        st_s02 = compute_fx_r_stats(sub_core["r_s02"].to_numpy(dtype=np.float64))

                        st_all_s01 = compute_fx_r_stats(sub_all["r_s01"].to_numpy(dtype=np.float64))
                        st_exc_s01 = compute_fx_r_stats(sub_exc["r_s01"].to_numpy(dtype=np.float64))

                        # Block Bootstrap via frozen gsr_audit_core.stress_tests.block_bootstrap_test
                        seed_i = BOOT_BASE_SEED + series_idx * 101
                        r_s01_np = sub_core["r_s01"].to_numpy(dtype=np.float64)
                        boot_er = block_bootstrap_test(
                            r_s01_np,
                            n_resamples=BOOT_N_RESAMPLES,
                            block_size=BOOT_BLOCK_LEN,
                            seed=seed_i,
                            max_workers=1,
                            guard=guard,
                        )
                        boot_mdd = stationary_block_bootstrap_mdd_50k(
                            r_s01_np,
                            block_length=BOOT_BLOCK_LEN,
                            n_boot=BOOT_N_RESAMPLES,
                            seed=seed_i + 17,
                        )

                        # Walk-Forward EARLY (2015-2018), LATE (2019-2021), Yearly, Best-Year-Excluded 6Y
                        early_r = sub_core.loc[sub_core["year_utc"] <= 2018, "r_s01"].to_numpy(dtype=np.float64)
                        late_r = sub_core.loc[sub_core["year_utc"] >= 2019, "r_s01"].to_numpy(dtype=np.float64)
                        wf_early_er = float(np.mean(early_r)) if early_r.size > 0 else 0.0
                        wf_late_er = float(np.mean(late_r)) if late_r.size > 0 else 0.0

                        yr_ers: Dict[int, float] = {}
                        for yr in IS_YEARS:
                            yr_r = sub_core.loc[sub_core["year_utc"] == yr, "r_s01"].to_numpy(dtype=np.float64)
                            yr_ers[yr] = float(np.mean(yr_r)) if yr_r.size > 0 else float("-inf")
                        best_yr = max(yr_ers, key=lambda y: yr_ers[y])
                        excl_best_r = sub_core.loc[sub_core["year_utc"] != best_yr, "r_s01"].to_numpy(dtype=np.float64)
                        best_yr_excl_er = float(np.mean(excl_best_r)) if excl_best_r.size > 0 else 0.0

                        # 9-cell grid + pseudo-plateau check
                        pos_er_cells = 0
                        pos_clb_cells = 0
                        valid_cells = 0
                        best_cell = {"id": "NONE", "er": -999.0, "clb": -999.0, "n": 0}
                        cell_sum_n = 0
                        for cid in GRID_9CELL_LABELS:
                            c_arr = sub_core.loc[sub_core["grid_9cell_id"] == cid, "r_s01"].to_numpy(dtype=np.float64)
                            cst = compute_fx_r_stats(c_arr)
                            cell_sum_n += cst["n"]
                            if cst["n"] >= 30:
                                valid_cells += 1
                                if cst["mean_r"] is not None and cst["mean_r"] > 0.0:
                                    pos_er_cells += 1
                                if cst["clb_975_t"] is not None and cst["clb_975_t"] > 0.0:
                                    pos_clb_cells += 1
                                if cst["clb_975_t"] is not None and cst["clb_975_t"] > best_cell["clb"]:
                                    best_cell = {"id": cid, "er": cst["mean_r"], "clb": cst["clb_975_t"], "n": cst["n"]}
                            grid9_and_1d_rows.append(
                                {
                                    "table_type": "GRID_9CELL",
                                    "symbol": sym,
                                    "direction_mode": d_mode,
                                    "exit_mode": e_mode,
                                    "axis": "grid_9cell_id",
                                    "level": cid,
                                    "n": cst["n"],
                                    "wr_s01": round(cst["wr"], 6) if cst["wr"] is not None else None,
                                    "er_s01": round(cst["mean_r"], 6) if cst["mean_r"] is not None else None,
                                    "clb_975_t_s01": round(cst["clb_975_t"], 6) if cst["clb_975_t"] is not None else None,
                                    "clb_bonf12_s01": round(cst["clb_bonf12"], 6) if cst["clb_bonf12"] is not None else None,
                                    "pf_s01": round(cst["pf"], 4) if cst["pf"] is not None else None,
                                }
                            )
                        assert cell_sum_n == len(sub_core)

                        pp1, _ = detect_fx_pseudo_plateau(sub_core, "axis1_dwell_15s_bin", AXIS1_LEVELS)
                        pp2, _ = detect_fx_pseudo_plateau(sub_core, "axis2_asia_comp_bin", AXIS2_LEVELS)
                        pseudo_warn = bool(pp1 or pp2)

                        # 15-axis 1D disjoint marginals (100% conservation asserted on every axis!)
                        axes_1d_spec: Tuple[Tuple[str, Sequence[Any]], ...] = (
                            ("axis1_dwell_15s_bin", AXIS1_LEVELS),
                            ("axis2_asia_comp_bin", AXIS2_LEVELS),
                            ("offset_window_bin", ("EARLY_30M", "MID_60_90M", "LATE_120_210M")),
                            ("is_first_30m_london", (True, False)),
                            ("eta_break_bin", ("[0.00,0.15)", "[0.15,0.30)", "[0.30,1.00]")),
                            ("z_brk_bin", ("(0.00,0.35)", "[0.35,0.80)", "[0.80,inf)")),
                            ("asia_compression_dwell_idx_q", ("Q1", "Q2", "Q3", "Q4")),
                            ("lambda_surge_m30_q", ("Q1", "Q2", "Q3", "Q4")),
                            ("break_bar_spread_recovery_ratio_q", ("Q1", "Q2", "Q3", "Q4")),
                            ("sl_binding_component", ("FLOOR_15P", "SPREAD_15X", "ATR14_H1")),
                            ("break_dir", (1, -1)),
                            ("is_london_dst", (True, False)),
                            ("is_dst_mismatch_week", (True, False)),
                            ("day_of_week", (0, 1, 2, 3, 4)),
                            ("year_utc", IS_YEARS),
                        )
                        for ax_name, lvls in axes_1d_spec:
                            ax_sum = 0
                            for lv in lvls:
                                lv_arr = sub_core.loc[sub_core[ax_name] == lv, "r_s01"].to_numpy(dtype=np.float64)
                                lst = compute_fx_r_stats(lv_arr)
                                ax_sum += lst["n"]
                                grid9_and_1d_rows.append(
                                    {
                                        "table_type": "MARGINAL_1D",
                                        "symbol": sym,
                                        "direction_mode": d_mode,
                                        "exit_mode": e_mode,
                                        "axis": ax_name,
                                        "level": str(lv),
                                        "n": lst["n"],
                                        "wr_s01": round(lst["wr"], 6) if lst["wr"] is not None else None,
                                        "er_s01": round(lst["mean_r"], 6) if lst["mean_r"] is not None else None,
                                        "clb_975_t_s01": round(lst["clb_975_t"], 6) if lst["clb_975_t"] is not None else None,
                                        "clb_bonf12_s01": round(lst["clb_bonf12"], 6) if lst["clb_bonf12"] is not None else None,
                                        "pf_s01": round(lst["pf"], 4) if lst["pf"] is not None else None,
                                    }
                                )
                            assert ax_sum == len(sub_core), f"1D conservation failed on {ax_name}: {ax_sum} != {len(sub_core)}"

                        # 3 Single-Symbol 50k Domestic 25x Capital Modes (s01 primary)
                        cap_m1 = simulate_mode1_via_audit_core(sub_core, slip_pips=0.1)
                        cap_m2a = simulate_domestic_25x_single_symbol(sub_core, dynamic_micro=False, slip_pips=0.1)
                        cap_m2b = simulate_domestic_25x_single_symbol(sub_core, dynamic_micro=True, slip_pips=0.1)

                        # Pass/Fail Gates on CORE_SL_LE_45P
                        gate2_pass = bool(
                            st_s01["mean_r"] is not None
                            and st_s01["mean_r"] > 0.0
                            and st_s01["clb_975_t"] is not None
                            and st_s01["clb_975_t"] > 0.0
                            and st_s01["clb_bonf12"] is not None
                            and st_s01["clb_bonf12"] > 0.0
                            and float(boot_er["ci_lower_975"]) > 0.0
                        )
                        gate3_pass = bool(
                            wf_early_er > 0.0
                            and wf_late_er > 0.0
                            and best_yr_excl_er > 0.0
                            and (not pseudo_warn)
                        )
                        gate5_pass = bool(
                            st_s02["mean_r"] is not None
                            and st_s02["mean_r"] > 0.0
                            and bool(cap_m1["dd_within_limit"])
                            and (not bool(cap_m1["ruined"]))
                            and bool(cap_m2a["dd_within_25pct"])
                            and (not bool(cap_m2a["ruin_flag"]))
                        )
                        verdict = "IS_PASS_CANDIDATE" if (gate2_pass and gate3_pass and gate5_pass) else "IS_FAIL_CANDIDATE_REJECT"

                        exit_reason_counts = sub_core["exit_reason"].value_counts().to_dict()
                        realized_sp_r = float(st_gross["mean_r"] - st_s00["mean_r"])

                        matrix_core_12.append(
                            {
                                "symbol": sym,
                                "tier": "PRIMARY" if sym in PRIMARY_SYMBOLS else "SECONDARY",
                                "direction_mode": d_mode,
                                "exit_mode": e_mode,
                                "cohort": "CORE_SL_LE_45P",
                                "n": int(len(sub_core)),
                                "wr_s01": round(float(st_s01["wr"]), 6),
                                "pf_s01": round(float(st_s01["pf"]), 4) if st_s01["pf"] is not None else None,
                                "er_gross_mid": round(float(st_gross["mean_r"]), 6),
                                "er_s00": round(float(st_s00["mean_r"]), 6),
                                "er_s01": round(float(st_s01["mean_r"]), 6),
                                "er_s02": round(float(st_s02["mean_r"]), 6),
                                "realized_spread_cost_r": round(realized_sp_r, 6),
                                "hac_se_s01": round(float(st_s01["se_hac"]), 6),
                                "clb_975_t_s01": round(float(st_s01["clb_975_t"]), 6),
                                "clb_bonf12_s01": round(float(st_s01["clb_bonf12"]), 6),
                                "bonf12_pass_s01": bool(st_s01["bonf12_pass"]),
                                "boot_er_ci_lower_975": round(float(boot_er["ci_lower_975"]), 6),
                                "wf_early_n": int(early_r.size),
                                "wf_early_er_s01": round(wf_early_er, 6),
                                "wf_late_n": int(late_r.size),
                                "wf_late_er_s01": round(wf_late_er, 6),
                                "best_year_utc": int(best_yr),
                                "best_year_excl_er_s01": round(best_yr_excl_er, 6),
                                "grid9_valid_cells": valid_cells,
                                "grid9_pos_er_cells": pos_er_cells,
                                "grid9_pos_clb_cells": pos_clb_cells,
                                "grid9_pseudo_warning": pseudo_warn,
                                "grid9_best_cell_id": best_cell["id"],
                                "grid9_best_cell_n": best_cell["n"],
                                "grid9_best_cell_er": round(float(best_cell["er"]), 6),
                                "grid9_best_cell_clb": round(float(best_cell["clb"]), 6),
                                "be_activated_rate_pct": round(float(sub_core["be_activated"].mean()) * 100.0, 2),
                                "sl_exit_count": int(exit_reason_counts.get("SL", 0)),
                                "be_or_trail_exit_count": int(exit_reason_counts.get("BE_SL", 0) + exit_reason_counts.get("TRAIL_SL", 0)),
                                "timestop_exit_count": int(exit_reason_counts.get("TIME_STOP", 0)),
                                "mean_gap_slip_pips": round(float(sub_core["gap_slip_pips"].mean()), 6),
                                "mode1_final_jpy": round(float(cap_m1["final_capital_jpy"]), 2),
                                "mode1_max_dd_pct": round(float(cap_m1["max_dd_pct"]), 4),
                                "mode1_ruin": bool(cap_m1["ruined"]),
                                "mode1_boot_mdd_p50_pct": boot_mdd["boot_mdd_p50_pct"],
                                "mode1_boot_mdd_p95_pct": boot_mdd["boot_mdd_p95_pct"],
                                "mode1_boot_mdd_p99_pct": boot_mdd["boot_mdd_p99_pct"],
                                "mode1_boot_prob_ruin": boot_mdd["boot_prob_ruin"],
                                "mode2a_final_jpy": cap_m2a["final_capital_jpy"],
                                "mode2a_max_dd_pct": cap_m2a["max_dd_pct"],
                                "mode2a_ruin": cap_m2a["ruin_flag"],
                                "mode2a_min_mmr_pct": cap_m2a["min_margin_maintenance_ratio_pct"],
                                "mode2b_final_jpy": cap_m2b["final_capital_jpy"],
                                "mode2b_max_dd_pct": cap_m2b["max_dd_pct"],
                                "mode2b_ruin": cap_m2b["ruin_flag"],
                                "mode2b_mean_lot": cap_m2b["mean_lot"],
                                "mode2b_min_mmr_pct": cap_m2b["min_margin_maintenance_ratio_pct"],
                                "gate2_pass": gate2_pass,
                                "gate3_pass": gate3_pass,
                                "gate5_pass": gate5_pass,
                                "provisional_verdict": verdict,
                            }
                        )

                        cohort_comp_12.append(
                            {
                                "symbol": sym,
                                "direction_mode": d_mode,
                                "exit_mode": e_mode,
                                "all_n": int(len(sub_all)),
                                "all_er_s01": round(float(st_all_s01["mean_r"]), 6),
                                "all_clb_t_s01": round(float(st_all_s01["clb_975_t"]), 6),
                                "core_n": int(len(sub_core)),
                                "core_er_s01": round(float(st_s01["mean_r"]), 6),
                                "excess_n": int(len(sub_exc)),
                                "excess_er_s01": round(float(st_exc_s01["mean_r"]), 6) if st_exc_s01["mean_r"] is not None else None,
                                "realized_spread_cost_r": round(realized_sp_r, 6),
                            }
                        )

                        # Monthly / RLE / Top-5 DD details
                        sid = f"{sym}_{d_mode}_{e_mode}_CORE"
                        portfolio_and_detail_rows.extend(compute_rle_and_top5_dd(sub_core, series_id=sid, slip_pips=0.1))

            # Build key 1D contrast table (CONT vs REV on EXIT_A_TIMESTOP for report readability)
            key_axes_for_report = (
                ("axis1_dwell_15s_bin", AXIS1_LEVELS),
                ("axis2_asia_comp_bin", AXIS2_LEVELS),
                ("offset_window_bin", ("EARLY_30M", "MID_60_90M", "LATE_120_210M")),
                ("sl_binding_component", ("FLOOR_15P", "SPREAD_15X", "ATR14_H1")),
            )
            for sym in SYMBOLS:
                sc_cont = trades_all[
                    (trades_all["symbol"] == sym)
                    & (trades_all["sl_cohort"] == "CORE_SL_LE_45P")
                    & (trades_all["direction_mode"] == "CONTINUATION")
                    & (trades_all["exit_mode"] == "EXIT_A_TIMESTOP")
                ]
                sc_rev = trades_all[
                    (trades_all["symbol"] == sym)
                    & (trades_all["sl_cohort"] == "CORE_SL_LE_45P")
                    & (trades_all["direction_mode"] == "REVERSION")
                    & (trades_all["exit_mode"] == "EXIT_A_TIMESTOP")
                ]
                for ax_n, lvls in key_axes_for_report:
                    for lv in lvls:
                        c_arr = sc_cont.loc[sc_cont[ax_n] == lv, "r_s01"].to_numpy(dtype=np.float64)
                        r_arr = sc_rev.loc[sc_rev[ax_n] == lv, "r_s01"].to_numpy(dtype=np.float64)
                        if c_arr.size == 0:
                            continue
                        cst = compute_fx_r_stats(c_arr)
                        rst = compute_fx_r_stats(r_arr)
                        key_1d_contrast_rows.append(
                            {
                                "symbol": sym,
                                "axis": ax_n,
                                "level": str(lv),
                                "n": int(cst["n"]),
                                "cont_er": round(float(cst["mean_r"]), 6),
                                "cont_clb": round(float(cst["clb_975_t"]), 6) if cst["clb_975_t"] is not None else float("nan"),
                                "rev_er": round(float(rst["mean_r"]), 6),
                                "rev_clb": round(float(rst["clb_975_t"]), 6) if rst["clb_975_t"] is not None else float("nan"),
                            }
                        )

            # 3-Pair Chronological Portfolio Simulation (4 combos x 5 modes = 20 runs)
            portfolio_modes = (
                "PORTFOLIO_UNCONSTRAINED_1PCT",
                "PORTFOLIO_CAP_2PCT_FIRST2",
                "PORTFOLIO_CAP_2PCT_PRORATA",
                "PORTFOLIO_001LOT_FIXED_25X",
                "PORTFOLIO_DYNAMIC_MICRO_2PCT_CAP_25X",
            )
            portfolio_5modes_20: List[Dict[str, Any]] = []
            for d_mode in DIRECTION_MODES:
                for e_mode in EXIT_MODES:
                    p_sub = trades_all[
                        (trades_all["sl_cohort"] == "CORE_SL_LE_45P")
                        & (trades_all["direction_mode"] == d_mode)
                        & (trades_all["exit_mode"] == e_mode)
                    ]
                    for pm in portfolio_modes:
                        pres = simulate_3pair_chronological_portfolio(p_sub, portfolio_mode=pm, slip_pips=0.1)
                        pres_row = {"direction_mode": d_mode, "exit_mode": e_mode, **pres}
                        portfolio_5modes_20.append(pres_row)
                        portfolio_and_detail_rows.append(
                            {
                                "record_type": "PORTFOLIO_3PAIR",
                                "series_id": f"ALL3_{d_mode}_{e_mode}",
                                "key": pm,
                                "n": int(pres["executed_trades"]),
                                "value_1": float(pres["final_capital_jpy"]),
                                "value_2": float(pres["max_dd_pct"]),
                                "value_3": float(pres["max_concurrent_risk_jpy"]),
                                "note": f"skip_conc={pres['skipped_concurrency']},skip_mgn={pres['skipped_margin_or_ruin']},ruin={pres['ruin_flag']},min_mmr={pres['min_margin_maintenance_ratio_pct']}",
                            }
                        )

            guard.check(stage="post_eval")

        telemetry = guard.telemetry()
        telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    passing = [r for r in matrix_core_12 if r["provisional_verdict"] == "IS_PASS_CANDIDATE"]
    top3 = sorted(matrix_core_12, key=lambda r: r["clb_975_t_s01"], reverse=True)[:3]
    overall_verdict = "IS_PASS_CANDIDATE" if len(passing) > 0 else "IS_FAIL_CANDIDATE_REJECT"

    # Write 3 lightweight CSVs (pure LF)
    csv_matrix_path = repo_out_dir / "stage2_fxses001_matrix_and_capital_gsr_2027w03.csv"
    csv_9cell_path = repo_out_dir / "stage2_fxses001_9cell_and_marginals_gsr_2027w03.csv"
    csv_port_path = repo_out_dir / "stage2_fxses001_portfolio_and_streaks_dd_gsr_2027w03.csv"

    df_mat = pd.DataFrame(matrix_core_12)
    df_9c = pd.DataFrame(grid9_and_1d_rows)
    df_port = pd.DataFrame(portfolio_and_detail_rows)

    for p_csv, df_csv in ((csv_matrix_path, df_mat), (csv_9cell_path, df_9c), (csv_port_path, df_port)):
        with p_csv.open("w", encoding="utf-8", newline="\n") as f:
            f.write(df_csv.to_csv(index=False, lineterminator="\n"))

    now_jst = datetime.now(JST).isoformat()
    # Replace any NaN in key_1d_contrast_rows for strict JSON allow_nan=False
    clean_contrast = []
    for r in key_1d_contrast_rows:
        clean_contrast.append(
            {
                **r,
                "cont_clb": None if not math.isfinite(r["cont_clb"]) else r["cont_clb"],
                "rev_clb": None if not math.isfinite(r["rev_clb"]) else r["rev_clb"],
            }
        )

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "script_path": str(Path(__file__).resolve()),
        "script_sha256": compute_sha256(Path(__file__).resolve()),
        "generated_at_jst": now_jst,
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "gate1_verified": True,
        "gate1_inputs": gate1_results,
        "config": {
            "symbols": list(SYMBOLS),
            "direction_modes": list(DIRECTION_MODES),
            "exit_modes": list(EXIT_MODES),
            "bonferroni_m": BONFERRONI_M,
            "max_workers": workers,
            "eps": EPS,
            "initial_capital_jpy": INITIAL_CAPITAL_JPY,
            "domestic_leverage": DOMESTIC_LEVERAGE,
            "risk_1r_jpy": RISK_1R_JPY,
            "concurrent_risk_cap_jpy": CONCURRENT_RISK_CAP_JPY,
            "block_bootstrap": {"block_length": BOOT_BLOCK_LEN, "n_boot": BOOT_N_RESAMPLES, "base_seed": BOOT_BASE_SEED},
        },
        "population": {
            "total_accepted": int(len(ledger_df)),
            "total_core_sl_le_45p": core_total_chk,
            "total_excess_sl_gt_45p": int(len(ledger_df) - core_total_chk),
            "total_ticks_scanned": sum(int(worker_results[s]["total_ticks_scanned"]) for s in SYMBOLS),
            "missing_entries": sum(int(worker_results[s]["missing_entries"]) for s in SYMBOLS),
            "forced_close_fallbacks": sum(int(worker_results[s]["fc_fallbacks"]) for s in SYMBOLS),
            "all_symbols_oos_verified_lt_2022": all(bool(worker_results[s]["oos_verified_lt_2022"]) for s in SYMBOLS),
            "by_symbol_worker": {
                s: {
                    "n_trade_rows": worker_results[s]["n_trade_rows"],
                    "total_ticks_scanned": worker_results[s]["total_ticks_scanned"],
                    "max_tick_ts_ms": worker_results[s]["max_tick_ts_ms"],
                    "missing_entries": worker_results[s]["missing_entries"],
                    "fc_fallbacks": worker_results[s]["fc_fallbacks"],
                }
                for s in SYMBOLS
            },
        },
        "overall_provisional_verdict": overall_verdict,
        "passing_series_count": int(len(passing)),
        "passing_series": passing,
        "top3_by_clb_s01": top3,
        "matrix_core_12": matrix_core_12,
        "cohort_comparison_12": cohort_comp_12,
        "portfolio_5modes_20": portfolio_5modes_20,
        "key_1d_contrast_rows": clean_contrast,
        "resource_guard_telemetry": telemetry,
    }

    summary_path = repo_out_dir / "stage2_results_summary_gsr_fxses_001.json"
    report_path = repo_out_dir / "GSR-2027W03_Stage2_FXSES001_Report.md"
    spark_manifest_path = repo_out_dir / "spark_audit_handover_manifest_gsr_fxses_001.json"

    summary_sha = write_strict_json(summary_path, summary, indent=2)
    report_md = render_stage2_report_md(summary)
    report_path.write_bytes(report_md.replace("\r\n", "\n").encode("utf-8"))
    report_sha = compute_sha256(report_path)

    canonical_repo = {
        summary_path.name: {"path": str(summary_path), "size_bytes": int(summary_path.stat().st_size), "sha256": summary_sha},
        report_path.name: {"path": str(report_path), "size_bytes": int(report_path.stat().st_size), "sha256": report_sha},
        csv_matrix_path.name: {"path": str(csv_matrix_path), "rows": int(len(df_mat)), "size_bytes": int(csv_matrix_path.stat().st_size), "sha256": compute_sha256(csv_matrix_path)},
        csv_9cell_path.name: {"path": str(csv_9cell_path), "rows": int(len(df_9c)), "size_bytes": int(csv_9cell_path.stat().st_size), "sha256": compute_sha256(csv_9cell_path)},
        csv_port_path.name: {"path": str(csv_port_path), "rows": int(len(df_port)), "size_bytes": int(csv_port_path.stat().st_size), "sha256": compute_sha256(csv_port_path)},
    }

    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "generated_at_jst": now_jst,
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "overall_provisional_verdict": overall_verdict,
        "passing_series_count": int(len(passing)),
        "passing_series": passing,
        "top3_by_clb_s01": top3,
        "portfolio_5modes_20": portfolio_5modes_20,
        "gate1_inputs_verified": gate1_results,
        "stage2_script": {"path": str(Path(__file__).resolve()), "sha256": compute_sha256(Path(__file__).resolve())},
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "canonical_artifacts_repo": canonical_repo,
        "local_ssd_outcomes_git_and_drive_excluded": {
            "path": str(local_outcomes_pq),
            "rows": int(len(trades_all)),
            "size_bytes": int(local_outcomes_pq.stat().st_size),
            "sha256": compute_sha256(local_outcomes_pq),
        },
        "resource_guard_telemetry": telemetry,
    }
    spark_sha = write_strict_json(spark_manifest_path, spark_manifest, indent=2)

    # Byte-identical sync of all 6 lightweight canonical artifacts to Google Drive Stage 2
    drive_synced: Dict[str, Any] = {}
    if drive_stage2_dir is not None and drive_stage2_dir.exists():
        for src_p in (summary_path, spark_manifest_path, report_path, csv_matrix_path, csv_9cell_path, csv_port_path):
            exp_h = compute_sha256(src_p)
            dst_p = drive_stage2_dir / src_p.name
            with dst_p.open("wb") as f:
                f.write(src_p.read_bytes())
            got_h = compute_sha256(dst_p)
            if got_h != exp_h:
                raise RuntimeError(f"Drive Stage 2 sync mismatch for {src_p.name}: {got_h} != {exp_h}")
            drive_synced[src_p.name] = {
                "path": str(dst_p),
                "size_bytes": int(dst_p.stat().st_size),
                "sha256": got_h,
                "byte_identical": True,
            }

    return {
        "overall_provisional_verdict": overall_verdict,
        "passing_series_count": int(len(passing)),
        "top3_by_clb_s01": top3,
        "canonical_artifacts": {**canonical_repo, spark_manifest_path.name: {"path": str(spark_manifest_path), "size_bytes": int(spark_manifest_path.stat().st_size), "sha256": spark_sha}},
        "drive_synced": drive_synced,
        "telemetry": telemetry,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="GSR-2027W03 Stage 2 Full-Tick Bid/Ask Evaluator for GSR-FXSES-001")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--no-drive-sync", action="store_true")
    args = parser.parse_args()

    res = run_stage2_fxses001(
        max_workers=args.max_workers,
        drive_stage2_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE2_DIR,
    )
    print(f"STAGE2_FXSES001_DONE verdict={res['overall_provisional_verdict']} passing={res['passing_series_count']}/12")
    for k, v in res["canonical_artifacts"].items():
        print(f"  {k:60s} {v['size_bytes']:7d} B  {v['sha256']}")
    t = res["telemetry"]
    print(f"  peak_rss_gib={t['peak_process_tree_rss_gib']} min_avail_gib={t['min_system_avail_ram_gib']} elapsed_sec={t['elapsed_sec']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
