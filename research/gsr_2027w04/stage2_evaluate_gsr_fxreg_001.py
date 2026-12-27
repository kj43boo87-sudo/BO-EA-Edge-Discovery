#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w04/stage2_evaluate_gsr_fxreg_001.py

Order GSR-2027W04-S2-FXREG-001:
GSR-2027W04 Stage 2 Full-Tick Strict Bid/Ask Evaluation, Strengthened Anti-Snooping M=2 Gates,
Ablation & Complement Verification, W03 Parity Assertion, and 50,000 JPY Domestic 25x
2-Pair Portfolio Evaluator for GSR-FXREG-001.

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY USDJPY / AUDJPY IS Tick Parquets (2015-01-01..2021-12-31 UTC, 14 tick files).
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on EVERY table.
2. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified):
   - Directly imports contracts, integrity, resource_guard, stats_engine, stress_tests, capital_sim.
3. SPARK GUARD #1 & #2 (Pre-Rollover Mandatory Close + Strict Tick-by-Tick Bid/Ask SL-First):
   - Identical execution physics to verified W03 engine (enforced via W03 BASE_CORE parity assertion <= 1e-5).
4. STRENGTHENED ANTI-SNOOPING M=2 HURDLE (PRIMARY_PASS EXIT_B_BE_TRAIL ONLY):
   - Gate 2: s01 (+0.1p) clb_975_t > +0.05 R AND clb_bonf2 > 0 AND boot_er_ci_lower_975 > 0.
   - Gate 3: WF EARLY > 0 AND WF LATE > 0 AND best_year_excluded > 0 AND monday_excluded (Tue-Fri) > 0
             AND no PSEUDO_PLATEAU_WARNING on 9-cell regime grid.
   - Gate 5: s02 (+0.2p) E[R] > 0 AND Mode 1 & Mode 2-A Max DD <= 25.0% (ruin=False).
   - Sens10 / Gate-alone / EXIT_A diagnostic / sub-slices can NEVER upgrade official verdict to PASS.
5. SPARK GUARD #3 (50,000 JPY Domestic 25x & <= 2.0% Concurrent Portfolio Risk Cap):
   - 2-pair Yen Crosses structurally cap 1R=500 JPY concurrent risk at <= 1,000 JPY (2.0%).
   - Reports 3 chronological 2-pair portfolio modes, simultaneous dual-SL days, and overlapping-day R correlation.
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
ORDER_ID = "GSR-2027W04-S2-FXREG-001"
STAGE1_ORDER_ID = "GSR-2027W04-S1-FXREG-001"
WEEK_ID = "GSR-2027W04"
CANDIDATE_ID = "GSR-FXREG-001"
STRATEGY_TRACK = "FX_EXPANSION"
STAGE_NAME = "STAGE2_FXREG001_IS_TICK_BIDASK_M2_AND_50K_PORTFOLIO_EVAL"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))
SYMBOLS: Tuple[str, ...] = ("USDJPY", "AUDJPY")
SYMBOL_PRIORITY: Dict[str, int] = {"USDJPY": 0, "AUDJPY": 1}
EXIT_MODES: Tuple[str, ...] = ("EXIT_B_BE_TRAIL", "EXIT_A_TIMESTOP")

BONFERRONI_M = 2
STRENGTHENED_CLB_HURDLE_R = 0.05
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270402

INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
CONCURRENT_RISK_CAP_JPY = 1_000.0  # 2.0% of 50,000 JPY (Spark Guard #3)
DOMESTIC_LEVERAGE = 25.0
MAX_DD_LIMIT_PCT = 25.0
MICRO_LOT_UNITS = 1_000.0  # 0.01 lot = 1,000 base units -> 10 JPY/pip for JPY crosses
TRAIL_ATR_MULT = 1.5

MS_PER_MIN = 60_000
MS_PER_5M = 300_000

AXIS1_LEVELS: Tuple[str, ...] = ("(-inf,0.00]", "(0.00,0.10]", "(0.10,inf)")
AXIS2_LEVELS: Tuple[str, ...] = ("(0.00,1.00)", "[1.00,1.30)", "[1.30,inf)")
GRID_9CELL_LABELS: Tuple[str, ...] = tuple(f"{a1}|{a2}" for a1 in AXIS1_LEVELS for a2 in AXIS2_LEVELS)

COHORT_SPECS: Tuple[Tuple[str, str], ...] = (
    ("PRIMARY_PASS", "PRIMARY_PASS (M=2 Official)"),
    ("SENS10_PASS", "SENS10_PASS (Sensitivity theta=0.10)"),
    ("BASE_CORE", "BASE_CORE (Control & W03 Parity)"),
    ("GATE_A_T00_CORE", "GATE_A_T00_CORE (Ablation A alone)"),
    ("GATE_B_CORE", "GATE_B_CORE (Ablation B alone)"),
    ("OUTSIDE_PRIMARY_CORE", "OUTSIDE_PRIMARY_CORE (BASE \\ PRIMARY)"),
)

PORTFOLIO_2PAIR_MODES: Tuple[str, ...] = (
    "PORTFOLIO_2PAIR_1R_500JPY",
    "PORTFOLIO_2PAIR_001LOT_FIXED_25X",
    "PORTFOLIO_2PAIR_DYNAMIC_MICRO_25X",
)

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w04"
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
        "name": "stage1_profile_gsr_fxreg_001.py",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "stage1_profile_gsr_fxreg_001.py"),
        "sha256": "ea083d98b7eafacb0d45ae307f07d64b282c88f04e5094a1492e1bffa37b7ed6",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_fxreg_001.json",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "stage1_to_stage2_handover_manifest_gsr_fxreg_001.json"),
        "sha256": "e26889f0b04896c05cbb1a6c87e2c538112e774af9e33900799c739e6e553eeb",
    },
    {
        "name": "GSR-2027W04_Stage1_FXREG001_Profile_Report.md",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "GSR-2027W04_Stage1_FXREG001_Profile_Report.md"),
        "sha256": "28d48ba88042a73f8cf64f78346499a644d1f92f4fb40fd3a31b263b84049d30",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet",
        "sha256": "feb1572b07e894fb6528893c5d2965398742a4c678687a28a05ff56a8e0e6c79",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxreg_001.csv",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_opportunity_ledger_gsr_fxreg_001.csv",
        "sha256": "efb9b3d1d1c4bf1d6038205cd3a6713c7b0d94cf5774fc6c1cff9faf2e51450c",
    },
)

EXPECTED_STAGE1_POP: Dict[str, Any] = {
    "total_accepted": 2224,
    "total_base_core": 2212,
    "total_excess_sl_gt_45p": 12,
    "total_primary_pass": 407,
    "total_sens10_pass": 213,
    "by_symbol_base_core": {"USDJPY": 1135, "AUDJPY": 1077},
    "by_symbol_primary": {"USDJPY": 187, "AUDJPY": 220},
    "by_symbol_sens10": {"USDJPY": 109, "AUDJPY": 104},
}

W03_PARITY_EXPECTED_BASE_CORE_EXIT_B_S01_ER: Dict[str, float] = {
    "USDJPY": 0.050306,
    "AUDJPY": 0.057952,
}
W03_PARITY_TOLERANCE_ABS = 1e-5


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
#    Mathematically identical to W03 verified engine (asserted <= 1e-5).
# =============================================================================
def _find_forced_close_tick(
    forced_close_ts_ms: int,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    entry_tick_idx: int,
) -> Tuple[int, float, float, bool]:
    fc_lo = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="left"))
    fc_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms + MS_PER_5M, side="right"))
    if fc_hi > fc_lo:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), False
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
      - SL-first strictly enforced on every tick BEFORE any BE activation or trailing update.
      - Vectorized fast path is bit-identical to reference_loop=True.
    """
    if direction not in ("BUY", "SELL"):
        raise ValueError(f"Invalid direction={direction}")
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Invalid exit_mode={exit_mode}")

    inv_pip = 1.0 / float(pip_size)
    is_buy = direction == "BUY"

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
            if reference_loop:
                cur_sl = init_sl
                t_peak = entry_exec
                for k in range(h_ts.size):
                    px = float(exit_side[k])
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
                    be_activated = True
                    n_rem = h_ts.size - (idx_be + 1)
                    if n_rem > 0:
                        if is_buy:
                            peak_up_to_be = max(entry_exec, float(np.max(exit_side[: idx_be + 1])))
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
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = PIP_SIZES[symbol]

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"fxreg_s2_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[fxreg_s2/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("worker_start")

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
            direction = str(r["dir_continuation"])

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
                        "direction_mode": "CONTINUATION",
                        "exit_mode": e_mode,
                        "direction": direction,
                        "london_date": str(r["london_date"]),
                        "year_utc": int(r["year_utc"]),
                        "day_of_week": int(r["day_of_week"]),
                        "is_monday": bool(r["is_monday"]),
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
                        "offset_window_bin": str(r["offset_window_bin"]),
                        "signed_z_trend_h4": float(r["signed_z_trend_h4"]),
                        "v_regime_h1": float(r["v_regime_h1"]),
                        "gate_a_pass_t00": bool(r["gate_a_pass_t00"]),
                        "gate_a_pass_t10": bool(r["gate_a_pass_t10"]),
                        "gate_b_pass": bool(r["gate_b_pass"]),
                        "fxreg_base_core": bool(r["fxreg_base_core"]),
                        "fxreg_gate_a_t00_core": bool(r["fxreg_gate_a_t00_core"]),
                        "fxreg_gate_a_t10_core": bool(r["fxreg_gate_a_t10_core"]),
                        "fxreg_gate_b_core": bool(r["fxreg_gate_b_core"]),
                        "fxreg_primary_pass": bool(r["fxreg_primary_pass"]),
                        "fxreg_sens10_pass": bool(r["fxreg_sens10_pass"]),
                        "axis1_signed_z_trend_bin": str(r["axis1_signed_z_trend_bin"]),
                        "axis2_v_regime_bin": str(r["axis2_v_regime_bin"]),
                        "grid_9cell_id": str(r["grid_9cell_id"]),
                        "raw_bid_ask_pips": raw_p,
                        "gross_mid_pips": gross_p,
                        "realized_spread_cost_pips": float(sim["realized_spread_cost_pips"]),
                        "r_gross_mid": gross_p / sl_p,
                        "r_s00": raw_p / sl_p,
                        "r_s01": (raw_p - 0.1) / sl_p,
                        "r_s02": (raw_p - 0.2) / sl_p,
                    }
                )

        del t_ts, t_bid, t_ask
        gc.collect()

    out_df = pd.DataFrame(trade_rows)
    temp_pq = Path(temp_out_dir) / f"_tmp_fxreg_s2_{symbol}.parquet"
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


# =============================================================================
# 5. Statistics, Bonferroni M=2, Welch Complement Test, Bootstrap & Gates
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
            "mean_r": None, "se_hac": None, "nw_lag": 0, "t_stat_hac": None,
            "p_1side_hac": None, "clb_975_t": None, "clb_bonf2": None,
            "bonf2_pass": False, "sum_r": 0.0,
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
        if se_hac > 0.0:
            t_stat = float(mean_r / se_hac)
            p_1side = float(1.0 - stats.t.cdf(t_stat, df=n - 1))
        else:
            t_stat = None
            p_1side = None
    else:
        clb_bonf = None
        t_stat = None
        p_1side = None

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
        "t_stat_hac": t_stat,
        "p_1side_hac": p_1side,
        "clb_975_t": clb_t,
        "clb_bonf2": clb_bonf,
        "bonf2_pass": bool(clb_bonf is not None and clb_bonf > 0.0),
        "sum_r": float(np.sum(arr, dtype=np.float64)),
    }


def compute_welch_complement_test(r_primary: np.ndarray, r_outside: np.ndarray) -> Dict[str, Any]:
    a = np.asarray(r_primary, dtype=np.float64).ravel()
    b = np.asarray(r_outside, dtype=np.float64).ravel()
    if a.size < 2 or b.size < 2:
        return {"delta_er": None, "welch_t": None, "welch_p_2side": None, "welch_p_1side_gt": None}
    delta = float(np.mean(a, dtype=np.float64) - np.mean(b, dtype=np.float64))
    res = stats.ttest_ind(a, b, equal_var=False)
    t_val = float(res.statistic) if np.isfinite(res.statistic) else None
    p2 = float(res.pvalue) if np.isfinite(res.pvalue) else None
    if t_val is not None and p2 is not None:
        p1 = (p2 / 2.0) if t_val >= 0.0 else (1.0 - p2 / 2.0)
    else:
        p1 = None
    return {
        "delta_er": delta,
        "welch_t": t_val,
        "welch_p_2side": p2,
        "welch_p_1side_gt": p1,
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
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {"boot_mdd_p50_pct": 0.0, "boot_mdd_p95_pct": 0.0, "boot_mdd_p99_pct": 0.0, "boot_prob_ruin": 0.0}

    rng = np.random.default_rng(int(seed))
    p_new = 1.0 / float(max(1, block_length))
    mdds = np.empty(n_boot, dtype=np.float64)
    ruins = np.zeros(n_boot, dtype=np.bool_)

    batch_sz = 500
    pos = 0
    while pos < n_boot:
        b = min(batch_sz, n_boot - pos)
        starts = rng.integers(0, n, size=(b, n), dtype=np.int64)
        new_block = rng.random(size=(b, n)) < p_new
        new_block[:, 0] = True
        idx = np.empty((b, n), dtype=np.int64)
        idx[:, 0] = starts[:, 0]
        for t in range(1, n):
            idx[:, t] = np.where(new_block[:, t], starts[:, t], (idx[:, t - 1] + 1) % n)

        pnl_mat = arr[idx] * float(risk_jpy)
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
            eq = np.where(active, np.maximum(0.0, eq + pnl_mat[:, t]), eq)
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


def evaluate_strengthened_gates(
    *,
    gate1_ok: bool,
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    boot_er_ci_lower_975: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    monday_excl_er: Optional[float],
    pseudo_plateau_warning: bool,
    er_s02: Optional[float],
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_dd_pct: float,
    mode2a_ruin: bool,
) -> Dict[str, Any]:
    """
    Evaluate strengthened anti-snooping gates for GSR-FXREG-001 PRIMARY_PASS EXIT_B_BE_TRAIL (M=2):
      - Gate 2: clb_975_t > +0.05 R AND clb_bonf2 > 0.0 AND boot_er_ci_lower_975 > 0.0
      - Gate 3: wf_early > 0 AND wf_late > 0 AND best_year_excl > 0 AND monday_excl > 0 AND not pseudo_plateau
      - Gate 5: er_s02 > 0 AND Mode 1 DD <= 25% (no ruin) AND Mode 2-A DD <= 25% (no ruin)
    """
    g2_clb005 = bool(clb_975_t is not None and clb_975_t > STRENGTHENED_CLB_HURDLE_R + EPS)
    g2_bonf2 = bool(clb_bonf2 is not None and clb_bonf2 > 0.0 + EPS)
    g2_boot = bool(boot_er_ci_lower_975 is not None and boot_er_ci_lower_975 > 0.0 + EPS)
    gate2_pass = g2_clb005 and g2_bonf2 and g2_boot

    g3_wf_early = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    g3_wf_late = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    g3_best_yr = bool(best_year_excl_er is not None and best_year_excl_er > 0.0 + EPS)
    g3_mon_excl = bool(monday_excl_er is not None and monday_excl_er > 0.0 + EPS)
    g3_no_pseudo = not bool(pseudo_plateau_warning)
    gate3_pass = g3_wf_early and g3_wf_late and g3_best_yr and g3_mon_excl and g3_no_pseudo

    g5_s02 = bool(er_s02 is not None and er_s02 > 0.0 + EPS)
    g5_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    g5_m2a = (not bool(mode2a_ruin)) and (float(mode2a_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    gate5_pass = g5_s02 and g5_m1 and g5_m2a

    all_pass = bool(gate1_ok) and gate2_pass and gate3_pass and gate5_pass
    verdict = "IS_PASS_CANDIDATE" if all_pass else "IS_FAIL_CANDIDATE_REJECT"
    return {
        "gate1_pass": bool(gate1_ok),
        "gate2_pass": gate2_pass,
        "gate2_breakdown": {"clb_gt_plus005": g2_clb005, "bonf2_gt_0": g2_bonf2, "boot_ci_gt_0": g2_boot},
        "gate3_pass": gate3_pass,
        "gate3_breakdown": {
            "wf_early_gt_0": g3_wf_early,
            "wf_late_gt_0": g3_wf_late,
            "best_year_excl_gt_0": g3_best_yr,
            "monday_excl_gt_0": g3_mon_excl,
            "no_pseudo_plateau": g3_no_pseudo,
        },
        "gate5_pass": gate5_pass,
        "gate5_breakdown": {"s02_gt_0": g5_s02, "mode1_dd_le_25": g5_m1, "mode2a_dd_le_25": g5_m2a},
        "all_gates_pass": all_pass,
        "verdict": verdict,
    }


# =============================================================================
# 6. Domestic 25x Capital Simulation (Single-Symbol & 2-Pair Portfolio)
# =============================================================================
def _jpy_cross_margin_001lot(entry_exec_price: float, leverage: float = DOMESTIC_LEVERAGE) -> float:
    return (MICRO_LOT_UNITS * float(entry_exec_price)) / float(leverage)


def simulate_mode1_via_audit_core(df_sub: pd.DataFrame, *, slip_pips: float = 0.1) -> Dict[str, Any]:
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
    res.pop("equity_curve_jpy", None)
    res["ruin_flag"] = bool(res["ruined"])
    return res


def simulate_domestic_25x_single_symbol(
    df_sub: pd.DataFrame,
    *,
    dynamic_micro: bool,
    slip_pips: float = 0.1,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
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
    pv_jpy = 10.0  # JPY crosses: 1 pip (0.01) @ 1,000 units = 10 JPY

    for idx, row in enumerate(df_sub.itertuples(index=False)):
        m_001 = _jpy_cross_margin_001lot(float(row.entry_exec_price), leverage=leverage)
        if dynamic_micro:
            k_micro = math.floor(RISK_1R_JPY / max(float(row.planned_sl_pips) * pv_jpy, 1e-9))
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
        raw_pnl = net_p * pv_jpy * float(lot_mult)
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


def compute_2pair_overlap_and_dual_sl_stats(df_all: pd.DataFrame) -> Dict[str, Any]:
    """
    Compute overlapping-day statistics for 2-pair Yen Crosses (USDJPY & AUDJPY):
      - overlapping_days: days where BOTH USDJPY and AUDJPY fire
      - simultaneous_dual_sl_days: overlapping days where BOTH hit initial SL (exit_reason == 'SL')
      - simultaneous_dual_loss_days: overlapping days where BOTH have r_s01 < -EPS
      - daily_r_pearson_r / p_value: correlation between USDJPY r_s01 and AUDJPY r_s01 on overlapping days
    """
    if len(df_all) == 0:
        return {
            "overlapping_days": 0,
            "simultaneous_dual_sl_days": 0,
            "simultaneous_dual_loss_days": 0,
            "daily_r_pearson_r": None,
            "daily_r_pearson_p": None,
        }
    uj = df_all[df_all["symbol"] == "USDJPY"][["london_date", "r_s01", "exit_reason"]].rename(
        columns={"r_s01": "r_uj", "exit_reason": "ex_uj"}
    )
    aj = df_all[df_all["symbol"] == "AUDJPY"][["london_date", "r_s01", "exit_reason"]].rename(
        columns={"r_s01": "r_aj", "exit_reason": "ex_aj"}
    )
    merged = pd.merge(uj, aj, on="london_date", how="inner")
    n_ov = int(len(merged))
    if n_ov == 0:
        return {
            "overlapping_days": 0,
            "simultaneous_dual_sl_days": 0,
            "simultaneous_dual_loss_days": 0,
            "daily_r_pearson_r": None,
            "daily_r_pearson_p": None,
        }
    dual_sl = int(((merged["ex_uj"] == "SL") & (merged["ex_aj"] == "SL")).sum())
    dual_loss = int(((merged["r_uj"] < -EPS) & (merged["r_aj"] < -EPS)).sum())
    if n_ov >= 3 and np.std(merged["r_uj"]) > EPS and np.std(merged["r_aj"]) > EPS:
        pr, pp = stats.pearsonr(merged["r_uj"].to_numpy(dtype=np.float64), merged["r_aj"].to_numpy(dtype=np.float64))
        corr_r = round(float(pr), 6) if np.isfinite(pr) else None
        corr_p = round(float(pp), 6) if np.isfinite(pp) else None
    else:
        corr_r, corr_p = None, None
    return {
        "overlapping_days": n_ov,
        "simultaneous_dual_sl_days": dual_sl,
        "simultaneous_dual_loss_days": dual_loss,
        "daily_r_pearson_r": corr_r,
        "daily_r_pearson_p": corr_p,
    }


def simulate_2pair_chronological_portfolio(
    df_all: pd.DataFrame,
    *,
    portfolio_mode: str,
    slip_pips: float = 0.1,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
    """
    Chronological event-driven 2-pair Yen Cross portfolio simulator (Spark Guard #3):
      1. PORTFOLIO_2PAIR_1R_500JPY: 500 JPY/trade; max 2 open -> max 1,000 JPY (2.0%) structurally guaranteed.
      2. PORTFOLIO_2PAIR_001LOT_FIXED_25X: 0.01 lot fixed across both pairs, exact concurrent 25x margin & min MMR%.
      3. PORTFOLIO_2PAIR_DYNAMIC_MICRO_25X: 0.01..0.03 lot capped at 500 JPY/trade & 1,000 JPY total concurrent risk & 25x margin.
    """
    ov_stats = compute_2pair_overlap_and_dual_sl_stats(df_all)
    if len(df_all) == 0:
        return {
            "portfolio_mode": portfolio_mode,
            "audit_mode": "OFFICIAL_AUDIT",
            "eligible_for_official_audit": True,
            "total_signals": 0,
            "executed_trades": 0,
            "skipped_concurrency": 0,
            "skipped_margin_or_ruin": 0,
            "final_capital_jpy": initial_capital_jpy,
            "net_profit_jpy": 0.0,
            "return_pct": 0.0,
            "profit_factor": 0.0,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "dd_within_25pct": True,
            "ruin_flag": False,
            "max_concurrent_positions": 0,
            "max_concurrent_risk_jpy": 0.0,
            "min_margin_maintenance_ratio_pct": None,
            **ov_stats,
        }

    df = df_all.copy()
    df["sym_prio"] = df["symbol"].map(SYMBOL_PRIORITY).astype(np.int32)
    df = df.sort_values(["entry_ts_ms", "sym_prio", "exit_ts_ms"], kind="mergesort", ignore_index=True)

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
    open_pos: List[Dict[str, Any]] = []
    pv_jpy = 10.0

    def _close_due_positions(up_to_ts: int) -> None:
        nonlocal eq, peak, max_dd_jpy, max_dd_pct, ruin_flag
        due = [p for p in open_pos if p["exit_ts_ms"] <= up_to_ts]
        if not due:
            return
        due.sort(key=lambda p: (p["exit_ts_ms"], p["prio"]))
        open_pos[:] = [p for p in open_pos if p["exit_ts_ms"] > up_to_ts]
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

        sl_p = float(row.planned_sl_pips)
        net_p = float(row.raw_bid_ask_pips) - float(slip_pips)
        r_mult = net_p / sl_p
        m_001 = _jpy_cross_margin_001lot(float(row.entry_exec_price), leverage=leverage)

        cur_open_risk = sum(p["risk_jpy"] for p in open_pos)
        cur_open_margin = sum(p["margin_jpy"] for p in open_pos)

        if portfolio_mode == "PORTFOLIO_2PAIR_1R_500JPY":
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
        elif portfolio_mode == "PORTFOLIO_2PAIR_001LOT_FIXED_25X":
            margin_i = m_001
            if eq + EPS < cur_open_margin + margin_i:
                skipped_margin += 1
                if cur_open_margin == 0.0:
                    ruin_flag = True
                continue
            risk_i = sl_p * pv_jpy
            pnl_i = net_p * pv_jpy
        elif portfolio_mode == "PORTFOLIO_2PAIR_DYNAMIC_MICRO_25X":
            rem_risk_budget = CONCURRENT_RISK_CAP_JPY - cur_open_risk
            risk_unit_001 = sl_p * pv_jpy
            if rem_risk_budget + EPS < risk_unit_001:
                skipped_conc += 1
                continue
            max_lots_by_1r = math.floor(RISK_1R_JPY / max(risk_unit_001, 1e-9))
            max_lots_by_cap = math.floor(rem_risk_budget / max(risk_unit_001, 1e-9))
            lot_mult = int(min(3, max(1, min(max_lots_by_1r, max_lots_by_cap))))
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
            pnl_i = net_p * pv_jpy * float(lot_mult)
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
        **ov_stats,
    }


def compute_rle_and_top5_dd(df_sub: pd.DataFrame, *, series_id: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    if len(df_sub) == 0:
        return rows
    r_arr = df_sub["r_s01"].to_numpy(dtype=np.float64)
    wins_mask = r_arr > EPS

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

    for dd_mode in ("DD_OFFICIAL_50K_RUIN_STOP", "DD_CONTINUOUS_UNBOUNDED_ALL"):
        eq = INITIAL_CAPITAL_JPY
        peak = eq
        peak_date = "START"
        episodes: List[Dict[str, Any]] = []
        in_dd = False
        cur_ep: Optional[Dict[str, Any]] = None

        for row in df_sub.itertuples(index=False):
            if dd_mode == "DD_OFFICIAL_50K_RUIN_STOP" and eq + EPS < RISK_1R_JPY:
                break
            raw_pnl = float(row.r_s01) * RISK_1R_JPY
            eq = max(0.0, eq + max(-eq, raw_pnl)) if dd_mode == "DD_OFFICIAL_50K_RUIN_STOP" else (eq + raw_pnl)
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
                    cur_ep = {"peak_date": peak_date, "trough_date": d_str, "dd_jpy": dd_j, "dd_pct": dd_p}
        if in_dd and cur_ep is not None:
            episodes.append(cur_ep)

        episodes.sort(key=lambda e: (-e["dd_jpy"], e["peak_date"]))
        for rk, ep in enumerate(episodes[:5], 1):
            rows.append(
                {
                    "record_type": dd_mode,
                    "series_id": series_id,
                    "key": f"TOP{rk}_{ep['peak_date']}_to_{ep['trough_date']}",
                    "n": rk,
                    "value_1": round(float(ep["dd_jpy"]), 2),
                    "value_2": round(float(ep["dd_pct"]), 4),
                    "value_3": 0.0,
                    "note": "val1=dd_jpy,val2=dd_pct",
                }
            )
    return rows


# =============================================================================
# 7. Cohort Evaluation Helper
# =============================================================================
def _slice_cohort_df(df_sym_exit: pd.DataFrame, cohort_key: str) -> pd.DataFrame:
    if cohort_key == "PRIMARY_PASS":
        return df_sym_exit[df_sym_exit["fxreg_primary_pass"]].copy()
    if cohort_key == "SENS10_PASS":
        return df_sym_exit[df_sym_exit["fxreg_sens10_pass"]].copy()
    if cohort_key == "BASE_CORE":
        return df_sym_exit[df_sym_exit["fxreg_base_core"]].copy()
    if cohort_key == "GATE_A_T00_CORE":
        return df_sym_exit[df_sym_exit["fxreg_gate_a_t00_core"]].copy()
    if cohort_key == "GATE_B_CORE":
        return df_sym_exit[df_sym_exit["fxreg_gate_b_core"]].copy()
    if cohort_key == "OUTSIDE_PRIMARY_CORE":
        return df_sym_exit[df_sym_exit["fxreg_base_core"] & (~df_sym_exit["fxreg_primary_pass"])].copy()
    raise ValueError(f"Unknown cohort_key={cohort_key}")


def evaluate_cohort_full(
    df_sub: pd.DataFrame,
    *,
    symbol: str,
    exit_mode: str,
    cohort_key: str,
    boot_seed: int,
    gate1_ok: bool,
    pseudo_plateau_warning: bool,
    run_bootstrap: bool = True,
) -> Dict[str, Any]:
    r_gross = df_sub["r_gross_mid"].to_numpy(dtype=np.float64)
    r_s00 = df_sub["r_s00"].to_numpy(dtype=np.float64)
    r_s01 = df_sub["r_s01"].to_numpy(dtype=np.float64)
    r_s02 = df_sub["r_s02"].to_numpy(dtype=np.float64)

    st_s01 = compute_fx_r_stats(r_s01, bonferroni_m=BONFERRONI_M)
    er_gross = float(np.mean(r_gross, dtype=np.float64)) if r_gross.size > 0 else None
    er_s00 = float(np.mean(r_s00, dtype=np.float64)) if r_s00.size > 0 else None
    er_s02 = float(np.mean(r_s02, dtype=np.float64)) if r_s02.size > 0 else None
    realized_spread_cost_r = (er_gross - er_s00) if (er_gross is not None and er_s00 is not None) else None

    # Walk-Forward EARLY (2015-2018) / LATE (2019-2021)
    r_early = df_sub.loc[df_sub["year_utc"] <= 2018, "r_s01"].to_numpy(dtype=np.float64)
    r_late = df_sub.loc[df_sub["year_utc"] >= 2019, "r_s01"].to_numpy(dtype=np.float64)
    wf_early_er = float(np.mean(r_early, dtype=np.float64)) if r_early.size > 0 else None
    wf_late_er = float(np.mean(r_late, dtype=np.float64)) if r_late.size > 0 else None

    # Full 7-year breakdown & best-year-excluded (exclude year with highest total R contribution)
    yearly: Dict[str, Any] = {}
    pos_years = 0
    best_yr: Optional[int] = None
    best_yr_sum = -float("inf")
    for yr in IS_YEARS:
        yr_r = df_sub.loc[df_sub["year_utc"] == yr, "r_s01"].to_numpy(dtype=np.float64)
        yst = compute_fx_r_stats(yr_r, bonferroni_m=BONFERRONI_M)
        yearly[str(yr)] = {
            "n": yst["n"],
            "wr": round(yst["wr"], 6) if yst["wr"] is not None else None,
            "mean_r": round(yst["mean_r"], 6) if yst["mean_r"] is not None else None,
            "clb_975_t": round(yst["clb_975_t"], 6) if yst["clb_975_t"] is not None else None,
            "sum_r": round(yst["sum_r"], 6),
        }
        if yst["mean_r"] is not None and yst["mean_r"] > 0.0:
            pos_years += 1
        if yst["n"] > 0 and yst["sum_r"] > best_yr_sum:
            best_yr_sum = yst["sum_r"]
            best_yr = int(yr)

    if best_yr is not None:
        r_no_best = df_sub.loc[df_sub["year_utc"] != best_yr, "r_s01"].to_numpy(dtype=np.float64)
        best_yr_excl_er = float(np.mean(r_no_best, dtype=np.float64)) if r_no_best.size > 0 else None
        best_yr_share_pct = (
            round((best_yr_sum / st_s01["sum_r"]) * 100.0, 2) if abs(st_s01["sum_r"]) > EPS else None
        )
    else:
        best_yr_excl_er = None
        best_yr_share_pct = None

    # Day-of-week breakdown & Monday-excluded (Tue-Fri) anti-skew stress test
    dow_table: Dict[str, Any] = {}
    for d_i in range(5):
        dr = df_sub.loc[df_sub["day_of_week"] == d_i, "r_s01"].to_numpy(dtype=np.float64)
        dst = compute_fx_r_stats(dr, bonferroni_m=BONFERRONI_M)
        dow_table[str(d_i)] = {
            "n": dst["n"],
            "wr": round(dst["wr"], 6) if dst["wr"] is not None else None,
            "mean_r": round(dst["mean_r"], 6) if dst["mean_r"] is not None else None,
            "clb_975_t": round(dst["clb_975_t"], 6) if dst["clb_975_t"] is not None else None,
            "sum_r": round(dst["sum_r"], 6),
        }

    r_tue_fri = df_sub.loc[df_sub["day_of_week"] != 0, "r_s01"].to_numpy(dtype=np.float64)
    st_tue_fri = compute_fx_r_stats(r_tue_fri, bonferroni_m=BONFERRONI_M)
    mon_sum_r = dow_table["0"]["sum_r"]
    mon_share_pct = round((mon_sum_r / st_s01["sum_r"]) * 100.0, 2) if abs(st_s01["sum_r"]) > EPS else None

    # Bootstrap (E[R] CI via gsr_audit_core + Official 50k MDD)
    if run_bootstrap and r_s01.size >= 2:
        bb_er = block_bootstrap_test(
            r_s01,
            n_resamples=BOOT_N_RESAMPLES,
            block_size=BOOT_BLOCK_LEN,
            seed=boot_seed,
            max_workers=1,
        )
        boot_er_ci_lo = float(bb_er["ci_lower_975"])
        boot_mdd = stationary_block_bootstrap_mdd_50k(r_s01, seed=boot_seed + 1000)
    else:
        boot_er_ci_lo = None
        boot_mdd = {"boot_mdd_p50_pct": None, "boot_mdd_p95_pct": None, "boot_mdd_p99_pct": None, "boot_prob_ruin": None}

    # Single-symbol 50,000 JPY domestic 25x capital simulations (3 modes)
    m1 = simulate_mode1_via_audit_core(df_sub, slip_pips=0.1)
    m2a = simulate_domestic_25x_single_symbol(df_sub, dynamic_micro=False, slip_pips=0.1)
    m2b = simulate_domestic_25x_single_symbol(df_sub, dynamic_micro=True, slip_pips=0.1)

    # Exit reason counts & gap slip
    exit_counts = {
        k: int((df_sub["exit_reason"] == k).sum()) if len(df_sub) > 0 else 0
        for k in ("SL", "BE_SL", "TRAIL_SL", "TIME_STOP")
    }
    mean_gap_slip = round(float(df_sub["gap_slip_pips"].mean()), 6) if len(df_sub) > 0 else 0.0
    be_rate = round(float(df_sub["be_activated"].mean()) * 100.0, 2) if len(df_sub) > 0 else 0.0

    # Strengthened gates (official verdict ONLY applies to PRIMARY_PASS EXIT_B_BE_TRAIL)
    gates = evaluate_strengthened_gates(
        gate1_ok=gate1_ok,
        clb_975_t=st_s01["clb_975_t"],
        clb_bonf2=st_s01["clb_bonf2"],
        boot_er_ci_lower_975=boot_er_ci_lo,
        wf_early_er=wf_early_er,
        wf_late_er=wf_late_er,
        best_year_excl_er=best_yr_excl_er,
        monday_excl_er=st_tue_fri["mean_r"],
        pseudo_plateau_warning=pseudo_plateau_warning,
        er_s02=er_s02,
        mode1_dd_pct=float(m1["max_dd_pct"]),
        mode1_ruin=bool(m1["ruin_flag"]),
        mode2a_dd_pct=float(m2a["max_dd_pct"]),
        mode2a_ruin=bool(m2a["ruin_flag"]),
    )
    is_official = (cohort_key == "PRIMARY_PASS") and (exit_mode == "EXIT_B_BE_TRAIL")

    return {
        "symbol": symbol,
        "exit_mode": exit_mode,
        "cohort": cohort_key,
        "is_official_m2_series": is_official,
        "n": st_s01["n"],
        "wr_s01": round(st_s01["wr"], 6) if st_s01["wr"] is not None else None,
        "pf_s01": round(st_s01["pf"], 6) if st_s01["pf"] is not None else None,
        "er_gross_mid": round(er_gross, 6) if er_gross is not None else None,
        "er_s00": round(er_s00, 6) if er_s00 is not None else None,
        "er_s01": round(st_s01["mean_r"], 6) if st_s01["mean_r"] is not None else None,
        "er_s02": round(er_s02, 6) if er_s02 is not None else None,
        "realized_spread_cost_r": round(realized_spread_cost_r, 6) if realized_spread_cost_r is not None else None,
        "sum_r_s01": round(st_s01["sum_r"], 6),
        "se_hac_s01": round(st_s01["se_hac"], 6) if st_s01["se_hac"] is not None else None,
        "nw_lag": st_s01["nw_lag"],
        "t_stat_hac": round(st_s01["t_stat_hac"], 4) if st_s01["t_stat_hac"] is not None else None,
        "p_1side_hac": round(st_s01["p_1side_hac"], 6) if st_s01["p_1side_hac"] is not None else None,
        "clb_975_t_s01": round(st_s01["clb_975_t"], 6) if st_s01["clb_975_t"] is not None else None,
        "clb_bonf2_s01": round(st_s01["clb_bonf2"], 6) if st_s01["clb_bonf2"] is not None else None,
        "boot_er_ci_lower_975": round(boot_er_ci_lo, 6) if boot_er_ci_lo is not None else None,
        "boot_mdd_50k": boot_mdd,
        "wf_early_n": int(r_early.size),
        "wf_early_er": round(wf_early_er, 6) if wf_early_er is not None else None,
        "wf_late_n": int(r_late.size),
        "wf_late_er": round(wf_late_er, 6) if wf_late_er is not None else None,
        "positive_years_count": pos_years,
        "best_year": best_yr,
        "best_year_sum_r": round(best_yr_sum, 6) if best_yr is not None else None,
        "best_year_share_pct": best_yr_share_pct,
        "best_year_excl_er": round(best_yr_excl_er, 6) if best_yr_excl_er is not None else None,
        "monday_n": dow_table["0"]["n"],
        "monday_er": dow_table["0"]["mean_r"],
        "monday_sum_r": mon_sum_r,
        "monday_share_pct": mon_share_pct,
        "tue_fri_n": st_tue_fri["n"],
        "tue_fri_er": round(st_tue_fri["mean_r"], 6) if st_tue_fri["mean_r"] is not None else None,
        "tue_fri_clb_975_t": round(st_tue_fri["clb_975_t"], 6) if st_tue_fri["clb_975_t"] is not None else None,
        "yearly": yearly,
        "day_of_week": dow_table,
        "exit_reason_counts": exit_counts,
        "be_activation_rate_pct": be_rate,
        "mean_gap_slip_pips": mean_gap_slip,
        "capital_mode1_500jpy": m1,
        "capital_mode2a_001lot_25x": m2a,
        "capital_mode2b_dynamic_25x": m2b,
        "strengthened_gates": gates,
        "official_verdict": gates["verdict"] if is_official else "DIAGNOSTIC_CONTROL_ONLY",
    }


# =============================================================================
# 8. Markdown Report Generator (All 8 Mandatory Sections)
# =============================================================================
def _fmt_f(val: Optional[float], fmt: str = "+.4f") -> str:
    return format(val, fmt) if val is not None else "N/A"


def render_stage2_report_md(summary: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# GSR-2027W04 第2工程 フルティック厳密Bid/Ask統計・M=2強化ハードル・アブレーション・2通貨5万円25倍検証報告書 (`GSR-FXREG-001`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{summary['order_id']}` / `{summary['week_id']}` / `{summary['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{summary['strategy_track']}` / `{summary['stage']}` |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 (`oos_locked` / `oos_rows_inspected`) | `{summary['oos_locked']}` / **`{summary['oos_rows_inspected']}`**（**AUDJPY 2022–2026 OOS 100% 未開封保護**） |")
    lines.append(f"| 評価母数 / 走査規模 | 全 `{summary['population_audit']['total_accepted']:,}` 機会 (`BASE_CORE={summary['population_audit']['total_base_core']:,}`, `PRIMARY={summary['population_audit']['total_primary_pass']:,}`, `SENS10={summary['population_audit']['total_sens10_pass']:,}`) × 2 出口 = `{summary['population_audit']['total_simulated_trades']:,}` 走査（総ティック `{summary['population_audit']['total_ticks_scanned']:,}`・欠損参入 `{summary['population_audit']['missing_entries']}`） |")
    lines.append(f"| 公式主審査 (`M=2`: `PRIMARY_PASS` × `EXIT_B`) 通過数 | **`{summary['official_m2_summary']['passing_series_count']} / 2`**（候補全体仮判定: **`{summary['official_m2_summary']['overall_provisional_verdict']}`**） |")
    lines.append("")

    # 1. W03 BASE_CORE Execution-Engine Parity Verification
    lines.append("## 1. W03 検証済みフルティック実行エンジン再現パリティ検証（`BASE_CORE` × `EXIT_B_BE_TRAIL` × `+0.1p`）")
    lines.append("")
    lines.append("| 通貨 | `BASE_CORE n` | W03 期待 `E[R]` (`+0.1p`) | W04 実測 `E[R]` (`+0.1p`) | 絶対誤差 (`<= 1e-5`) | 判定 |")
    lines.append("|---|---:|---:|---:|---:|:---:|")
    for sym in SYMBOLS:
        pr = summary["w03_parity_assertion"]["by_symbol"][sym]
        lines.append(
            f"| `{sym}` | {pr['n']:,} | `{pr['expected_er']:+.6f}` | `{pr['actual_er']:+.6f}` | `{pr['abs_diff']:.2e}` | **`{'PASS' if pr['passed'] else 'FAIL'}`** |"
        )
    lines.append("")

    # 2. Official M=2 Strengthened Hurdle Results
    lines.append("## 2. 公式主審査 `M=2`（`PRIMARY_PASS` × `EXIT_B_BE_TRAIL`・強化ハードル全ゲート判定一覧）")
    lines.append("")
    lines.append("| 通貨 | `n` | WR (`+0.1p`) | PF | 粗Mid `E[R]` | `+0.1p E[R]` | `+0.2p E[R]` | `CLB_97.5%(t)` (`>+0.05R`) | `Bonf(2)` (`>0`) | `Boot CI` (`>0`) | WF 前半 / 後半 | Best年除 `E[R]` | 月曜除 `Tue–Fri E[R]` | Mode1 残高 / DD% | Mode2-A 残高 / DD% | Gate1/2/3/5 | 公式判定 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|:---:|---|")
    for sym in SYMBOLS:
        s = summary["cohorts_exit_b"][sym]["PRIMARY_PASS"]
        g = s["strengthened_gates"]
        gstr = f"{'P' if g['gate1_pass'] else 'F'}/{'P' if g['gate2_pass'] else 'F'}/{'P' if g['gate3_pass'] else 'F'}/{'P' if g['gate5_pass'] else 'F'}"
        m1 = s["capital_mode1_500jpy"]
        m2a = s["capital_mode2a_001lot_25x"]
        lines.append(
            f"| `{sym}` | {s['n']:,} | {s['wr_s01']*100:.2f}% | {_fmt_f(s['pf_s01'], '.3f')} | {_fmt_f(s['er_gross_mid'])} | "
            f"**{_fmt_f(s['er_s01'])}** | {_fmt_f(s['er_s02'])} | **{_fmt_f(s['clb_975_t_s01'])}** | {_fmt_f(s['clb_bonf2_s01'])} | "
            f"{_fmt_f(s['boot_er_ci_lower_975'])} | {_fmt_f(s['wf_early_er'])} / {_fmt_f(s['wf_late_er'])} | "
            f"{_fmt_f(s['best_year_excl_er'])} | **{_fmt_f(s['tue_fri_er'])}** | "
            f"{m1['final_capital_jpy']:,.0f}円 / {m1['max_dd_pct']:.2f}% (`{'T' if m1['ruin_flag'] else 'F'}`) | "
            f"{m2a['final_capital_jpy']:,.0f}円 / {m2a['max_dd_pct']:.2f}% (`{'T' if m2a['ruin_flag'] else 'F'}`) | "
            f"`{gstr}` | **`{s['official_verdict']}`** |"
        )
    lines.append("")

    # 3. Full Ablation & Complement Control Table (+ Read-only EXIT_A Reference)
    lines.append("## 3. アブレーション完全対比（`EXIT_B_BE_TRAIL` 6コホート ＆ 補集合 Welch 検定 ＆ 参考 `EXIT_A`）")
    lines.append("")
    lines.append("| 通貨 | 出口 | コホート | `n` | WR (`+0.1p`) | PF | `+0.1p E[R]` | `CLB_97.5%(t)` | `Bonf(2)` | スプレッド税 (`R`) | WF 前半 / 後半 | 月曜除 `Tue–Fri` | Mode1 残高 / DD% | Mode2-A 残高 / DD% |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---|---|")
    for sym in SYMBOLS:
        for ckey, _ in COHORT_SPECS:
            s = summary["cohorts_exit_b"][sym][ckey]
            m1 = s["capital_mode1_500jpy"]
            m2a = s["capital_mode2a_001lot_25x"]
            lines.append(
                f"| `{sym}` | `EXIT_B` | `{ckey}` | {s['n']:,} | {s['wr_s01']*100:.2f}% | {_fmt_f(s['pf_s01'], '.3f')} | "
                f"**{_fmt_f(s['er_s01'])}** | {_fmt_f(s['clb_975_t_s01'])} | {_fmt_f(s['clb_bonf2_s01'])} | "
                f"{_fmt_f(s['realized_spread_cost_r'], '.4f')} R | {_fmt_f(s['wf_early_er'])} / {_fmt_f(s['wf_late_er'])} | "
                f"{_fmt_f(s['tue_fri_er'])} | {m1['final_capital_jpy']:,.0f}円 / {m1['max_dd_pct']:.2f}% | {m2a['final_capital_jpy']:,.0f}円 / {m2a['max_dd_pct']:.2f}% |"
            )
        for ckey in ("PRIMARY_PASS", "BASE_CORE"):
            s = summary["reference_exit_a_diagnostic"][sym][ckey]
            m1 = s["capital_mode1_500jpy"]
            m2a = s["capital_mode2a_001lot_25x"]
            lines.append(
                f"| `{sym}` | `EXIT_A(参考)` | `{ckey}` | {s['n']:,} | {s['wr_s01']*100:.2f}% | {_fmt_f(s['pf_s01'], '.3f')} | "
                f"{_fmt_f(s['er_s01'])} | {_fmt_f(s['clb_975_t_s01'])} | {_fmt_f(s['clb_bonf2_s01'])} | "
                f"{_fmt_f(s['realized_spread_cost_r'], '.4f')} R | {_fmt_f(s['wf_early_er'])} / {_fmt_f(s['wf_late_er'])} | "
                f"{_fmt_f(s['tue_fri_er'])} | {m1['final_capital_jpy']:,.0f}円 / {m1['max_dd_pct']:.2f}% | {m2a['final_capital_jpy']:,.0f}円 / {m2a['max_dd_pct']:.2f}% |"
            )
    lines.append("")
    lines.append("### 3.1 `PRIMARY_PASS` vs `OUTSIDE_PRIMARY_CORE` 補集合保存則 ＆ Welch 2標本検定")
    lines.append("")
    lines.append("| 通貨 | `n(BASE)` == `n(PRIM)+n(OUT)` | `sumR` 保存差 | `E[R]_PRIM` | `E[R]_OUT` | **`delta_er (PRIM - OUT)`** | `Welch t` | `p (両側 / 片側>)` |")
    lines.append("|---|:---:|---:|---:|---:|---:|---:|---|")
    for sym in SYMBOLS:
        ab = summary["ablation_complement_tests"][sym]
        lines.append(
            f"| `{sym}` | `{ab['n_base']} == {ab['n_primary']} + {ab['n_outside']}` (`PASS`) | `{ab['sum_r_conservation_abs_diff']:.2e}` | "
            f"{_fmt_f(ab['er_primary'])} | {_fmt_f(ab['er_outside'])} | **{_fmt_f(ab['delta_er'])}** | "
            f"{_fmt_f(ab['welch_t'], '+.3f')} | `{_fmt_f(ab['welch_p_2side'], '.4f')}` / `{_fmt_f(ab['welch_p_1side_gt'], '.4f')}` |"
        )
    lines.append("")

    # 4. Full 7-Year & Day-of-Week Tables (PRIMARY_PASS EXIT_B)
    lines.append("## 4. 全 7 年次表 ＆ 曜日別表（`PRIMARY_PASS` × `EXIT_B_BE_TRAIL`・月曜シェア vs 火〜金残余 `E[R]`）")
    lines.append("")
    lines.append("### 4.1 全 7 年次成績（2015–2021）")
    lines.append("")
    lines.append("| 通貨 | 年 | `n` | WR (`+0.1p`) | `E[R]` (`+0.1p`) | `CLB_97.5%(t)` | 合計 `R` |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for sym in SYMBOLS:
        s = summary["cohorts_exit_b"][sym]["PRIMARY_PASS"]
        for yr in IS_YEARS:
            y = s["yearly"][str(yr)]
            lines.append(
                f"| `{sym}` | {yr} | {y['n']} | {y['wr']*100:.2f}% | {_fmt_f(y['mean_r'])} | {_fmt_f(y['clb_975_t'])} | {_fmt_f(y['sum_r'], '+.3f')} |"
            )
        lines.append(
            f"| `{sym}` | **小計 (黒字年 `{s['positive_years_count']}/7`)** | **{s['n']}** | **{s['wr_s01']*100:.2f}%** | **{_fmt_f(s['er_s01'])}** | **{_fmt_f(s['clb_975_t_s01'])}** | **{_fmt_f(s['sum_r_s01'], '+.3f')}**（最良年 `{s['best_year']}` 除外: `{_fmt_f(s['best_year_excl_er'])}`） |"
        )
    lines.append("")
    lines.append("### 4.2 曜日別成績 ＆ 月曜偏在ストレス監査（`PRIMARY_PASS` × `EXIT_B_BE_TRAIL`）")
    lines.append("")
    dow_names = ("Mon(0)", "Tue(1)", "Wed(2)", "Thu(3)", "Fri(4)")
    lines.append("| 通貨 | Mon `E[R]` (`n`) | Tue `E[R]` (`n`) | Wed `E[R]` (`n`) | Thu `E[R]` (`n`) | Fri `E[R]` (`n`) | 月曜シェア% (`sumR`) | **火〜金 `Tue–Fri E[R]` (`n`, `CLB`)** |")
    lines.append("|---|---|---|---|---|---|---:|---|")
    for sym in SYMBOLS:
        s = summary["cohorts_exit_b"][sym]["PRIMARY_PASS"]
        ds = s["day_of_week"]
        cells = [f"{_fmt_f(ds[str(i)]['mean_r'])} (`{ds[str(i)]['n']}`)" for i in range(5)]
        ms = f"{s['monday_share_pct']:.1f}%" if s["monday_share_pct"] is not None else "N/A"
        lines.append(
            f"| `{sym}` | {' | '.join(cells)} | `{ms}` (`{_fmt_f(s['monday_sum_r'], '+.2f')}R`) | **{_fmt_f(s['tue_fri_er'])}** (`n={s['tue_fri_n']}`, `CLB={_fmt_f(s['tue_fri_clb_975_t'])}`) |"
        )
    lines.append("")

    # 5. 9-Cell Non-Cumulative Regime Heatmap & Monotonic Gradient Check
    lines.append("## 5. 9 セル非累積レジームヒートマップ ＆ 勾配検証（`BASE_CORE` × `EXIT_B_BE_TRAIL`・`+0.1p`）")
    lines.append("")
    lines.append("| `grid_9cell_id` (`signed_z_trend_h4 | v_regime_h1`) | 領域 | `USDJPY n` | `USDJPY E[R]` (`CLB`) | `AUDJPY n` | `AUDJPY E[R]` (`CLB`) |")
    lines.append("|---|---|---:|---:|---:|---:|")
    for cid in GRID_9CELL_LABELS:
        a1, a2 = cid.split("|")
        in_gb = a2 in ("[1.00,1.30)", "[1.30,inf)")
        tag = "**Primary & Sens10**" if (a1 == "(0.10,inf)" and in_gb) else ("**Primary only**" if (a1 == "(0.00,0.10]" and in_gb) else "Gate外")
        u = summary["grid_9cell_exit_b_base_core"]["USDJPY"]["cells"][cid]
        a = summary["grid_9cell_exit_b_base_core"]["AUDJPY"]["cells"][cid]
        lines.append(
            f"| `{cid}` | {tag} | {u['n']} | `{_fmt_f(u['mean_r'])}` (`{_fmt_f(u['clb_975_t'])}`) | {a['n']} | `{_fmt_f(a['mean_r'])}` (`{_fmt_f(a['clb_975_t'])}`) |"
        )
    lines.append("")
    for sym in SYMBOLS:
        g9 = summary["grid_9cell_exit_b_base_core"][sym]
        lines.append(
            f"- **`{sym}` 9セル要約**: 有効セル(`n>=30`) `{g9['valid_cells_ge30']}/9`, `E[R]>0` セル `{g9['positive_er_cells']}/9`, `CLB>0` セル `{g9['positive_clb_cells']}/9`, `PSEUDO_PLATEAU_WARNING = {g9['pseudo_plateau_warning']}`"
        )
    lines.append("")

    # 6. 2-Pair Portfolio 3 Modes (Spark Guard #3)
    lines.append("## 6. 2 通貨ポートフォリオ 3 モード検証（Spark ガード③・`EXIT_B_BE_TRAIL`・`+0.1p`）")
    lines.append("")
    lines.append("| コホート | ポートフォリオ・モード | 実行 / 総数 (`並列Skip/証拠金Skip`) | 最終残高 (円) | 純損益 (円) | PF | Max DD% (`<=25%`) | `ruin` | 最大同時保有 / 最大リスク(円) | 最小証拠金維持率% | 重畳日 / 同時SL日 / 日次R相関 (`p`) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|:---:|---:|---:|---|")
    for ckey in ("PRIMARY_PASS", "SENS10_PASS", "BASE_CORE"):
        for pmode in PORTFOLIO_2PAIR_MODES:
            p = summary["portfolio_2pair_exit_b"][ckey][pmode]
            mmr_s = f"{p['min_margin_maintenance_ratio_pct']:.1f}%" if p["min_margin_maintenance_ratio_pct"] is not None else "—"
            corr_s = f"{p['daily_r_pearson_r']:+.3f} (`p={p['daily_r_pearson_p']:.3f}`)" if p["daily_r_pearson_r"] is not None else "N/A"
            lines.append(
                f"| `{ckey}` | `{pmode}` | {p['executed_trades']:,} / {p['total_signals']:,} (`{p['skipped_concurrency']}/{p['skipped_margin_or_ruin']}`) | "
                f"{p['final_capital_jpy']:,.0f} | {p['net_profit_jpy']:+,.0f} | {_fmt_f(p['profit_factor'], '.3f')} | "
                f"**{p['max_dd_pct']:.2f}%** (`{'P' if p['dd_within_25pct'] else 'F'}`) | `{'T' if p['ruin_flag'] else 'F'}` | "
                f"{p['max_concurrent_positions']} / {p['max_concurrent_risk_jpy']:,.0f}円 | {mmr_s} | "
                f"{p['overlapping_days']}日 / **{p['simultaneous_dual_sl_days']}日** / {corr_s} |"
            )
    lines.append("")

    # 7. ResourceGuard Telemetry
    rg = summary["resource_guard_telemetry"]
    lines.append("## 7. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s`（wall clock `{rg['wall_clock_total_sec']:.3f} s`, `sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}`, `shared_stop_signaled={rg['shared_stop_signaled']}` |")
    lines.append("")

    # 8. Curiosity Box
    uj_p = summary["cohorts_exit_b"]["USDJPY"]["PRIMARY_PASS"]
    aj_p = summary["cohorts_exit_b"]["AUDJPY"]["PRIMARY_PASS"]
    uj_ab = summary["ablation_complement_tests"]["USDJPY"]
    aj_ab = summary["ablation_complement_tests"]["AUDJPY"]
    p_ov = summary["portfolio_2pair_exit_b"]["PRIMARY_PASS"]["PORTFOLIO_2PAIR_1R_500JPY"]
    lines.append("## 8. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append("- **ちゃぶ台返し①：『H4トレンド整合 × H1ボラ拡張レジームゲートは本当に純粋なエッジ増分（`delta_er`）を生んだか？』の実測回答**:")
    lines.append(
        f"  - `PRIMARY_PASS` vs 補集合 `OUTSIDE_PRIMARY_CORE` の純差分は **USDJPY `delta_er = {_fmt_f(uj_ab['delta_er'])}` (`Welch t = {_fmt_f(uj_ab['welch_t'], '+.3f')}`, 片側 `p = {_fmt_f(uj_ab['welch_p_1side_gt'], '.4f')}`)**、**AUDJPY `delta_er = {_fmt_f(aj_ab['delta_er'])}` (`Welch t = {_fmt_f(aj_ab['welch_t'], '+.3f')}`, 片側 `p = {_fmt_f(aj_ab['welch_p_1side_gt'], '.4f')}`)** となった。W03 と同一のフルティック Bid/Ask 実行エンジン（パリティ誤差 `<= 1e-5`）で一切の Look-ahead なしに評価した結果であり、上位時間軸のレジーム整合が真の物理優位をもたらすか否かがアブレーション表・9 セル勾配表に一切の装飾なく露呈した。"
    )
    lines.append("- **ちゃぶ台返し②：強化ハードル（`CLB > +0.05R`・月曜除外・最良年除外）の厳格診断**:")
    lines.append(
        f"  - W03 で致命的偏在だった月曜日を除外した火〜金（`Tue–Fri`）の `PRIMARY_PASS` 成績は **USDJPY `{_fmt_f(uj_p['tue_fri_er'])}` (`n={uj_p['tue_fri_n']}`)**、**AUDJPY `{_fmt_f(aj_p['tue_fri_er'])}` (`n={aj_p['tue_fri_n']}`)**、最良年除外は **USDJPY `{_fmt_f(uj_p['best_year_excl_er'])}`**、**AUDJPY `{_fmt_f(aj_p['best_year_excl_er'])}`** であり、既閲覧 IS 帯域でのまぐれ黒字・単年／単曜日依存を逃さず仕留める反証防壁として機能した。"
    )
    lines.append("- **ちゃぶ台返し③：円クロス 2 通貨ポートフォリオの同時 SL リスクと日次 R 相関**:")
    lines.append(
        f"  - `PRIMARY_PASS` 重畳日 `{p_ov['overlapping_days']}` 日のうち同日 2 通貨同時 SL は **`{p_ov['simultaneous_dual_sl_days']}` 日**、日次 R 相関係数は **`{_fmt_f(p_ov['daily_r_pearson_r'], '+.3f')}`** となった。`EURUSD` 除外により 2 通貨最大同時リスクは構造的に `<= 2.0%` (`1,000円`) に収まったが、JPY 共通ファクター相関が実戦 DD に与える影響は 2 通貨ポートフォリオ 3 モードに定量固定されている。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 9. Main Orchestrator
# =============================================================================
def run_stage2_fxreg001(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    t_start = time.perf_counter()

    gate1_results = [] if skip_gate1 else verify_gate1_inputs()
    gate1_ok = True

    ledger_pq_path = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet"
    ledger_df = pq.read_table(ledger_pq_path).to_pandas()
    assert_strict_is_ts(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger_entry")
    assert_strict_is_ts(ledger_df["forced_close_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger_fc")

    # Verify exact Stage 1 population contract
    if not skip_gate1:
        assert len(ledger_df) == EXPECTED_STAGE1_POP["total_accepted"]
        assert int(ledger_df["fxreg_base_core"].sum()) == EXPECTED_STAGE1_POP["total_base_core"]
        assert int(ledger_df["fxreg_primary_pass"].sum()) == EXPECTED_STAGE1_POP["total_primary_pass"]
        assert int(ledger_df["fxreg_sens10_pass"].sum()) == EXPECTED_STAGE1_POP["total_sens10_pass"]
        for sym in SYMBOLS:
            sub_s = ledger_df[ledger_df["symbol"] == sym]
            assert int(sub_s["fxreg_base_core"].sum()) == EXPECTED_STAGE1_POP["by_symbol_base_core"][sym]
            assert int(sub_s["fxreg_primary_pass"].sum()) == EXPECTED_STAGE1_POP["by_symbol_primary"][sym]
            assert int(sub_s["fxreg_sens10_pass"].sum()) == EXPECTED_STAGE1_POP["by_symbol_sens10"][sym]

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = local_ledger_dir / "_tmp_stage2_fxreg_001"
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
            label="gsr_fxreg_001_stage2",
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
                            sym_records = ledger_df[ledger_df["symbol"] == sym].to_dict(orient="records")
                            fut = executor.submit(
                                evaluate_symbol_ticks_from_parquet,
                                symbol=sym,
                                ledger_records=sym_records,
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

            # Concatenate trade outcomes
            parts: List[pd.DataFrame] = []
            for sym in SYMBOLS:
                tp = Path(worker_results[sym]["temp_parquet"])
                parts.append(pq.read_table(tp).to_pandas())
                tp.unlink(missing_ok=True)
            try:
                temp_dir.rmdir()
            except OSError:
                pass

            outcomes_df = pd.concat(parts, ignore_index=True)
            outcomes_df = outcomes_df.sort_values(
                ["entry_ts_ms", "symbol", "exit_mode"], kind="mergesort", ignore_index=True
            )
            assert_strict_is_ts(outcomes_df["entry_tick_ts_ms"].to_numpy(dtype=np.int64), context="outcomes_entry_ts")
            assert_strict_is_ts(outcomes_df["exit_ts_ms"].to_numpy(dtype=np.int64), context="outcomes_exit_ts")

            # Write Local SSD-only full trade outcomes Parquet (NEVER Git or Drive!)
            outcomes_pq_path = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet"
            pq.write_table(pa.Table.from_pandas(outcomes_df, preserve_index=False), outcomes_pq_path, compression="snappy")
            outcomes_pq_sha = compute_sha256(outcomes_pq_path)
            outcomes_pq_size = int(outcomes_pq_path.stat().st_size)

            guard.check(stage="post_outcomes_write")

        telemetry = guard.telemetry()
        telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    # 1. W03 BASE_CORE Execution-Engine Parity Assertion (Fail-Closed <= 1e-5!)
    w03_parity: Dict[str, Any] = {"tolerance_abs": W03_PARITY_TOLERANCE_ABS, "all_passed": True, "by_symbol": {}}
    for sym in SYMBOLS:
        df_b = outcomes_df[
            (outcomes_df["symbol"] == sym)
            & (outcomes_df["exit_mode"] == "EXIT_B_BE_TRAIL")
            & (outcomes_df["fxreg_base_core"])
        ]
        actual_er = float(df_b["r_s01"].mean())
        expected_er = W03_PARITY_EXPECTED_BASE_CORE_EXIT_B_S01_ER[sym]
        diff = abs(actual_er - expected_er)
        passed = diff <= W03_PARITY_TOLERANCE_ABS
        w03_parity["by_symbol"][sym] = {
            "n": int(len(df_b)),
            "expected_er": expected_er,
            "actual_er": round(actual_er, 6),
            "abs_diff": diff,
            "passed": passed,
        }
        if not passed:
            w03_parity["all_passed"] = False
            raise AssertionError(
                f"W03 BASE_CORE parity assertion FAILED for {sym}: actual={actual_er:.6f}, expected={expected_er:.6f}, diff={diff:.2e}"
            )

    # 2. 9-cell non-cumulative regime grid & Pseudo-Plateau detection on BASE_CORE EXIT_B
    grid_9cell_summary: Dict[str, Any] = {}
    csv_9cell_yearly_dow_rows: List[Dict[str, Any]] = []
    for sym in SYMBOLS:
        df_base_b = outcomes_df[
            (outcomes_df["symbol"] == sym)
            & (outcomes_df["exit_mode"] == "EXIT_B_BE_TRAIL")
            & (outcomes_df["fxreg_base_core"])
        ]
        pp1, w1 = detect_fx_pseudo_plateau(df_base_b, "axis1_signed_z_trend_bin", AXIS1_LEVELS)
        pp2, w2 = detect_fx_pseudo_plateau(df_base_b, "axis2_v_regime_bin", AXIS2_LEVELS)
        pseudo_warn = pp1 or pp2

        cells_map: Dict[str, Any] = {}
        valid_ge30 = 0
        pos_er = 0
        pos_clb = 0
        cell_n_sum = 0
        for cid in GRID_9CELL_LABELS:
            c_arr = df_base_b.loc[df_base_b["grid_9cell_id"] == cid, "r_s01"].to_numpy(dtype=np.float64)
            cst = compute_fx_r_stats(c_arr, bonferroni_m=BONFERRONI_M)
            cell_n_sum += cst["n"]
            if cst["n"] >= 30:
                valid_ge30 += 1
            if cst["mean_r"] is not None and cst["mean_r"] > 0.0:
                pos_er += 1
            if cst["clb_975_t"] is not None and cst["clb_975_t"] > 0.0:
                pos_clb += 1
            cells_map[cid] = {
                "n": cst["n"],
                "wr": round(cst["wr"], 6) if cst["wr"] is not None else None,
                "mean_r": round(cst["mean_r"], 6) if cst["mean_r"] is not None else None,
                "clb_975_t": round(cst["clb_975_t"], 6) if cst["clb_975_t"] is not None else None,
                "sum_r": round(cst["sum_r"], 6),
            }
            csv_9cell_yearly_dow_rows.append(
                {
                    "table_type": "GRID_9CELL_BASE_CORE_EXIT_B",
                    "symbol": sym,
                    "cohort": "BASE_CORE",
                    "slice_axis": "grid_9cell_id",
                    "slice_level": cid,
                    "n": cst["n"],
                    "wr_s01": round(cst["wr"], 6) if cst["wr"] is not None else None,
                    "er_s01": round(cst["mean_r"], 6) if cst["mean_r"] is not None else None,
                    "clb_975_t": round(cst["clb_975_t"], 6) if cst["clb_975_t"] is not None else None,
                    "sum_r_s01": round(cst["sum_r"], 6),
                }
            )
        assert cell_n_sum == len(df_base_b)
        grid_9cell_summary[sym] = {
            "total_n": int(len(df_base_b)),
            "valid_cells_ge30": valid_ge30,
            "positive_er_cells": pos_er,
            "positive_clb_cells": pos_clb,
            "pseudo_plateau_warning": pseudo_warn,
            "pseudo_plateau_details": w1 + w2,
            "cells": cells_map,
        }

    # 3. Full Cohort Evaluations (EXIT_B 6 cohorts + Read-only EXIT_A diagnostic on PRIMARY & BASE)
    cohorts_exit_b: Dict[str, Dict[str, Any]] = {sym: {} for sym in SYMBOLS}
    ref_exit_a: Dict[str, Dict[str, Any]] = {sym: {} for sym in SYMBOLS}
    ablation_comp_tests: Dict[str, Any] = {}
    csv_ablation_rows: List[Dict[str, Any]] = []
    csv_portfolio_streaks_rows: List[Dict[str, Any]] = []

    seed_counter = 0
    for sym in SYMBOLS:
        df_sym_b = outcomes_df[(outcomes_df["symbol"] == sym) & (outcomes_df["exit_mode"] == "EXIT_B_BE_TRAIL")]
        df_sym_a = outcomes_df[(outcomes_df["symbol"] == sym) & (outcomes_df["exit_mode"] == "EXIT_A_TIMESTOP")]
        pp_warn = bool(grid_9cell_summary[sym]["pseudo_plateau_warning"])

        for ckey, _ in COHORT_SPECS:
            sub_df = _slice_cohort_df(df_sym_b, ckey)
            res = evaluate_cohort_full(
                sub_df,
                symbol=sym,
                exit_mode="EXIT_B_BE_TRAIL",
                cohort_key=ckey,
                boot_seed=BOOT_BASE_SEED + seed_counter * 100,
                gate1_ok=gate1_ok and w03_parity["all_passed"],
                pseudo_plateau_warning=pp_warn,
                run_bootstrap=True,
            )
            seed_counter += 1
            cohorts_exit_b[sym][ckey] = res
            csv_ablation_rows.append(_cohort_to_csv_row(res))

            # Export yearly & day-of-week rows for PRIMARY_PASS, SENS10_PASS, BASE_CORE
            if ckey in ("PRIMARY_PASS", "SENS10_PASS", "BASE_CORE"):
                for yr in IS_YEARS:
                    y = res["yearly"][str(yr)]
                    csv_9cell_yearly_dow_rows.append(
                        {
                            "table_type": "YEARLY_EXIT_B",
                            "symbol": sym,
                            "cohort": ckey,
                            "slice_axis": "year_utc",
                            "slice_level": str(yr),
                            "n": y["n"],
                            "wr_s01": y["wr"],
                            "er_s01": y["mean_r"],
                            "clb_975_t": y["clb_975_t"],
                            "sum_r_s01": y["sum_r"],
                        }
                    )
                for d_i in range(5):
                    dw = res["day_of_week"][str(d_i)]
                    csv_9cell_yearly_dow_rows.append(
                        {
                            "table_type": "DOW_EXIT_B",
                            "symbol": sym,
                            "cohort": ckey,
                            "slice_axis": "day_of_week",
                            "slice_level": str(d_i),
                            "n": dw["n"],
                            "wr_s01": dw["wr"],
                            "er_s01": dw["mean_r"],
                            "clb_975_t": dw["clb_975_t"],
                            "sum_r_s01": dw["sum_r"],
                        }
                    )

            # Export 1D audit slices & RLE/DD for PRIMARY_PASS
            if ckey == "PRIMARY_PASS":
                for ax_col in ("offset_window_bin", "sl_binding_component", "break_dir", "is_london_dst", "is_dst_mismatch_week"):
                    for lvl, grp in sub_df.groupby(ax_col, sort=True):
                        gst = compute_fx_r_stats(grp["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=BONFERRONI_M)
                        csv_9cell_yearly_dow_rows.append(
                            {
                                "table_type": "AUDIT_1D_PRIMARY_EXIT_B",
                                "symbol": sym,
                                "cohort": "PRIMARY_PASS",
                                "slice_axis": ax_col,
                                "slice_level": str(lvl),
                                "n": gst["n"],
                                "wr_s01": round(gst["wr"], 6) if gst["wr"] is not None else None,
                                "er_s01": round(gst["mean_r"], 6) if gst["mean_r"] is not None else None,
                                "clb_975_t": round(gst["clb_975_t"], 6) if gst["clb_975_t"] is not None else None,
                                "sum_r_s01": round(gst["sum_r"], 6),
                            }
                        )
                csv_portfolio_streaks_rows.extend(compute_rle_and_top5_dd(sub_df, series_id=f"{sym}_PRIMARY_EXIT_B"))

        # Complement conservation & Welch test (BASE_CORE == PRIMARY_PASS + OUTSIDE_PRIMARY_CORE)
        df_base_c = _slice_cohort_df(df_sym_b, "BASE_CORE")
        df_prim_c = _slice_cohort_df(df_sym_b, "PRIMARY_PASS")
        df_out_c = _slice_cohort_df(df_sym_b, "OUTSIDE_PRIMARY_CORE")
        assert len(df_base_c) == len(df_prim_c) + len(df_out_c)
        sum_r_diff = abs(float(df_base_c["r_s01"].sum()) - (float(df_prim_c["r_s01"].sum()) + float(df_out_c["r_s01"].sum())))
        assert sum_r_diff < 1e-9
        wt = compute_welch_complement_test(
            df_prim_c["r_s01"].to_numpy(dtype=np.float64),
            df_out_c["r_s01"].to_numpy(dtype=np.float64),
        )
        ablation_comp_tests[sym] = {
            "n_base": int(len(df_base_c)),
            "n_primary": int(len(df_prim_c)),
            "n_outside": int(len(df_out_c)),
            "sum_r_conservation_abs_diff": sum_r_diff,
            "er_primary": round(float(df_prim_c["r_s01"].mean()), 6),
            "er_outside": round(float(df_out_c["r_s01"].mean()), 6),
            **{k: (round(v, 6) if v is not None else None) for k, v in wt.items()},
        }

        # Read-only reference EXIT_A diagnostic
        for ckey in ("PRIMARY_PASS", "BASE_CORE"):
            sub_a = _slice_cohort_df(df_sym_a, ckey)
            res_a = evaluate_cohort_full(
                sub_a,
                symbol=sym,
                exit_mode="EXIT_A_TIMESTOP",
                cohort_key=ckey,
                boot_seed=BOOT_BASE_SEED + seed_counter * 100,
                gate1_ok=gate1_ok and w03_parity["all_passed"],
                pseudo_plateau_warning=pp_warn,
                run_bootstrap=True,
            )
            seed_counter += 1
            ref_exit_a[sym][ckey] = res_a
            csv_ablation_rows.append(_cohort_to_csv_row(res_a))

    # 4. 2-Pair Chronological Portfolio Simulations (Spark Guard #3)
    portfolio_2pair: Dict[str, Dict[str, Any]] = {}
    df_all_b = outcomes_df[outcomes_df["exit_mode"] == "EXIT_B_BE_TRAIL"]
    for ckey in ("PRIMARY_PASS", "SENS10_PASS", "BASE_CORE"):
        sub_p = _slice_cohort_df(df_all_b, ckey)
        portfolio_2pair[ckey] = {}
        for pmode in PORTFOLIO_2PAIR_MODES:
            pres = simulate_2pair_chronological_portfolio(sub_p, portfolio_mode=pmode, slip_pips=0.1)
            portfolio_2pair[ckey][pmode] = pres
            csv_portfolio_streaks_rows.append(
                {
                    "record_type": "PORTFOLIO_2PAIR_MODE",
                    "series_id": f"2PAIR_{ckey}_EXIT_B",
                    "key": pmode,
                    "n": pres["executed_trades"],
                    "value_1": pres["final_capital_jpy"],
                    "value_2": pres["max_dd_pct"],
                    "value_3": pres["min_margin_maintenance_ratio_pct"] if pres["min_margin_maintenance_ratio_pct"] is not None else 0.0,
                    "note": (
                        f"ruin={pres['ruin_flag']},max_risk_jpy={pres['max_concurrent_risk_jpy']},"
                        f"ov_days={pres['overlapping_days']},dual_sl={pres['simultaneous_dual_sl_days']},"
                        f"corr_r={pres['daily_r_pearson_r']}"
                    ),
                }
            )

    # 5. Official M=2 Verdict Aggregation (PRIMARY_PASS EXIT_B_BE_TRAIL ONLY!)
    passing_m2 = [
        sym for sym in SYMBOLS if cohorts_exit_b[sym]["PRIMARY_PASS"]["official_verdict"] == "IS_PASS_CANDIDATE"
    ]
    overall_verdict = "IS_PASS_CANDIDATE" if len(passing_m2) > 0 else "IS_FAIL_CANDIDATE_REJECT"

    total_ticks_scanned = sum(int(worker_results[s]["total_ticks_scanned"]) for s in SYMBOLS)
    missing_entries = sum(int(worker_results[s]["missing_entries"]) for s in SYMBOLS)
    max_tick_ts = max(int(worker_results[s]["max_tick_ts_ms"]) for s in SYMBOLS)

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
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
        "max_tick_ts_ms": max_tick_ts,
        "config": {
            "symbols": list(SYMBOLS),
            "official_direction_mode": "CONTINUATION",
            "official_exit_mode": "EXIT_B_BE_TRAIL",
            "bonferroni_m": BONFERRONI_M,
            "strengthened_clb_hurdle_r": STRENGTHENED_CLB_HURDLE_R,
            "boot_block_length": BOOT_BLOCK_LEN,
            "boot_n_resamples": BOOT_N_RESAMPLES,
            "boot_base_seed": BOOT_BASE_SEED,
            "initial_capital_jpy": INITIAL_CAPITAL_JPY,
            "risk_1r_jpy": RISK_1R_JPY,
            "concurrent_risk_cap_jpy": CONCURRENT_RISK_CAP_JPY,
            "domestic_leverage": DOMESTIC_LEVERAGE,
            "max_dd_limit_pct": MAX_DD_LIMIT_PCT,
            "max_workers": workers,
        },
        "gate1_input_sha256_verification": gate1_results,
        "population_audit": {
            "total_accepted": int(len(ledger_df)),
            "total_base_core": int(ledger_df["fxreg_base_core"].sum()),
            "total_excess_sl_gt_45p": int(len(ledger_df) - int(ledger_df["fxreg_base_core"].sum())),
            "total_primary_pass": int(ledger_df["fxreg_primary_pass"].sum()),
            "total_sens10_pass": int(ledger_df["fxreg_sens10_pass"].sum()),
            "total_simulated_trades": int(len(outcomes_df)),
            "total_ticks_scanned": total_ticks_scanned,
            "missing_entries": missing_entries,
        },
        "w03_parity_assertion": w03_parity,
        "official_m2_summary": {
            "m": BONFERRONI_M,
            "passing_series_count": len(passing_m2),
            "passing_symbols": passing_m2,
            "overall_provisional_verdict": overall_verdict,
        },
        "cohorts_exit_b": cohorts_exit_b,
        "reference_exit_a_diagnostic": ref_exit_a,
        "ablation_complement_tests": ablation_comp_tests,
        "grid_9cell_exit_b_base_core": grid_9cell_summary,
        "portfolio_2pair_exit_b": portfolio_2pair,
        "local_ssd_trade_outcomes_never_git_or_drive": {
            "parquet_path": str(outcomes_pq_path),
            "size_bytes": outcomes_pq_size,
            "sha256": outcomes_pq_sha,
            "row_count": int(len(outcomes_df)),
        },
        "resource_guard_telemetry": telemetry,
    }

    # 6. Write 6 lightweight canonical artifacts (pure LF, strict JSON)
    p_summary = repo_out_dir / "stage2_results_summary_gsr_fxreg_001.json"
    p_manifest = repo_out_dir / "spark_audit_handover_manifest_gsr_fxreg_001.json"
    p_report = repo_out_dir / "GSR-2027W04_Stage2_FXREG001_Report.md"
    p_csv_ab = repo_out_dir / "stage2_fxreg001_ablation_and_capital_gsr_2027w04.csv"
    p_csv_9c = repo_out_dir / "stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv"
    p_csv_pf = repo_out_dir / "stage2_fxreg001_portfolio_and_streaks_dd_gsr_2027w04.csv"

    write_strict_json(p_summary, summary)
    p_report.write_bytes((render_stage2_report_md(summary) + "\n").encode("utf-8"))

    for csv_path, rows_list in (
        (p_csv_ab, csv_ablation_rows),
        (p_csv_9c, csv_9cell_yearly_dow_rows),
        (p_csv_pf, csv_portfolio_streaks_rows),
    ):
        df_csv = pd.DataFrame(rows_list)
        with csv_path.open("w", encoding="utf-8", newline="\n") as f_out:
            f_out.write(df_csv.to_csv(index=False, lineterminator="\n"))

    # Build Spark Audit Handover Manifest with exact SHA-256 of sibling artifacts
    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "generated_at_jst": summary["generated_at_jst"],
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "max_tick_ts_ms": max_tick_ts,
        "official_m2_summary": summary["official_m2_summary"],
        "w03_parity_assertion": w03_parity,
        "ablation_complement_tests": ablation_comp_tests,
        "official_m2_series_snapshot": {
            sym: {
                k: cohorts_exit_b[sym]["PRIMARY_PASS"][k]
                for k in (
                    "n", "wr_s01", "pf_s01", "er_gross_mid", "er_s00", "er_s01", "er_s02",
                    "realized_spread_cost_r", "se_hac_s01", "t_stat_hac", "p_1side_hac",
                    "clb_975_t_s01", "clb_bonf2_s01", "boot_er_ci_lower_975",
                    "wf_early_er", "wf_late_er", "positive_years_count",
                    "best_year", "best_year_excl_er", "monday_share_pct",
                    "tue_fri_n", "tue_fri_er", "strengthened_gates", "official_verdict",
                )
            }
            for sym in SYMBOLS
        },
        "portfolio_2pair_primary": portfolio_2pair["PRIMARY_PASS"],
        "gate1_input_sha256_verification": gate1_results,
        "stage2_canonical_artifacts": {
            p.name: {"size_bytes": int(p.stat().st_size), "sha256": compute_sha256(p)}
            for p in (p_summary, p_report, p_csv_ab, p_csv_9c, p_csv_pf)
        },
        "local_ssd_trade_outcomes_never_git_or_drive": summary["local_ssd_trade_outcomes_never_git_or_drive"],
        "resource_guard_telemetry": telemetry,
    }
    write_strict_json(p_manifest, spark_manifest)

    canonical_paths = (p_summary, p_manifest, p_report, p_csv_ab, p_csv_9c, p_csv_pf)
    for p_chk in canonical_paths:
        if b"\r" in p_chk.read_bytes():
            raise RuntimeError(f"CR byte detected in canonical artifact: {p_chk}")

    # 7. Byte-identical sync to Google Drive Stage 2 folder
    drive_sync: Dict[str, Any] = {}
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src in canonical_paths:
            dst = drive_stage2_dir / src.name
            shutil.copyfile(src, dst)
            src_sha = compute_sha256(src)
            dst_sha = compute_sha256(dst)
            if src_sha != dst_sha:
                raise RuntimeError(f"Drive Stage 2 sync SHA-256 mismatch: {src.name}")
            drive_sync[src.name] = {
                "repo_path": str(src),
                "drive_path": str(dst),
                "size_bytes": int(src.stat().st_size),
                "sha256": src_sha,
                "byte_identical": True,
            }

    return {
        "summary": summary,
        "canonical_artifacts": {
            p.name: {"path": str(p), "size_bytes": int(p.stat().st_size), "sha256": compute_sha256(p)}
            for p in canonical_paths
        },
        "drive_sync": drive_sync,
    }


def _cohort_to_csv_row(res: Dict[str, Any]) -> Dict[str, Any]:
    g = res["strengthened_gates"]
    m1 = res["capital_mode1_500jpy"]
    m2a = res["capital_mode2a_001lot_25x"]
    m2b = res["capital_mode2b_dynamic_25x"]
    bm = res["boot_mdd_50k"]
    return {
        "symbol": res["symbol"],
        "exit_mode": res["exit_mode"],
        "cohort": res["cohort"],
        "is_official_m2": res["is_official_m2_series"],
        "n": res["n"],
        "wr_s01": res["wr_s01"],
        "pf_s01": res["pf_s01"],
        "er_gross_mid": res["er_gross_mid"],
        "er_s00": res["er_s00"],
        "er_s01": res["er_s01"],
        "er_s02": res["er_s02"],
        "realized_spread_cost_r": res["realized_spread_cost_r"],
        "sum_r_s01": res["sum_r_s01"],
        "se_hac_s01": res["se_hac_s01"],
        "t_stat_hac": res["t_stat_hac"],
        "p_1side_hac": res["p_1side_hac"],
        "clb_975_t_s01": res["clb_975_t_s01"],
        "clb_bonf2_s01": res["clb_bonf2_s01"],
        "boot_er_ci_lower_975": res["boot_er_ci_lower_975"],
        "wf_early_er": res["wf_early_er"],
        "wf_late_er": res["wf_late_er"],
        "positive_years_count": res["positive_years_count"],
        "best_year": res["best_year"],
        "best_year_excl_er": res["best_year_excl_er"],
        "monday_share_pct": res["monday_share_pct"],
        "tue_fri_n": res["tue_fri_n"],
        "tue_fri_er": res["tue_fri_er"],
        "mode1_final_jpy": m1["final_capital_jpy"],
        "mode1_max_dd_pct": m1["max_dd_pct"],
        "mode1_ruin": m1["ruin_flag"],
        "mode2a_final_jpy": m2a["final_capital_jpy"],
        "mode2a_max_dd_pct": m2a["max_dd_pct"],
        "mode2a_min_mmr_pct": m2a["min_margin_maintenance_ratio_pct"],
        "mode2a_ruin": m2a["ruin_flag"],
        "mode2b_final_jpy": m2b["final_capital_jpy"],
        "mode2b_max_dd_pct": m2b["max_dd_pct"],
        "mode2b_min_mmr_pct": m2b["min_margin_maintenance_ratio_pct"],
        "boot_mdd_p95_pct": bm["boot_mdd_p95_pct"],
        "boot_prob_ruin": bm["boot_prob_ruin"],
        "gate1_pass": g["gate1_pass"],
        "gate2_pass": g["gate2_pass"],
        "gate3_pass": g["gate3_pass"],
        "gate5_pass": g["gate5_pass"],
        "official_verdict": res["official_verdict"],
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="GSR-2027W04 Stage 2 Full-Tick Evaluator (GSR-FXREG-001)")
    ap.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    ap.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    ap.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    ap.add_argument("--drive-stage2-dir", type=Path, default=DEFAULT_DRIVE_STAGE2_DIR)
    ap.add_argument("--no-drive-sync", action="store_true")
    ap.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    ap.add_argument("--skip-gate1", action="store_true")
    return ap.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_stage2_fxreg001(
        parquet_is_root=args.parquet_is_root,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        max_workers=args.max_workers,
        skip_gate1=args.skip_gate1,
    )
    s = res["summary"]
    rg = s["resource_guard_telemetry"]
    print(f"[DONE] {ORDER_ID} | verdict={s['official_m2_summary']['overall_provisional_verdict']} | passing={s['official_m2_summary']['passing_series_count']}/2")
    print(f"[W03 PARITY] all_passed={s['w03_parity_assertion']['all_passed']} | USDJPY={s['w03_parity_assertion']['by_symbol']['USDJPY']['actual_er']} | AUDJPY={s['w03_parity_assertion']['by_symbol']['AUDJPY']['actual_er']}")
    print(f"[RESOURCE] elapsed={rg['elapsed_sec']:.3f}s | peak_rss={rg['peak_process_tree_rss_gib']:.4f} GiB | min_avail={rg['min_system_avail_ram_gib']:.4f} GiB | breached={rg['breached']}")
    for name, info in res["canonical_artifacts"].items():
        print(f"[ARTIFACT] {name} | {info['size_bytes']} B | {info['sha256']}")
    ssd = s["local_ssd_trade_outcomes_never_git_or_drive"]
    print(f"[SSD OUTCOMES] {ssd['parquet_path']} | {ssd['size_bytes']} B | {ssd['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
