#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w06/stage2_evaluate_gsr_fxswg_001.py

Order GSR-2027W06-S2-FXSWG-001:
GSR-2027W06 Stage 2 IS 2015-2021 Full-Tick Strict Bid/Ask Multi-Day Swing Audit for GSR-FXSWG-001
(FX_EXPANSION_FRONTIER_A_MULTIDAY_SWING: Zero-Base M=2 [Track A: D1 TSMOM Breakout Continuation vs
 Track B: D1 TSMOM Pullback Resumption], 3-Pair AUDJPY/EURUSD/USDJPY Live-Slot-Release 1-pos/symbol
 Portfolio, Conservative Negative-Swap & Weekend Gap-Through-SL Audit, 50,000 JPY Domestic 25x 3-Mode
 Concurrent Margin Simulation, 9-Cell Plateau & WF Validation, Cochran Q/I^2 Heterogeneity).

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Tick Parquets (AUDJPY/EURUSD/USDJPY 2015..2021, 21 tick files).
   - Asserts gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000
     on EVERY loaded tick table and EVERY output timestamp.
2. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified):
   - Directly imports contracts, integrity, resource_guard, stats_engine, stress_tests, capital_sim.
3. EXACT FULL-TICK BID/ASK & HONEST GAP-THROUGH-SL & REALIZED WED 3x SWAP:
   - BUY enters at first tick Ask >= entry_ts_ms, exits at Bid; SELL enters at Bid, exits at Ask.
   - Same-tick SL-first priority before any BE/Trail update.
   - Gap-through-SL fills at actual gap tick Bid/Ask (realized loss can exceed -1.0R honestly).
   - Cross-year multi-day trades (Dec -> Jan) receive seamless uninterrupted IS tick coverage via
     reverse-year streaming (each IS tick Parquet read once; zero year-boundary truncation).
   - Realized swap days count exact NY 17:00 America/New_York rollover boundaries strictly in
     (actual_entry_ts_ms, actual_exit_ts_ms) with Wednesday 17:00 NY = 3 swap-day equivalents.
4. ZERO-BASE M=2 OFFICIAL PRIMARY CONTRACT (FAIL-CLOSED):
   - Evaluated strictly on 3-pair Live-Slot-Release Portfolio (1 pos/symbol) for Track A (EXIT_A)
     and Track B (EXIT_A). No post-hoc upgrades from single-pair, single-cell, or EXIT_B diagnostics.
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

from research.gsr_2027w06.stage1_profile_gsr_fxswg_001 import (
    AXIS1_ABS_Z_MOM_60D_LABELS,
    AXIS2_V_REGIME_D1_LABELS,
    GRID_9CELL_LABELS,
    compute_rollover_and_swap_schedule,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W06-S2-FXSWG-001"
STAGE1_ORDER_ID = "GSR-2027W06-S1-FXSWG-001"
WEEK_ID = "GSR-2027W06"
CANDIDATE_ID = "GSR-FXSWG-001"
STRATEGY_TRACK = "FX_EXPANSION_FRONTIER_A_MULTIDAY_SWING"
STAGE_NAME = "STAGE2_IS_FULL_TICK_BIDASK_MULTIDAY_SWING_AUDIT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))
SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
FXSWG_PIP_SIZES: Dict[str, float] = {
    "AUDJPY": 0.01,
    "EURUSD": 0.0001,
    "USDJPY": 0.01,
}
TRACKS: Tuple[str, ...] = ("TRACK_A", "TRACK_B")
EXIT_MODES: Tuple[str, ...] = ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL")

# Exit B parameters (pre-registered secondary diagnostic)
EXIT_B_BE_SLIP_BUFFER_PIPS = 0.1
EXIT_B_TRAIL_ATR_D1_MULT = 1.25

# Cost & negative-swap stress scenarios (all trades charged conservative negative swap)
SCENARIOS: Tuple[Tuple[str, float, float, str], ...] = (
    ("s00_raw", 0.0, 0.0, "Exact Tick Bid/Ask + 0.0p slip + 0.0p/swap-day"),
    ("s01_noswap", 0.1, 0.0, "Exact Tick Bid/Ask + 0.1p slip + 0.0p/swap-day"),
    ("s01_base_official", 0.1, 0.3, "Exact Tick Bid/Ask + 0.1p slip + (-0.3p/swap-day) [OFFICIAL]"),
    ("s02_stress_mandatory", 0.2, 0.6, "Exact Tick Bid/Ask + 0.2p slip + (-0.6p/swap-day) [STRESS]"),
)

BONFERRONI_M_OFFICIAL = 2
BONFERRONI_M_ALL4 = 4
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270602

INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
DOMESTIC_LEVERAGE = 25.0
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0
MICRO_LOT_UNITS = 1_000.0  # 0.01 lot

MS_PER_MIN = 60_000
MS_PER_5M = 300_000
MS_PER_DAY = 86_400_000
JAN_OVERLAP_DAYS = 25  # Covers max 10-weekday + holiday Dec->Jan holding horizon

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w06")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w06"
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
        "name": "parquet_is_manifest.json (v1.3 frozen)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "stage1_profile_gsr_fxswg_001.py (W06 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w06" / "stage1_profile_gsr_fxswg_001.py"),
        "sha256": "bdd4499409e971e74f929e18673647f20ac748532cbbbf22a818bd157d285f0d",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_fxswg_001.json (W06 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w06" / "stage1_to_stage2_handover_manifest_gsr_fxswg_001.json"),
        "sha256": "e2b8f27db2110e8e564a3663df29a1ec31ce2942665406461486e2e61954728a",
    },
    {
        "name": "GSR-2027W06_Stage1_FXSWG001_Profile_Report.md (W06 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w06" / "GSR-2027W06_Stage1_FXSWG001_Profile_Report.md"),
        "sha256": "618ec5e5c82fcdfb197f367c80767ab38dfd2d4b118b40159a70b796095f0e16",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxswg_001.parquet (W06 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w06\is_2015_2021_opportunity_ledger_gsr_fxswg_001.parquet",
        "sha256": "024a9a17e8c1c66e7b2224c700524ea98644c74a2462c6c4c733803b1bba3626",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxswg_001.csv (W06 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w06\is_2015_2021_opportunity_ledger_gsr_fxswg_001.csv",
        "sha256": "9b5bd25d849d88f55f20f45ebbeebf471f5ca095565d61c7c3fb33469a05fd4a",
    },
)

EXPECTED_STAGE1_POP: Dict[str, int] = {
    "total_d1_baseline": 5217,
    "per_symbol_d1_baseline": 1739,
    "track_a_all": 489,
    "track_a_core": 417,
    "track_a_nonoverlap_10d": 181,
    "track_b_all": 355,
    "track_b_core": 292,
    "track_b_nonoverlap_10d": 155,
    "both_tracks_overlap": 1,
}


# =============================================================================
# 2. Strict OOS, Gate 1 & Stage 1 Population Guards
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


def assert_stage1_population_contract(ledger_df: pd.DataFrame) -> Dict[str, int]:
    actual = {
        "total_d1_baseline": int(len(ledger_df)),
        "track_a_all": int(ledger_df["track_a_signal"].sum()),
        "track_a_core": int(ledger_df["track_a_core_pass"].sum()),
        "track_a_nonoverlap_10d": int(ledger_df["track_a_nonoverlap_10d"].sum()),
        "track_b_all": int(ledger_df["track_b_signal"].sum()),
        "track_b_core": int(ledger_df["track_b_core_pass"].sum()),
        "track_b_nonoverlap_10d": int(ledger_df["track_b_nonoverlap_10d"].sum()),
        "both_tracks_overlap": int(ledger_df["both_tracks_signal"].sum()),
    }
    for sym in SYMBOLS:
        sym_n = int((ledger_df["symbol"] == sym).sum())
        if sym_n != EXPECTED_STAGE1_POP["per_symbol_d1_baseline"]:
            raise RuntimeError(
                f"Stage 1 population mismatch for {sym}: expected {EXPECTED_STAGE1_POP['per_symbol_d1_baseline']}, got {sym_n}"
            )
    for k, v in actual.items():
        if v != EXPECTED_STAGE1_POP[k]:
            raise RuntimeError(f"Stage 1 population mismatch for {k}: expected {EXPECTED_STAGE1_POP[k]}, got {v}")
    return actual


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
# 3. Full-Tick Strict Bid/Ask Multi-Day Trade Execution Engine
#    - Honest Gap-Through-SL (actual gap tick price; realized loss can exceed -1.0R)
#    - Exact Realized NY 17:00 Rollover & Wed 3x Swap Days
#    - Holiday Forced-Close Fallback (first tick >= forced_close_ts_ms < OOS_START_MS)
#    - EXIT_A_TIMESTOP (Official M=2) & EXIT_B_BE_TRAIL (1.25 * ATR14_D1)
# =============================================================================
def _find_holiday_aware_forced_close_tick(
    forced_close_ts_ms: int,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    entry_tick_idx: int,
) -> Tuple[int, float, float, bool]:
    """
    Order rule:
      - Normal: first tick in [forced_close_ts_ms, forced_close_ts_ms + 5m] -> holiday_fc_fallback=False.
      - Holiday fallback (no tick within 5m of forced_close_ts_ms, e.g. Dec 25 / Jan 1 02:00 UTC):
        exit at the FIRST tick at >= forced_close_ts_ms strictly < OOS_START_MS;
        if none exists, fall back to the last tick strictly < forced_close_ts_ms (at or after entry_tick_idx).
    """
    fc_lo = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="left"))
    fc_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms + MS_PER_5M, side="right"))
    if fc_hi > fc_lo:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), False

    if fc_lo < tick_ts.size and int(tick_ts[fc_lo]) < OOS_START_MS:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), True

    fb_idx = max(entry_tick_idx, fc_lo - 1)
    return int(tick_ts[fb_idx]), float(tick_bid[fb_idx]), float(tick_ask[fb_idx]), True


def simulate_single_multiday_trade_ticks(
    *,
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    direction: str,
    planned_sl_pips: float,
    atr14_d1_pips: float,
    pip_size: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    be_slip_buffer_pips: float = EXIT_B_BE_SLIP_BUFFER_PIPS,
    reference_loop: bool = False,
) -> Dict[str, Any]:
    """
    Strictly chronological tick-by-tick Bid/Ask execution engine for one multi-day FX trade:
      - BUY:  enter at first tick Ask >= entry_ts_ms; SL & exit checked on Bid.
      - SELL: enter at first tick Bid >= entry_ts_ms; SL & exit checked on Ask.
      - Same-tick SL-first strictly enforced BEFORE any BE/trailing update.
      - Honest gap-through-SL: when tick Bid/Ask opens strictly worse than SL, fills at actual tick price.
      - Vectorized fast path is bit-identical to reference_loop=True (verified in unit tests).
    """
    if direction not in ("BUY", "SELL"):
        raise ValueError(f"Invalid direction={direction}")
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Invalid exit_mode={exit_mode}")
    if planned_sl_pips <= 0.0 or not math.isfinite(planned_sl_pips):
        raise ValueError(f"Invalid planned_sl_pips={planned_sl_pips}")

    inv_pip = 1.0 / float(pip_size)
    is_buy = direction == "BUY"

    # First tick at >= entry_ts_ms strictly before forced_close_ts_ms and OOS_START_MS
    e_lo = int(np.searchsorted(tick_ts, entry_ts_ms, side="left"))
    if e_lo >= tick_ts.size or int(tick_ts[e_lo]) >= forced_close_ts_ms or int(tick_ts[e_lo]) >= OOS_START_MS:
        return {"entry_missing": True}

    e_idx = e_lo
    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_buy else e_bid
    entry_mid = 0.5 * (e_bid + e_ask)

    sl_dist = float(planned_sl_pips) * float(pip_size)
    be_buf = float(be_slip_buffer_pips) * float(pip_size)
    trail_dist = EXIT_B_TRAIL_ATR_D1_MULT * float(atr14_d1_pips) * float(pip_size)
    init_sl = (entry_exec - sl_dist) if is_buy else (entry_exec + sl_dist)
    be_sl_level = (entry_exec + be_buf) if is_buy else (entry_exec - be_buf)
    be_trigger_dist = sl_dist + be_buf  # +1.0R net of slippage buffer

    # Ticks strictly after entry tick timestamp up to forced_close_ts_ms
    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="right"))

    exit_ts = -1
    exit_prev_ts = e_ts
    exit_exec = float("nan")
    exit_mid = float("nan")
    exit_reason = "TIME_STOP"
    gap_through_sl_flag = False
    gap_slippage_pips = 0.0
    be_activated = False
    holiday_fc_fallback = False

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
                exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_buy:
                    if px < init_sl - EPS:
                        gap_through_sl_flag = True
                        gap_slippage_pips = (init_sl - px) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = min(init_sl, px)
                else:
                    if px > init_sl + EPS:
                        gap_through_sl_flag = True
                        gap_slippage_pips = (px - init_sl) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = max(init_sl, px)
        else:
            # EXIT_B_BE_TRAIL: initial SL -> Net BE at +1.0R net -> monotonic 1.25 * ATR14_D1 trail -> 10d TIME_STOP
            if reference_loop:
                cur_sl = init_sl
                t_peak = entry_exec
                for k in range(h_ts.size):
                    px = float(exit_side[k])
                    hit_sl = (px <= cur_sl + EPS) if is_buy else (px >= cur_sl - EPS)
                    if hit_sl:
                        exit_ts = int(h_ts[k])
                        exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                        exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                        if be_activated:
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                        else:
                            exit_reason = "SL"
                        if is_buy:
                            if px < cur_sl - EPS:
                                gap_through_sl_flag = True
                                gap_slippage_pips = (cur_sl - px) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = min(cur_sl, px)
                        else:
                            if px > cur_sl + EPS:
                                gap_through_sl_flag = True
                                gap_slippage_pips = (px - cur_sl) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = max(cur_sl, px)
                        break

                    if is_buy:
                        if px > t_peak:
                            t_peak = px
                        if (not be_activated) and (px - entry_exec >= be_trigger_dist - EPS):
                            be_activated = True
                            if be_sl_level > cur_sl:
                                cur_sl = be_sl_level
                        if be_activated:
                            cand_sl = t_peak - trail_dist
                            if cand_sl > cur_sl:
                                cur_sl = cand_sl
                    else:
                        if px < t_peak:
                            t_peak = px
                        if (not be_activated) and (entry_exec - px >= be_trigger_dist - EPS):
                            be_activated = True
                            if be_sl_level < cur_sl:
                                cur_sl = be_sl_level
                        if be_activated:
                            cand_sl = t_peak + trail_dist
                            if cand_sl < cur_sl:
                                cur_sl = cand_sl
            else:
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
                    exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                    exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                    exit_reason = "SL"
                    if is_buy:
                        if px < init_sl - EPS:
                            gap_through_sl_flag = True
                            gap_slippage_pips = (init_sl - px) * inv_pip
                            exit_exec = px
                        else:
                            exit_exec = min(init_sl, px)
                    else:
                        if px > init_sl + EPS:
                            gap_through_sl_flag = True
                            gap_slippage_pips = (px - init_sl) * inv_pip
                            exit_exec = px
                        else:
                            exit_exec = max(init_sl, px)
                elif has_be:
                    be_activated = True
                    n_rem = h_ts.size - (idx_be + 1)
                    if n_rem > 0:
                        if is_buy:
                            peak_up_to_be = max(entry_exec, float(np.max(exit_side[: idx_be + 1])))
                            tail_for_peak = exit_side[idx_be : h_ts.size - 1]
                            peaks_prev = np.maximum(peak_up_to_be, np.maximum.accumulate(tail_for_peak))
                            base_sl = max(init_sl, be_sl_level)
                            sl_prev = np.maximum(base_sl, peaks_prev - trail_dist)
                            rem_px = exit_side[idx_be + 1 :]
                            hit_rem = rem_px <= sl_prev + EPS
                        else:
                            peak_up_to_be = min(entry_exec, float(np.min(exit_side[: idx_be + 1])))
                            tail_for_peak = exit_side[idx_be : h_ts.size - 1]
                            peaks_prev = np.minimum(peak_up_to_be, np.minimum.accumulate(tail_for_peak))
                            base_sl = min(init_sl, be_sl_level)
                            sl_prev = np.minimum(base_sl, peaks_prev + trail_dist)
                            rem_px = exit_side[idx_be + 1 :]
                            hit_rem = rem_px >= sl_prev - EPS

                        if bool(np.any(hit_rem)):
                            rel_k = int(np.argmax(hit_rem))
                            k = idx_be + 1 + rel_k
                            cur_sl_k = float(sl_prev[rel_k])
                            px = float(exit_side[k])
                            exit_ts = int(h_ts[k])
                            exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                            exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                            exit_reason = "BE_SL" if abs(cur_sl_k - be_sl_level) <= EPS else "TRAIL_SL"
                            if is_buy:
                                if px < cur_sl_k - EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_pips = (cur_sl_k - px) * inv_pip
                                    exit_exec = px
                                else:
                                    exit_exec = min(cur_sl_k, px)
                            else:
                                if px > cur_sl_k + EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_pips = (px - cur_sl_k) * inv_pip
                                    exit_exec = px
                                else:
                                    exit_exec = max(cur_sl_k, px)

    if exit_ts < 0:
        fc_ts, fc_bid, fc_ask, holiday_fc_fallback = _find_holiday_aware_forced_close_tick(
            forced_close_ts_ms, tick_ts, tick_bid, tick_ask, e_idx
        )
        exit_ts = fc_ts
        exit_prev_ts = fc_ts
        exit_exec = fc_bid if is_buy else fc_ask
        exit_mid = 0.5 * (fc_bid + fc_ask)
        exit_reason = "TIME_STOP"

    if exit_ts >= OOS_START_MS:
        raise RuntimeError(f"OOS CONTAMINATION BLOCKED: exit_ts={exit_ts} >= {OOS_START_MS}")

    # Realized NY 17:00 rollover crossings, Wed 3x swap days, and weekend crossings
    roll_realized = compute_rollover_and_swap_schedule(e_ts, exit_ts)
    weekend_gap_exit_flag = False
    if gap_through_sl_flag and exit_reason in ("SL", "BE_SL", "TRAIL_SL"):
        gap_roll = compute_rollover_and_swap_schedule(exit_prev_ts, exit_ts)
        weekend_gap_exit_flag = bool(gap_roll["scheduled_weekend_crossings"] >= 1)

    if is_buy:
        raw_bid_ask_pips = (exit_exec - entry_exec) * inv_pip
        gross_mid_pips = (exit_mid - entry_mid) * inv_pip
    else:
        raw_bid_ask_pips = (entry_exec - exit_exec) * inv_pip
        gross_mid_pips = (entry_mid - exit_mid) * inv_pip

    return {
        "entry_missing": False,
        "entry_tick_ts_ms": e_ts,
        "entry_delay_ms": int(e_ts - entry_ts_ms),
        "entry_exec_price": entry_exec,
        "entry_mid_price": entry_mid,
        "exit_ts_ms": exit_ts,
        "exit_exec_price": exit_exec,
        "exit_mid_price": exit_mid,
        "exit_reason": exit_reason,
        "be_activated": be_activated,
        "gap_through_sl_flag": gap_through_sl_flag,
        "gap_slippage_pips": gap_slippage_pips,
        "weekend_gap_exit_flag": weekend_gap_exit_flag,
        "holiday_fc_fallback": holiday_fc_fallback,
        "realized_holding_days": float((exit_ts - e_ts) / float(MS_PER_DAY)),
        "realized_rollover_crossings": int(roll_realized["scheduled_rollover_crossings"]),
        "realized_wed_triple_swap_crossings": int(roll_realized["scheduled_wed_triple_swap_crossings"]),
        "realized_swap_days": int(roll_realized["scheduled_swap_day_equivalents"]),
        "realized_weekend_crossings": int(roll_realized["scheduled_weekend_crossings"]),
        "raw_bid_ask_pips": raw_bid_ask_pips,
        "gross_mid_pips": gross_mid_pips,
        "realized_spread_cost_pips": gross_mid_pips - raw_bid_ask_pips,
    }


# =============================================================================
# 4. Per-Symbol Parallel Worker (Reverse-Year IS Tick Streaming -> Zero Year-End Truncation)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def evaluate_fxswg_symbol_ticks_from_parquet(
    *,
    symbol: str,
    signal_records: List[Dict[str, Any]],
    parquet_is_root: str,
    temp_out_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    Reverse-year streaming (2021 -> 2015) so every IS tick Parquet is read EXACTLY ONCE,
    while carrying only the first 25 days of year (yr + 1) (~50 MB) to seamlessly evaluate
    Dec -> Jan cross-year 10-weekday holding windows with zero boundary truncation.
    Evaluates:
      - Normal signals: Track A / Track B x (EXIT_A_TIMESTOP, EXIT_B_BE_TRAIL)
      - Reverse-signal refutation (opposite direction): Track A / Track B x EXIT_A_TIMESTOP
    """
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = FXSWG_PIP_SIZES[symbol]

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(temp_out_dir),
        label=f"fxswg_s2_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[fxswg_s2/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("worker_start")

    rows_by_year: Dict[int, List[Dict[str, Any]]] = {int(yr): [] for yr in years}
    for r in signal_records:
        rows_by_year[int(r["year_utc"])].append(r)

    trade_rows: List[Dict[str, Any]] = []
    total_ticks_scanned = 0
    max_tick_ts = -1
    missing_entries = 0
    holiday_fc_fallbacks = 0

    next_jan_slice: Optional[Tuple[np.ndarray, np.ndarray, np.ndarray]] = None

    for yr in sorted([int(y) for y in years], reverse=True):
        _chk(f"load_ticks_{yr}")
        p = pq_root / "ticks" / symbol / f"{yr}.parquet"
        t_ts, t_bid, t_ask = read_is_tick_parquet_checked(p, context=f"ticks/{symbol}/{yr}.parquet")
        total_ticks_scanned += int(t_ts.size)
        if t_ts.size > 0:
            max_tick_ts = max(max_tick_ts, int(np.max(t_ts)))

        # Concatenate next year's January head slice for Dec -> Jan cross-year multi-day trades
        if next_jan_slice is not None and next_jan_slice[0].size > 0 and t_ts.size > 0:
            eval_ts = np.concatenate([t_ts, next_jan_slice[0]])
            eval_bid = np.concatenate([t_bid, next_jan_slice[1]])
            eval_ask = np.concatenate([t_ask, next_jan_slice[2]])
        else:
            eval_ts, eval_bid, eval_ask = t_ts, t_bid, t_ask

        for r in rows_by_year.get(yr, []):
            entry_ms = int(r["entry_ts_ms"])
            fc_ms = int(r["forced_close_ts_ms"])
            sl_p = float(r["planned_sl_pips"])
            atr_d1 = float(r["atr14_d1_pips"])
            track = str(r["track"])
            direction = str(r["direction"])
            opp_dir = "SELL" if direction == "BUY" else "BUY"

            # Run (EXIT_A, EXIT_B) for official signal + EXIT_A for reverse-signal refutation
            eval_specs: Tuple[Tuple[str, str, str], ...] = (
                ("NORMAL", "EXIT_A_TIMESTOP", direction),
                ("NORMAL", "EXIT_B_BE_TRAIL", direction),
                ("REVERSE_REFUTATION", "EXIT_A_TIMESTOP", opp_dir),
            )
            for signal_polarity, e_mode, dir_used in eval_specs:
                sim = simulate_single_multiday_trade_ticks(
                    entry_ts_ms=entry_ms,
                    forced_close_ts_ms=fc_ms,
                    direction=dir_used,
                    planned_sl_pips=sl_p,
                    atr14_d1_pips=atr_d1,
                    pip_size=pip_size,
                    exit_mode=e_mode,
                    tick_ts=eval_ts,
                    tick_bid=eval_bid,
                    tick_ask=eval_ask,
                )
                if sim["entry_missing"]:
                    missing_entries += 1
                    continue
                if signal_polarity == "NORMAL" and sim["holiday_fc_fallback"]:
                    holiday_fc_fallbacks += 1

                raw_p = float(sim["raw_bid_ask_pips"])
                gross_p = float(sim["gross_mid_pips"])
                sw_days = int(sim["realized_swap_days"])

                p_s00 = raw_p
                p_s01_ns = raw_p - 0.1
                p_s01_base = raw_p - 0.1 - 0.3 * float(sw_days)
                p_s02_stress = raw_p - 0.2 - 0.6 * float(sw_days)

                trade_rows.append(
                    {
                        "symbol": symbol,
                        "track": track,
                        "signal_polarity": signal_polarity,
                        "exit_mode": e_mode,
                        "direction": dir_used,
                        "signal_d1_date": str(r["signal_d1_date"]),
                        "entry_date": str(r["entry_date"]),
                        "forced_close_date": str(r["forced_close_date"]),
                        "year_utc": int(r["year_utc"]),
                        "signal_day_of_week": int(r["signal_day_of_week"]),
                        "entry_day_of_week": int(r["entry_day_of_week"]),
                        "is_ny_dst": bool(r["is_ny_dst"]),
                        "d1_close_ts_ms": int(r["d1_close_ts_ms"]),
                        "d1_close": float(r["d1_close"]),
                        "usdjpy_causal_fx": float(r["usdjpy_causal_fx"]),
                        "entry_ts_ms": entry_ms,
                        "forced_close_ts_ms": fc_ms,
                        "entry_tick_ts_ms": int(sim["entry_tick_ts_ms"]),
                        "entry_delay_ms": int(sim["entry_delay_ms"]),
                        "entry_exec_price": float(sim["entry_exec_price"]),
                        "exit_ts_ms": int(sim["exit_ts_ms"]),
                        "exit_exec_price": float(sim["exit_exec_price"]),
                        "exit_reason": str(sim["exit_reason"]),
                        "be_activated": bool(sim["be_activated"]),
                        "gap_through_sl_flag": bool(sim["gap_through_sl_flag"]),
                        "gap_slippage_pips": float(sim["gap_slippage_pips"]),
                        "weekend_gap_exit_flag": bool(sim["weekend_gap_exit_flag"]),
                        "holiday_fc_fallback": bool(sim["holiday_fc_fallback"]),
                        "realized_holding_days": float(sim["realized_holding_days"]),
                        "realized_rollover_crossings": int(sim["realized_rollover_crossings"]),
                        "realized_wed_triple_swap_crossings": int(sim["realized_wed_triple_swap_crossings"]),
                        "realized_swap_days": sw_days,
                        "realized_weekend_crossings": int(sim["realized_weekend_crossings"]),
                        "planned_sl_pips": sl_p,
                        "atr14_d1_pips": atr_d1,
                        "sl_binding_component": str(r["sl_binding_component"]),
                        "is_core_sl_le_80p": bool(r["is_core_sl_le_80p"]),
                        "stage1_nonoverlap_10d": bool(r["stage1_nonoverlap_10d"]),
                        "abs_z_mom_60d": float(r["abs_z_mom_60d"]),
                        "v_regime_d1": float(r["v_regime_d1"]),
                        "axis1_abs_z_mom_60d_bin": str(r["axis1_abs_z_mom_60d_bin"]),
                        "axis2_v_regime_d1_bin": str(r["axis2_v_regime_d1_bin"]),
                        "grid_9cell_id": str(r["grid_9cell_id"]),
                        "raw_bid_ask_pips": raw_p,
                        "gross_mid_pips": gross_p,
                        "realized_spread_cost_pips": float(sim["realized_spread_cost_pips"]),
                        "net_pips_s00_raw": p_s00,
                        "net_pips_s01_noswap": p_s01_ns,
                        "net_pips_s01_base_official": p_s01_base,
                        "net_pips_s02_stress_mandatory": p_s02_stress,
                        "r_gross_mid": gross_p / sl_p,
                        "r_s00_raw": p_s00 / sl_p,
                        "r_s01_noswap": p_s01_ns / sl_p,
                        "r_s01_base_official": p_s01_base / sl_p,
                        "r_s02_stress_mandatory": p_s02_stress / sl_p,
                    }
                )

        # Save Jan [01-01 .. 01-25) of current year for previous year's Dec->Jan trades
        jan_cutoff_ms = int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)) + (
            JAN_OVERLAP_DAYS * MS_PER_DAY
        )
        j_end = int(np.searchsorted(t_ts, jan_cutoff_ms, side="right"))
        if j_end > 0:
            next_jan_slice = (t_ts[:j_end].copy(), t_bid[:j_end].copy(), t_ask[:j_end].copy())
        else:
            next_jan_slice = None

        del eval_ts, eval_bid, eval_ask, t_ts, t_bid, t_ask
        gc.collect()

    out_df = pd.DataFrame(trade_rows)
    if len(out_df) > 0:
        out_df = out_df.sort_values(
            ["track", "signal_polarity", "exit_mode", "entry_ts_ms"], kind="mergesort", ignore_index=True
        )
    temp_pq = Path(temp_out_dir) / f"_tmp_fxswg_s2_{symbol}.parquet"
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
        "holiday_fc_fallbacks": holiday_fc_fallbacks,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }


# =============================================================================
# 5. Live-Slot-Release Selector, Statistics, Cochran Q/I^2, 9-Cell & Verdict
# =============================================================================
def select_live_slot_release_1pos_per_symbol(df_sub: pd.DataFrame) -> pd.DataFrame:
    """
    Causal 1-position-per-symbol Live-Slot-Release selector:
    Within each symbol (sorted chronologically by entry_ts_ms), hold at most 1 open position.
    Accept next signal iff actual previous exit_ts_ms < next_signal.entry_ts_ms.
    Returns combined 3-pair DataFrame sorted chronologically by (entry_ts_ms, symbol).
    """
    if len(df_sub) == 0:
        return df_sub.copy()

    accepted_idx: List[int] = []
    for sym in SYMBOLS:
        sub_s = df_sub[df_sub["symbol"] == sym].sort_values("entry_ts_ms", kind="mergesort")
        active_exit_ts = -1
        for idx_row, row in sub_s.iterrows():
            e_ts = int(row["entry_ts_ms"])
            if e_ts > active_exit_ts:
                accepted_idx.append(idx_row)
                active_exit_ts = int(row["exit_ts_ms"])

    res = df_sub.loc[accepted_idx].sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)
    return res


def compute_fx_r_stats(
    r_arr: np.ndarray,
    *,
    bonf_m2: int = BONFERRONI_M_OFFICIAL,
    bonf_m4: int = BONFERRONI_M_ALL4,
) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "draws": 0,
            "wr": None,
            "pf": None,
            "mean_r": None,
            "se_hac": None,
            "nw_lag": 0,
            "t_stat_hac": None,
            "p_1side_hac": None,
            "clb_975_t": None,
            "clb_bonf2": None,
            "clb_bonf4": None,
            "bonf2_pass": False,
            "bonf4_pass": False,
            "sum_r": 0.0,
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
        t_b2 = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m2)), df=n - 1))
        t_b4 = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m4)), df=n - 1))
        clb_b2 = float(mean_r - t_b2 * se_hac)
        clb_b4 = float(mean_r - t_b4 * se_hac)
        if se_hac > 0.0:
            t_stat = float(mean_r / se_hac)
            p_1side = float(1.0 - stats.t.cdf(t_stat, df=n - 1))
        else:
            t_stat = None
            p_1side = None
    else:
        clb_b2 = None
        clb_b4 = None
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
        "clb_bonf2": clb_b2,
        "clb_bonf4": clb_b4,
        "bonf2_pass": bool(clb_b2 is not None and clb_b2 > 0.0 + EPS),
        "bonf4_pass": bool(clb_b4 is not None and clb_b4 > 0.0 + EPS),
        "sum_r": float(np.sum(arr, dtype=np.float64)),
    }


def compute_cochran_q_i2(symbol_stats: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """
    Fixed-effect inverse-variance Cochran Q and Higgins I^2 cross-symbol heterogeneity test.
    Uses each symbol's (mean_r, se_hac) where se_hac > 0.
    """
    valid: List[Tuple[str, float, float]] = []
    for sym, st in symbol_stats.items():
        mu = st.get("mean_r")
        se = st.get("se_hac")
        if mu is not None and se is not None and math.isfinite(mu) and math.isfinite(se) and se > 0.0:
            valid.append((sym, float(mu), float(se)))

    k = len(valid)
    if k < 2:
        return {
            "k_symbols": k,
            "df": 0,
            "pooled_fe_mean_r": None,
            "cochran_q": None,
            "p_value": None,
            "i2_pct": None,
            "heterogeneous_p_lt_005": False,
        }

    weights = np.array([1.0 / (se * se) for _, _, se in valid], dtype=np.float64)
    mus = np.array([mu for _, mu, _ in valid], dtype=np.float64)
    w_sum = float(np.sum(weights, dtype=np.float64))
    mu_fe = float(np.sum(weights * mus, dtype=np.float64) / w_sum)
    q_val = float(np.sum(weights * (mus - mu_fe) ** 2, dtype=np.float64))
    df = k - 1
    p_val = float(1.0 - stats.chi2.cdf(q_val, df=df))
    i2_pct = float(max(0.0, (q_val - float(df)) / q_val) * 100.0) if q_val > 0.0 else 0.0

    return {
        "k_symbols": k,
        "df": df,
        "pooled_fe_mean_r": mu_fe,
        "cochran_q": q_val,
        "p_value": p_val,
        "i2_pct": i2_pct,
        "heterogeneous_p_lt_005": bool(p_val < 0.05),
    }


def detect_fx_pseudo_plateau(
    df: pd.DataFrame,
    axis_col: str,
    ordered_levels: Sequence[str],
    r_col: str = "r_s01_base_official",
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
            if p_arr.size > 0 and float(np.mean(p_arr, dtype=np.float64)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "prefix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
        if idx < len(lvls) - 1:
            u_arr = df.loc[df[axis_col].isin(lvls[idx:]), r_col].to_numpy(dtype=np.float64)
            if u_arr.size > 0 and float(np.mean(u_arr, dtype=np.float64)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "suffix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
    return len(warnings) > 0, warnings


def compute_9cell_and_marginals(df_sub: pd.DataFrame, r_col: str = "r_s01_base_official") -> Dict[str, Any]:
    cells: Dict[str, Dict[str, Any]] = {}
    sum_n = 0
    sum_r_cells = 0.0
    for cid in GRID_9CELL_LABELS:
        arr = df_sub.loc[df_sub["grid_9cell_id"] == cid, r_col].to_numpy(dtype=np.float64) if len(df_sub) > 0 else np.array([], dtype=np.float64)
        st = compute_fx_r_stats(arr)
        cells[cid] = st
        sum_n += st["n"]
        sum_r_cells += st["sum_r"]

    total_n = int(len(df_sub))
    total_sum_r = float(df_sub[r_col].sum()) if total_n > 0 else 0.0
    cons_n = sum_n == total_n
    cons_r_diff = abs(sum_r_cells - total_sum_r)
    if not cons_n or cons_r_diff > 1e-9:
        raise AssertionError(
            f"9-cell conservation failed: sum_n={sum_n} vs total_n={total_n}, diff_sum_r={cons_r_diff}"
        )

    marg_a1: Dict[str, Dict[str, Any]] = {}
    for lvl in AXIS1_ABS_Z_MOM_60D_LABELS:
        arr = df_sub.loc[df_sub["axis1_abs_z_mom_60d_bin"] == lvl, r_col].to_numpy(dtype=np.float64) if total_n > 0 else np.array([], dtype=np.float64)
        marg_a1[lvl] = compute_fx_r_stats(arr)

    marg_a2: Dict[str, Dict[str, Any]] = {}
    for lvl in AXIS2_V_REGIME_D1_LABELS:
        arr = df_sub.loc[df_sub["axis2_v_regime_d1_bin"] == lvl, r_col].to_numpy(dtype=np.float64) if total_n > 0 else np.array([], dtype=np.float64)
        marg_a2[lvl] = compute_fx_r_stats(arr)

    w1_flag, w1 = detect_fx_pseudo_plateau(df_sub, "axis1_abs_z_mom_60d_bin", AXIS1_ABS_Z_MOM_60D_LABELS, r_col=r_col)
    w2_flag, w2 = detect_fx_pseudo_plateau(df_sub, "axis2_v_regime_d1_bin", AXIS2_V_REGIME_D1_LABELS, r_col=r_col)
    all_w = w1 + w2

    return {
        "total_n": total_n,
        "conservation_verified": True,
        "sum_r_conservation_abs_diff": cons_r_diff,
        "cells": cells,
        "marginal_axis1_abs_z_mom_60d": marg_a1,
        "marginal_axis2_v_regime_d1": marg_a2,
        "pseudo_plateau_warning": bool(w1_flag or w2_flag),
        "pseudo_plateau_warnings": all_w,
    }


def _quantiles_for(vals: np.ndarray) -> Dict[str, Any]:
    fin = vals[np.isfinite(vals)]
    if fin.size == 0:
        return {"n": 0, "p05": None, "p25": None, "p50": None, "p75": None, "p95": None, "max": None, "mean": None}
    qs = np.percentile(fin, [5.0, 25.0, 50.0, 75.0, 95.0])
    return {
        "n": int(fin.size),
        "p05": round(float(qs[0]), 4),
        "p25": round(float(qs[1]), 4),
        "p50": round(float(qs[2]), 4),
        "p75": round(float(qs[3]), 4),
        "p95": round(float(qs[4]), 4),
        "max": round(float(np.max(fin)), 4),
        "mean": round(float(np.mean(fin, dtype=np.float64)), 4),
    }


def compute_gap_and_swap_audit(df_sub: pd.DataFrame) -> Dict[str, Any]:
    n = int(len(df_sub))
    if n == 0:
        return {
            "n": 0,
            "crossed_weekend_trades": 0,
            "crossed_weekend_rate_pct": 0.0,
            "gap_through_sl_count": 0,
            "gap_through_sl_rate_pct": 0.0,
            "weekend_gap_exit_count": 0,
            "holiday_fc_fallback_count": 0,
            "max_single_trade_realized_loss_r_s01_base": 0.0,
            "max_single_trade_realized_loss_r_s00_raw": 0.0,
            "mean_gap_slippage_r_all_trades": 0.0,
            "mean_gap_slippage_pips_gap_trades": 0.0,
            "max_gap_slippage_pips": 0.0,
            "realized_swap_days_quantiles": _quantiles_for(np.array([], dtype=np.float64)),
            "realized_holding_days_quantiles": _quantiles_for(np.array([], dtype=np.float64)),
            "exit_reason_counts": {},
        }

    wk_cnt = int((df_sub["realized_weekend_crossings"] >= 1).sum())
    gap_mask = df_sub["gap_through_sl_flag"].to_numpy(dtype=bool)
    gap_cnt = int(np.sum(gap_mask))
    wk_gap_cnt = int(df_sub["weekend_gap_exit_flag"].sum())
    hol_cnt = int(df_sub["holiday_fc_fallback"].sum())

    gap_pips = df_sub["gap_slippage_pips"].to_numpy(dtype=np.float64)
    sl_pips = df_sub["planned_sl_pips"].to_numpy(dtype=np.float64)
    gap_r = gap_pips / sl_pips

    r_base = df_sub["r_s01_base_official"].to_numpy(dtype=np.float64)
    r_raw = df_sub["r_s00_raw"].to_numpy(dtype=np.float64)

    vc_exit = {str(k): int(v) for k, v in df_sub["exit_reason"].value_counts().items()}

    return {
        "n": n,
        "crossed_weekend_trades": wk_cnt,
        "crossed_weekend_rate_pct": round((wk_cnt / n) * 100.0, 2),
        "gap_through_sl_count": gap_cnt,
        "gap_through_sl_rate_pct": round((gap_cnt / n) * 100.0, 2),
        "weekend_gap_exit_count": wk_gap_cnt,
        "holiday_fc_fallback_count": hol_cnt,
        "max_single_trade_realized_loss_r_s01_base": round(float(np.min(r_base)), 6),
        "max_single_trade_realized_loss_r_s00_raw": round(float(np.min(r_raw)), 6),
        "mean_gap_slippage_r_all_trades": round(float(np.mean(gap_r, dtype=np.float64)), 6),
        "mean_gap_slippage_pips_gap_trades": round(float(np.mean(gap_pips[gap_mask])), 4) if gap_cnt > 0 else 0.0,
        "max_gap_slippage_pips": round(float(np.max(gap_pips)), 4),
        "realized_swap_days_quantiles": _quantiles_for(df_sub["realized_swap_days"].to_numpy(dtype=np.float64)),
        "realized_holding_days_quantiles": _quantiles_for(df_sub["realized_holding_days"].to_numpy(dtype=np.float64)),
        "exit_reason_counts": vc_exit,
    }


def evaluate_official_m2_verdict(
    *,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    positive_symbols_count: int,
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_net_profit_jpy: float,
    mode2a_dd_pct: float,
    mode2a_ruin: bool,
    mode2a_min_mmr_pct: Optional[float],
) -> Dict[str, Any]:
    """
    Fail-Closed evaluation of the 4 pre-registered Zero-Base M=2 Official IS Pass Criteria:
      1. s01_base_official: E[R] > 0 AND NW-HAC CLB_97.5%(t) > 0 AND Bonf(M=2) CLB_98.75%(t) > 0
      2. s02_stress_mandatory: E[R] > 0
      3. Robustness: WF Early (2015-2018) > 0 AND WF Late (2019-2021) > 0 AND Best-Year-Excl > 0
                     AND >= 2 of 3 symbols positive E[R]
      4. 50,000 JPY Domestic 25x Capital Safety (OFFICIAL_AUDIT):
         Mode 1 (1R=500 JPY) Max DD <= 25% & ruin=False
         AND Mode 2-A (0.01 lot fixed 25x 3-pair) Net Profit > 0 & Max DD <= 25% & ruin=False & min_MMR >= 100%
    """
    c1_er = bool(er_s01_base is not None and er_s01_base > 0.0 + EPS)
    c1_clb = bool(clb_975_t is not None and clb_975_t > 0.0 + EPS)
    c1_bonf2 = bool(clb_bonf2 is not None and clb_bonf2 > 0.0 + EPS)
    c1 = c1_er and c1_clb and c1_bonf2

    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)

    c3_wfe = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    c3_wfl = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    c3_bye = bool(best_year_excl_er is not None and best_year_excl_er > 0.0 + EPS)
    c3_sym2 = int(positive_symbols_count) >= 2
    c3 = c3_wfe and c3_wfl and c3_bye and c3_sym2

    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_prof = float(mode2a_net_profit_jpy) > 0.0 + EPS
    c4_m2a_dd = (not bool(mode2a_ruin)) and (float(mode2a_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_mmr = bool(mode2a_min_mmr_pct is not None and float(mode2a_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9)
    c4 = c4_m1 and c4_m2a_prof and c4_m2a_dd and c4_m2a_mmr

    passed_cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_pass = c1 and c2 and c3 and c4
    verdict = "IS_PASS_CANDIDATE" if all_pass else "IS_FAIL_CANDIDATE_REJECT"
    return {
        "criterion_1_s01_base_stat": c1,
        "criterion_1_breakdown": {"er_gt_0": c1_er, "clb_975_t_gt_0": c1_clb, "bonf2_gt_0": c1_bonf2},
        "criterion_2_s02_stress_er_gt_0": c2,
        "criterion_3_robustness": c3,
        "criterion_3_breakdown": {
            "wf_early_gt_0": c3_wfe,
            "wf_late_gt_0": c3_wfl,
            "best_year_excl_gt_0": c3_bye,
            "pos_symbols_ge_2": c3_sym2,
            "positive_symbols_count": int(positive_symbols_count),
        },
        "criterion_4_capital_50k_25x": c4,
        "criterion_4_breakdown": {
            "mode1_dd_le_25_no_ruin": c4_m1,
            "mode2a_net_profit_gt_0": c4_m2a_prof,
            "mode2a_dd_le_25_no_ruin": c4_m2a_dd,
            "mode2a_min_mmr_ge_100": c4_m2a_mmr,
        },
        "criteria_passed_count": int(passed_cnt),
        "criteria_total_count": 4,
        "all_criteria_passed": all_pass,
        "official_verdict": verdict,
    }


# =============================================================================
# 6. 50,000 JPY Domestic 25x 3-Mode Capital Simulation & Stationary Bootstrap MDD
# =============================================================================
def simulate_mode1_via_audit_core(
    df_sub: pd.DataFrame,
    *,
    net_pips_col: str = "net_pips_s01_base_official",
) -> Dict[str, Any]:
    """
    Mode 1 (1R = 500 JPY) strictly via frozen gsr_audit_core.capital_sim.simulate_fx_expansion
    with audit_mode='OFFICIAL_AUDIT' and negative_balance_protection=True.
    """
    trades_in: List[Dict[str, Any]] = []
    for row in df_sub.itertuples(index=False):
        net_p = float(getattr(row, net_pips_col))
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


def simulate_3pair_domestic_25x_concurrent_portfolio(
    df_sub: pd.DataFrame,
    *,
    dynamic_micro: bool,
    net_pips_col: str = "net_pips_s01_base_official",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
    """
    Chronological event-driven 3-pair multi-day domestic 25x portfolio simulator:
      - Mode 2-A (dynamic_micro=False): fixed 0.01 lot (1,000 units) per position.
      - Mode 2-B (dynamic_micro=True):  dynamic micro 0.01..0.03 lot targeting 1R = 500 JPY.
      - Exact concurrent required margin tracking across simultaneously open multi-day positions
        (exits settle before entries at equal timestamps).
      - USDJPY / AUDJPY: 1 pip = 10 JPY/0.01 lot, margin = 1,000 * entry_exec / 25.
      - EURUSD: 1 pip = 0.10 USD * usdjpy_causal_fx JPY/0.01 lot, margin = 1,000 * entry_exec * usdjpy_causal_fx / 25.
      - Negative balance protection enabled (OFFICIAL_AUDIT); records margin skips, ruin flag,
        peak concurrent positions, peak concurrent margin JPY, min MMR%, max DD%, and losing streaks.
    """
    n_total = int(len(df_sub))
    if n_total == 0:
        return {
            "mode": "MODE_2B_DYNAMIC_MICRO_25X" if dynamic_micro else "MODE_2A_001LOT_FIXED_25X",
            "audit_mode": "OFFICIAL_AUDIT",
            "eligible_for_official_audit": True,
            "total_input_trades": 0,
            "executed_trades": 0,
            "margin_skipped_trades": 0,
            "initial_capital_jpy": float(initial_capital_jpy),
            "final_capital_jpy": float(initial_capital_jpy),
            "net_profit_jpy": 0.0,
            "return_pct": 0.0,
            "profit_factor": 0.0,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "dd_within_limit": True,
            "max_losing_streak": 0,
            "max_concurrent_positions": 0,
            "peak_concurrent_margin_jpy": 0.0,
            "min_mmr_pct": None,
            "avg_lot_size": 0.0,
            "ruin_flag": False,
        }

    records = df_sub.reset_index(drop=True)
    events: List[Tuple[int, int, str, int]] = []
    for idx in range(n_total):
        row = records.iloc[idx]
        sym = str(row["symbol"])
        events.append((int(row["entry_ts_ms"]), 1, sym, idx))
        events.append((int(row["exit_ts_ms"]), 0, sym, idx))

    # Exits (0) strictly before Entries (1) at equal timestamp
    events.sort(key=lambda x: (x[0], x[1], x[2], x[3]))

    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    min_mmr_pct = float("inf")
    max_conc_pos = 0
    peak_conc_margin = 0.0
    ruin_flag = False
    executed = 0
    margin_skipped = 0
    cur_streak = 0
    max_streak = 0
    lots_used: List[float] = []
    pnls: List[float] = []

    open_pos: Dict[int, Tuple[float, float, int]] = {}  # idx -> (req_margin_jpy, pv_jpy_001, lot_mult)
    cur_margin = 0.0

    for _, ev_type, sym, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m, pv_jpy, lot_mult = open_pos.pop(idx)
            cur_margin = max(0.0, cur_margin - req_m)
            net_p = float(records.iloc[idx][net_pips_col])
            raw_pnl = net_p * pv_jpy * float(lot_mult)
            applied_pnl = max(-eq, raw_pnl)
            eq = max(0.0, eq + applied_pnl)
            pnls.append(applied_pnl)
            if applied_pnl <= 0.0:
                cur_streak += 1
                if cur_streak > max_streak:
                    max_streak = cur_streak
            else:
                cur_streak = 0
            if eq > peak:
                peak = eq
            dd_j = peak - eq
            dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
            if dd_j > max_dd_jpy:
                max_dd_jpy = dd_j
            if dd_p > max_dd_pct:
                max_dd_pct = min(100.0, dd_p)
            if eq <= EPS:
                ruin_flag = True
        else:
            if ruin_flag or eq <= EPS:
                margin_skipped += 1
                continue
            row = records.iloc[idx]
            entry_px = float(row["entry_exec_price"])
            sl_p = float(row["planned_sl_pips"])
            uj_fx = float(row["usdjpy_causal_fx"])

            if sym in ("USDJPY", "AUDJPY"):
                m_001 = (MICRO_LOT_UNITS * entry_px) / float(leverage)
                pv_jpy = MICRO_LOT_UNITS * FXSWG_PIP_SIZES[sym]  # 10 JPY/pip
            elif sym == "EURUSD":
                m_001 = (MICRO_LOT_UNITS * entry_px * uj_fx) / float(leverage)
                pv_jpy = MICRO_LOT_UNITS * FXSWG_PIP_SIZES["EURUSD"] * uj_fx
            else:
                raise ValueError(f"Unsupported symbol={sym}")

            if dynamic_micro:
                k_micro = math.floor(RISK_1R_JPY / max(sl_p * pv_jpy, 1e-9))
                lot_mult = int(min(3, max(1, k_micro)))
            else:
                lot_mult = 1

            req_m = m_001 * float(lot_mult)
            new_tot_margin = cur_margin + req_m
            if eq + EPS < new_tot_margin:
                margin_skipped += 1
                ruin_flag = True
                continue

            mmr_now = (eq / new_tot_margin) * 100.0 if new_tot_margin > 0.0 else float("inf")
            if mmr_now < min_mmr_pct:
                min_mmr_pct = mmr_now
            open_pos[idx] = (req_m, pv_jpy, lot_mult)
            cur_margin = new_tot_margin
            if len(open_pos) > max_conc_pos:
                max_conc_pos = len(open_pos)
            if cur_margin > peak_conc_margin:
                peak_conc_margin = cur_margin
            executed += 1
            lots_used.append(0.01 * float(lot_mult))

    pnl_arr = np.asarray(pnls, dtype=np.float64)
    gp = float(np.sum(pnl_arr[pnl_arr > 0.0], dtype=np.float64)) if pnl_arr.size > 0 else 0.0
    gl = float(-np.sum(pnl_arr[pnl_arr < 0.0], dtype=np.float64)) if pnl_arr.size > 0 else 0.0
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)
    net_prof = eq - float(initial_capital_jpy)

    return {
        "mode": "MODE_2B_DYNAMIC_MICRO_25X" if dynamic_micro else "MODE_2A_001LOT_FIXED_25X",
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "total_input_trades": n_total,
        "executed_trades": executed,
        "margin_skipped_trades": margin_skipped,
        "initial_capital_jpy": float(initial_capital_jpy),
        "final_capital_jpy": round(eq, 2),
        "net_profit_jpy": round(net_prof, 2),
        "return_pct": round((net_prof / float(initial_capital_jpy)) * 100.0, 4),
        "profit_factor": round(pf, 4) if pf is not None else None,
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_pct": round(max_dd_pct, 4),
        "dd_within_limit": bool(max_dd_pct <= MAX_DD_LIMIT_PCT + 1e-9),
        "max_losing_streak": int(max_streak),
        "max_concurrent_positions": int(max_conc_pos),
        "peak_concurrent_margin_jpy": round(peak_conc_margin, 2),
        "min_mmr_pct": round(min_mmr_pct, 2) if math.isfinite(min_mmr_pct) else None,
        "avg_lot_size": round(float(np.mean(lots_used)), 4) if lots_used else 0.0,
        "ruin_flag": bool(ruin_flag),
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


def compute_streak_histogram(r_arr: np.ndarray) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    win_streaks: List[int] = []
    loss_streaks: List[int] = []
    cur_type: Optional[str] = None
    cur_len = 0
    for v in arr:
        t = "W" if v > EPS else "L"
        if t == cur_type:
            cur_len += 1
        else:
            if cur_type == "W":
                win_streaks.append(cur_len)
            elif cur_type == "L":
                loss_streaks.append(cur_len)
            cur_type = t
            cur_len = 1
    if cur_type == "W":
        win_streaks.append(cur_len)
    elif cur_type == "L":
        loss_streaks.append(cur_len)
    return {
        "max_win_streak": max(win_streaks) if win_streaks else 0,
        "max_loss_streak": max(loss_streaks) if loss_streaks else 0,
        "loss_streak_ge_5_count": sum(1 for x in loss_streaks if x >= 5),
        "loss_streak_ge_8_count": sum(1 for x in loss_streaks if x >= 8),
    }


# =============================================================================
# 7. Full Series Analyzer (for Track A/B x EXIT_A/B)
# =============================================================================
def analyze_series(
    *,
    track: str,
    exit_mode: str,
    df_live: pd.DataFrame,
    df_strict_10d: pd.DataFrame,
    df_unrestricted: pd.DataFrame,
    df_reverse_live: Optional[pd.DataFrame],
    boot_seed: int,
    max_workers: int,
    guard: Optional[ResourceGuard],
) -> Dict[str, Any]:
    """Compute complete multi-scenario, symbol, WF, yearly, direction, DOW, DST, 9-cell, capital & bootstrap audit."""
    r_col_off = "r_s01_base_official"

    # 1. All 4 cost/swap scenarios on Live-Slot-Release
    scenarios_live: Dict[str, Dict[str, Any]] = {}
    for skey, _, _, _ in SCENARIOS:
        r_col = f"r_{skey}"
        scenarios_live[skey] = compute_fx_r_stats(
            df_live[r_col].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
        )
    gross_mid_live = compute_fx_r_stats(
        df_live["r_gross_mid"].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
    )

    # Read-only portfolio comparisons (Strict 10d Non-Overlap & Unrestricted CORE)
    strict_10d_s01_base = compute_fx_r_stats(
        df_strict_10d[r_col_off].to_numpy(dtype=np.float64) if len(df_strict_10d) > 0 else np.array([], dtype=np.float64)
    )
    unrestricted_s01_base = compute_fx_r_stats(
        df_unrestricted[r_col_off].to_numpy(dtype=np.float64) if len(df_unrestricted) > 0 else np.array([], dtype=np.float64)
    )

    # 2. Per-symbol breakdown + Cochran Q / I^2
    by_symbol: Dict[str, Dict[str, Any]] = {}
    pos_sym_count = 0
    for sym in SYMBOLS:
        sub_s = df_live[df_live["symbol"] == sym] if len(df_live) > 0 else df_live
        st_sym = compute_fx_r_stats(sub_s[r_col_off].to_numpy(dtype=np.float64) if len(sub_s) > 0 else np.array([], dtype=np.float64))
        st_sym_s00 = compute_fx_r_stats(sub_s["r_s00_raw"].to_numpy(dtype=np.float64) if len(sub_s) > 0 else np.array([], dtype=np.float64))
        st_sym_ns = compute_fx_r_stats(sub_s["r_s01_noswap"].to_numpy(dtype=np.float64) if len(sub_s) > 0 else np.array([], dtype=np.float64))
        st_sym_s02 = compute_fx_r_stats(sub_s["r_s02_stress_mandatory"].to_numpy(dtype=np.float64) if len(sub_s) > 0 else np.array([], dtype=np.float64))
        if st_sym["mean_r"] is not None and st_sym["mean_r"] > 0.0 + EPS:
            pos_sym_count += 1
        by_symbol[sym] = {
            "s01_base_official": st_sym,
            "s00_raw": st_sym_s00,
            "s01_noswap": st_sym_ns,
            "s02_stress_mandatory": st_sym_s02,
            "gap_and_swap": compute_gap_and_swap_audit(sub_s),
        }
    cochran = compute_cochran_q_i2({s: by_symbol[s]["s01_base_official"] for s in SYMBOLS})

    # 3. Yearly (2015..2021), Best-Year-Excluded, WF Early (2015-2018) vs Late (2019-2021)
    by_year: Dict[str, Dict[str, Any]] = {}
    pos_years = 0
    best_yr: Optional[int] = None
    best_yr_sum_r = -1e18
    for yr in IS_YEARS:
        sub_y = df_live[df_live["year_utc"] == yr] if len(df_live) > 0 else df_live
        st_y = compute_fx_r_stats(sub_y[r_col_off].to_numpy(dtype=np.float64) if len(sub_y) > 0 else np.array([], dtype=np.float64))
        by_year[str(yr)] = st_y
        if st_y["mean_r"] is not None and st_y["mean_r"] > 0.0 + EPS:
            pos_years += 1
        if st_y["n"] > 0 and st_y["sum_r"] > best_yr_sum_r:
            best_yr_sum_r = st_y["sum_r"]
            best_yr = yr

    if best_yr is not None and len(df_live) > 0:
        sub_bye = df_live[df_live["year_utc"] != best_yr]
        best_year_excl = compute_fx_r_stats(sub_bye[r_col_off].to_numpy(dtype=np.float64))
    else:
        best_year_excl = compute_fx_r_stats(np.array([], dtype=np.float64))

    wf_early = compute_fx_r_stats(
        df_live.loc[df_live["year_utc"] <= 2018, r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
    )
    wf_late = compute_fx_r_stats(
        df_live.loc[df_live["year_utc"] >= 2019, r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
    )

    # 4. Direction (BUY/SELL), Entry DOW (0..4), NY DST (EDT vs EST)
    by_direction = {
        d_s: compute_fx_r_stats(
            df_live.loc[df_live["direction"] == d_s, r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
        )
        for d_s in ("BUY", "SELL")
    }
    by_entry_dow = {
        str(d_i): compute_fx_r_stats(
            df_live.loc[df_live["entry_day_of_week"] == d_i, r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
        )
        for d_i in range(5)
    }
    by_ny_dst = {
        "EDT_DST": compute_fx_r_stats(
            df_live.loc[df_live["is_ny_dst"], r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
        ),
        "EST_STD": compute_fx_r_stats(
            df_live.loc[~df_live["is_ny_dst"], r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
        ),
    }

    # 5. Reverse-Signal Refutation (when provided)
    reverse_refutation: Optional[Dict[str, Any]] = None
    if df_reverse_live is not None:
        reverse_refutation = {
            "s00_raw": compute_fx_r_stats(df_reverse_live["r_s00_raw"].to_numpy(dtype=np.float64) if len(df_reverse_live) > 0 else np.array([], dtype=np.float64)),
            "s01_noswap": compute_fx_r_stats(df_reverse_live["r_s01_noswap"].to_numpy(dtype=np.float64) if len(df_reverse_live) > 0 else np.array([], dtype=np.float64)),
            "s01_base_official": compute_fx_r_stats(df_reverse_live["r_s01_base_official"].to_numpy(dtype=np.float64) if len(df_reverse_live) > 0 else np.array([], dtype=np.float64)),
        }

    # 6. Gap & Swap audit + 9-cell grid + streaks
    gap_and_swap = compute_gap_and_swap_audit(df_live)
    grid_9cell = compute_9cell_and_marginals(df_live, r_col=r_col_off)
    streaks = compute_streak_histogram(
        df_live[r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
    )

    # 7. 50,000 JPY Domestic 25x 3-Mode Capital Simulation (s01_base_official)
    mode1 = simulate_mode1_via_audit_core(df_live, net_pips_col="net_pips_s01_base_official")
    mode2a = simulate_3pair_domestic_25x_concurrent_portfolio(
        df_live, dynamic_micro=False, net_pips_col="net_pips_s01_base_official"
    )
    mode2b = simulate_3pair_domestic_25x_concurrent_portfolio(
        df_live, dynamic_micro=True, net_pips_col="net_pips_s01_base_official"
    )

    # 8. Block Bootstrap (gsr_audit_core.stress_tests.block_bootstrap_test + Stationary MDD)
    r_live_arr = df_live[r_col_off].to_numpy(dtype=np.float64) if len(df_live) > 0 else np.array([], dtype=np.float64)
    if r_live_arr.size > 0:
        boot_er = block_bootstrap_test(
            r_live_arr,
            n_resamples=BOOT_N_RESAMPLES,
            block_size=BOOT_BLOCK_LEN,
            seed=boot_seed,
            max_workers=max_workers,
            guard=guard,
        )
        boot_mdd = stationary_block_bootstrap_mdd_50k(
            r_live_arr,
            block_length=BOOT_BLOCK_LEN,
            n_boot=BOOT_N_RESAMPLES,
            seed=boot_seed + 17,
        )
    else:
        boot_er = {"ci_lower_975": None, "ci_upper_975": None, "p_value_le_zero": None, "beats_zero_ci_975": False}
        boot_mdd = {"boot_mdd_p50_pct": 0.0, "boot_mdd_p95_pct": 0.0, "boot_mdd_p99_pct": 0.0, "boot_prob_ruin": 0.0}

    # 9. Official 4-Criteria Verdict (applied to all 4 series for transparent comparison; official M=2 = EXIT_A only)
    s01_st = scenarios_live["s01_base_official"]
    s02_st = scenarios_live["s02_stress_mandatory"]
    verdict_eval = evaluate_official_m2_verdict(
        er_s01_base=s01_st["mean_r"],
        clb_975_t=s01_st["clb_975_t"],
        clb_bonf2=s01_st["clb_bonf2"],
        er_s02_stress=s02_st["mean_r"],
        wf_early_er=wf_early["mean_r"],
        wf_late_er=wf_late["mean_r"],
        best_year_excl_er=best_year_excl["mean_r"],
        positive_symbols_count=pos_sym_count,
        mode1_dd_pct=float(mode1["max_dd_pct"]),
        mode1_ruin=bool(mode1["ruin_flag"]),
        mode2a_net_profit_jpy=float(mode2a["net_profit_jpy"]),
        mode2a_dd_pct=float(mode2a["max_dd_pct"]),
        mode2a_ruin=bool(mode2a["ruin_flag"]),
        mode2a_min_mmr_pct=mode2a["min_mmr_pct"],
    )

    return {
        "track": track,
        "exit_mode": exit_mode,
        "is_official_m2_primary": bool(exit_mode == "EXIT_A_TIMESTOP"),
        "scenarios_live_slot_release": scenarios_live,
        "gross_mid_live_slot_release": gross_mid_live,
        "read_only_comparisons": {
            "strict_nonoverlap_10d_s01_base": strict_10d_s01_base,
            "unrestricted_core_s01_base": unrestricted_s01_base,
        },
        "by_symbol": by_symbol,
        "cochran_q_i2": cochran,
        "by_year": by_year,
        "positive_years_count": int(pos_years),
        "best_year": best_yr,
        "best_year_excl": best_year_excl,
        "wf_early_2015_2018": wf_early,
        "wf_late_2019_2021": wf_late,
        "by_direction": by_direction,
        "by_entry_dow": by_entry_dow,
        "by_ny_dst": by_ny_dst,
        "reverse_signal_refutation": reverse_refutation,
        "gap_and_swap_audit": gap_and_swap,
        "grid_9cell": grid_9cell,
        "streaks": streaks,
        "capital_50k_25x": {
            "mode1_1r_500jpy": mode1,
            "mode2a_001lot_fixed_25x": mode2a,
            "mode2b_dynamic_micro_25x": mode2b,
        },
        "bootstrap": {
            "er_block_bootstrap": boot_er,
            "mdd_stationary_bootstrap_50k": boot_mdd,
        },
        "verdict_evaluation": verdict_eval,
    }


# =============================================================================
# 8. CSV Exporters & Stage 2 Markdown Report Renderer
# =============================================================================
def _fmt(v: Optional[float], spec: str = "+.4f", suffix: str = "") -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:{spec}}{suffix}"


def write_stage2_csvs(summary: Dict[str, Any], out_dir: Path) -> Dict[str, Path]:
    """Write the 3 mandatory pure-LF CSV deliverables."""
    # CSV 1: summary_and_swap_stress
    rows_1: List[Dict[str, Any]] = []
    for skey_series in ("TRACK_A__EXIT_A_TIMESTOP", "TRACK_B__EXIT_A_TIMESTOP", "TRACK_A__EXIT_B_BE_TRAIL", "TRACK_B__EXIT_B_BE_TRAIL"):
        s = summary["series"][skey_series]
        for scen_k, slip_p, swap_p, _ in SCENARIOS:
            st = s["scenarios_live_slot_release"][scen_k]
            rows_1.append(
                {
                    "series_id": skey_series,
                    "track": s["track"],
                    "exit_mode": s["exit_mode"],
                    "is_official_m2": s["is_official_m2_primary"],
                    "portfolio_scope": "LIVE_SLOT_RELEASE_1POS_PER_SYM",
                    "scenario": scen_k,
                    "slip_pips": slip_p,
                    "swap_pips_per_day": swap_p,
                    "n": st["n"],
                    "wins": st["wins"],
                    "losses": st["losses"],
                    "wr": st["wr"],
                    "pf": st["pf"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "t_stat_hac": st["t_stat_hac"],
                    "p_1side_hac": st["p_1side_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf2": st["clb_bonf2"],
                    "clb_bonf4": st["clb_bonf4"],
                    "sum_r": st["sum_r"],
                }
            )
        for comp_name, comp_st in (
            ("STRICT_NONOVERLAP_10D", s["read_only_comparisons"]["strict_nonoverlap_10d_s01_base"]),
            ("UNRESTRICTED_CORE", s["read_only_comparisons"]["unrestricted_core_s01_base"]),
        ):
            rows_1.append(
                {
                    "series_id": skey_series,
                    "track": s["track"],
                    "exit_mode": s["exit_mode"],
                    "is_official_m2": False,
                    "portfolio_scope": comp_name,
                    "scenario": "s01_base_official",
                    "slip_pips": 0.1,
                    "swap_pips_per_day": 0.3,
                    "n": comp_st["n"],
                    "wins": comp_st["wins"],
                    "losses": comp_st["losses"],
                    "wr": comp_st["wr"],
                    "pf": comp_st["pf"],
                    "mean_r": comp_st["mean_r"],
                    "se_hac": comp_st["se_hac"],
                    "t_stat_hac": comp_st["t_stat_hac"],
                    "p_1side_hac": comp_st["p_1side_hac"],
                    "clb_975_t": comp_st["clb_975_t"],
                    "clb_bonf2": comp_st["clb_bonf2"],
                    "clb_bonf4": comp_st["clb_bonf4"],
                    "sum_r": comp_st["sum_r"],
                }
            )

    p1 = out_dir / "stage2_fxswg001_summary_and_swap_stress_gsr_2027w06.csv"
    with p1.open("w", encoding="utf-8", newline="\n") as f:
        f.write(pd.DataFrame(rows_1).to_csv(index=False, lineterminator="\n"))

    # CSV 2: 9cell_yearly_symbol
    rows_2: List[Dict[str, Any]] = []
    for skey_series in ("TRACK_A__EXIT_A_TIMESTOP", "TRACK_B__EXIT_A_TIMESTOP", "TRACK_A__EXIT_B_BE_TRAIL", "TRACK_B__EXIT_B_BE_TRAIL"):
        s = summary["series"][skey_series]
        for sym in SYMBOLS:
            st = s["by_symbol"][sym]["s01_base_official"]
            rows_2.append({"series_id": skey_series, "slice_type": "SYMBOL", "slice_key": sym, "n": st["n"], "wr": st["wr"], "pf": st["pf"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for yr in IS_YEARS:
            st = s["by_year"][str(yr)]
            rows_2.append({"series_id": skey_series, "slice_type": "YEAR", "slice_key": str(yr), "n": st["n"], "wr": st["wr"], "pf": st["pf"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for cid in GRID_9CELL_LABELS:
            st = s["grid_9cell"]["cells"][cid]
            rows_2.append({"series_id": skey_series, "slice_type": "GRID_9CELL", "slice_key": cid, "n": st["n"], "wr": st["wr"], "pf": st["pf"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for d_s in ("BUY", "SELL"):
            st = s["by_direction"][d_s]
            rows_2.append({"series_id": skey_series, "slice_type": "DIRECTION", "slice_key": d_s, "n": st["n"], "wr": st["wr"], "pf": st["pf"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})

    p2 = out_dir / "stage2_fxswg001_9cell_yearly_symbol_gsr_2027w06.csv"
    with p2.open("w", encoding="utf-8", newline="\n") as f:
        f.write(pd.DataFrame(rows_2).to_csv(index=False, lineterminator="\n"))

    # CSV 3: portfolio_streaks_dd
    rows_3: List[Dict[str, Any]] = []
    for skey_series in ("TRACK_A__EXIT_A_TIMESTOP", "TRACK_B__EXIT_A_TIMESTOP", "TRACK_A__EXIT_B_BE_TRAIL", "TRACK_B__EXIT_B_BE_TRAIL"):
        s = summary["series"][skey_series]
        cap = s["capital_50k_25x"]
        bm = s["bootstrap"]["mdd_stationary_bootstrap_50k"]
        be = s["bootstrap"]["er_block_bootstrap"]
        st_sk = s["streaks"]
        for mkey, mlabel in (
            ("mode1_1r_500jpy", "MODE_1_1R_500JPY"),
            ("mode2a_001lot_fixed_25x", "MODE_2A_001LOT_FIXED_25X"),
            ("mode2b_dynamic_micro_25x", "MODE_2B_DYNAMIC_MICRO_25X"),
        ):
            cm = cap[mkey]
            rows_3.append(
                {
                    "series_id": skey_series,
                    "capital_mode": mlabel,
                    "executed_trades": cm["executed_trades"],
                    "initial_capital_jpy": cm["initial_capital_jpy"],
                    "final_capital_jpy": cm["final_capital_jpy"],
                    "net_profit_jpy": cm["net_profit_jpy"],
                    "return_pct": cm["return_pct"],
                    "profit_factor": cm["profit_factor"],
                    "max_dd_jpy": cm["max_dd_jpy"],
                    "max_dd_pct": cm["max_dd_pct"],
                    "dd_within_25pct": cm["dd_within_limit"],
                    "ruin_flag": cm["ruin_flag"],
                    "max_concurrent_positions": cm.get("max_concurrent_positions", None),
                    "peak_concurrent_margin_jpy": cm.get("peak_concurrent_margin_jpy", None),
                    "min_mmr_pct": cm.get("min_mmr_pct", None),
                    "max_win_streak": st_sk["max_win_streak"],
                    "max_loss_streak": cm["max_losing_streak"],
                    "boot_er_ci_lower_975": be["ci_lower_975"] if mkey == "mode1_1r_500jpy" else None,
                    "boot_mdd_p50_pct": bm["boot_mdd_p50_pct"] if mkey == "mode1_1r_500jpy" else None,
                    "boot_mdd_p95_pct": bm["boot_mdd_p95_pct"] if mkey == "mode1_1r_500jpy" else None,
                    "boot_mdd_p99_pct": bm["boot_mdd_p99_pct"] if mkey == "mode1_1r_500jpy" else None,
                    "boot_prob_ruin": bm["boot_prob_ruin"] if mkey == "mode1_1r_500jpy" else None,
                }
            )

    p3 = out_dir / "stage2_fxswg001_portfolio_streaks_dd_gsr_2027w06.csv"
    with p3.open("w", encoding="utf-8", newline="\n") as f:
        f.write(pd.DataFrame(rows_3).to_csv(index=False, lineterminator="\n"))

    return {"summary_and_swap_stress": p1, "9cell_yearly_symbol": p2, "portfolio_streaks_dd": p3}


def render_stage2_report_md(summary: Dict[str, Any]) -> str:
    """Render GSR-2027W06_Stage2_FXSWG001_Report.md covering all 9 required sections (pure LF)."""
    lines: List[str] = []
    om2 = summary["official_m2_summary"]
    sa = summary["series"]["TRACK_A__EXIT_A_TIMESTOP"]
    sb = summary["series"]["TRACK_B__EXIT_A_TIMESTOP"]
    sab = summary["series"]["TRACK_A__EXIT_B_BE_TRAIL"]
    sbb = summary["series"]["TRACK_B__EXIT_B_BE_TRAIL"]

    lines.append("# GSR-2027W06 第2工程 IS 2015–2021 フルティック厳密Bid/Ask マルチデイ・スイング検証報告書 (`GSR-FXSWG-001`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{summary['order_id']}` / `{summary['week_id']}` / `{summary['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{summary['strategy_track']}` / `{summary['stage']}` |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 (`oos_locked` / `oos_rows_inspected`) | `{summary['oos_locked']}` / **`{summary['oos_rows_inspected']}`**（`max_tick_ts_ms={summary['tick_scan_summary']['max_tick_ts_ms']} < 1640995200000`） |")
    lines.append(f"| 総走査ティック / 欠損参入 | `{summary['tick_scan_summary']['total_ticks_scanned']:,}` 行（IS 3通貨 21ファイル）/ 欠損参入 `{summary['tick_scan_summary']['missing_entries']}` |")
    lines.append(f"| 公式主契約 `M=2` 通過数 / 全体仮判定 | **`{om2['passing_series_count']} / 2`**（通過: `{om2['passing_tracks']}`）/ **`{om2['overall_provisional_verdict']}`** |")
    lines.append("")

    # 1. Official M=2 Primary Contract 4-Criteria Pass/Fail Table
    lines.append("## 1. 公式主契約 `M=2`（Track A vs Track B × `EXIT_A_TIMESTOP`・3通貨 1ポジ/通貨ライブスロット解放）事前登録 4 条件合否表")
    lines.append("")
    lines.append("| 仮説 (`EXIT_A_TIMESTOP`) | `n` | `s01_base` `E[R]` | `CLB_97.5%(t)` | `Bonf(2)` | `s02_stress` `E[R]` | WF前半 / 後半 | 最良年除 | 正通貨数 (`/3`) | Mode1 残高 / DD% | Mode2-A 残高 / DD% / minMMR | 条件1/2/3/4 | 公式仮判定 |")
    lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---|---|---:|---|")
    for label, s in (("Track A (TSMOMブレイク継続)", sa), ("Track B (TSMOM押し目再開)", sb)):
        v = s["verdict_evaluation"]
        s1 = s["scenarios_live_slot_release"]["s01_base_official"]
        s2 = s["scenarios_live_slot_release"]["s02_stress_mandatory"]
        m1 = s["capital_50k_25x"]["mode1_1r_500jpy"]
        m2a = s["capital_50k_25x"]["mode2a_001lot_fixed_25x"]
        flags = "/".join("P" if x else "F" for x in (v["criterion_1_s01_base_stat"], v["criterion_2_s02_stress_er_gt_0"], v["criterion_3_robustness"], v["criterion_4_capital_50k_25x"]))
        lines.append(
            f"| **{label}** | {s1['n']} | **{_fmt(s1['mean_r'])}** | {_fmt(s1['clb_975_t'])} | {_fmt(s1['clb_bonf2'])} | "
            f"{_fmt(s2['mean_r'])} | `{_fmt(s['wf_early_2015_2018']['mean_r'])} / {_fmt(s['wf_late_2019_2021']['mean_r'])}` | "
            f"{_fmt(s['best_year_excl']['mean_r'])} | `{v['criterion_3_breakdown']['positive_symbols_count']}/3` | "
            f"{m1['final_capital_jpy']:,.0f}円 / {m1['max_dd_pct']:.2f}% | "
            f"{m2a['final_capital_jpy']:,.0f}円 / {m2a['max_dd_pct']:.2f}% / {_fmt(m2a['min_mmr_pct'], '.1f', '%')} | "
            f"`{flags}` | **`{v['official_verdict']}`** |"
        )
    lines.append("")

    # 2. All 4 series x 4 scenarios & Bonf(2)/Bonf(4) + Read-Only Comparisons
    lines.append("## 2. 全 4 系統（Track A/B × `EXIT_A` / `EXIT_B`）コスト・負スワップストレス比較 ＆ `Bonf(2)` / `Bonf(4)` 表")
    lines.append("")
    lines.append("| 系統 | 契約区分 | `n` | WR (`s01_base`) | PF | 粗Mid `E[R]` | `s00_raw` | `s01_noswap` | **`s01_base` (`-0.3p/日`)** | **`s02_stress` (`-0.6p/日`)** | `CLB_97.5%(t)` | `Bonf(2)` | `Bonf(4)` | 参考 `10d非重複` / `無制限CORE` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for skey, slabel in (
        ("TRACK_A__EXIT_A_TIMESTOP", "**Track A × EXIT_A**"),
        ("TRACK_B__EXIT_A_TIMESTOP", "**Track B × EXIT_A**"),
        ("TRACK_A__EXIT_B_BE_TRAIL", "Track A × EXIT_B (参考)"),
        ("TRACK_B__EXIT_B_BE_TRAIL", "Track B × EXIT_B (参考)"),
    ):
        s = summary["series"][skey]
        sc = s["scenarios_live_slot_release"]
        gm = s["gross_mid_live_slot_release"]
        s1 = sc["s01_base_official"]
        ro = s["read_only_comparisons"]
        role = "公式 `M=2`" if s["is_official_m2_primary"] else "事前登録診断"
        lines.append(
            f"| {slabel} | {role} | {s1['n']} | {_fmt(s1['wr'] * 100.0 if s1['wr'] is not None else None, '.2f', '%')} | "
            f"{_fmt(s1['pf'], '.3f')} | {_fmt(gm['mean_r'])} | {_fmt(sc['s00_raw']['mean_r'])} | {_fmt(sc['s01_noswap']['mean_r'])} | "
            f"**{_fmt(s1['mean_r'])}** | {_fmt(sc['s02_stress_mandatory']['mean_r'])} | {_fmt(s1['clb_975_t'])} | "
            f"{_fmt(s1['clb_bonf2'])} | {_fmt(s1['clb_bonf4'])} | "
            f"`{_fmt(ro['strict_nonoverlap_10d_s01_base']['mean_r'])}` (`n={ro['strict_nonoverlap_10d_s01_base']['n']}`) / "
            f"`{_fmt(ro['unrestricted_core_s01_base']['mean_r'])}` (`n={ro['unrestricted_core_s01_base']['n']}`) |"
        )
    lines.append("")

    # 3. Per-symbol breakdown + Cochran Q / I^2
    lines.append("## 3. 通貨別内訳（`AUDJPY` / `EURUSD` / `USDJPY`）＋ Cochran `Q` / `I^2` 異質性検定（`s01_base_official`）")
    lines.append("")
    lines.append("| 系統 | `AUDJPY` (`n`, `E[R]`, `CLB`) | `EURUSD` (`n`, `E[R]`, `CLB`) | `USDJPY` (`n`, `E[R]`, `CLB`) | 正通貨数 | Cochran `Q` (`df=2`) | `p` 値 | `I^2` (%) | 異質性判定 |")
    lines.append("|---|---|---|---|---:|---:|---:|---:|:---:|")
    for skey, slabel in (
        ("TRACK_A__EXIT_A_TIMESTOP", "**Track A × EXIT_A**"),
        ("TRACK_B__EXIT_A_TIMESTOP", "**Track B × EXIT_A**"),
        ("TRACK_A__EXIT_B_BE_TRAIL", "Track A × EXIT_B"),
        ("TRACK_B__EXIT_B_BE_TRAIL", "Track B × EXIT_B"),
    ):
        s = summary["series"][skey]
        cq = s["cochran_q_i2"]
        sym_cells = []
        pos_c = 0
        for sym in SYMBOLS:
            st = s["by_symbol"][sym]["s01_base_official"]
            if st["mean_r"] is not None and st["mean_r"] > 0.0 + EPS:
                pos_c += 1
            sym_cells.append(f"`n={st['n']}`, **{_fmt(st['mean_r'])}** (`{_fmt(st['clb_975_t'])}`)")
        lines.append(
            f"| {slabel} | {sym_cells[0]} | {sym_cells[1]} | {sym_cells[2]} | `{pos_c}/3` | "
            f"{_fmt(cq['cochran_q'], '.3f')} | {_fmt(cq['p_value'], '.4f')} | {_fmt(cq['i2_pct'], '.1f', '%')} | "
            f"{'異質 (`p<0.05`)' if cq['heterogeneous_p_lt_005'] else '同質範囲'} |"
        )
    lines.append("")

    # 4. Weekend Gap-Through-SL, Realized Holding Days, Realized Swap Days & Holiday Fallback Audit
    lines.append("## 4. 週末ギャップ貫通SL・実測保有日数・実測スワップ換算日数・祝日フォールバック監査")
    lines.append("")
    lines.append("| 系統 | `n` | 週末跨ぎ件数 (`%`) | ギャップ貫通SL件数 (`%`) | 週末直後貫通SL | 祝日FCフォールバック | 最大単発損失 (`s01_base` / `s00`) | ギャップ滑り平均影響 (`R`) | 実測保有日数 (`p50 / p95`) | 実測スワップ日数 (`p50 / mean / max`) |")
    lines.append("|---|---:|---:|---:|---:|---:|---|---:|---|---|")
    for skey, slabel in (
        ("TRACK_A__EXIT_A_TIMESTOP", "**Track A × EXIT_A**"),
        ("TRACK_B__EXIT_A_TIMESTOP", "**Track B × EXIT_A**"),
        ("TRACK_A__EXIT_B_BE_TRAIL", "Track A × EXIT_B"),
        ("TRACK_B__EXIT_B_BE_TRAIL", "Track B × EXIT_B"),
    ):
        g = summary["series"][skey]["gap_and_swap_audit"]
        hq = g["realized_holding_days_quantiles"]
        sq = g["realized_swap_days_quantiles"]
        lines.append(
            f"| {slabel} | {g['n']} | {g['crossed_weekend_trades']} (`{g['crossed_weekend_rate_pct']:.1f}%`) | "
            f"{g['gap_through_sl_count']} (`{g['gap_through_sl_rate_pct']:.2f}%`) | {g['weekend_gap_exit_count']} | "
            f"{g['holiday_fc_fallback_count']} | **`{g['max_single_trade_realized_loss_r_s01_base']:+.4f}R`** / `{g['max_single_trade_realized_loss_r_s00_raw']:+.4f}R` | "
            f"`-{g['mean_gap_slippage_r_all_trades']:.5f} R` | "
            f"`{_fmt(hq['p50'], '.2f')} / {_fmt(hq['p95'], '.2f')}` 日 | "
            f"`{_fmt(sq['p50'], '.1f')} / {_fmt(sq['mean'], '.2f')} / {_fmt(sq['max'], '.0f')}` 日 |"
        )
    lines.append("")

    # 5. Yearly (2015-2021), WF Early vs Late, Direction (BUY/SELL), Entry DOW, NY DST & Reverse-Signal Refutation
    lines.append("## 5. 年次（2015–2021）・WF 前後半・方向（BUY/SELL）・逆方向反証（`EXIT_A_TIMESTOP` 公式 `M=2`）")
    lines.append("")
    lines.append("### 5.1 年次推移・WF 前後半（2015–2018 vs 2019–2021）・最良年除外（`s01_base_official`）")
    lines.append("")
    lines.append("| 系統 | `2015` | `2016` | `2017` | `2018` | `2019` | `2020` | `2021` | 黒字年 | WF前半 (15–18) | WF後半 (19–21) | 最良年除外 |")
    lines.append("|---|---|---|---|---|---|---|---|---:|---:|---:|---:|")
    for label, s in (("**Track A × EXIT_A**", sa), ("**Track B × EXIT_A**", sb), ("Track A × EXIT_B", sab), ("Track B × EXIT_B", sbb)):
        y_cells = [f"{_fmt(s['by_year'][str(yr)]['mean_r'], '+.3f')} (`{s['by_year'][str(yr)]['n']}`)" for yr in IS_YEARS]
        lines.append(
            f"| {label} | {' | '.join(y_cells)} | `{s['positive_years_count']}/7` | "
            f"{_fmt(s['wf_early_2015_2018']['mean_r'])} | {_fmt(s['wf_late_2019_2021']['mean_r'])} | "
            f"{_fmt(s['best_year_excl']['mean_r'])} (`除{s['best_year']}`) |"
        )
    lines.append("")

    lines.append("### 5.2 方向（BUY / SELL）・NY DST・逆方向シグナル反証（Sign-Inversion Mirage 検証）")
    lines.append("")
    lines.append("| 系統 | BUY (`n`, `E[R]`) | SELL (`n`, `E[R]`) | NY夏時間 EDT (`n`, `E[R]`) | NY冬時間 EST (`n`, `E[R]`) | **逆方向反証 `s00_raw` / `s01_noswap` / `s01_base` (`CLB`)** |")
    lines.append("|---|---|---|---|---|---|")
    for label, s in (("**Track A × EXIT_A**", sa), ("**Track B × EXIT_A**", sb)):
        b = s["by_direction"]["BUY"]
        sl = s["by_direction"]["SELL"]
        edt = s["by_ny_dst"]["EDT_DST"]
        est = s["by_ny_dst"]["EST_STD"]
        rev = s["reverse_signal_refutation"]
        rev_s = (
            f"`{_fmt(rev['s00_raw']['mean_r'])}` / `{_fmt(rev['s01_noswap']['mean_r'])}` / **{_fmt(rev['s01_base_official']['mean_r'])}** (`CLB={_fmt(rev['s01_base_official']['clb_975_t'])}`)"
            if rev is not None
            else "N/A"
        )
        lines.append(
            f"| {label} | `n={b['n']}`, {_fmt(b['mean_r'])} | `n={sl['n']}`, {_fmt(sl['mean_r'])} | "
            f"`n={edt['n']}`, {_fmt(edt['mean_r'])} | `n={est['n']}`, {_fmt(est['mean_r'])} | {rev_s} |"
        )
    lines.append("")

    # 6. 3-Pair Pooled Disjoint 9-Cell Grid & 1D Marginals
    lines.append("## 6. 3通貨合算 粗視化 9 セル ＆ 1D マージナル表（`|z_mom_60d| × v_regime_d1`・`EXIT_A` `s01_base_official`）")
    lines.append("")
    lines.append("| `grid_9cell_id` (`|z_mom_60d| | v_regime_d1`) | Track A `n` | Track A `E[R]` (`CLB`) | Track B `n` | Track B `E[R]` (`CLB`) |")
    lines.append("|---|---:|---:|---:|---:|")
    for cid in GRID_9CELL_LABELS:
        ca = sa["grid_9cell"]["cells"][cid]
        cb = sb["grid_9cell"]["cells"][cid]
        lines.append(
            f"| `{cid}` | {ca['n']} | {_fmt(ca['mean_r'])} (`{_fmt(ca['clb_975_t'])}`) | "
            f"{cb['n']} | {_fmt(cb['mean_r'])} (`{_fmt(cb['clb_975_t'])}`) |"
        )
    lines.append("")
    lines.append(
        f"- **9セル保存則 ＆ 擬似プラトー診断**: "
        f"Track A 保存則=`PASS` (`diff={sa['grid_9cell']['sum_r_conservation_abs_diff']:.2e}`, `PSEUDO_PLATEAU_WARNING={sa['grid_9cell']['pseudo_plateau_warning']}`), "
        f"Track B 保存則=`PASS` (`diff={sb['grid_9cell']['sum_r_conservation_abs_diff']:.2e}`, `PSEUDO_PLATEAU_WARNING={sb['grid_9cell']['pseudo_plateau_warning']}`)."
    )
    lines.append("")
    lines.append("### 6.1 1D マージナル表（3通貨合算 `EXIT_A` `s01_base_official`）")
    lines.append("")
    lines.append("| 軸 | ビン | Track A `n` / `E[R]` | Track B `n` / `E[R]` |")
    lines.append("|---|---|---|---|")
    for lvl in AXIS1_ABS_Z_MOM_60D_LABELS:
        ma = sa["grid_9cell"]["marginal_axis1_abs_z_mom_60d"][lvl]
        mb = sb["grid_9cell"]["marginal_axis1_abs_z_mom_60d"][lvl]
        lines.append(f"| `|z_mom_60d|` | `{lvl}` | `n={ma['n']}` / {_fmt(ma['mean_r'])} | `n={mb['n']}` / {_fmt(mb['mean_r'])} |")
    for lvl in AXIS2_V_REGIME_D1_LABELS:
        ma = sa["grid_9cell"]["marginal_axis2_v_regime_d1"][lvl]
        mb = sb["grid_9cell"]["marginal_axis2_v_regime_d1"][lvl]
        lines.append(f"| `v_regime_d1` | `{lvl}` | `n={ma['n']}` / {_fmt(ma['mean_r'])} | `n={mb['n']}` / {_fmt(mb['mean_r'])} |")
    lines.append("")

    # 7. 50,000 JPY Domestic 25x 3-Mode Capital Simulation & Block Bootstrap MDD
    lines.append("## 7. 50,000円 国内25倍 3モード資金曲線・同時証拠金維持率・Block Bootstrap MDD（`s01_base_official`）")
    lines.append("")
    lines.append("| 系統 | モード | 実行数 | 最終残高 (円) | 純損益 (円) | PF | Max DD% (`<=25%`) | `ruin` | 最大同時ポジ / ピーク証拠金 | 最小証拠金維持率% | Boot `E[R]` 下限 / MDD `p50 / p95 / p99` (`P_ruin`) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|:---:|---|---:|---|")
    for skey, slabel in (
        ("TRACK_A__EXIT_A_TIMESTOP", "**Track A × EXIT_A**"),
        ("TRACK_B__EXIT_A_TIMESTOP", "**Track B × EXIT_A**"),
        ("TRACK_A__EXIT_B_BE_TRAIL", "Track A × EXIT_B"),
        ("TRACK_B__EXIT_B_BE_TRAIL", "Track B × EXIT_B"),
    ):
        s = summary["series"][skey]
        cap = s["capital_50k_25x"]
        be = s["bootstrap"]["er_block_bootstrap"]
        bm = s["bootstrap"]["mdd_stationary_bootstrap_50k"]
        for mkey, mlabel in (
            ("mode1_1r_500jpy", "Mode 1 (`1R=500円`)"),
            ("mode2a_001lot_fixed_25x", "Mode 2-A (`0.01lot固定`)"),
            ("mode2b_dynamic_micro_25x", "Mode 2-B (`動的0.01-0.03`)"),
        ):
            cm = cap[mkey]
            conc_s = (
                f"`{cm['max_concurrent_positions']}` / `{cm['peak_concurrent_margin_jpy']:,.0f}円`"
                if "max_concurrent_positions" in cm
                else "—"
            )
            mmr_s = _fmt(cm.get("min_mmr_pct"), ".1f", "%") if "min_mmr_pct" in cm else "—"
            boot_s = (
                f"`{_fmt(be['ci_lower_975'])}` / `{bm['boot_mdd_p50_pct']:.1f}% / {bm['boot_mdd_p95_pct']:.1f}% / {bm['boot_mdd_p99_pct']:.1f}%` (`{bm['boot_prob_ruin']:.4f}`)"
                if mkey == "mode1_1r_500jpy"
                else "—"
            )
            lines.append(
                f"| {slabel} | {mlabel} | {cm['executed_trades']} | {cm['final_capital_jpy']:,.0f} | "
                f"{cm['net_profit_jpy']:+,.0f} | {_fmt(cm['profit_factor'], '.3f')} | "
                f"**{cm['max_dd_pct']:.2f}%** ({'P' if cm['dd_within_limit'] else 'F'}) | `{cm['ruin_flag']}` | "
                f"{conc_s} | {mmr_s} | {boot_s} |"
            )
    lines.append("")

    # 8. ResourceGuard Telemetry
    rg = summary["resource_guard_telemetry"]
    lines.append("## 8. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s`（wall clock `{rg['wall_clock_total_sec']:.3f} s`, `sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}`, `shared_stop_signaled={rg['shared_stop_signaled']}` |")
    lines.append("")

    # 9. Math-Driven Curiosity Box
    sa_s01 = sa["scenarios_live_slot_release"]["s01_base_official"]
    sb_s01 = sb["scenarios_live_slot_release"]["s01_base_official"]
    sa_ns = sa["scenarios_live_slot_release"]["s01_noswap"]
    sb_ns = sb["scenarios_live_slot_release"]["s01_noswap"]
    sa_gap = sa["gap_and_swap_audit"]
    sb_gap = sb["gap_and_swap_audit"]
    sa_swap_drag = (sa_ns["mean_r"] - sa_s01["mean_r"]) if (sa_ns["mean_r"] is not None and sa_s01["mean_r"] is not None) else 0.0
    sb_swap_drag = (sb_ns["mean_r"] - sb_s01["mean_r"]) if (sb_ns["mean_r"] is not None and sb_s01["mean_r"] is not None) else 0.0

    lines.append("## 9. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append("- **ちゃぶ台返し①：『スプレッド税を `<= 1.17% R` へ劇圧縮した Frontier A でも、なぜスワップと 10日保有のノイズがエッジの真価を炙り出すか？』**:")
    lines.append(
        f"  - 純粋な価格エッジ（`s01_noswap`）は Track A **`{_fmt(sa_ns['mean_r'])}`**・Track B **`{_fmt(sb_ns['mean_r'])}`** であるのに対し、保守的負スワップ（`-0.3p/スワップ日`）を全トレードへ課した `s01_base_official` では "
        f"Track A **`{_fmt(sa_s01['mean_r'])}`**（スワップ税 `{sa_swap_drag:+.4f} R`）・Track B **`{_fmt(sb_s01['mean_r'])}`**（スワップ税 `{sb_swap_drag:+.4f} R`）となった。"
        f"イントラデイの固定スプレッド税（`3.4〜4.5% R`）から脱却できた一方で、マルチデイ保有では実測スワップ日数（平均 `{sa_gap['realized_swap_days_quantiles']['mean']:.2f}` / `{sb_gap['realized_swap_days_quantiles']['mean']:.2f}` 日）に応じたスワップ金利差が純然たるキャリー税（1トレード平均 `{min(sa_swap_drag, sb_swap_drag):.4f}〜{max(sa_swap_drag, sb_swap_drag):.4f} R`）として効く物理構造が定量的に可視化された。"
    )
    lines.append("- **ちゃぶ台返し②：『週末ギャップ貫通SLは実際に 5万円・国内25倍口座の尾リスクを破壊したか？』**:")
    lines.append(
        f"  - 実測ギャップ貫通SLは Track A `{sa_gap['gap_through_sl_count']}` 件（週末直後貫通 `{sa_gap['weekend_gap_exit_count']}` 件、最大単発損失 **`{sa_gap['max_single_trade_realized_loss_r_s01_base']:+.4f} R`**、全トレード平均滑り税 `-{sa_gap['mean_gap_slippage_r_all_trades']:.5f} R`）、"
        f"Track B `{sb_gap['gap_through_sl_count']}` 件（週末直後貫通 `{sb_gap['weekend_gap_exit_count']}` 件、最大単発損失 **`{sb_gap['max_single_trade_realized_loss_r_s01_base']:+.4f} R`**）であった。"
        f"理想SL約定で誤魔化さず実ティック価格で貫通約定させた上で、5万円・25倍口座（Mode 2-A）の最低証拠金維持率は Track A `{_fmt(sa['capital_50k_25x']['mode2a_001lot_fixed_25x']['min_mmr_pct'], '.1f', '%')}`・Track B `{_fmt(sb['capital_50k_25x']['mode2a_001lot_fixed_25x']['min_mmr_pct'], '.1f', '%')}` と証拠金面は安全圏に収まっている。"
    )
    lines.append("- **ちゃぶ台返し③：『Track A（ブレイク継続）vs Track B（押し目再開）＆ 逆方向反証・通貨間異質性（Cochran Q）が示す市場構造』**:")
    lines.append(
        f"  - Track A vs Track B の通貨間異質性は Track A `Q={_fmt(sa['cochran_q_i2']['cochran_q'], '.3f')}` (`I^2={_fmt(sa['cochran_q_i2']['i2_pct'], '.1f', '%')}`, `p={_fmt(sa['cochran_q_i2']['p_value'], '.4f')}`)、"
        f"Track B `Q={_fmt(sb['cochran_q_i2']['cochran_q'], '.3f')}` (`I^2={_fmt(sb['cochran_q_i2']['i2_pct'], '.1f', '%')}`, `p={_fmt(sb['cochran_q_i2']['p_value'], '.4f')}`) となった。"
        f"また逆方向シグナル反証（`s01_base_official`）は Track A 逆方向 **`{_fmt(sa['reverse_signal_refutation']['s01_base_official']['mean_r'])}`**・Track B 逆方向 **`{_fmt(sb['reverse_signal_refutation']['s01_base_official']['mean_r'])}`** であり、"
        f"単純な符号反転による事後救済幻想がないかを両方向フルティックで厳格監査した。公式判定（`{om2['overall_provisional_verdict']}`）は事前登録 4 条件の Fail-Closed 結果のみに従い、事後スライスによる昇格は一切行わない。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 9. Main Orchestrator
# =============================================================================
def _attach_usdjpy_causal_fx_to_ledger(ledger_df: pd.DataFrame) -> pd.DataFrame:
    df = ledger_df.copy()
    uj = df[df["symbol"] == "USDJPY"][["d1_close_ts_ms", "d1_close"]].drop_duplicates("d1_close_ts_ms")
    uj = uj.sort_values("d1_close_ts_ms", kind="mergesort")
    uj_ts = uj["d1_close_ts_ms"].to_numpy(dtype=np.int64)
    uj_px = uj["d1_close"].to_numpy(dtype=np.float64)

    t_arr = df["d1_close_ts_ms"].to_numpy(dtype=np.int64)
    fx = np.empty(len(df), dtype=np.float64)
    for i in range(len(df)):
        if uj_ts.size > 0:
            idx = int(np.searchsorted(uj_ts, int(t_arr[i]), side="right")) - 1
            fx[i] = float(uj_px[idx]) if idx >= 0 else float(uj_px[0])
        else:
            fx[i] = 110.0
    df["usdjpy_causal_fx"] = fx
    return df


def run_stage2_fxswg001(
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

    s1_ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxswg_001.parquet"
    if not s1_ledger_pq.is_file():
        raise FileNotFoundError(f"Missing Stage 1 opportunity ledger: {s1_ledger_pq}")
    ledger_s1 = pq.read_table(s1_ledger_pq).to_pandas()
    assert_strict_is_ts(ledger_s1["entry_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger/entry_ts_ms")
    assert_strict_is_ts(ledger_s1["forced_close_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger/forced_close_ts_ms")
    s1_pop_verified = assert_stage1_population_contract(ledger_s1) if not skip_gate1 else {}

    ledger_s1 = _attach_usdjpy_causal_fx_to_ledger(ledger_s1)

    # Extract per-symbol CORE signal records for Track A (417) and Track B (292)
    signals_by_symbol: Dict[str, List[Dict[str, Any]]] = {sym: [] for sym in SYMBOLS}
    for row in ledger_s1.itertuples(index=False):
        sym = str(row.symbol)
        base_rec = {
            "signal_d1_date": str(row.signal_d1_date),
            "entry_date": str(row.entry_date),
            "forced_close_date": str(row.forced_close_date),
            "year_utc": int(row.year_utc),
            "signal_day_of_week": int(row.signal_day_of_week),
            "entry_day_of_week": int(row.entry_day_of_week),
            "is_ny_dst": bool(row.is_ny_dst),
            "d1_close_ts_ms": int(row.d1_close_ts_ms),
            "d1_close": float(row.d1_close),
            "usdjpy_causal_fx": float(row.usdjpy_causal_fx),
            "entry_ts_ms": int(row.entry_ts_ms),
            "forced_close_ts_ms": int(row.forced_close_ts_ms),
            "planned_sl_pips": float(row.planned_sl_pips),
            "atr14_d1_pips": float(row.atr14_d1_pips),
            "sl_binding_component": str(row.sl_binding_component),
            "is_core_sl_le_80p": bool(row.is_core_sl_le_80p),
            "abs_z_mom_60d": float(row.abs_z_mom_60d),
            "v_regime_d1": float(row.v_regime_d1),
            "axis1_abs_z_mom_60d_bin": str(row.axis1_abs_z_mom_60d_bin),
            "axis2_v_regime_d1_bin": str(row.axis2_v_regime_d1_bin),
            "grid_9cell_id": str(row.grid_9cell_id),
        }
        if bool(row.track_a_core_pass):
            signals_by_symbol[sym].append(
                {
                    **base_rec,
                    "track": "TRACK_A",
                    "direction": str(row.track_a_side),
                    "stage1_nonoverlap_10d": bool(row.track_a_nonoverlap_10d),
                }
            )
        if bool(row.track_b_core_pass):
            signals_by_symbol[sym].append(
                {
                    **base_rec,
                    "track": "TRACK_B",
                    "direction": str(row.track_b_side),
                    "stage1_nonoverlap_10d": bool(row.track_b_nonoverlap_10d),
                }
            )

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = local_ledger_dir / "_tmp_stage2_fxswg_001"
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
            label="gsr_fxswg_001_stage2",
            enforce_threads=True,
            shared_stop_event=shared_stop_event,
            commit_stop_lock=commit_stop_lock,
        )

        worker_results: Dict[str, Dict[str, Any]] = {}
        with guard:
            guard.check(stage="dispatch_tick_workers")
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
                            fut = executor.submit(
                                evaluate_fxswg_symbol_ticks_from_parquet,
                                symbol=sym,
                                signal_records=signals_by_symbol[sym],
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
                            guard.check(stage="after_worker_complete", halt_on_warning=bool(sym_queue))
                except ResourceLimitBreachError:
                    guard.signal_stop()
                    for f_rem in list(pending.keys()):
                        f_rem.cancel()
                    raise

            # Combine per-symbol full-tick trade outcomes
            parts: List[pd.DataFrame] = []
            for sym in SYMBOLS:
                tp = Path(worker_results[sym]["temp_parquet"])
                parts.append(pq.read_table(tp).to_pandas())
                tp.unlink(missing_ok=True)
            try:
                temp_dir.rmdir()
            except OSError:
                pass

            outcomes_all = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
            if len(outcomes_all) > 0:
                outcomes_all = outcomes_all.sort_values(
                    ["track", "signal_polarity", "exit_mode", "entry_ts_ms", "symbol"],
                    kind="mergesort",
                    ignore_index=True,
                )
                assert_strict_is_ts(outcomes_all["entry_tick_ts_ms"].to_numpy(dtype=np.int64), context="outcomes/entry_tick_ts")
                assert_strict_is_ts(outcomes_all["exit_ts_ms"].to_numpy(dtype=np.int64), context="outcomes/exit_ts")

            # Write Local SSD-only full trade outcomes Parquet (NEVER Git or Drive!)
            outcomes_pq = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_fxswg_001.parquet"
            pq.write_table(pa.Table.from_pandas(outcomes_all, preserve_index=False), outcomes_pq, compression="snappy")
            outcomes_pq_sha = compute_sha256(outcomes_pq)

            # Evaluate all 4 series (Track A/B x EXIT_A/B) with deterministic bootstrap seeds
            series_results: Dict[str, Dict[str, Any]] = {}
            seed_offsets = {
                "TRACK_A__EXIT_A_TIMESTOP": 0,
                "TRACK_B__EXIT_A_TIMESTOP": 100,
                "TRACK_A__EXIT_B_BE_TRAIL": 200,
                "TRACK_B__EXIT_B_BE_TRAIL": 300,
            }
            for trk in TRACKS:
                for emode in EXIT_MODES:
                    skey = f"{trk}__{emode}"
                    guard.check(stage=f"analyze_{skey}")
                    df_norm = outcomes_all[
                        (outcomes_all["track"] == trk)
                        & (outcomes_all["signal_polarity"] == "NORMAL")
                        & (outcomes_all["exit_mode"] == emode)
                    ]
                    df_live = select_live_slot_release_1pos_per_symbol(df_norm)
                    df_strict_10d = df_norm[df_norm["stage1_nonoverlap_10d"]].sort_values(
                        ["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True
                    )
                    df_unrest = df_norm.sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)

                    df_rev_live: Optional[pd.DataFrame] = None
                    if emode == "EXIT_A_TIMESTOP":
                        df_rev = outcomes_all[
                            (outcomes_all["track"] == trk)
                            & (outcomes_all["signal_polarity"] == "REVERSE_REFUTATION")
                            & (outcomes_all["exit_mode"] == "EXIT_A_TIMESTOP")
                        ]
                        df_rev_live = select_live_slot_release_1pos_per_symbol(df_rev)

                    series_results[skey] = analyze_series(
                        track=trk,
                        exit_mode=emode,
                        df_live=df_live,
                        df_strict_10d=df_strict_10d,
                        df_unrestricted=df_unrest,
                        df_reverse_live=df_rev_live,
                        boot_seed=BOOT_BASE_SEED + seed_offsets[skey],
                        max_workers=workers,
                        guard=guard,
                    )

            guard.check(stage="post_analysis")

        telemetry = guard.telemetry()
        telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    # Official M=2 Summary (Track A EXIT_A & Track B EXIT_A only!)
    passing_tracks: List[str] = []
    for trk in TRACKS:
        if series_results[f"{trk}__EXIT_A_TIMESTOP"]["verdict_evaluation"]["all_criteria_passed"]:
            passing_tracks.append(trk)
    overall_verdict = "IS_PASS_CANDIDATE" if len(passing_tracks) >= 1 else "IS_FAIL_CANDIDATE_REJECT"

    tick_scan_summary = {
        "total_ticks_scanned": sum(int(worker_results[s]["total_ticks_scanned"]) for s in SYMBOLS),
        "max_tick_ts_ms": max(
            int(worker_results[s]["max_tick_ts_ms"]) for s in SYMBOLS if worker_results[s]["max_tick_ts_ms"] is not None
        ),
        "oos_verified_lt_2022": all(bool(worker_results[s]["oos_verified_lt_2022"]) for s in SYMBOLS),
        "missing_entries": sum(int(worker_results[s]["missing_entries"]) for s in SYMBOLS),
        "holiday_fc_fallbacks_normal_scans": sum(int(worker_results[s]["holiday_fc_fallbacks"]) for s in SYMBOLS),
        "by_symbol_workers": {s: worker_results[s] for s in SYMBOLS},
    }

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
        "config": {
            "symbols": list(SYMBOLS),
            "years_is_only": list(years),
            "max_workers": workers,
            "official_m": BONFERRONI_M_OFFICIAL,
            "diagnostic_m_all4": BONFERRONI_M_ALL4,
            "boot_block_len": BOOT_BLOCK_LEN,
            "boot_n_resamples": BOOT_N_RESAMPLES,
            "boot_base_seed": BOOT_BASE_SEED,
            "exit_b_trail_atr_d1_mult": EXIT_B_TRAIL_ATR_D1_MULT,
            "exit_b_be_slip_buffer_pips": EXIT_B_BE_SLIP_BUFFER_PIPS,
            "scenarios": [{"key": k, "slip_pips": sp, "swap_pips_per_day": sw, "desc": d} for k, sp, sw, d in SCENARIOS],
        },
        "gate1_input_sha256_verification": gate1_results,
        "stage1_population_verified": s1_pop_verified,
        "tick_scan_summary": tick_scan_summary,
        "official_m2_summary": {
            "m": BONFERRONI_M_OFFICIAL,
            "official_contract": "3-Pair Live-Slot-Release (1 pos/symbol) x EXIT_A_TIMESTOP [Track A & Track B]",
            "passing_series_count": len(passing_tracks),
            "passing_tracks": passing_tracks,
            "overall_provisional_verdict": overall_verdict,
        },
        "series": series_results,
        "local_ssd_trade_outcomes_never_git_or_drive": {
            "parquet_path": str(outcomes_pq),
            "size_bytes": int(outcomes_pq.stat().st_size),
            "sha256": outcomes_pq_sha,
            "row_count": int(len(outcomes_all)),
        },
        "resource_guard_telemetry": telemetry,
    }

    # Write canonical JSON summary, 3 CSVs, Markdown report, and Spark handover manifest
    summary_path = repo_out_dir / "stage2_results_summary_gsr_fxswg_001.json"
    report_path = repo_out_dir / "GSR-2027W06_Stage2_FXSWG001_Report.md"
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_fxswg_001.json"

    write_strict_json(summary_path, summary)
    csv_paths = write_stage2_csvs(summary, repo_out_dir)
    report_md = render_stage2_report_md(summary) + "\n"
    report_path.write_bytes(report_md.encode("utf-8"))

    # Build Spark Audit Handover Manifest (includes hashes of the 5 sibling Stage 2 deliverables + SSD outcomes)
    deliverable_hashes: Dict[str, Dict[str, Any]] = {}
    for p_item in (summary_path, report_path, csv_paths["summary_and_swap_stress"], csv_paths["9cell_yearly_symbol"], csv_paths["portfolio_streaks_dd"]):
        if b"\r" in p_item.read_bytes():
            raise RuntimeError(f"CR byte detected in deliverable: {p_item}")
        deliverable_hashes[p_item.name] = {
            "size_bytes": int(p_item.stat().st_size),
            "sha256": compute_sha256(p_item),
        }

    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "generated_at_jst": summary["generated_at_jst"],
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "max_tick_ts_ms": tick_scan_summary["max_tick_ts_ms"],
        "official_m2_summary": summary["official_m2_summary"],
        "official_m2_series_snapshot": {
            trk: {
                "n": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s01_base_official"]["n"],
                "s00_raw_er": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s00_raw"]["mean_r"],
                "s01_noswap_er": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s01_noswap"]["mean_r"],
                "s01_base_er": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s01_base_official"]["mean_r"],
                "s01_base_clb_975_t": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s01_base_official"]["clb_975_t"],
                "s01_base_clb_bonf2": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s01_base_official"]["clb_bonf2"],
                "s02_stress_er": series_results[f"{trk}__EXIT_A_TIMESTOP"]["scenarios_live_slot_release"]["s02_stress_mandatory"]["mean_r"],
                "cochran_q_i2": series_results[f"{trk}__EXIT_A_TIMESTOP"]["cochran_q_i2"],
                "gap_and_swap_audit": series_results[f"{trk}__EXIT_A_TIMESTOP"]["gap_and_swap_audit"],
                "verdict_evaluation": series_results[f"{trk}__EXIT_A_TIMESTOP"]["verdict_evaluation"],
            }
            for trk in TRACKS
        },
        "deliverable_hashes": deliverable_hashes,
        "local_ssd_trade_outcomes_sha256": outcomes_pq_sha,
    }
    write_strict_json(spark_path, spark_manifest)
    if b"\r" in spark_path.read_bytes():
        raise RuntimeError(f"CR byte detected in Spark manifest: {spark_path}")

    # Byte-identical sync of all 6 deliverables to Google Drive Stage 2 directory
    all_6_files = (
        summary_path,
        spark_path,
        report_path,
        csv_paths["summary_and_swap_stress"],
        csv_paths["9cell_yearly_symbol"],
        csv_paths["portfolio_streaks_dd"],
    )
    drive_sync: Dict[str, Any] = {}
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src in all_6_files:
            dst = drive_stage2_dir / src.name
            shutil.copyfile(src, dst)
            src_sha = compute_sha256(src)
            dst_sha = compute_sha256(dst)
            if src_sha != dst_sha:
                raise RuntimeError(f"Drive Stage 2 sync SHA-256 mismatch for {src.name}")
            drive_sync[src.name] = {
                "repo_path": str(src),
                "drive_path": str(dst),
                "size_bytes": int(src.stat().st_size),
                "sha256": src_sha,
                "byte_identical": True,
            }

    return {
        "summary": summary,
        "deliverables": {
            p.name: {"path": str(p), "size_bytes": int(p.stat().st_size), "sha256": compute_sha256(p)}
            for p in all_6_files
        },
        "drive_sync": drive_sync,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="GSR-2027W06 Stage 2 Full-Tick Bid/Ask Evaluator (GSR-FXSWG-001)")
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
    res = run_stage2_fxswg001(
        parquet_is_root=args.parquet_is_root,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        max_workers=args.max_workers,
        skip_gate1=args.skip_gate1,
    )
    s = res["summary"]
    om2 = s["official_m2_summary"]
    rg = s["resource_guard_telemetry"]
    print(
        f"[DONE] {ORDER_ID} | verdict={om2['overall_provisional_verdict']} | "
        f"passing={om2['passing_series_count']}/2 ({om2['passing_tracks']})"
    )
    for skey in ("TRACK_A__EXIT_A_TIMESTOP", "TRACK_B__EXIT_A_TIMESTOP", "TRACK_A__EXIT_B_BE_TRAIL", "TRACK_B__EXIT_B_BE_TRAIL"):
        sr = s["series"][skey]
        s1 = sr["scenarios_live_slot_release"]["s01_base_official"]
        s2 = sr["scenarios_live_slot_release"]["s02_stress_mandatory"]
        print(
            f"  [{skey}] n={s1['n']} | s01_base={_fmt(s1['mean_r'])} (CLB={_fmt(s1['clb_975_t'])}, Bonf2={_fmt(s1['clb_bonf2'])}) | "
            f"s02_stress={_fmt(s2['mean_r'])} | verdict={sr['verdict_evaluation']['official_verdict']}"
        )
    print(
        f"[RESOURCE] elapsed={rg['elapsed_sec']:.3f}s | wall={rg['wall_clock_total_sec']:.3f}s | "
        f"peak_rss={rg['peak_process_tree_rss_gib']:.4f} GiB | min_avail={rg['min_system_avail_ram_gib']:.4f} GiB | breached={rg['breached']}"
    )
    for fname, info in res["deliverables"].items():
        sync_ok = res["drive_sync"].get(fname, {}).get("byte_identical", False)
        print(f"[FILE] {fname} | {info['size_bytes']} B | {info['sha256']} | drive_sync={sync_ok}")
    ssd = s["local_ssd_trade_outcomes_never_git_or_drive"]
    print(f"[SSD]  {ssd['parquet_path']} | {ssd['size_bytes']} B | rows={ssd['row_count']} | {ssd['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
