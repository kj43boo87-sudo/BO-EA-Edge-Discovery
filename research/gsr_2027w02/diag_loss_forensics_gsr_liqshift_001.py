#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w02/diag_loss_forensics_gsr_liqshift_001.py

GSR-2027W02 Diagnostic Loss Forensics & Countermeasure Screening (IS 2015-2021 ONLY).
Order: GSR-2027W02-DIAG-LOSS-FORENSICS-001

GOVERNANCE BOUNDARY (DIAGNOSTIC ONLY — NO POST-HOC ADOPTION):
- This script performs post-mortem loss decomposition on GSR-LIQSHIFT-001 (already REJECTED in Stage 2)
  strictly as a pre-design input for next-generation hypotheses (e.g., Case 2 GSR-OFLOW-001).
- Its metrics MUST NEVER be used to retroactively rescue/adopt GSR-LIQSHIFT-001 or unlock OOS.

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL ISOLATION (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS Parquet files (2015-01-01 .. 2021-12-31 UTC) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Executes gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000
     on EVERY loaded M1/Tick Parquet table and ledger timestamp array.
2. STRICT ZERO-LOOKAHEAD ON CAUSAL COUNTERMEASURE FEATURES:
   - All Module 2 (60s intra-bar tick microstructure), Module 3 (H1 trend collision), and Module 4
     (normal spread) features are computed strictly from M1 <= t and ticks with ts_ms < t_ms + 60,000.
   - Future path prices (Open[t+1..t+6], High/Low[t+1..t+5]) are used EXCLUSIVELY for Module 1
     post-mortem loss taxonomy / time-decay labels and NEVER enter any countermeasure rule C1..C6.
3. FROZEN CORE & RESOURCE COEXISTENCE:
   - Imports gsr_audit_core v1.0 directly without modifying any frozen asset.
   - Runs with ResourceGuard (warning=22.0 GiB, hard=24.0 GiB, avail floor=10.0 GiB),
     max_workers <= 4, internal single-thread pinning, float64 precision, pure LF outputs.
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
import math
import multiprocessing
import platform
import shutil
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import scipy

import gsr_audit_core
from gsr_audit_core.contracts import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    IS_START_MS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    PAYOFF,
    PIP_SIZES,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import (
    compute_sha256,
    dumps_strict_json,
    verify_sha256,
    write_strict_json,
)
from gsr_audit_core.resource_guard import (
    ResourceGuard,
    ResourceLimitBreachError,
    SharedStopRequestedError,
    enforce_single_thread_env,
)
from gsr_audit_core.stats_engine import (
    classify_bo_outcomes,
    compute_bo_stats,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W02-DIAG-LOSS-FORENSICS-001"
WEEK_ID = "GSR-2027W02"
CANDIDATE_ID = "GSR-LIQSHIFT-001_LOSS_FORENSICS"
STRATEGY_TRACK = "BO_STANDARD"
STAGE_NAME = "DIAGNOSTIC_LOSS_FORENSICS_AND_COUNTERMEASURE_SCREENING"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
MS_PER_MIN = 60_000
MS_FIRST45S = 45_000
H1_MAX_SPAN_MS = 90 * MS_PER_MIN
IS_YEARS = tuple(range(2015, 2022))

DEFAULT_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS: Tuple[str, ...] = ("AUDJPY",)

NORMAL_SPREAD_CAPS_PIPS: Dict[str, float] = {
    "AUDJPY": 0.80,
    "EURUSD": 0.40,
    "USDJPY": 0.40,
}

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_PATH = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet"
)
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w02"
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
        "name": "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
        "path": str(DEFAULT_LOCAL_LEDGER_PATH),
        "sha256": "eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_2027w02.json",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "stage1_to_stage2_handover_manifest_gsr_2027w02.json"),
        "sha256": "273b9e4dd3bd3135f4a46fd5abb5f691fc3fa123ec67cf341a1809d7988e7924",
    },
)

EXPECTED_POPULATION_CONT6M: Dict[str, int] = {
    "TOTAL": 117_188,
    "AUDJPY": 38_133,
    "EURUSD": 36_460,
    "USDJPY": 42_595,
}

OUTCOME_CLASSES: Tuple[str, ...] = (
    "WIN_P01",
    "TYPE_A_PREMATURE_RUNOVER",
    "TYPE_B_LATE_REVERSION_MISS",
    "TYPE_C_WEAK_BOUNCE_FADE",
    "TYPE_D_FRICTION_ONLY_LOSS",
)

LOSS_TYPES: Tuple[str, ...] = (
    "TYPE_A_PREMATURE_RUNOVER",
    "TYPE_B_LATE_REVERSION_MISS",
    "TYPE_C_WEAK_BOUNCE_FADE",
    "TYPE_D_FRICTION_ONLY_LOSS",
)

COUNTERMEASURE_SPECS: Tuple[Tuple[str, str, str], ...] = (
    ("BASELINE_ALL", "BASELINE", "All continuity_pass_6m==True signals (no filter)"),
    ("C1_NORMAL_SPREAD", "SINGLE", "spread_now_pips <= normal_spread_cap (AUDJPY 0.80 / EURUSD 0.40 / USDJPY 0.40)"),
    ("C2_TICK_DECEL", "SINGLE", "tick_decel_last15s_ratio < 0.85"),
    ("C3_MICRO_REV_CONFIRMED", "SINGLE", "last15s_reversal_micro_pips > 0.0"),
    ("C4_NO_H1_TREND_COLLISION", "SINGLE", "h1_align_z < 1.0"),
    ("C5_DEEP_SWEEP_ONLY", "SINGLE", "abs_sweep_atr_ratio >= 2.35"),
    ("C6_QUOTE_ASYM_EXHAUST", "SINGLE", "quote_asym_last15s < 0.0"),
    ("P1_C1_AND_C2", "PAIR", "C1_NORMAL_SPREAD & C2_TICK_DECEL"),
    ("P2_C1_AND_C3", "PAIR", "C1_NORMAL_SPREAD & C3_MICRO_REV_CONFIRMED"),
    ("P3_C1_AND_C4", "PAIR", "C1_NORMAL_SPREAD & C4_NO_H1_TREND_COLLISION"),
    ("P4_C2_AND_C3", "PAIR", "C2_TICK_DECEL & C3_MICRO_REV_CONFIRMED"),
    ("P5_C3_AND_C4", "PAIR", "C3_MICRO_REV_CONFIRMED & C4_NO_H1_TREND_COLLISION"),
    ("P6_C1_AND_C2_AND_C3", "TRIPLE_REF", "C1_NORMAL_SPREAD & C2_TICK_DECEL & C3_MICRO_REV_CONFIRMED"),
)


# =============================================================================
# 2. Gate 1 & OOS Guards
# =============================================================================
def verify_gate1_inputs(
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
) -> List[Dict[str, Any]]:
    """Fail-Closed Gate 1 SHA-256 verification via gsr_audit_core.integrity.verify_sha256."""
    results: List[Dict[str, Any]] = []
    for entry in required_files:
        res = verify_sha256(entry["path"], entry["sha256"], raise_on_mismatch=True)
        res["name"] = entry["name"]
        res["size_bytes"] = Path(entry["path"]).stat().st_size
        results.append(res)
    return results


def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    """Enforce OOS physical boundary strictly via gsr_audit_core.contracts.assert_is_only."""
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


# =============================================================================
# 3. Module 2 & 3 Pure Causal Feature Engines (Zero Lookahead)
# =============================================================================
def compute_causal_60s_microstructure_from_ticks(
    target_bar_ts_ms: np.ndarray,
    target_sweep_signs: np.ndarray,
    tick_ts_ms: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    *,
    pip_size: float,
    context: str = "ticks_60s",
) -> pd.DataFrame:
    """
    Strictly causal 60-second intra-bar microstructure computation for target decision bars t.

    For each bar_t_ms in target_bar_ts_ms, uses ONLY ticks with:
      bar_t_ms <= tick_ts_ms < bar_t_ms + 60_000 (strictly < entry_ts_ms!).
    Splits [0, 45_000) vs [45_000, 60_000) in exact int64 milliseconds and float64 prices.
    """
    t_bars = np.asarray(target_bar_ts_ms, dtype=np.int64)
    t_signs = np.asarray(target_sweep_signs, dtype=np.int8)
    ts = np.asarray(tick_ts_ms, dtype=np.int64)
    bid = np.asarray(tick_bid, dtype=np.float64)
    ask = np.asarray(tick_ask, dtype=np.float64)

    assert_strict_is_ts(t_bars, context=f"{context}/target_bars")
    assert_strict_is_ts(ts, context=f"{context}/ticks")

    n_targets = int(t_bars.size)
    if n_targets == 0:
        return pd.DataFrame(
            {
                "bar_t_ms": np.array([], dtype=np.int64),
                "ticks_first45s": np.array([], dtype=np.int64),
                "ticks_last15s": np.array([], dtype=np.int64),
                "tick_decel_last15s_ratio": np.array([], dtype=np.float64),
                "last15s_reversal_micro_pips": np.array([], dtype=np.float64),
                "quote_asym_last15s": np.array([], dtype=np.float64),
                "spread_last15s_vs_first45s": np.array([], dtype=np.float64),
            }
        )

    # Sort targets by bar_t_ms for O(N log M) lookup
    if not bool(np.all(t_bars[:-1] < t_bars[1:])):
        t_ord = np.argsort(t_bars, kind="mergesort")
        t_bars_s = t_bars[t_ord]
        t_signs_s = t_signs[t_ord]
    else:
        t_ord = None
        t_bars_s = t_bars
        t_signs_s = t_signs

    out_f45 = np.zeros(n_targets, dtype=np.int64)
    out_l15 = np.zeros(n_targets, dtype=np.int64)
    out_decel = np.full(n_targets, np.nan, dtype=np.float64)
    out_rev = np.full(n_targets, np.nan, dtype=np.float64)
    out_qasym = np.full(n_targets, np.nan, dtype=np.float64)
    out_sp_ratio = np.full(n_targets, np.nan, dtype=np.float64)

    if ts.size > 0:
        if not bool(np.all(ts[:-1] <= ts[1:])):
            tk_ord = np.argsort(ts, kind="mergesort")
            ts = ts[tk_ord]
            bid = bid[tk_ord]
            ask = ask[tk_ord]

        tick_bar_ts = (ts // MS_PER_MIN) * MS_PER_MIN
        pos = np.searchsorted(t_bars_s, tick_bar_ts)
        matched_mask = (pos < n_targets) & (t_bars_s[np.minimum(pos, n_targets - 1)] == tick_bar_ts)

        if bool(np.any(matched_mask)):
            m_pos = pos[matched_mask]
            m_ts = ts[matched_mask]
            m_bid = bid[matched_mask]
            m_ask = ask[matched_mask]
            m_bar = tick_bar_ts[matched_mask]
            m_off = m_ts - m_bar
            # Strict causality check: every matched tick MUST lie in [0, 60_000)
            if int(np.min(m_off)) < 0 or int(np.max(m_off)) >= MS_PER_MIN:
                raise RuntimeError(f"[{context}] Intra-bar offset out of [0, 60000) range.")

            m_mid = 0.5 * (m_bid + m_ask)
            m_spread_pips = (m_ask - m_bid) / float(pip_size)

            # Group contiguous matched ticks by target index m_pos (already non-decreasing since ts is sorted)
            chg = np.flatnonzero(np.diff(m_pos) != 0) + 1
            starts = np.concatenate((np.array([0], dtype=np.int64), chg))
            ends = np.concatenate((chg, np.array([m_pos.size], dtype=np.int64)))

            inv_pip = 1.0 / float(pip_size)
            for s_i, e_i in zip(starts.tolist(), ends.tolist()):
                idx_t = int(m_pos[s_i])
                sign_t = int(t_signs_s[idx_t])

                off_g = m_off[s_i:e_i]
                bid_g = m_bid[s_i:e_i]
                ask_g = m_ask[s_i:e_i]
                mid_g = m_mid[s_i:e_i]
                sp_g = m_spread_pips[s_i:e_i]

                # Split index where offset_ms >= 45_000 (off_g is sorted ascending!)
                split_k = int(np.searchsorted(off_g, MS_FIRST45S, side="left"))
                n_f45 = split_k
                n_l15 = (e_i - s_i) - split_k

                out_f45[idx_t] = n_f45
                out_l15[idx_t] = n_l15

                rate_f45 = n_f45 / 45.0
                rate_l15 = n_l15 / 15.0
                out_decel[idx_t] = rate_l15 / max(rate_f45, 1e-9)

                # last15s_reversal_micro_pips:
                # mid_at_45s_boundary = last tick with offset < 45_000 (NaN if n_f45 == 0)
                if n_f45 > 0:
                    mid_45 = float(mid_g[split_k - 1])
                    mid_end = float(mid_g[-1])
                    out_rev[idx_t] = (-sign_t) * (mid_end - mid_45) * inv_pip

                # quote_asym_last15s: consecutive ticks strictly inside [45_000, 60_000)
                if n_l15 >= 2:
                    d_ask = np.diff(ask_g[split_k:])
                    d_bid = np.diff(bid_g[split_k:])
                    n_ask_up = int(np.sum(d_ask > 0.0))
                    n_bid_dn = int(np.sum(d_bid < 0.0))
                    denom = n_ask_up + n_bid_dn
                    if denom == 0:
                        out_qasym[idx_t] = 0.0
                    elif sign_t > 0:
                        # Upward sweep (+1 -> SELL): sweep=Δask>0, reversal=Δbid<0
                        out_qasym[idx_t] = float(n_ask_up - n_bid_dn) / float(denom)
                    else:
                        # Downward sweep (-1 -> BUY): sweep=Δbid<0, reversal=Δask>0
                        out_qasym[idx_t] = float(n_bid_dn - n_ask_up) / float(denom)

                # spread_last15s_vs_first45s
                if n_f45 > 0 and n_l15 > 0:
                    med_f45 = float(np.median(sp_g[:split_k]))
                    med_l15 = float(np.median(sp_g[split_k:]))
                    if med_f45 > 0.0:
                        out_sp_ratio[idx_t] = med_l15 / med_f45

    df_out = pd.DataFrame(
        {
            "bar_t_ms": t_bars_s,
            "ticks_first45s": out_f45,
            "ticks_last15s": out_l15,
            "tick_decel_last15s_ratio": out_decel,
            "last15s_reversal_micro_pips": out_rev,
            "quote_asym_last15s": out_qasym,
            "spread_last15s_vs_first45s": out_sp_ratio,
        }
    )
    if t_ord is not None:
        inv_ord = np.argsort(t_ord)
        df_out = df_out.iloc[inv_ord].reset_index(drop=True)
    return df_out


def compute_causal_h1_collision_features(
    m1_df: pd.DataFrame,
    bar_t_ms: np.ndarray,
    sweep_signs: np.ndarray,
    atr14_m1_pips: np.ndarray,
    *,
    pip_size: float,
    context: str = "h1_causal",
) -> Tuple[np.ndarray, np.ndarray]:
    """
    Strictly causal Module 3 H1 higher-TF trend collision features using ONLY M1 bars <= bar_t_ms:
      h1_move_pips = (Close[t] - Open[t-59]) / pip_size (when ts[t] - ts[t-59] <= 90 min, else NaN)
      h1_align_z   = sweep_sign * h1_move_pips / (atr14_m1_pips * sqrt(60.0))
    """
    m1_ts = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    m1_op = m1_df["open"].to_numpy(dtype=np.float64, copy=False)
    m1_cl = m1_df["close"].to_numpy(dtype=np.float64, copy=False)
    assert_strict_is_ts(m1_ts, context=f"{context}/m1_ts")

    t_arr = np.asarray(bar_t_ms, dtype=np.int64)
    signs = np.asarray(sweep_signs, dtype=np.float64)
    atr14 = np.asarray(atr14_m1_pips, dtype=np.float64)
    assert_strict_is_ts(t_arr, context=f"{context}/bar_t_ms")

    idx_t = np.searchsorted(m1_ts, t_arr)
    ok_t = (idx_t < m1_ts.size) & (m1_ts[np.minimum(idx_t, m1_ts.size - 1)] == t_arr)
    if not bool(np.all(ok_t)):
        raise RuntimeError(f"[{context}] Some bar_t_ms not found in IS M1 Parquet.")

    n = int(t_arr.size)
    h1_move = np.full(n, np.nan, dtype=np.float64)
    h1_z = np.full(n, np.nan, dtype=np.float64)

    has_59 = idx_t >= 59
    idx_59 = np.maximum(idx_t - 59, 0)
    span_ok = has_59 & ((m1_ts[idx_t] - m1_ts[idx_59]) <= H1_MAX_SPAN_MS)

    if bool(np.any(span_ok)):
        valid_i = np.flatnonzero(span_ok)
        mv = (m1_cl[idx_t[valid_i]] - m1_op[idx_59[valid_i]]) / float(pip_size)
        h1_move[valid_i] = mv
        denom = atr14[valid_i] * math.sqrt(60.0)
        z_ok = np.isfinite(denom) & (denom > 0.0)
        h1_z[valid_i[z_ok]] = (signs[valid_i[z_ok]] * mv[z_ok]) / denom[z_ok]

    return h1_move, h1_z


# =============================================================================
# 4. Module 1 Post-Mortem Taxonomy & Time-Decay Engine (Label Side Only)
# =============================================================================
def classify_loss_taxonomy_p01(
    raw_pips_5m: np.ndarray,
    max_mid_open_pips_1to4m: np.ndarray,
    *,
    eps: float = EPS,
) -> np.ndarray:
    """
    Partition all trades into 5 mutually exclusive, collectively exhaustive classes at +0.1p:
      1. WIN_P01                    : raw_pips_5m - 0.1 > EPS
      2. TYPE_D_FRICTION_ONLY_LOSS  : (raw_pips_5m > EPS) & ~(raw_pips_5m - 0.1 > EPS)
      3. TYPE_A_PREMATURE_RUNOVER   : (raw_pips_5m <= EPS) & (max_mid_1to4m <= 0.1)
      4. TYPE_C_WEAK_BOUNCE_FADE    : (raw_pips_5m <= EPS) & (0.1 < max_mid_1to4m < 0.5)
      5. TYPE_B_LATE_REVERSION_MISS : (raw_pips_5m <= EPS) & (max_mid_1to4m >= 0.5)
    """
    raw = np.asarray(raw_pips_5m, dtype=np.float64)
    mid_max = np.asarray(max_mid_open_pips_1to4m, dtype=np.float64)
    if raw.size != mid_max.size:
        raise ValueError("raw_pips_5m and max_mid_open_pips_1to4m must have identical length.")

    win_p00, _, _ = classify_bo_outcomes(raw, eps=eps)
    win_p01, _, _ = classify_bo_outcomes(raw - 0.1, eps=eps)

    # Note: if raw <= eps, raw - 0.1 < -eps so win_p01 is strictly False.
    out = np.full(raw.size, "", dtype=object)

    mask_win = win_p01
    mask_type_d = win_p00 & (~win_p01)
    mask_lose_p00 = ~win_p00

    # Treat NaN max_mid (if all 4 intermediate bars t+2..t+5 missing) as never winning -> TYPE_A
    mid_finite = np.where(np.isfinite(mid_max), mid_max, -1e18)
    mask_type_a = mask_lose_p00 & (mid_finite <= 0.1)
    mask_type_c = mask_lose_p00 & (mid_finite > 0.1) & (mid_finite < 0.5)
    mask_type_b = mask_lose_p00 & (mid_finite >= 0.5)

    out[mask_win] = "WIN_P01"
    out[mask_type_d] = "TYPE_D_FRICTION_ONLY_LOSS"
    out[mask_type_a] = "TYPE_A_PREMATURE_RUNOVER"
    out[mask_type_c] = "TYPE_C_WEAK_BOUNCE_FADE"
    out[mask_type_b] = "TYPE_B_LATE_REVERSION_MISS"

    # Strict exclusivity & conservation verification
    c_win = int(np.sum(mask_win))
    c_a = int(np.sum(mask_type_a))
    c_b = int(np.sum(mask_type_b))
    c_c = int(np.sum(mask_type_c))
    c_d = int(np.sum(mask_type_d))
    if (c_win + c_a + c_b + c_c + c_d != int(raw.size)) or bool(np.any(out == "")):
        raise RuntimeError(
            f"Loss taxonomy conservation failed: win={c_win}, A={c_a}, B={c_b}, C={c_c}, D={c_d}, N={raw.size}"
        )
    return out


def compute_countermeasure_dilemma_metrics(
    win_p01_base: np.ndarray,
    keep_mask: np.ndarray,
) -> Dict[str, Any]:
    """
    Exact dilemma audit for any loss-avoidance countermeasure mask:
      - Loss_Eliminated_% = (L_base - L_rem) / L_base * 100
      - Win_Collateral_%  = (W_base - W_rem) / W_base * 100
      - Efficiency_Ratio  = Loss_Eliminated_% / Win_Collateral_% (> 1.0 => net win-rate improvement)
    """
    w = np.asarray(win_p01_base, dtype=bool)
    k = np.asarray(keep_mask, dtype=bool)
    if w.size != k.size:
        raise ValueError("win_p01_base and keep_mask must have equal length.")

    n_base = int(w.size)
    w_base = int(np.sum(w))
    l_base = n_base - w_base

    n_rem = int(np.sum(k))
    w_rem = int(np.sum(w & k))
    l_rem = n_rem - w_rem

    l_elim = l_base - l_rem
    w_collat = w_base - w_rem

    loss_elim_pct = (l_elim / l_base) * 100.0 if l_base > 0 else 0.0
    win_collat_pct = (w_collat / w_base) * 100.0 if w_base > 0 else 0.0
    eff_ratio = (loss_elim_pct / win_collat_pct) if win_collat_pct > 0.0 else None

    return {
        "n_base": n_base,
        "w_base": w_base,
        "l_base": l_base,
        "n_rem": n_rem,
        "n_elim": n_base - n_rem,
        "retention_pct": (n_rem / n_base) * 100.0 if n_base > 0 else 0.0,
        "w_rem": w_rem,
        "l_rem": l_rem,
        "losses_eliminated": l_elim,
        "wins_collateral": w_collat,
        "loss_elim_pct": loss_elim_pct,
        "win_collateral_pct": win_collat_pct,
        "loss_elim_efficiency_ratio": eff_ratio,
    }


def _compute_mfe_mae_quantiles(mfe: np.ndarray, mae: np.ndarray) -> Dict[str, Optional[float]]:
    n = int(mfe.size)
    if n == 0:
        return {
            "mfe_p25": None, "mfe_p50": None, "mfe_p75": None, "mfe_p90": None,
            "mae_p25": None, "mae_p50": None, "mae_p75": None, "mae_p90": None,
        }
    q_mfe = np.percentile(mfe, [25.0, 50.0, 75.0, 90.0])
    q_mae = np.percentile(mae, [25.0, 50.0, 75.0, 90.0])
    return {
        "mfe_p25": round(float(q_mfe[0]), 4),
        "mfe_p50": round(float(q_mfe[1]), 4),
        "mfe_p75": round(float(q_mfe[2]), 4),
        "mfe_p90": round(float(q_mfe[3]), 4),
        "mae_p25": round(float(q_mae[0]), 4),
        "mae_p50": round(float(q_mae[1]), 4),
        "mae_p75": round(float(q_mae[2]), 4),
        "mae_p90": round(float(q_mae[3]), 4),
    }


def _compute_time_decay_rows(
    symbol: str,
    subset_label: str,
    signed_open_k: Dict[int, np.ndarray],
    n_total: int,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for k in range(1, 6):
        arr_all = signed_open_k[k]
        valid_mask = np.isfinite(arr_all)
        arr = arr_all[valid_mask]
        n_pres = int(arr.size)
        n_miss = n_total - n_pres
        st00 = compute_bo_stats(arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
        st01 = compute_bo_stats(arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
        rows.append(
            {
                "symbol": symbol,
                "record_type": f"TIME_DECAY_{subset_label}",
                "group_key": f"k={k}m",
                "n": n_pres,
                "n_missing_bar": n_miss,
                "share_pct": round((n_pres / n_total) * 100.0, 4) if n_total > 0 else 0.0,
                "wr_p00": st00["win_rate"],
                "wr_p01": st01["win_rate"],
                "ev_p01": st01["ev"],
                "clb_p01": st01["clb_975_ev_t"],
                "mean_signed_pips": float(np.mean(arr, dtype=np.float64)) if n_pres > 0 else None,
                "median_signed_pips": float(np.median(arr)) if n_pres > 0 else None,
                "mfe_p25": None, "mfe_p50": None, "mfe_p75": None, "mfe_p90": None,
                "mae_p25": None, "mae_p50": None, "mae_p75": None, "mae_p90": None,
            }
        )
    return rows


# =============================================================================
# 5. Per-Symbol Forensic Worker (IS M1 + Year-by-Year IS Ticks -> Modules 1..5)
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def run_symbol_loss_forensics(
    *,
    symbol: str,
    parquet_is_root: str,
    ledger_parquet_path: str,
    evidence_dir: str,
    years: Sequence[int] = IS_YEARS,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
) -> Dict[str, Any]:
    """Execute Modules 1-5 independently for one symbol with strict OOS & ResourceGuard controls."""
    enforce_single_thread_env(override=True)
    t0 = time.perf_counter()

    pq_root = Path(parquet_is_root)
    pip_size = PIP_SIZES[symbol]
    normal_cap = NORMAL_SPREAD_CAPS_PIPS[symbol]

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=Path(evidence_dir),
        label=f"diag_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _chk(stage: str) -> None:
        if shared_stop_event is not None and shared_stop_event.is_set():
            raise SharedStopRequestedError(f"[diag/{symbol}] Shared stop set at {stage}")
        local_guard.check(stage=stage)

    _chk("start")

    # 1. Load ledger strictly filtered to symbol & continuity_pass_6m == True
    ledger_cols = [
        "symbol", "bar_t_ms", "entry_ts_ms", "expiry_ts_ms", "year_utc",
        "direction", "continuity_pass_6m", "spread_now_pips",
        "sweep_pips_15m", "atr14_m1_pips", "abs_sweep_atr_ratio",
    ]
    tbl_led = pq.read_table(ledger_parquet_path, columns=ledger_cols)
    df = tbl_led.to_pandas()
    del tbl_led
    df = df.loc[(df["symbol"] == symbol) & (df["continuity_pass_6m"].astype(bool))].copy()
    df = df.sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)

    n_sym = int(len(df))
    for col in ("bar_t_ms", "entry_ts_ms", "expiry_ts_ms"):
        assert_strict_is_ts(df[col].to_numpy(dtype=np.int64), context=f"ledger/{symbol}/{col}")

    bar_t_ms = df["bar_t_ms"].to_numpy(dtype=np.int64)
    entry_ts_ms = df["entry_ts_ms"].to_numpy(dtype=np.int64)
    expiry_ts_ms = df["expiry_ts_ms"].to_numpy(dtype=np.int64)
    year_utc = df["year_utc"].to_numpy(dtype=np.int32)
    direction = df["direction"].astype(str).to_numpy()
    dir_sign = np.where(direction == "BUY", 1.0, -1.0).astype(np.float64)
    sweep_pips = df["sweep_pips_15m"].to_numpy(dtype=np.float64)
    sweep_sign = np.where(sweep_pips > 0.0, 1, -1).astype(np.int8)
    atr14_pips = df["atr14_m1_pips"].to_numpy(dtype=np.float64)
    abs_sweep_atr = df["abs_sweep_atr_ratio"].to_numpy(dtype=np.float64)
    spread_now = df["spread_now_pips"].to_numpy(dtype=np.float64)

    # 2. Load IS M1 Parquets (2015..2021) with OHLC
    m1_frames: List[pd.DataFrame] = []
    m1_max_ts = -1
    m1_total_rows = 0
    for yr in years:
        _chk(f"load_m1_{yr}")
        p = pq_root / "raw_m1" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS M1 Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "open", "high", "low", "close"])
        ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        assert_strict_is_ts(ts_np, context=f"raw_m1/{symbol}/{yr}.parquet")
        if ts_np.size > 0:
            m1_max_ts = max(m1_max_ts, int(np.max(ts_np)))
        m1_total_rows += int(ts_np.size)
        m1_frames.append(tbl.to_pandas())
        del tbl

    m1_df = pd.concat(m1_frames, ignore_index=True)
    del m1_frames
    m1_df["timestamp_ms"] = m1_df["timestamp_ms"].astype(np.int64)
    for c in ("open", "high", "low", "close"):
        m1_df[c] = m1_df[c].astype(np.float64)
    if not m1_df["timestamp_ms"].is_monotonic_increasing:
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    m1_ts = m1_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    m1_op = m1_df["open"].to_numpy(dtype=np.float64, copy=False)
    m1_hi = m1_df["high"].to_numpy(dtype=np.float64, copy=False)
    m1_lo = m1_df["low"].to_numpy(dtype=np.float64, copy=False)

    # 3. Module 3: Strictly Causal H1 Trend Collision (M1 <= t)
    _chk("module3_h1")
    h1_move_pips, h1_align_z = compute_causal_h1_collision_features(
        m1_df,
        bar_t_ms,
        sweep_sign,
        atr14_pips,
        pip_size=pip_size,
        context=f"h1/{symbol}",
    )

    # 4. Module 1 Label Side: Join Open[t+1..t+6] and High/Low[t+1..t+5]
    _chk("module1_joins")

    def _lookup_m1_col(target_ts: np.ndarray, col_arr: np.ndarray) -> np.ndarray:
        idx = np.searchsorted(m1_ts, target_ts)
        ok = (idx < m1_ts.size) & (m1_ts[np.minimum(idx, m1_ts.size - 1)] == target_ts)
        res = np.full(target_ts.size, np.nan, dtype=np.float64)
        res[ok] = col_arr[idx[ok]]
        return res

    entry_open = _lookup_m1_col(entry_ts_ms, m1_op)
    if not bool(np.all(np.isfinite(entry_open))):
        raise RuntimeError(f"[{symbol}] Missing Open[t+1] on continuity_pass_6m==True rows.")

    signed_open_k: Dict[int, np.ndarray] = {}
    for k in range(1, 6):
        op_k = _lookup_m1_col(entry_ts_ms + k * MS_PER_MIN, m1_op)
        signed_open_k[k] = (dir_sign * (op_k - entry_open)) / float(pip_size)

    raw_pips_5m = signed_open_k[5]
    if not bool(np.all(np.isfinite(raw_pips_5m))):
        raise RuntimeError(f"[{symbol}] Missing Open[t+6] on continuity_pass_6m==True rows.")

    net_pips_hs = (raw_pips_5m - 0.5 * spread_now).astype(np.float64)

    # Intermediate 1..4m max signed open pips
    mid_stack = np.vstack([signed_open_k[1], signed_open_k[2], signed_open_k[3], signed_open_k[4]])
    any_mid_missing = int(np.sum(np.any(~np.isfinite(mid_stack), axis=0)))
    all_mid_missing = np.all(~np.isfinite(mid_stack), axis=0)
    with np.errstate(all="ignore"):
        max_mid_open_pips = np.where(all_mid_missing, np.nan, np.nanmax(mid_stack, axis=0))

    # 5-minute High/Low MFE & MAE from bars [t+1 .. t+5]
    hi_stack = np.vstack([_lookup_m1_col(entry_ts_ms + j * MS_PER_MIN, m1_hi) for j in range(0, 5)])
    lo_stack = np.vstack([_lookup_m1_col(entry_ts_ms + j * MS_PER_MIN, m1_lo) for j in range(0, 5)])
    max_hi_5m = np.nanmax(hi_stack, axis=0)
    min_lo_5m = np.nanmin(lo_stack, axis=0)

    mfe_5m_pips = np.where(
        dir_sign > 0.0,
        (max_hi_5m - entry_open) / float(pip_size),
        (entry_open - min_lo_5m) / float(pip_size),
    ).astype(np.float64)
    mae_5m_pips = np.where(
        dir_sign > 0.0,
        (entry_open - min_lo_5m) / float(pip_size),
        (max_hi_5m - entry_open) / float(pip_size),
    ).astype(np.float64)

    del m1_df, mid_stack, hi_stack, lo_stack
    gc.collect()

    # Exclusive 5-way classification at +0.1p (WIN_P01 + TYPE_A/B/C/D)
    outcome_class = classify_loss_taxonomy_p01(raw_pips_5m, max_mid_open_pips, eps=EPS)
    win_p01_mask = outcome_class == "WIN_P01"

    # 5. Module 2: Year-by-Year Streaming IS Tick Parquets -> Strictly Causal 60s Microstructure
    micro_frames: List[pd.DataFrame] = []
    total_ticks_scanned = 0
    ticks_max_ts = -1

    # Partition target bar_t_ms by calendar year of bar_t_ms (to match tick file year)
    bar_years = pd.to_datetime(bar_t_ms, unit="ms", utc=True).year.to_numpy(dtype=np.int32)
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

        yr_mask = bar_years == yr
        if bool(np.any(yr_mask)):
            micro_yr = compute_causal_60s_microstructure_from_ticks(
                bar_t_ms[yr_mask],
                sweep_sign[yr_mask],
                t_ts,
                t_bid,
                t_ask,
                pip_size=pip_size,
                context=f"ticks/{symbol}/{yr}",
            )
            micro_frames.append(micro_yr)

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    micro_all = pd.concat(micro_frames, ignore_index=True)
    del micro_frames
    # Align strictly back onto bar_t_ms order via exact merge
    micro_aligned = pd.DataFrame({"bar_t_ms": bar_t_ms}).merge(micro_all, on="bar_t_ms", how="left", sort=False)
    if int(len(micro_aligned)) != n_sym:
        raise RuntimeError(f"[{symbol}] Microstructure join row count mismatch: {len(micro_aligned)} != {n_sym}")

    ticks_f45 = micro_aligned["ticks_first45s"].to_numpy(dtype=np.int64)
    ticks_l15 = micro_aligned["ticks_last15s"].to_numpy(dtype=np.int64)
    tick_decel = micro_aligned["tick_decel_last15s_ratio"].to_numpy(dtype=np.float64)
    last15s_rev = micro_aligned["last15s_reversal_micro_pips"].to_numpy(dtype=np.float64)
    quote_asym = micro_aligned["quote_asym_last15s"].to_numpy(dtype=np.float64)
    spread_l15_vs_f45 = micro_aligned["spread_last15s_vs_first45s"].to_numpy(dtype=np.float64)
    del micro_all, micro_aligned
    gc.collect()

    # 6. Assemble Module 1 Taxonomy & Time-Decay CSV rows & JSON summaries
    _chk("assemble_module1_4")
    taxonomy_rows: List[Dict[str, Any]] = []
    taxonomy_summary: Dict[str, Any] = {}
    class_counts: Dict[str, int] = {}

    for cls in OUTCOME_CLASSES:
        m = outcome_class == cls
        cnt = int(np.sum(m))
        class_counts[cls] = cnt
        q_mm = _compute_mfe_mae_quantiles(mfe_5m_pips[m], mae_5m_pips[m])
        rec = {
            "symbol": symbol,
            "record_type": "TAXONOMY_P01",
            "group_key": cls,
            "n": cnt,
            "n_missing_bar": 0,
            "share_pct": round((cnt / n_sym) * 100.0, 4) if n_sym > 0 else 0.0,
            "wr_p00": float(np.mean(raw_pips_5m[m] > EPS)) if cnt > 0 else None,
            "wr_p01": 1.0 if (cls == "WIN_P01" and cnt > 0) else (0.0 if cnt > 0 else None),
            "ev_p01": 0.85 if (cls == "WIN_P01" and cnt > 0) else (-1.0 if cnt > 0 else None),
            "clb_p01": None,
            "mean_signed_pips": round(float(np.mean(raw_pips_5m[m], dtype=np.float64)), 4) if cnt > 0 else None,
            "median_signed_pips": round(float(np.median(raw_pips_5m[m])), 4) if cnt > 0 else None,
            **q_mm,
        }
        taxonomy_rows.append(rec)
        taxonomy_summary[cls] = rec

    assert sum(class_counts.values()) == n_sym

    # Time-decay ALL
    td_all_rows = _compute_time_decay_rows(symbol, "ALL", signed_open_k, n_sym)
    taxonomy_rows.extend(td_all_rows)

    # Module 4: Normal-Spread Physical Ceiling
    mask_c1 = np.isfinite(spread_now) & (spread_now <= normal_cap)
    n_c1 = int(np.sum(mask_c1))
    signed_open_k_c1 = {k: signed_open_k[k][mask_c1] for k in range(1, 6)}
    td_norm_rows = _compute_time_decay_rows(symbol, "NORMAL_SPREAD", signed_open_k_c1, n_c1)
    taxonomy_rows.extend(td_norm_rows)

    st_c1_p00 = compute_bo_stats(raw_pips_5m[mask_c1], friction_pips=0.0, payoff=PAYOFF, eps=EPS)
    st_c1_p01 = compute_bo_stats(raw_pips_5m[mask_c1], friction_pips=0.1, payoff=PAYOFF, eps=EPS)
    st_c1_p02 = compute_bo_stats(raw_pips_5m[mask_c1], friction_pips=0.2, payoff=PAYOFF, eps=EPS)
    st_c1_hs = compute_bo_stats(net_pips_hs[mask_c1], friction_pips=0.0, payoff=PAYOFF, eps=EPS)

    normal_spread_summary = {
        "normal_spread_cap_pips": normal_cap,
        "n_normal_spread": n_c1,
        "share_pct": round((n_c1 / n_sym) * 100.0, 4) if n_sym > 0 else 0.0,
        "mean_raw_pips": round(float(np.mean(raw_pips_5m[mask_c1], dtype=np.float64)), 4) if n_c1 > 0 else None,
        "median_raw_pips": round(float(np.median(raw_pips_5m[mask_c1])), 4) if n_c1 > 0 else None,
        "p00": {"wr": st_c1_p00["win_rate"], "ev": st_c1_p00["ev"], "clb_t": st_c1_p00["clb_975_ev_t"]},
        "p01": {"wr": st_c1_p01["win_rate"], "ev": st_c1_p01["ev"], "clb_t": st_c1_p01["clb_975_ev_t"]},
        "p02": {"wr": st_c1_p02["win_rate"], "ev": st_c1_p02["ev"], "clb_t": st_c1_p02["clb_975_ev_t"]},
        "real_half_spread": {"wr": st_c1_hs["win_rate"], "ev": st_c1_hs["ev"], "clb_t": st_c1_hs["clb_975_ev_t"]},
        "time_decay_normal_spread": td_norm_rows,
    }

    # Feature diagnostics: WIN vs LOSE medians for Module 2 & 3 causal features
    def _feat_profile(arr: np.ndarray) -> Dict[str, Optional[float]]:
        fin = np.isfinite(arr)
        fin_w = fin & win_p01_mask
        fin_l = fin & (~win_p01_mask)
        return {
            "finite_count": int(np.sum(fin)),
            "missing_count": int(np.sum(~fin)),
            "all_p50": round(float(np.median(arr[fin])), 4) if bool(np.any(fin)) else None,
            "win_p50": round(float(np.median(arr[fin_w])), 4) if bool(np.any(fin_w)) else None,
            "lose_p50": round(float(np.median(arr[fin_l])), 4) if bool(np.any(fin_l)) else None,
            "win_mean": round(float(np.mean(arr[fin_w], dtype=np.float64)), 4) if bool(np.any(fin_w)) else None,
            "lose_mean": round(float(np.mean(arr[fin_l], dtype=np.float64)), 4) if bool(np.any(fin_l)) else None,
        }

    causal_feature_diagnostics = {
        "ticks_first45s": _feat_profile(ticks_f45.astype(np.float64)),
        "ticks_last15s": _feat_profile(ticks_l15.astype(np.float64)),
        "tick_decel_last15s_ratio": _feat_profile(tick_decel),
        "last15s_reversal_micro_pips": _feat_profile(last15s_rev),
        "quote_asym_last15s": _feat_profile(quote_asym),
        "spread_last15s_vs_first45s": _feat_profile(spread_l15_vs_f45),
        "h1_move_pips": _feat_profile(h1_move_pips),
        "h1_align_z": _feat_profile(h1_align_z),
    }

    # 7. Module 5: Countermeasure Screening Matrix (BASELINE + C1..C6 + P1..P6)
    _chk("module5_countermeasures")
    mask_c2 = np.isfinite(tick_decel) & (tick_decel < 0.85)
    mask_c3 = np.isfinite(last15s_rev) & (last15s_rev > 0.0)
    mask_c4 = np.isfinite(h1_align_z) & (h1_align_z < 1.0)
    mask_c5 = np.isfinite(abs_sweep_atr) & (abs_sweep_atr >= 2.35)
    mask_c6 = np.isfinite(quote_asym) & (quote_asym < 0.0)

    rule_masks: Dict[str, np.ndarray] = {
        "BASELINE_ALL": np.ones(n_sym, dtype=bool),
        "C1_NORMAL_SPREAD": mask_c1,
        "C2_TICK_DECEL": mask_c2,
        "C3_MICRO_REV_CONFIRMED": mask_c3,
        "C4_NO_H1_TREND_COLLISION": mask_c4,
        "C5_DEEP_SWEEP_ONLY": mask_c5,
        "C6_QUOTE_ASYM_EXHAUST": mask_c6,
        "P1_C1_AND_C2": mask_c1 & mask_c2,
        "P2_C1_AND_C3": mask_c1 & mask_c3,
        "P3_C1_AND_C4": mask_c1 & mask_c4,
        "P4_C2_AND_C3": mask_c2 & mask_c3,
        "P5_C3_AND_C4": mask_c3 & mask_c4,
        "P6_C1_AND_C2_AND_C3": mask_c1 & mask_c2 & mask_c3,
    }

    early_mask = year_utc <= 2018
    late_mask = year_utc >= 2019

    cm_rows: List[Dict[str, Any]] = []
    for rule_id, rule_group, rule_desc in COUNTERMEASURE_SPECS:
        k_mask = rule_masks[rule_id]
        dil = compute_countermeasure_dilemma_metrics(win_p01_mask, k_mask)

        r_sub = raw_pips_5m[k_mask]
        hs_sub = net_pips_hs[k_mask]

        s00 = compute_bo_stats(r_sub, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
        s01 = compute_bo_stats(r_sub, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
        s02 = compute_bo_stats(r_sub, friction_pips=0.2, payoff=PAYOFF, eps=EPS)
        shs = compute_bo_stats(hs_sub, friction_pips=0.0, payoff=PAYOFF, eps=EPS)

        s01_early = compute_bo_stats(raw_pips_5m[k_mask & early_mask], friction_pips=0.1, payoff=PAYOFF, eps=EPS)
        s01_late = compute_bo_stats(raw_pips_5m[k_mask & late_mask], friction_pips=0.1, payoff=PAYOFF, eps=EPS)

        # Per-loss-type elimination rates
        type_elim: Dict[str, Optional[float]] = {}
        for lt in LOSS_TYPES:
            lt_base = class_counts[lt]
            if lt_base > 0:
                lt_rem = int(np.sum((outcome_class == lt) & k_mask))
                type_elim[lt] = round(((lt_base - lt_rem) / lt_base) * 100.0, 4)
            else:
                type_elim[lt] = None

        cm_rows.append(
            {
                "symbol": symbol,
                "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
                "rule_id": rule_id,
                "rule_group": rule_group,
                "rule_desc": rule_desc,
                "n_base": dil["n_base"],
                "n_rem": dil["n_rem"],
                "retention_pct": round(dil["retention_pct"], 4),
                "losses_eliminated": dil["losses_eliminated"],
                "wins_collateral": dil["wins_collateral"],
                "loss_elim_pct": round(dil["loss_elim_pct"], 4),
                "win_collateral_pct": round(dil["win_collateral_pct"], 4),
                "loss_elim_efficiency_ratio": (
                    round(dil["loss_elim_efficiency_ratio"], 4)
                    if dil["loss_elim_efficiency_ratio"] is not None
                    else None
                ),
                "type_a_elim_pct": type_elim["TYPE_A_PREMATURE_RUNOVER"],
                "type_b_elim_pct": type_elim["TYPE_B_LATE_REVERSION_MISS"],
                "type_c_elim_pct": type_elim["TYPE_C_WEAK_BOUNCE_FADE"],
                "type_d_elim_pct": type_elim["TYPE_D_FRICTION_ONLY_LOSS"],
                "wr_p00": s00["win_rate"],
                "ev_p00": s00["ev"],
                "clb_p00": s00["clb_975_ev_t"],
                "wr_p01": s01["win_rate"],
                "ev_p01": s01["ev"],
                "hac_se_p01": s01["se_hac_ev"],
                "clb_p01": s01["clb_975_ev_t"],
                "clb_pass_p01": bool(s01["beats_be_clb975_t"]),
                "wr_p02": s02["win_rate"],
                "ev_p02": s02["ev"],
                "clb_p02": s02["clb_975_ev_t"],
                "wr_hs": shs["win_rate"],
                "ev_hs": shs["ev"],
                "clb_hs": shs["clb_975_ev_t"],
                "wf_early_n": s01_early["n"],
                "wf_early_wr_p01": s01_early["win_rate"],
                "wf_early_ev_p01": s01_early["ev"],
                "wf_early_clb_p01": s01_early["clb_975_ev_t"],
                "wf_late_n": s01_late["n"],
                "wf_late_wr_p01": s01_late["win_rate"],
                "wf_late_ev_p01": s01_late["ev"],
                "wf_late_clb_p01": s01_late["clb_975_ev_t"],
            }
        )

    elapsed = round(time.perf_counter() - t0, 4)
    return {
        "symbol": symbol,
        "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
        "n_evaluated": n_sym,
        "m1_total_rows_loaded": m1_total_rows,
        "total_ticks_scanned": total_ticks_scanned,
        "m1_max_ts_ms": m1_max_ts,
        "ticks_max_ts_ms": ticks_max_ts,
        "oos_verified_lt_2022": bool(m1_max_ts < OOS_START_MS and ticks_max_ts < OOS_START_MS),
        "any_intermediate_1to4m_bar_missing_count": any_mid_missing,
        "taxonomy_conservation_verified": True,
        "taxonomy_counts": class_counts,
        "taxonomy_summary": taxonomy_summary,
        "time_decay_all": td_all_rows,
        "normal_spread_ceiling": normal_spread_summary,
        "causal_feature_diagnostics": causal_feature_diagnostics,
        "taxonomy_and_timedecay_rows": taxonomy_rows,
        "countermeasure_rows": cm_rows,
        "worker_elapsed_sec": elapsed,
        "worker_peak_rss_gib": round(local_guard.peak_process_tree_rss_gib, 4),
    }


# =============================================================================
# 6. Lightweight Markdown Report & Canonical Artifact Writers (Pure LF)
# =============================================================================
def _fmt_pct(val: Optional[float], digits: int = 2) -> str:
    return "N/A" if val is None else f"{val * 100.0:.{digits}f}%"


def _fmt_num(val: Optional[float], digits: int = 4, signed: bool = False) -> str:
    if val is None:
        return "N/A"
    return f"{val:+.{digits}f}" if signed else f"{val:.{digits}f}"


def _write_lf_csv(df: pd.DataFrame, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = df.to_csv(index=False, lineterminator="\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    return compute_sha256(path)


def _write_lf_text(text: str, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    clean = text.replace("\r\n", "\n").replace("\r", "\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(clean)
    return compute_sha256(path)


def render_diag_markdown_report(summary: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# GSR-2027W02 負け局所フォレンジック解剖＆対処法スクリーニング報告書（診断専用）")
    lines.append("")
    lines.append("> **【診断専用ガバナンス境界宣言 / DIAGNOSTIC ONLY — NO POST-HOC ADOPTION】**")
    lines.append("> 本報告書の全数値（負け4タイプ解剖・時間減衰・対策 C1〜C6 ＆ ペア P1〜P6 の勝率・EV・HAC CLB 等）は、")
    lines.append("> Stage 2 にて棄却確定済み（`IS_FAIL_CANDIDATE_REJECT`）の `GSR-LIQSHIFT-001` における**『負け原因の構造解剖および次期仮説（案2 `GSR-OFLOW-001` 等）の事前設計インプット』専用**である。")
    lines.append("> **`GSR-LIQSHIFT-001` の事後救済採用や OOS（2022–2026）開封の根拠としては絶対に使用しない。**")
    lines.append("")
    lines.append("## 1. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` | `{summary['order_id']}` |")
    lines.append(f"| `week_id` / `candidate_id` | `{summary['week_id']}` / `{summary['candidate_id']}` |")
    lines.append(f"| `stage` | `{summary['stage']}` |")
    lines.append(f"| 生成日時 (JST) | `{summary['generated_at_jst']}` |")
    lines.append(f"| 実行マシン / Python / `gsr_audit_core` | `{summary['machine']}` / `Python {summary['python_version']}` / `v{summary['gsr_audit_core_version']}` |")
    lines.append(f"| `oos_locked` / `oos_rows_inspected` | `{summary['oos_locked']}` / **`{summary['oos_rows_inspected']}`** |")
    lines.append(f"| `diagnostic_only_no_posthoc_adoption` | **`True`** |")
    lines.append(f"| 評価母数 (`continuity_pass_6m == True`) | **`{summary['population']['TOTAL']:,}`** 件 (`AUDJPY {summary['population']['AUDJPY']:,}` / `EURUSD {summary['population']['EURUSD']:,}` / `USDJPY {summary['population']['USDJPY']:,}`) |")
    lines.append(f"| 排他保存則 (`WIN + TYPE_A + B + C + D == N`) | **100% 一致確認済み（全3通貨）** |")
    lines.append("")

    # Module 1: Taxonomy
    lines.append("## 2. Module 1: 負け局所 排他4タイプ解剖（`+0.1p` 基準・全 117,188 件）")
    lines.append("")
    lines.append("| 通貨 | 総件数 `N` | `WIN_P01` | `TYPE_A` (早撃ち即貫通 `<=0.1p`) | `TYPE_B` (満期ズレ `>=0.5p`) | `TYPE_C` (力不足 `(0.1,0.5)`) | `TYPE_D` (薄氷摩擦死 `+0.0p WIN`) | 保存則一致 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|:---:|")
    for sym in DEFAULT_SYMBOLS:
        s = summary["symbols"][sym]
        n = s["n_evaluated"]
        c = s["taxonomy_counts"]
        lines.append(
            f"| `{sym}` | {n:,} | {c['WIN_P01']:,} ({c['WIN_P01']/n*100:.2f}%) | "
            f"**{c['TYPE_A_PREMATURE_RUNOVER']:,}** ({c['TYPE_A_PREMATURE_RUNOVER']/n*100:.2f}%) | "
            f"{c['TYPE_B_LATE_REVERSION_MISS']:,} ({c['TYPE_B_LATE_REVERSION_MISS']/n*100:.2f}%) | "
            f"{c['TYPE_C_WEAK_BOUNCE_FADE']:,} ({c['TYPE_C_WEAK_BOUNCE_FADE']/n*100:.2f}%) | "
            f"{c['TYPE_D_FRICTION_ONLY_LOSS']:,} ({c['TYPE_D_FRICTION_ONLY_LOSS']/n*100:.2f}%) | PASS |"
        )
    lines.append("")

    lines.append("### 2.1 WIN 群 vs 負け4タイプ群の 5 分間 MFE / MAE 分位点（`p50` / `p90`, pips）")
    lines.append("")
    lines.append("| 通貨 | クラス | `n` | `mean_raw_pips` | MFE `p25 / p50 / p75 / p90` | MAE `p25 / p50 / p75 / p90` |")
    lines.append("|---|---|---:|---:|---|---|")
    for sym in DEFAULT_SYMBOLS:
        ts = summary["symbols"][sym]["taxonomy_summary"]
        for cls in OUTCOME_CLASSES:
            r = ts[cls]
            lines.append(
                f"| `{sym}` | `{cls}` | {r['n']:,} | {_fmt_num(r['mean_signed_pips'], 3, True)} | "
                f"{r['mfe_p25']:.2f} / {r['mfe_p50']:.2f} / {r['mfe_p75']:.2f} / {r['mfe_p90']:.2f} | "
                f"{r['mae_p25']:.2f} / {r['mae_p50']:.2f} / {r['mae_p75']:.2f} / {r['mae_p90']:.2f} |"
            )
    lines.append("")

    # Time-decay curve
    lines.append("### 2.2 1〜5 分 経過時間減衰カーブ（全件 `ALL` vs 平常スプレッド圏 `NORMAL_SPREAD`）")
    lines.append("")
    lines.append("| 通貨 | 対象 | 満期 `k` | `n` (欠損) | `+0.0p WR` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB (t)` | 順行中央値 (pips) | 順行平均 (pips) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        s = summary["symbols"][sym]
        for label, rows_k in [("ALL", s["time_decay_all"]), ("NORMAL_SPREAD", s["normal_spread_ceiling"]["time_decay_normal_spread"])]:
            for r in rows_k:
                lines.append(
                    f"| `{sym}` | `{label}` | `{r['group_key']}` | {r['n']:,} ({r['n_missing_bar']}) | "
                    f"{_fmt_pct(r['wr_p00'])} | {_fmt_pct(r['wr_p01'])} | {_fmt_num(r['ev_p01'], 4, True)} | "
                    f"{_fmt_num(r['clb_p01'], 4, True)} | {_fmt_num(r['median_signed_pips'], 3, True)} | "
                    f"{_fmt_num(r['mean_signed_pips'], 3, True)} |"
                )
    lines.append("")

    # Module 2 & 3 Causal Diagnostics
    lines.append("## 3. Module 2 & 3: 決定足 60 秒内部フルティック因果特徴量 & 上位 H1 トレンド衝突（`WIN` vs `LOSE` 中央値）")
    lines.append("")
    lines.append("| 通貨 | 特徴量 | 欠損件数 | 全体 `p50` | `WIN_P01 p50` | `LOSE_P01 p50` | `WIN mean` | `LOSE mean` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        diag = summary["symbols"][sym]["causal_feature_diagnostics"]
        for fname in (
            "tick_decel_last15s_ratio",
            "last15s_reversal_micro_pips",
            "quote_asym_last15s",
            "spread_last15s_vs_first45s",
            "h1_align_z",
        ):
            d = diag[fname]
            lines.append(
                f"| `{sym}` | `{fname}` | {d['missing_count']:,} | {_fmt_num(d['all_p50'], 4)} | "
                f"{_fmt_num(d['win_p50'], 4)} | {_fmt_num(d['lose_p50'], 4)} | "
                f"{_fmt_num(d['win_mean'], 4)} | {_fmt_num(d['lose_mean'], 4)} |"
            )
    lines.append("")

    # Module 4 Normal spread physical ceiling
    lines.append("## 4. Module 4: 平常スプレッド圏の物理上限（広スプレッド幻想除外）")
    lines.append("")
    lines.append("| 通貨 | 平常上限 | `n` (構成比) | mean / median raw | `+0.0p WR` | `+0.1p WR (CLB)` | `+0.2p WR` | `real_hs WR (EV / CLB)` |")
    lines.append("|---|---:|---:|---|---:|---|---:|---|")
    for sym in DEFAULT_SYMBOLS:
        ns = summary["symbols"][sym]["normal_spread_ceiling"]
        lines.append(
            f"| `{sym}` | `<= {ns['normal_spread_cap_pips']:.2f}p` | {ns['n_normal_spread']:,} ({ns['share_pct']:.1f}%) | "
            f"{_fmt_num(ns['mean_raw_pips'], 3, True)} / {_fmt_num(ns['median_raw_pips'], 3, True)} | "
            f"{_fmt_pct(ns['p00']['wr'])} | {_fmt_pct(ns['p01']['wr'])} ({_fmt_num(ns['p01']['clb_t'], 4, True)}) | "
            f"{_fmt_pct(ns['p02']['wr'])} | {_fmt_pct(ns['real_half_spread']['wr'])} "
            f"({_fmt_num(ns['real_half_spread']['ev'], 4, True)} / {_fmt_num(ns['real_half_spread']['clb_t'], 4, True)}) |"
        )
    lines.append("")

    # Module 5 Countermeasures Dilemma Matrix
    lines.append("## 5. Module 5: 負け回避対策 C1〜C6 ＆ 事前固定ペア P1〜P6 ジレンマ検証表")
    lines.append("")
    lines.append("指標定義: `Loss_Elim%` = 負け削減率、`Win_Collat%` = 勝ち巻き添え率（ジレンマ）、`効率比 = Loss_Elim% / Win_Collat%`（`> 1.00` で純勝率改善）。")
    lines.append("")
    for sym in DEFAULT_SYMBOLS:
        lines.append(f"### 5.{DEFAULT_SYMBOLS.index(sym)+1} `{sym}` (`N_base = {summary['symbols'][sym]['n_evaluated']:,}`)")
        lines.append("")
        lines.append("| 対策 ID | 残存 `n` (残存%) | 負け削減% | 勝ち巻添% | 効率比 | `+0.0p WR` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB(t)` | `+0.2p WR` | `real_hs WR (CLB)` | WF前半 `+0.1p WR` | WF後半 `+0.1p WR` |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|")
        for r in summary["symbols"][sym]["countermeasure_rows"]:
            eff = f"{r['loss_elim_efficiency_ratio']:.3f}" if r["loss_elim_efficiency_ratio"] is not None else "—"
            lines.append(
                f"| `{r['rule_id']}` | {r['n_rem']:,} ({r['retention_pct']:.1f}%) | "
                f"{r['loss_elim_pct']:.2f}% | {r['win_collateral_pct']:.2f}% | **{eff}** | "
                f"{_fmt_pct(r['wr_p00'])} | {_fmt_pct(r['wr_p01'])} | {_fmt_num(r['ev_p01'], 4, True)} | "
                f"{_fmt_num(r['clb_p01'], 4, True)} | {_fmt_pct(r['wr_p02'])} | "
                f"{_fmt_pct(r['wr_hs'])} ({_fmt_num(r['clb_hs'], 4, True)}) | "
                f"{_fmt_pct(r['wf_early_wr_p01'])} | {_fmt_pct(r['wf_late_wr_p01'])} |"
            )
        lines.append("")

    # Telemetry
    rg = summary["resource_guard_telemetry"]
    lines.append("## 6. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}` (全内部スレッド 1 固定) |")
    lines.append(f"| 総実行時間（42 IS Parquet 走査含む） | `{rg['elapsed_sec']:.3f} s` |")
    lines.append(f"| ピーク親・子合算 RSS | `{rg['peak_process_tree_rss_gib']:.4f} GiB` (警戒 `22.0 GiB` / 上限 `24.0 GiB`) |")
    lines.append(f"| システム最小空き RAM | `{rg['min_system_avail_ram_gib']:.4f} GiB` (下限 `10.0 GiB`) |")
    lines.append(f"| ピーク CPU 使用率 | `{rg['peak_cpu_percent']:.2f}%` |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 7. Main Orchestrator
# =============================================================================
def run_loss_forensics_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    ledger_parquet_path: Path = DEFAULT_LOCAL_LEDGER_PATH,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
    verify_gate1: bool = True,
    verify_expected_population: bool = True,
) -> Dict[str, Any]:
    """Run complete Loss Forensics (Modules 1-5) across all symbols and deploy 4 lightweight canonical artifacts."""
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    if workers > 4:
        raise ValueError(f"Order contract enforces max_workers <= 4, got {workers}")

    t_start = time.perf_counter()
    gate1_results = verify_gate1_inputs(GATE1_REQUIRED_FILES) if verify_gate1 else []

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    mgr = multiprocessing.Manager()
    shared_stop_event = mgr.Event()
    commit_stop_lock = mgr.Lock()

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=repo_out_dir,
        label="gsr_2027w02_diag_loss_forensics",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    sym_results: Dict[str, Any] = {}
    eff_workers = min(workers, len(symbols))

    try:
        with guard:
            guard.check(stage="dispatch_symbols")
            if eff_workers == 1:
                for sym in symbols:
                    guard.check_can_submit(stage=f"serial_{sym}")
                    sym_results[sym] = run_symbol_loss_forensics(
                        symbol=sym,
                        parquet_is_root=str(parquet_is_root),
                        ledger_parquet_path=str(ledger_parquet_path),
                        evidence_dir=str(repo_out_dir),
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
                                    run_symbol_loss_forensics,
                                    symbol=sym,
                                    parquet_is_root=str(parquet_is_root),
                                    ledger_parquet_path=str(ledger_parquet_path),
                                    evidence_dir=str(repo_out_dir),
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
                                sym_results[sym] = fut.result()
                            if done:
                                guard.check(stage="after_worker_complete", halt_on_warning=bool(pending))
                    except ResourceLimitBreachError:
                        guard.signal_stop()
                        for f_rem in list(in_flight.keys()):
                            f_rem.cancel()
                        raise
    finally:
        mgr.shutdown()

    telemetry = guard.telemetry()
    telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    # Verify exact population conservation
    pop_counts: Dict[str, int] = {sym: sym_results[sym]["n_evaluated"] for sym in symbols}
    pop_counts["TOTAL"] = sum(pop_counts.values())
    if verify_expected_population:
        for k, exp_v in EXPECTED_POPULATION_CONT6M.items():
            if pop_counts.get(k) != exp_v:
                raise RuntimeError(f"Population mismatch for {k}: actual={pop_counts.get(k)} != expected={exp_v}")

    # Collect lightweight tables
    all_tax_td_rows: List[Dict[str, Any]] = []
    all_cm_rows: List[Dict[str, Any]] = []
    symbols_summary_clean: Dict[str, Any] = {}
    for sym in symbols:
        sr = sym_results[sym]
        all_tax_td_rows.extend(sr.pop("taxonomy_and_timedecay_rows"))
        all_cm_rows.extend(sr["countermeasure_rows"])
        symbols_summary_clean[sym] = sr

    generated_at_jst = datetime.now(JST).isoformat()
    summary_payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": generated_at_jst,
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "packages": {
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "scipy": scipy.__version__,
            "pyarrow": pa.__version__,
        },
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "diagnostic_only_no_posthoc_adoption": True,
        "governance_notice": (
            "DIAGNOSTIC ONLY: For post-mortem loss forensics and next-hypothesis pre-design (Case 2 GSR-OFLOW-001). "
            "Strictly prohibited as grounds for post-hoc adoption of GSR-LIQSHIFT-001 or OOS unlocking."
        ),
        "gate1_verified": verify_gate1,
        "gate1_inputs": gate1_results,
        "config": {
            "symbols": list(symbols),
            "years": list(years),
            "max_workers": workers,
            "payoff": PAYOFF,
            "breakeven_wr": BREAKEVEN_WR,
            "eps": EPS,
            "normal_spread_caps_pips": NORMAL_SPREAD_CAPS_PIPS,
        },
        "population": pop_counts,
        "symbols": symbols_summary_clean,
        "resource_guard_telemetry": telemetry,
    }

    p_tax_csv = repo_out_dir / "diag_loss_taxonomy_and_timedecay_gsr_2027w02.csv"
    p_cm_csv = repo_out_dir / "diag_loss_countermeasures_matrix_gsr_2027w02.csv"
    p_report_md = repo_out_dir / "GSR-2027W02_Diag_Loss_Forensics_Report.md"
    p_summary_json = repo_out_dir / "diag_loss_forensics_summary_gsr_2027w02.json"

    df_tax = pd.DataFrame(all_tax_td_rows)
    df_cm = pd.DataFrame(all_cm_rows)

    sha_tax = _write_lf_csv(df_tax, p_tax_csv)
    sha_cm = _write_lf_csv(df_cm, p_cm_csv)
    sha_report = _write_lf_text(render_diag_markdown_report(summary_payload), p_report_md)

    summary_payload["output_artifacts"] = {
        p_tax_csv.name: {"path": str(p_tax_csv), "rows": len(df_tax), "size_bytes": p_tax_csv.stat().st_size, "sha256": sha_tax},
        p_cm_csv.name: {"path": str(p_cm_csv), "rows": len(df_cm), "size_bytes": p_cm_csv.stat().st_size, "sha256": sha_cm},
        p_report_md.name: {"path": str(p_report_md), "size_bytes": p_report_md.stat().st_size, "sha256": sha_report},
    }
    sha_summary = write_strict_json(p_summary_json, summary_payload)

    drive_sync: Dict[str, Any] = {}
    canonical_files = [
        (p_report_md, sha_report),
        (p_summary_json, sha_summary),
        (p_tax_csv, sha_tax),
        (p_cm_csv, sha_cm),
    ]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p, exp_sha in canonical_files:
            dst_p = drive_stage2_dir / src_p.name
            shutil.copyfile(src_p, dst_p)
            dst_sha = compute_sha256(dst_p)
            if dst_sha != exp_sha:
                raise RuntimeError(f"Drive byte-identity mismatch for {src_p.name}: {exp_sha} != {dst_sha}")
            drive_sync[src_p.name] = {
                "path": str(dst_p),
                "size_bytes": dst_p.stat().st_size,
                "sha256": dst_sha,
                "byte_identical_to_repo": True,
            }

    return {
        "order_id": ORDER_ID,
        "hashes": {
            p_report_md.name: sha_report,
            p_summary_json.name: sha_summary,
            p_tax_csv.name: sha_tax,
            p_cm_csv.name: sha_cm,
        },
        "drive_sync_count": len(drive_sync),
        "telemetry": telemetry,
        "population": pop_counts,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="GSR-2027W02 Diagnostic Loss Forensics & Countermeasure Screening")
    p.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    p.add_argument("--ledger-parquet", type=Path, default=DEFAULT_LOCAL_LEDGER_PATH)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--drive-stage2-dir", type=Path, default=DEFAULT_DRIVE_STAGE2_DIR)
    p.add_argument("--no-drive-sync", action="store_true")
    p.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_loss_forensics_pipeline(
        parquet_is_root=args.parquet_is_root,
        ledger_parquet_path=args.ledger_parquet,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        max_workers=args.max_workers,
    )
    print(dumps_strict_json(res))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
