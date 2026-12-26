#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w02/stage2_evaluate_gsr_evtopen_001.py

GSR-2027W02 Stage 2 Statistical, Coarse 9-Cell Plateau, Friction, Official 50k JPY Capital,
1-5m Phase, and Master-Sheet Compatible Detail Evaluator for GSR-EVTOPEN-001.
Order: GSR-2027W02-S2-EVTOPEN-001

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS M1 Parquet files (21 files, 2015..2021) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on EVERY M1 file & ledger.
2. DIRECT USE OF FROZEN gsr_audit_core v1.0:
   - Imports stats_engine, capital_sim, stress_tests, contracts, integrity, resource_guard directly.
   - Zero modifications to gsr_audit_core/*.
3. INDEPENDENT 24-STREAM EVALUATION & MULTIPLE TESTING TRANSPARENCY (M=24):
   - Evaluates all 4 events x 3 symbols x 2 directions (REVERSION / CONTINUATION) independently
     across 3 pre-registered cohorts (ALL_NON_FLAT, STRETCHED_GE_1_5_ATR, STRETCHED_NORMAL_SPREAD).
   - Reports BOTH standard one-sided 97.5% HAC Student-t CLB (alpha=0.025) AND Bonferroni-adjusted
     (M=24, alpha=0.025/24) HAC Student-t CLB + WF EARLY(2015-2018) vs LATE(2019-2021).
4. EXACT CONSERVATION LAWS:
   - continuity_pass_6m == evaluated_non_flat + excluded_flat_zero per event x symbol.
   - 9-cell 2D grid & all 1D disjoint marginals conserve exact non-flat population.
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
import platform
import shutil
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import scipy

import gsr_audit_core
from gsr_audit_core.capital_sim import simulate_bo_standard, validate_official_eligibility
from gsr_audit_core.contracts import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    PAYOFF,
    PAYOFF_LOSS,
    PAYOFF_WIN,
    PIP_SIZES,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, dumps_strict_json, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stats_engine import (
    classify_bo_outcomes,
    compute_bo_stats,
    compute_hac_clb_975,
    detect_pseudo_plateau_along_axis,
)
from gsr_audit_core.stress_tests import block_bootstrap_test, friction_stress_test
from tools.export_historical_detailed_stats_is import (
    compute_drawdown_points_both_modes,
    compute_max_streaks_bool,
    compute_monthly_winrates,
    compute_rle_streak_histogram,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W02-S2-EVTOPEN-001"
STAGE1_ORDER_ID = "GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT"
WEEK_ID = "GSR-2027W02"
CANDIDATE_ID = "GSR-EVTOPEN-001"
STRATEGY_TRACK = "BO_STANDARD"
STAGE_NAME = "STAGE2_EVTOPEN001_IS_STATISTICAL_AND_COARSE_PLATEAU_EVAL"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
MS_PER_MIN = 60_000
IS_YEARS = tuple(range(2015, 2022))

EVENTS: Tuple[str, ...] = ("TOKYO_EQUITY_OPEN", "EU_CASH_OPEN", "ECB_REF_FIX", "NY_EQUITY_OPEN")
SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS: Tuple[str, ...] = ("AUDJPY",)
DIRECTION_MODES: Tuple[str, ...] = ("REVERSION", "CONTINUATION")
COHORT_IDS: Tuple[str, ...] = ("ALL_NON_FLAT", "STRETCHED_GE_1_5_ATR", "STRETCHED_NORMAL_SPREAD")

BONFERRONI_M = 24
BONFERRONI_CONFIDENCE_ONE_SIDED = 1.0 - (0.025 / float(BONFERRONI_M))  # 0.9989583333333333

INITIAL_CAPITAL_JPY = 50_000.0
STAKE_JPY = 1_000.0
MAX_DD_LIMIT_PCT = 25.0
BOOT_BLOCK_LENGTH = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270202

AXIS1_MOVE_LEVELS: Tuple[str, ...] = ("[0.00,1.50)", "[1.50,3.00)", "[3.00,inf)")
AXIS2_TWAP_LEVELS: Tuple[str, ...] = ("[0.00,0.35)", "[0.35,0.55)", "[0.55,1.00]")
AXIS3_SPREAD_LEVELS: Tuple[str, ...] = ("NORMAL_SPREAD", "WIDE_SPREAD")
WICK_LEVELS: Tuple[str, ...] = ("WICK_LT_0.25", "WICK_GE_0.25")
DST_LEVELS: Tuple[str, ...] = ("STD", "DST")
MONTH_END_LEVELS: Tuple[str, ...] = ("REGULAR", "MONTH_END")
DOW_LEVELS: Tuple[str, ...] = ("Mon", "Tue", "Wed", "Thu", "Fri")
YEAR_LEVELS: Tuple[str, ...] = tuple(str(y) for y in IS_YEARS)
WF_LEVELS: Tuple[str, ...] = ("EARLY_2015_2018", "LATE_2019_2021")

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LEDGER_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet"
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
        "name": "stage1_profile_gsr_evtopen_001.py",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "stage1_profile_gsr_evtopen_001.py"),
        "sha256": "2b28ceb95f164d1434ce75daa406798186c37951ac712642306460ccf2c882cc",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_evtopen_001.json",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "stage1_to_stage2_handover_manifest_gsr_evtopen_001.json"),
        "sha256": "9c8fa35fdee4015e0efd4a6f19d504d618b7278fed9e1160d292232945248479",
    },
    {
        "name": "GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md"),
        "sha256": "9b18e739804a026c55543998f5ffe2215833d4f1d4ca7762c36c95d55a6c58db",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet",
        "path": str(DEFAULT_LEDGER_PARQUET),
        "sha256": "a188a7dd0fbbc1c6cbdc3a4f48cbb30bd6a4296f7e17159a5f8748c3e9073c1d",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_evtopen_001.csv",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_evtopen_001.csv",
        "sha256": "3e607dbc5481b46a2346a2b9b1870a3a33cdb4f515f1a119eef14931d0685051",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, Any] = {
    "total_accepted": 21_578,
    "total_continuity_pass_6m": 21_570,
    "total_continuity_fail_6m": 8,
    "by_symbol_continuity_pass_6m": {
        "AUDJPY": 7_255,
        "EURUSD": 7_130,
        "USDJPY": 7_185,
    },
}


# =============================================================================
# 2. Gate 1, OOS Guards & M1 Open Joins
# =============================================================================
def verify_gate1_inputs(required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for entry in required_files:
        res = verify_sha256(entry["path"], entry["sha256"], raise_on_mismatch=True)
        res["name"] = entry["name"]
        res["size_bytes"] = Path(entry["path"]).stat().st_size
        results.append(res)
    return results


def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}")


def load_is_m1_open_series(symbol: str, parquet_is_root: Path, years: Sequence[int] = IS_YEARS) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    frames: List[pd.DataFrame] = []
    max_ts = -1
    total_rows = 0
    for yr in years:
        p = parquet_is_root / "raw_m1" / symbol / f"{yr}.parquet"
        if not p.is_file():
            raise FileNotFoundError(f"[{symbol}] Missing IS M1 Parquet: {p}")
        tbl = pq.read_table(p, columns=["timestamp_ms", "open"])
        ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        assert_strict_is_ts(ts_np, context=f"raw_m1/{symbol}/{yr}.parquet")
        if ts_np.size > 0:
            max_ts = max(max_ts, int(np.max(ts_np)))
        total_rows += int(ts_np.size)
        frames.append(tbl.to_pandas())
        del tbl

    m1_df = pd.concat(frames, ignore_index=True)
    del frames
    m1_df["timestamp_ms"] = m1_df["timestamp_ms"].astype(np.int64)
    m1_df["open"] = m1_df["open"].astype(np.float64)
    if not m1_df["timestamp_ms"].is_monotonic_increasing:
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)
    if bool(m1_df["timestamp_ms"].duplicated().any()):
        raise RuntimeError(f"[{symbol}] Duplicate timestamp_ms in IS M1 Parquet.")
    return m1_df, {"symbol": symbol, "m1_total_rows": total_rows, "m1_max_ts_ms": max_ts, "oos_verified_lt_2022": bool(max_ts < OOS_START_MS)}


def join_evtopen_opens_and_verify_flat(
    ledger_sym: pd.DataFrame,
    m1_open_df: pd.DataFrame,
    *,
    symbol: str,
    pip_size: float,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Filter strictly to continuity_pass_6m == True, join Open[t+1..t+6] in float64 with 0 missing
    on Open[t+1] and Open[t+6], compute signed raw_pips for BOTH REVERSION and CONTINUATION
    (enforcing exact sign symmetry raw_pips_cont == -raw_pips_rev on non-flat rows), and
    assert FLAT conservation continuity_pass_6m == evaluated_non_flat + excluded_flat_zero.
    """
    df = ledger_sym.copy()
    for ts_col in ("bar_t_ms", "entry_ts_ms", "expiry_ts_ms"):
        assert_strict_is_ts(df[ts_col].to_numpy(dtype=np.int64), context=f"ledger/{symbol}/{ts_col}")

    m1_ts = m1_open_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    m1_op = m1_open_df["open"].to_numpy(dtype=np.float64, copy=False)
    assert_strict_is_ts(m1_ts, context=f"m1_join/{symbol}")

    df = df.loc[df["continuity_pass_6m"].astype(bool)].copy()
    df = df.sort_values(["entry_ts_ms", "event_id"], kind="mergesort", ignore_index=True)
    n_c6 = int(len(df))

    if n_c6 == 0:
        return df, {"continuity_pass_6m": 0, "evaluated_non_flat": 0, "excluded_flat_zero": 0, "by_event": {}}

    entry_ts = df["entry_ts_ms"].to_numpy(dtype=np.int64)
    expiry_ts = df["expiry_ts_ms"].to_numpy(dtype=np.int64)
    if not bool(np.all((expiry_ts - entry_ts) == 300_000)):
        raise RuntimeError(f"[{symbol}] Expiry offset != 300,000 ms detected.")

    def _lookup_open(target_ts: np.ndarray) -> np.ndarray:
        idx = np.searchsorted(m1_ts, target_ts)
        ok = (idx < m1_ts.size) & (m1_ts[np.minimum(idx, m1_ts.size - 1)] == target_ts)
        res = np.full(target_ts.size, np.nan, dtype=np.float64)
        res[ok] = m1_op[idx[ok]]
        return res

    entry_open = _lookup_open(entry_ts)
    expiry_open = _lookup_open(expiry_ts)
    miss_e = int(np.sum(~np.isfinite(entry_open)))
    miss_x = int(np.sum(~np.isfinite(expiry_open)))
    if miss_e > 0 or miss_x > 0:
        raise RuntimeError(f"[{symbol}] Missing M1 Open join: entry={miss_e}, expiry={miss_x}")

    df["entry_open"] = entry_open
    df["expiry_open"] = expiry_open

    # Intermediate Open[t+1+k] for minute-by-minute phase k=1..5
    for k in range(1, 6):
        df[f"open_k{k}m"] = expiry_open if k == 5 else _lookup_open(entry_ts + k * MS_PER_MIN)

    # Exact FLAT conservation check per event & total
    drift_sign = df["pre_event_drift_sign"].to_numpy(dtype=np.int64)
    flat_mask = drift_sign == 0
    non_flat_mask = ~flat_mask

    by_event_flat: Dict[str, Any] = {}
    for ev_id in df["event_id"].unique().tolist():
        em = (df["event_id"] == ev_id).to_numpy(dtype=bool)
        n_ev_c6 = int(np.sum(em))
        n_ev_nf = int(np.sum(em & non_flat_mask))
        n_ev_fl = int(np.sum(em & flat_mask))
        if n_ev_nf + n_ev_fl != n_ev_c6:
            raise RuntimeError(f"[{symbol}/{ev_id}] FLAT conservation mismatch: {n_ev_nf} + {n_ev_fl} != {n_ev_c6}")
        by_event_flat[str(ev_id)] = {
            "continuity_pass_6m": n_ev_c6,
            "evaluated_non_flat": n_ev_nf,
            "excluded_flat_zero": n_ev_fl,
        }

    n_nf = int(np.sum(non_flat_mask))
    n_fl = int(np.sum(flat_mask))
    if n_nf + n_fl != n_c6:
        raise RuntimeError(f"[{symbol}] Symbol FLAT conservation mismatch: {n_nf} + {n_fl} != {n_c6}")

    # Filter out FLAT rows now and compute signed raw_pips for REVERSION and CONTINUATION
    df_nf = df.loc[non_flat_mask].copy().reset_index(drop=True)
    inv_pip = 1.0 / float(pip_size)
    dir_rev = df_nf["dir_reversion"].astype(str).to_numpy()
    dir_cont = df_nf["dir_continuation"].astype(str).to_numpy()
    if not (bool(np.all(np.isin(dir_rev, ("BUY", "SELL")))) and bool(np.all(np.isin(dir_cont, ("BUY", "SELL"))))):
        raise RuntimeError(f"[{symbol}] Unexpected FLAT/invalid direction after non-flat filter.")

    eo = df_nf["entry_open"].to_numpy(dtype=np.float64)
    xo = df_nf["expiry_open"].to_numpy(dtype=np.float64)
    rev_sign = np.where(dir_rev == "BUY", 1.0, -1.0)
    cont_sign = np.where(dir_cont == "BUY", 1.0, -1.0)
    if not bool(np.all(rev_sign == -cont_sign)):
        raise RuntimeError(f"[{symbol}] REVERSION vs CONTINUATION direction sign symmetry violated.")

    raw_rev = rev_sign * (xo - eo) * inv_pip
    raw_cont = cont_sign * (xo - eo) * inv_pip
    if not bool(np.allclose(raw_rev, -raw_cont, atol=0.0, rtol=0.0)):
        raise RuntimeError(f"[{symbol}] REVERSION vs CONTINUATION raw_pips symmetry violated.")

    df_nf["raw_pips_REVERSION"] = raw_rev
    df_nf["raw_pips_CONTINUATION"] = raw_cont
    sp_now = df_nf["spread_now_pips"].to_numpy(dtype=np.float64)
    df_nf["net_hs_REVERSION"] = raw_rev - 0.5 * sp_now
    df_nf["net_hs_CONTINUATION"] = raw_cont - 0.5 * sp_now

    for k in range(1, 6):
        ok_px = df_nf[f"open_k{k}m"].to_numpy(dtype=np.float64)
        df_nf[f"raw_k{k}m_REVERSION"] = rev_sign * (ok_px - eo) * inv_pip
        df_nf[f"raw_k{k}m_CONTINUATION"] = cont_sign * (ok_px - eo) * inv_pip

    flat_audit = {
        "continuity_pass_6m": n_c6,
        "evaluated_non_flat": n_nf,
        "excluded_flat_zero": n_fl,
        "missing_open_joins": 0,
        "conservation_verified": True,
        "by_event": by_event_flat,
    }
    return df_nf, flat_audit


# =============================================================================
# 3. Statistical, Bonferroni, Fast Vectorized SBB MDD & 9-Cell Plateau Engines
# =============================================================================
def compute_bo_stats_with_bonferroni(
    raw_pips: np.ndarray,
    *,
    friction_pips: float,
    bonferroni_m: int = BONFERRONI_M,
) -> Dict[str, Any]:
    """Compute gsr_audit_core.stats_engine.compute_bo_stats plus Bonferroni-adjusted M-test Student-t CLB."""
    st = compute_bo_stats(raw_pips, friction_pips=friction_pips, payoff=PAYOFF, eps=EPS)
    n = int(st["n"])
    if n >= 2:
        net = np.asarray(raw_pips, dtype=np.float64).ravel() - float(friction_pips)
        wins_m, _, _ = classify_bo_outcomes(net, eps=EPS)
        ev_arr = np.where(wins_m, PAYOFF_WIN, PAYOFF_LOSS).astype(np.float64)
        conf_bonf = 1.0 - (0.025 / float(bonferroni_m))
        bonf_hac = compute_hac_clb_975(ev_arr, confidence_one_sided=conf_bonf)
        clb_bonf_t = bonf_hac["clb_t"]
    else:
        clb_bonf_t = None

    strict_losses = int(st["losses"]) - int(st["draws"])
    out = dict(st)
    out["strict_losses"] = strict_losses
    out["draws_as_lose"] = int(st["draws"])
    out["clb_bonf_ev_t"] = clb_bonf_t
    out["beats_be_clb_bonf_t"] = bool(clb_bonf_t is not None and clb_bonf_t > 0.0)
    return out


def fast_stationary_block_bootstrap_mdd_bo(
    net_pips: np.ndarray,
    *,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    stake_jpy: float = STAKE_JPY,
    payoff: float = PAYOFF,
    eps: float = EPS,
    max_dd_limit_pct: float = MAX_DD_LIMIT_PCT,
    block_length: int = BOOT_BLOCK_LENGTH,
    n_boot: int = BOOT_N_RESAMPLES,
    seed: int = BOOT_BASE_SEED,
) -> Dict[str, Any]:
    """
    Fast vectorized Stationary Block Bootstrap (Politis & Romano 1994, mean block length=5)
    for ruin-aware 50,000 JPY / 1,000 JPY stake Peak Max DD & Ruin Probability.
    """
    wins_mask, _, _ = classify_bo_outcomes(net_pips, eps=eps)
    n = int(wins_mask.size)
    if n == 0:
        return {
            "n_trades": 0, "n_boot": int(n_boot), "block_length": int(block_length), "seed": int(seed),
            "mdd_p50_pct": 0.0, "mdd_p95_pct": 0.0, "mdd_p99_pct": 0.0,
            "prob_dd_gt_25pct": 0.0, "prob_ruin": 0.0,
        }

    win_pnl = float(stake_jpy) * (float(payoff) - 1.0)
    loss_pnl = -float(stake_jpy)
    pnl_obs = np.where(wins_mask, win_pnl, loss_pnl).astype(np.float64)

    rng = np.random.default_rng(int(seed))
    mdd_pcts = np.empty(n_boot, dtype=np.float64)
    ruined_flags = np.empty(n_boot, dtype=bool)
    halt_threshold = float(stake_jpy) - float(eps)

    batch_sz = min(n_boot, max(64, min(512, 3_000_000 // max(1, n))))
    col_idx = np.arange(n, dtype=np.int32)

    pos = 0
    while pos < n_boot:
        cur = min(batch_sz, n_boot - pos)
        new_block = rng.integers(0, int(block_length), size=(cur, n), dtype=np.uint8) == 0
        new_block[:, 0] = True
        seg_start = np.maximum.accumulate(np.where(new_block, col_idx[None, :], 0), axis=1)
        rand_starts = rng.integers(0, n, size=(cur, n), dtype=np.int32)
        row_arange = np.arange(cur, dtype=np.int32)[:, None]
        boot_idx = (rand_starts[row_arange, seg_start] + (col_idx[None, :] - seg_start)) % n

        pnl_batch = pnl_obs[boot_idx]
        eq = float(initial_capital_jpy) + np.cumsum(pnl_batch, axis=1, dtype=np.float64)
        below = (eq <= 0.0) | (eq < halt_threshold)
        any_below = np.any(below, axis=1)

        if bool(np.any(any_below)):
            first_col = np.argmax(below, axis=1)
            for r_i in np.flatnonzero(any_below):
                h_c = int(first_col[r_i])
                halt_val = max(0.0, float(eq[r_i, h_c]))
                eq[r_i, h_c:] = halt_val

        peaks = np.maximum(float(initial_capital_jpy), np.maximum.accumulate(eq, axis=1))
        dd_mat = np.where(peaks > 0.0, ((peaks - eq) / peaks) * 100.0, 0.0)
        mdd_pcts[pos : pos + cur] = np.clip(np.max(dd_mat, axis=1), 0.0, 100.0)
        ruined_flags[pos : pos + cur] = any_below
        pos += cur

    return {
        "n_trades": n,
        "n_boot": int(n_boot),
        "block_length": int(block_length),
        "seed": int(seed),
        "mdd_p50_pct": round(float(np.percentile(mdd_pcts, 50.0)), 4),
        "mdd_p95_pct": round(float(np.percentile(mdd_pcts, 95.0)), 4),
        "mdd_p99_pct": round(float(np.percentile(mdd_pcts, 99.0)), 4),
        "prob_dd_gt_25pct": round(float(np.mean(mdd_pcts > float(max_dd_limit_pct), dtype=np.float64)), 6),
        "prob_ruin": round(float(np.mean(ruined_flags, dtype=np.float64)), 6),
    }


def evaluate_9cell_and_marginals_for_stream(
    sub_df: pd.DataFrame,
    *,
    event_id: str,
    symbol: str,
    direction_mode: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Evaluate coarse 3x3=9-cell 2D grid (axis1_move_bin x axis2_twap_bin) + PSEUDO_PLATEAU_WARNING
    and all 9 pre-registered 1D disjoint marginals on ALL_NON_FLAT for one (event, symbol, direction).
    Asserts exact population conservation on 9-cell grid and every 1D axis!
    """
    raw_col = f"raw_pips_{direction_mode}"
    hs_col = f"net_hs_{direction_mode}"
    n_total = int(len(sub_df))

    # Pseudo-plateau check along ordered axes via gsr_audit_core.stats_engine
    pp_ax1 = detect_pseudo_plateau_along_axis(
        sub_df, "axis1_move_bin", diff_pips_col=raw_col, ordered_levels=list(AXIS1_MOVE_LEVELS),
        friction_pips=0.1, payoff=PAYOFF, eps=EPS, min_slice_n=10,
    )
    pp_ax2 = detect_pseudo_plateau_along_axis(
        sub_df, "axis2_twap_bin", diff_pips_col=raw_col, ordered_levels=list(AXIS2_TWAP_LEVELS),
        friction_pips=0.1, payoff=PAYOFF, eps=EPS, min_slice_n=10,
    )
    all_warnings = pp_ax1["warnings"] + pp_ax2["warnings"]
    warned_pairs = {(w["axis"], str(w["level"])) for w in all_warnings}

    rows_out: List[Dict[str, Any]] = []
    n_9cell_sum = 0
    cells_n30 = 0
    cells_ev_pos_n30 = 0
    cells_clb_pos_n30 = 0

    # 1. Coarse 9-cell 2D grid
    for b1 in AXIS1_MOVE_LEVELS:
        m1 = sub_df["axis1_move_bin"] == b1
        for b2 in AXIS2_TWAP_LEVELS:
            cell_df = sub_df.loc[m1 & (sub_df["axis2_twap_bin"] == b2)]
            raw_arr = cell_df[raw_col].to_numpy(dtype=np.float64)
            hs_arr = cell_df[hs_col].to_numpy(dtype=np.float64)
            n_c = int(raw_arr.size)
            n_9cell_sum += n_c

            s00 = compute_bo_stats(raw_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
            s01 = compute_bo_stats(raw_arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
            s02 = compute_bo_stats(raw_arr, friction_pips=0.2, payoff=PAYOFF, eps=EPS)
            shs = compute_bo_stats(hs_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)

            if n_c >= 30:
                cells_n30 += 1
                if s01["ev"] is not None and s01["ev"] > 0.0:
                    cells_ev_pos_n30 += 1
                if bool(s01["beats_be_clb975_t"]):
                    cells_clb_pos_n30 += 1

            p_flag = (("axis1_move_bin", b1) in warned_pairs) or (("axis2_twap_bin", b2) in warned_pairs)
            rows_out.append(
                {
                    "event_id": event_id,
                    "symbol": symbol,
                    "direction_mode": direction_mode,
                    "slice_type": "GRID_9CELL",
                    "axis_name": "axis1_move_bin|axis2_twap_bin",
                    "bucket": f"{b1}|{b2}",
                    "n": n_c,
                    "wins_p01": int(s01["wins"]),
                    "wr_p00": s00["win_rate"],
                    "wr_p01": s01["win_rate"],
                    "ev_p01": s01["ev"],
                    "clb_p01": s01["clb_975_ev_t"],
                    "clb_pass_p01": bool(s01["beats_be_clb975_t"]),
                    "wr_p02": s02["win_rate"],
                    "wr_hs": shs["win_rate"],
                    "ev_hs": shs["ev"],
                    "pseudo_plateau_flag": bool(p_flag),
                }
            )

    if n_9cell_sum != n_total:
        raise RuntimeError(f"[{event_id}/{symbol}/{direction_mode}] 9-cell conservation mismatch: {n_9cell_sum} != {n_total}")

    # 2. Pre-registered 1D disjoint marginals (9 axes)
    df_m = sub_df.copy()
    df_m["_wick_bin"] = np.where(df_m["bar_t_opp_wick_ratio"].to_numpy(dtype=np.float64) < 0.25, "WICK_LT_0.25", "WICK_GE_0.25")
    df_m["_dst_bin"] = np.where(df_m["is_dst_active"].to_numpy(dtype=bool), "DST", "STD")
    df_m["_me_bin"] = np.where(df_m["is_month_end_bday"].to_numpy(dtype=bool), "MONTH_END", "REGULAR")
    dow_map = {0: "Mon", 1: "Tue", 2: "Wed", 3: "Thu", 4: "Fri"}
    df_m["_dow_bin"] = df_m["day_of_week"].map(dow_map)
    df_m["_year_bin"] = df_m["year_utc"].astype(int).astype(str)
    df_m["_wf_bin"] = np.where(df_m["year_utc"].to_numpy(dtype=np.int32) <= 2018, "EARLY_2015_2018", "LATE_2019_2021")

    marginal_axes: Tuple[Tuple[str, str, Sequence[str]], ...] = (
        ("axis1_move_bin", "axis1_move_bin", AXIS1_MOVE_LEVELS),
        ("axis2_twap_bin", "axis2_twap_bin", AXIS2_TWAP_LEVELS),
        ("axis3_spread_bin", "axis3_spread_bin", AXIS3_SPREAD_LEVELS),
        ("bar_t_opp_wick_ratio", "_wick_bin", WICK_LEVELS),
        ("is_dst_active", "_dst_bin", DST_LEVELS),
        ("is_month_end_bday", "_me_bin", MONTH_END_LEVELS),
        ("day_of_week", "_dow_bin", DOW_LEVELS),
        ("year_utc", "_year_bin", YEAR_LEVELS),
        ("wf_split", "_wf_bin", WF_LEVELS),
    )

    for ax_name, col_name, lvls in marginal_axes:
        ax_sum = 0
        for lv in lvls:
            s_df = df_m.loc[df_m[col_name] == lv]
            raw_arr = s_df[raw_col].to_numpy(dtype=np.float64)
            hs_arr = s_df[hs_col].to_numpy(dtype=np.float64)
            n_s = int(raw_arr.size)
            ax_sum += n_s
            s00 = compute_bo_stats(raw_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
            s01 = compute_bo_stats(raw_arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
            s02 = compute_bo_stats(raw_arr, friction_pips=0.2, payoff=PAYOFF, eps=EPS)
            shs = compute_bo_stats(hs_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
            rows_out.append(
                {
                    "event_id": event_id,
                    "symbol": symbol,
                    "direction_mode": direction_mode,
                    "slice_type": "MARGINAL_1D",
                    "axis_name": ax_name,
                    "bucket": str(lv),
                    "n": n_s,
                    "wins_p01": int(s01["wins"]),
                    "wr_p00": s00["win_rate"],
                    "wr_p01": s01["win_rate"],
                    "ev_p01": s01["ev"],
                    "clb_p01": s01["clb_975_ev_t"],
                    "clb_pass_p01": bool(s01["beats_be_clb975_t"]),
                    "wr_p02": s02["win_rate"],
                    "wr_hs": shs["win_rate"],
                    "ev_hs": shs["ev"],
                    "pseudo_plateau_flag": (col_name, str(lv)) in warned_pairs,
                }
            )
        if ax_sum != n_total:
            raise RuntimeError(f"[{event_id}/{symbol}/{direction_mode}] 1D conservation error on {ax_name}: {ax_sum} != {n_total}")

    grid_summary = {
        "n_non_flat": n_total,
        "cells_n_ge_30": cells_n30,
        "cells_ev_gt_0_n_ge_30": cells_ev_pos_n30,
        "cells_clb_gt_0_n_ge_30": cells_clb_pos_n30,
        "pseudo_plateau_warning": len(all_warnings) > 0,
        "pseudo_plateau_warnings_count": len(all_warnings),
    }
    return rows_out, grid_summary


# =============================================================================
# 4. Report Renderer & Main Pipeline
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


def render_evtopen_stage2_report(summary: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append(f"# GSR-2027W02 Stage 2 統計・粗視化9セルPlateau・5万円公式資金検証報告書 (`{CANDIDATE_ID}`)")
    lines.append("")
    lines.append("## 1. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` | `{summary['order_id']}` |")
    lines.append(f"| `week_id` / `candidate_id` | `{summary['week_id']}` / `{summary['candidate_id']}` |")
    lines.append(f"| `strategy_track` / `stage` | `{summary['strategy_track']}` / `{summary['stage']}` |")
    lines.append(f"| 生成日時 (JST) | `{summary['generated_at_jst']}` |")
    lines.append(f"| 実行マシン / Python / `gsr_audit_core` | `{summary['machine']}` / `Python {summary['python_version']}` / `v{summary['gsr_audit_core_version']}` |")
    lines.append(f"| `oos_locked` / `oos_rows_inspected` | `{summary['oos_locked']}` / **`{summary['oos_rows_inspected']}`** |")
    lines.append(f"| 評価母数 (`continuity_pass_6m == True`) | **`{summary['population']['total_continuity_pass_6m']:,}`** 件（Non-Flat `{summary['population']['total_evaluated_non_flat']:,}` + FLAT 除外 `{summary['population']['total_excluded_flat_zero']:,}`、結合欠損 **`0`** 件） |")
    lines.append(f"| 恒久規約 (`PAYOFF / BE WR / EPS / M`) | `{PAYOFF:.2f}` / `{BREAKEVEN_WR*100:.4f}%` / `{EPS:.0e}` / 多重検定 `M={BONFERRONI_M}` (`alpha_bonf=0.025/24`) |")
    lines.append(f"| 全ゲート通過候補数 (`72 評価系列中`) | **`{summary['passing_candidates_count']}`** 件（候補全体仮判定: **`{summary['overall_provisional_verdict']}`**） |")
    lines.append("")

    for cohort_id in COHORT_IDS:
        lines.append(f"## 2.{COHORT_IDS.index(cohort_id)+1} 全 24 系統独立成績表 — コホート `{cohort_id}`")
        lines.append("")
        lines.append("| イベント | 通貨 | 方向 | `n` | `+0.0p WR` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB(t)` | `Bonf(24) CLB` | `+0.2p WR` | `real_hs WR` | WF前半/後半 WR | 5万残高 / DD% (`ruin`) | 判定 |")
        lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|")
        c_rows = [r for r in summary["matrix_rows"] if r["cohort_id"] == cohort_id]
        for r in c_rows:
            ruin_s = f"T({r['ruin_trade_index']})" if r["ruin_flag"] else "F"
            lines.append(
                f"| `{r['event_id']}` | `{r['symbol']}` | `{r['direction_mode'][:3]}` | {r['n']:,} | "
                f"{_fmt_pct(r['wr_p00'])} | {_fmt_pct(r['wr_p01'])} | {_fmt_num(r['ev_p01'], 4, True)} | "
                f"{_fmt_num(r['clb_p01'], 4, True)} | {_fmt_num(r['clb_bonf24_p01'], 4, True)} | "
                f"{_fmt_pct(r['wr_p02'])} | {_fmt_pct(r['wr_hs'])} | "
                f"{_fmt_pct(r['wf_early_wr_p01'])} / {_fmt_pct(r['wf_late_wr_p01'])} | "
                f"{r['official_final_capital_jpy']:,.0f}円 / {r['official_max_dd_pct']:.1f}% (`{ruin_s}`) | "
                f"**`{r['provisional_verdict']}`** |"
            )
        lines.append("")

    # Top 10 ranked by +0.1p CLB(t) across all 72 evaluations
    lines.append("## 3. 全 72 系統 上位 10 ランキング（`+0.1p CLB_97.5%(t)` 降順）")
    lines.append("")
    lines.append("| 順位 | コホート | イベント | 通貨 | 方向 | `n` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB(t)` | `Bonf(24) CLB` | `+0.2p WR` | `real_hs WR` | Gate2/3/5 | 判定 |")
    lines.append("|---:|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|:---:|---|")
    for idx_r, r in enumerate(summary["top10_by_clb_p01"], start=1):
        g_str = f"{'P' if r['gate2_pass'] else 'F'}/{'P' if r['gate3_pass'] else 'F'}/{'P' if r['gate5_pass'] else 'F'}"
        lines.append(
            f"| {idx_r} | `{r['cohort_id']}` | `{r['event_id']}` | `{r['symbol']}` | `{r['direction_mode'][:3]}` | "
            f"{r['n']:,} | {_fmt_pct(r['wr_p01'])} | {_fmt_num(r['ev_p01'], 4, True)} | "
            f"{_fmt_num(r['clb_p01'], 4, True)} | {_fmt_num(r['clb_bonf24_p01'], 4, True)} | "
            f"{_fmt_pct(r['wr_p02'])} | {_fmt_pct(r['wr_hs'])} | `{g_str}` | **`{r['provisional_verdict']}`** |"
        )
    lines.append("")

    rg = summary["resource_guard_telemetry"]
    lines.append("## 4. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}` (全内部スレッド 1 固定) |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s` |")
    lines.append(f"| ピーク親・子合算 RSS | `{rg['peak_process_tree_rss_gib']:.4f} GiB` (警戒 `22.0 GiB` / 上限 `24.0 GiB`) |")
    lines.append(f"| システム最小空き RAM | `{rg['min_system_avail_ram_gib']:.4f} GiB` (下限 `10.0 GiB`) |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    return "\n".join(lines)


def run_evtopen_stage2_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    ledger_parquet_path: Path = DEFAULT_LEDGER_PARQUET,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
    n_boot: int = BOOT_N_RESAMPLES,
    block_length: int = BOOT_BLOCK_LENGTH,
    base_seed: int = BOOT_BASE_SEED,
    verify_gate1: bool = True,
    verify_expected_population: bool = True,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    if workers > 4:
        raise ValueError(f"Order enforces max_workers <= 4, got {workers}")

    t_start = time.perf_counter()
    gate1_results = verify_gate1_inputs(GATE1_REQUIRED_FILES) if verify_gate1 else []

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=repo_out_dir,
        label="gsr_evtopen_001_stage2",
        enforce_threads=True,
    )

    m1_metas: Dict[str, Any] = {}
    flat_audits: Dict[str, Any] = {}
    matrix_rows: List[Dict[str, Any]] = []
    grid_marginal_rows: List[Dict[str, Any]] = []
    phase_streaks_dd_rows: List[Dict[str, Any]] = []
    grid_summaries: Dict[str, Any] = {}

    with guard:
        guard.check(stage="load_stage1_ledger")
        ledger_df = pq.read_table(ledger_parquet_path).to_pandas()
        total_accepted = int(len(ledger_df))
        total_cont_pass = int(ledger_df["continuity_pass_6m"].astype(bool).sum())
        total_cont_fail = total_accepted - total_cont_pass

        if verify_expected_population:
            if (
                total_accepted != EXPECTED_STAGE1_POPULATION["total_accepted"]
                or total_cont_pass != EXPECTED_STAGE1_POPULATION["total_continuity_pass_6m"]
                or total_cont_fail != EXPECTED_STAGE1_POPULATION["total_continuity_fail_6m"]
            ):
                raise RuntimeError(
                    f"Stage 1 population mismatch: acc={total_accepted}, c6={total_cont_pass}, fail={total_cont_fail}"
                )

        seed_counter = 0
        for sym in SYMBOLS:
            guard.check(stage=f"load_m1_{sym}")
            m1_df, m1_meta = load_is_m1_open_series(sym, parquet_is_root)
            m1_metas[sym] = m1_meta

            ledger_sym = ledger_df.loc[ledger_df["symbol"] == sym].copy()
            df_nf, fl_audit = join_evtopen_opens_and_verify_flat(
                ledger_sym, m1_df, symbol=sym, pip_size=PIP_SIZES[sym]
            )
            flat_audits[sym] = fl_audit
            del m1_df, ledger_sym
            gc.collect()

            if verify_expected_population:
                exp_c6 = EXPECTED_STAGE1_POPULATION["by_symbol_continuity_pass_6m"][sym]
                if fl_audit["continuity_pass_6m"] != exp_c6:
                    raise RuntimeError(f"[{sym}] c6 mismatch: {fl_audit['continuity_pass_6m']} != {exp_c6}")

            for ev_id in EVENTS:
                ev_df = df_nf.loc[df_nf["event_id"] == ev_id].copy().reset_index(drop=True)
                for dir_mode in DIRECTION_MODES:
                    guard.check(stage=f"eval_{ev_id}_{sym}_{dir_mode}")
                    raw_col = f"raw_pips_{dir_mode}"
                    hs_col = f"net_hs_{dir_mode}"

                    # 1. Coarse 9-cell 2D grid + 9 pre-registered 1D disjoint marginals on ALL_NON_FLAT
                    gm_rows, g_sum = evaluate_9cell_and_marginals_for_stream(
                        ev_df, event_id=ev_id, symbol=sym, direction_mode=dir_mode
                    )
                    grid_marginal_rows.extend(gm_rows)
                    grid_summaries[f"{ev_id}|{sym}|{dir_mode}"] = g_sum

                    # 2. Evaluate all 3 pre-registered cohorts
                    cohort_masks = {
                        "ALL_NON_FLAT": np.ones(len(ev_df), dtype=bool),
                        "STRETCHED_GE_1_5_ATR": ev_df["pre_15m_move_atr"].to_numpy(dtype=np.float64) >= 1.50,
                        "STRETCHED_NORMAL_SPREAD": (
                            (ev_df["pre_15m_move_atr"].to_numpy(dtype=np.float64) >= 1.50)
                            & ev_df["normal_spread_flag"].to_numpy(dtype=bool)
                        ),
                    }

                    for coh_id in COHORT_IDS:
                        c_df = ev_df.loc[cohort_masks[coh_id]].copy().reset_index(drop=True)
                        raw_arr = c_df[raw_col].to_numpy(dtype=np.float64)
                        hs_arr = c_df[hs_col].to_numpy(dtype=np.float64)
                        n_c = int(raw_arr.size)

                        # Fixed friction via gsr_audit_core.stress_tests.friction_stress_test
                        _ = friction_stress_test(raw_arr, friction_levels=(0.0, 0.1, 0.2, 0.3), payoff=PAYOFF, eps=EPS)

                        s00 = compute_bo_stats_with_bonferroni(raw_arr, friction_pips=0.0)
                        s01 = compute_bo_stats_with_bonferroni(raw_arr, friction_pips=0.1)
                        s02 = compute_bo_stats_with_bonferroni(raw_arr, friction_pips=0.2)
                        s03 = compute_bo_stats_with_bonferroni(raw_arr, friction_pips=0.3)
                        shs = compute_bo_stats_with_bonferroni(hs_arr, friction_pips=0.0)

                        # WF split at +0.1p
                        yr_arr = c_df["year_utc"].to_numpy(dtype=np.int32)
                        s01_e = compute_bo_stats(raw_arr[yr_arr <= 2018], friction_pips=0.1, payoff=PAYOFF, eps=EPS)
                        s01_l = compute_bo_stats(raw_arr[yr_arr >= 2019], friction_pips=0.1, payoff=PAYOFF, eps=EPS)
                        wf_both_gt_be = bool(
                            s01_e["win_rate"] is not None
                            and s01_l["win_rate"] is not None
                            and s01_e["win_rate"] > BREAKEVEN_WR
                            and s01_l["win_rate"] > BREAKEVEN_WR
                        )

                        # Official 50,000 JPY Capital Simulation (+0.1p primary gate)
                        net_p01 = raw_arr - 0.1
                        cap = simulate_bo_standard(
                            net_p01,
                            is_wins_mask=False,
                            stake_jpy=STAKE_JPY,
                            initial_capital_jpy=INITIAL_CAPITAL_JPY,
                            payoff=PAYOFF,
                            eps=EPS,
                            max_dd_limit_pct=MAX_DD_LIMIT_PCT,
                        )
                        if not validate_official_eligibility(cap, label=f"{ev_id}/{sym}/{dir_mode}/{coh_id}"):
                            raise RuntimeError("Official capital eligibility check failed.")

                        wins_p01, _, _ = classify_bo_outcomes(net_p01, eps=EPS)
                        max_ws, max_ls = compute_max_streaks_bool(wins_p01)
                        ev_series = np.where(wins_p01, PAYOFF_WIN, PAYOFF_LOSS).astype(np.float64)

                        sc_seed = int(base_seed + seed_counter)
                        seed_counter += 1
                        boot_ev = block_bootstrap_test(
                            ev_series, n_resamples=n_boot, block_size=block_length, seed=sc_seed, max_workers=1, guard=guard
                        ) if n_c > 0 else {"ci_lower_975": None, "p_value_le_zero": None}
                        boot_mdd = fast_stationary_block_bootstrap_mdd_bo(
                            net_p01, block_length=block_length, n_boot=n_boot, seed=sc_seed
                        )

                        # Mechanical Pass Gates
                        gate2_pass = bool(s01["beats_be_clb975_t"])
                        gate3_pass = bool(
                            wf_both_gt_be
                            and (g_sum["cells_ev_gt_0_n_ge_30"] >= 2)
                            and (not g_sum["pseudo_plateau_warning"])
                        )
                        gate5_pass = bool(
                            (s02["win_rate"] is not None and s02["win_rate"] > BREAKEVEN_WR)
                            and (shs["win_rate"] is not None and shs["win_rate"] > BREAKEVEN_WR)
                            and (not bool(cap["ruined"]))
                            and bool(cap["dd_within_limit"])
                        )
                        verdict = (
                            "ADOPT_FOR_SPARK_AUDIT"
                            if (gate2_pass and gate3_pass and gate5_pass)
                            else "IS_FAIL_CANDIDATE_REJECT"
                        )

                        matrix_rows.append(
                            {
                                "event_id": ev_id,
                                "symbol": sym,
                                "tier": "PRIMARY" if sym in PRIMARY_SYMBOLS else "SECONDARY",
                                "direction_mode": dir_mode,
                                "cohort_id": coh_id,
                                "n": n_c,
                                "wins_p01": int(s01["wins"]),
                                "strict_losses_p01": int(s01["strict_losses"]),
                                "draws_as_lose_p01": int(s01["draws_as_lose"]),
                                "wr_p00": s00["win_rate"],
                                "ev_p00": s00["ev"],
                                "clb_p00": s00["clb_975_ev_t"],
                                "wr_p01": s01["win_rate"],
                                "ev_p01": s01["ev"],
                                "hac_se_p01": s01["se_hac_ev"],
                                "clb_p01": s01["clb_975_ev_t"],
                                "clb_bonf24_p01": s01["clb_bonf_ev_t"],
                                "bonf24_pass_p01": bool(s01["beats_be_clb_bonf_t"]),
                                "boot_ev_ci_lower_975": boot_ev["ci_lower_975"],
                                "wr_p02": s02["win_rate"],
                                "ev_p02": s02["ev"],
                                "clb_p02": s02["clb_975_ev_t"],
                                "wr_p03": s03["win_rate"],
                                "ev_p03": s03["ev"],
                                "wr_hs": shs["win_rate"],
                                "ev_hs": shs["ev"],
                                "clb_hs": shs["clb_975_ev_t"],
                                "wf_early_n": int(s01_e["n"]),
                                "wf_early_wr_p01": s01_e["win_rate"],
                                "wf_early_ev_p01": s01_e["ev"],
                                "wf_late_n": int(s01_l["n"]),
                                "wf_late_wr_p01": s01_l["win_rate"],
                                "wf_late_ev_p01": s01_l["ev"],
                                "wf_both_gt_be": wf_both_gt_be,
                                "grid9_ev_pos_cells_n30": g_sum["cells_ev_gt_0_n_ge_30"],
                                "grid9_clb_pos_cells_n30": g_sum["cells_clb_gt_0_n_ge_30"],
                                "grid9_pseudo_warning": g_sum["pseudo_plateau_warning"],
                                "max_win_streak_p01": max_ws,
                                "max_loss_streak_p01": max_ls,
                                "official_executed_trades": int(cap["executed_trades"]),
                                "official_final_capital_jpy": round(float(cap["final_capital_jpy"]), 2),
                                "official_max_dd_jpy": round(float(cap["max_dd_jpy"]), 2),
                                "official_max_dd_pct": round(float(cap["max_dd_pct"]), 4),
                                "dd_within_25pct": bool(cap["dd_within_limit"]),
                                "ruin_flag": bool(cap["ruined"]),
                                "ruin_trade_index": cap["halt_trade_index"],
                                "boot_mdd_p50_pct": boot_mdd["mdd_p50_pct"],
                                "boot_mdd_p95_pct": boot_mdd["mdd_p95_pct"],
                                "boot_mdd_p99_pct": boot_mdd["mdd_p99_pct"],
                                "boot_prob_ruin": boot_mdd["prob_ruin"],
                                "gate2_pass": gate2_pass,
                                "gate3_pass": gate3_pass,
                                "gate5_pass": gate5_pass,
                                "provisional_verdict": verdict,
                            }
                        )

                        # 3. Phase (k=1..5) & Master-Sheet Compatible Streaks/DD/Monthly details on STRETCHED_GE_1_5_ATR
                        if coh_id == "STRETCHED_GE_1_5_ATR" and n_c > 0:
                            # Minute-by-minute phase k=1..5
                            for k in range(1, 6):
                                k_arr_all = c_df[f"raw_k{k}m_{dir_mode}"].to_numpy(dtype=np.float64)
                                k_arr = k_arr_all[np.isfinite(k_arr_all)]
                                sk00 = compute_bo_stats(k_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
                                sk01 = compute_bo_stats(k_arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
                                phase_streaks_dd_rows.append(
                                    {
                                        "event_id": ev_id, "symbol": sym, "direction_mode": dir_mode, "cohort_id": coh_id,
                                        "record_type": "PHASE_1TO5M", "key_1": f"k={k}m", "key_2": "",
                                        "n": int(sk01["n"]), "value_1": sk00["win_rate"], "value_2": sk01["win_rate"],
                                        "value_3": sk01["ev"], "value_4": sk01["clb_975_ev_t"],
                                        "start_utc": "", "end_utc": "", "flag_note": f"missing={n_c - int(sk01['n'])}",
                                    }
                                )

                            # RLE Streaks (WIN & LOSE)
                            e_utc_list = c_df["entry_ts_utc"].astype(str).tolist()
                            s_rle = compute_rle_streak_histogram(
                                wins_p01, e_utc_list, case_id=WEEK_ID, candidate_id=f"{CANDIDATE_ID}_{ev_id}_{dir_mode}", symbol=sym
                            )
                            for sr in s_rle:
                                phase_streaks_dd_rows.append(
                                    {
                                        "event_id": ev_id, "symbol": sym, "direction_mode": dir_mode, "cohort_id": coh_id,
                                        "record_type": "STREAK_HIST_RLE", "key_1": sr["streak_type"], "key_2": f"k={sr['streak_length_k']}",
                                        "n": sr["occurrence_count"], "value_1": sr["total_trades_in_streak"],
                                        "value_2": sr["share_of_type_trades_pct"], "value_3": sr["max_streak_for_series"],
                                        "value_4": None, "start_utc": sr["max_streak_start_utc"], "end_utc": sr["max_streak_end_utc"],
                                        "flag_note": "",
                                    }
                                )

                            # Top-5 DD points (OFFICIAL & UNBOUNDED)
                            dd_eps, _ = compute_drawdown_points_both_modes(
                                net_p01, e_utc_list, case_id=WEEK_ID, candidate_id=f"{CANDIDATE_ID}_{ev_id}_{dir_mode}", symbol=sym
                            )
                            for de in dd_eps:
                                phase_streaks_dd_rows.append(
                                    {
                                        "event_id": ev_id, "symbol": sym, "direction_mode": dir_mode, "cohort_id": coh_id,
                                        "record_type": f"DD_{de['sim_mode']}", "key_1": f"rank={de['dd_rank']}", "key_2": de["recovery_utc"],
                                        "n": de["dd_trades_count"], "value_1": de["dd_jpy"], "value_2": de["dd_pct_of_peak"],
                                        "value_3": de["peak_equity_jpy"], "value_4": de["trough_equity_jpy"],
                                        "start_utc": de["peak_utc"], "end_utc": de["trough_utc"],
                                        "flag_note": f"ruin={de['ruin_flag']};idx={de['ruin_trade_idx']}",
                                    }
                                )

                            # Monthly winrate summary rows (same schema metrics as TASK_A)
                            m_rows = compute_monthly_winrates(
                                net_p01, c_df["entry_ts_ms"].to_numpy(dtype=np.int64),
                                case_id=WEEK_ID, candidate_id=f"{CANDIDATE_ID}_{ev_id}_{dir_mode}", symbol=sym,
                            )
                            for mr in m_rows:
                                phase_streaks_dd_rows.append(
                                    {
                                        "event_id": ev_id, "symbol": sym, "direction_mode": dir_mode, "cohort_id": coh_id,
                                        "record_type": "MONTHLY_WR", "key_1": mr["year_month"], "key_2": f"W{mr['monthly_max_win_streak']}/L{mr['monthly_max_loss_streak']}",
                                        "n": mr["n"], "value_1": mr["win_rate_pct"], "value_2": mr["ev"],
                                        "value_3": mr["monthly_pnl_jpy"], "value_4": mr["wins"],
                                        "start_utc": "", "end_utc": "", "flag_note": f"draws={mr['draws_as_lose']}",
                                    }
                                )

        del ledger_df
        gc.collect()

    telemetry = guard.telemetry()
    telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    passing_rows = [r for r in matrix_rows if r["provisional_verdict"] == "ADOPT_FOR_SPARK_AUDIT"]
    ranked_all = sorted(
        matrix_rows,
        key=lambda r: (r["clb_p01"] if r["clb_p01"] is not None else -1e9, r["ev_p01"] if r["ev_p01"] is not None else -1e9),
        reverse=True,
    )
    overall_verdict = "ADOPT_FOR_SPARK_AUDIT" if len(passing_rows) > 0 else "IS_FAIL_CANDIDATE_REJECT"

    tot_nf = sum(flat_audits[s]["evaluated_non_flat"] for s in SYMBOLS)
    tot_fl = sum(flat_audits[s]["excluded_flat_zero"] for s in SYMBOLS)
    assert tot_nf + tot_fl == total_cont_pass

    generated_at_jst = datetime.now(JST).isoformat()
    summary_payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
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
        "m1_parquet_audit": m1_metas,
        "gate1_verified": verify_gate1,
        "gate1_inputs": gate1_results,
        "config": {
            "events": list(EVENTS),
            "symbols": list(SYMBOLS),
            "direction_modes": list(DIRECTION_MODES),
            "cohorts": list(COHORT_IDS),
            "bonferroni_m": BONFERRONI_M,
            "max_workers": workers,
            "payoff": PAYOFF,
            "breakeven_wr": BREAKEVEN_WR,
            "eps": EPS,
            "block_bootstrap": {"block_length": block_length, "n_boot": n_boot, "base_seed": base_seed},
        },
        "population": {
            "total_accepted": total_accepted,
            "total_continuity_pass_6m": total_cont_pass,
            "total_continuity_fail_6m": total_cont_fail,
            "total_evaluated_non_flat": tot_nf,
            "total_excluded_flat_zero": tot_fl,
            "by_symbol_flat_audit": flat_audits,
            "conservation_verified": True,
        },
        "overall_provisional_verdict": overall_verdict,
        "passing_candidates_count": len(passing_rows),
        "passing_candidates": passing_rows,
        "top10_by_clb_p01": ranked_all[:10],
        "matrix_rows": matrix_rows,
        "grid_9cell_summaries": grid_summaries,
        "resource_guard_telemetry": telemetry,
    }

    p_mat_csv = repo_out_dir / "stage2_evtopen001_matrix_and_capital_gsr_2027w02.csv"
    p_gm_csv = repo_out_dir / "stage2_evtopen001_9cell_and_marginals_gsr_2027w02.csv"
    p_psd_csv = repo_out_dir / "stage2_evtopen001_phase_and_streaks_dd_gsr_2027w02.csv"
    p_report_md = repo_out_dir / "GSR-2027W02_Stage2_EVTOPEN001_Report.md"
    p_summary_json = repo_out_dir / "stage2_results_summary_gsr_evtopen_001.json"
    p_handover_json = repo_out_dir / "spark_audit_handover_manifest_gsr_evtopen_001.json"

    df_mat = pd.DataFrame(matrix_rows)
    df_gm = pd.DataFrame(grid_marginal_rows)
    df_psd = pd.DataFrame(phase_streaks_dd_rows)

    sha_mat = _write_lf_csv(df_mat, p_mat_csv)
    sha_gm = _write_lf_csv(df_gm, p_gm_csv)
    sha_psd = _write_lf_csv(df_psd, p_psd_csv)
    sha_report = _write_lf_text(render_evtopen_stage2_report(summary_payload), p_report_md)

    summary_payload["output_artifacts"] = {
        p_mat_csv.name: {"path": str(p_mat_csv), "rows": len(df_mat), "size_bytes": p_mat_csv.stat().st_size, "sha256": sha_mat},
        p_gm_csv.name: {"path": str(p_gm_csv), "rows": len(df_gm), "size_bytes": p_gm_csv.stat().st_size, "sha256": sha_gm},
        p_psd_csv.name: {"path": str(p_psd_csv), "rows": len(df_psd), "size_bytes": p_psd_csv.stat().st_size, "sha256": sha_psd},
        p_report_md.name: {"path": str(p_report_md), "size_bytes": p_report_md.stat().st_size, "sha256": sha_report},
    }
    sha_summary = write_strict_json(p_summary_json, summary_payload)

    handover_payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "generated_at_jst": generated_at_jst,
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "overall_provisional_verdict": overall_verdict,
        "passing_candidates_count": len(passing_rows),
        "passing_candidates": passing_rows,
        "top10_by_clb_p01": ranked_all[:10],
        "gate1_inputs_verified": gate1_results,
        "stage2_script": {"path": str(Path(__file__).resolve()), "sha256": compute_sha256(Path(__file__).resolve())},
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "canonical_artifacts_repo": {
            p_summary_json.name: {"path": str(p_summary_json), "size_bytes": p_summary_json.stat().st_size, "sha256": sha_summary},
            p_report_md.name: {"path": str(p_report_md), "size_bytes": p_report_md.stat().st_size, "sha256": sha_report},
            p_mat_csv.name: {"path": str(p_mat_csv), "rows": len(df_mat), "size_bytes": p_mat_csv.stat().st_size, "sha256": sha_mat},
            p_gm_csv.name: {"path": str(p_gm_csv), "rows": len(df_gm), "size_bytes": p_gm_csv.stat().st_size, "sha256": sha_gm},
            p_psd_csv.name: {"path": str(p_psd_csv), "rows": len(df_psd), "size_bytes": p_psd_csv.stat().st_size, "sha256": sha_psd},
        },
        "resource_guard_telemetry": telemetry,
    }
    sha_handover = write_strict_json(p_handover_json, handover_payload)

    drive_sync: Dict[str, Any] = {}
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p, exp_sha in (
            (p_summary_json, sha_summary),
            (p_handover_json, sha_handover),
            (p_report_md, sha_report),
            (p_mat_csv, sha_mat),
            (p_gm_csv, sha_gm),
            (p_psd_csv, sha_psd),
        ):
            dst_p = drive_stage2_dir / src_p.name
            shutil.copyfile(src_p, dst_p)
            dst_sha = compute_sha256(dst_p)
            if dst_sha != exp_sha:
                raise RuntimeError(f"Drive Stage 2 sync mismatch for {src_p.name}: {exp_sha} != {dst_sha}")
            drive_sync[src_p.name] = {"path": str(dst_p), "size_bytes": dst_p.stat().st_size, "sha256": dst_sha}

    return {
        "order_id": ORDER_ID,
        "overall_provisional_verdict": overall_verdict,
        "passing_candidates_count": len(passing_rows),
        "hashes": {
            p_summary_json.name: sha_summary,
            p_handover_json.name: sha_handover,
            p_report_md.name: sha_report,
            p_mat_csv.name: sha_mat,
            p_gm_csv.name: sha_gm,
            p_psd_csv.name: sha_psd,
        },
        "row_counts": {
            p_mat_csv.name: len(df_mat),
            p_gm_csv.name: len(df_gm),
            p_psd_csv.name: len(df_psd),
        },
        "drive_sync_count": len(drive_sync),
        "telemetry": telemetry,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="GSR-EVTOPEN-001 Stage 2 IS Evaluator")
    p.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    p.add_argument("--ledger-parquet", type=Path, default=DEFAULT_LEDGER_PARQUET)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--drive-stage2-dir", type=Path, default=DEFAULT_DRIVE_STAGE2_DIR)
    p.add_argument("--no-drive-sync", action="store_true")
    p.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    p.add_argument("--n-boot", type=int, default=BOOT_N_RESAMPLES)
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_evtopen_stage2_pipeline(
        parquet_is_root=args.parquet_is_root,
        ledger_parquet_path=args.ledger_parquet,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        max_workers=args.max_workers,
        n_boot=args.n_boot,
    )
    print(dumps_strict_json(res))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
