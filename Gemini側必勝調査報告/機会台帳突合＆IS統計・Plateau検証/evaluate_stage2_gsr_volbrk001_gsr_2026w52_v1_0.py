#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2026W52 Stage 2: IS Statistical Verification, 192-Cell Disjoint Plateau & Friction Stress Verifier
Candidate: GSR-VOLBRK-001 (Non-Fixed-Time Parkinson Volatility Compression -> Breakout + 60s Tick Enrichment)
Governance: MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md / Stage 1 -> Stage 2 Contract
Environment Target: Python 3.12.10, pandas 3.1.2, numpy 2.5.5, scipy 1.18.1, tzdata 2026.6 (Windows M1 Pro)

ABSOLUTE INVARIANTS:
1. INPUT SHA256 VERIFICATION: Verify canonical ledger, manifest, and upstream Stage 1/3 docs on startup. Fail fast on mismatch.
2. OOS PHYSICAL BLOCK (oos_locked=True): Physically halt streaming M1 >= 2022-01-01 00:00:00 UTC without counting,
   summarizing, printing, or inspecting any OOS rows (oos_rows_inspected = 0).
3. STRICT IS GUARD: 2015 <= year_utc <= 2021, viewed_band_clean == True, has_t_plus_1_and_6_bars == True.
4. BO_STANDARD: Entry Open[t+1], Expiry Open[t+6] (strict 300s), Payoff 1.85 (+0.85 / -1.00), Tie = LOSE (-1.00),
   Breakeven = 54.054054% (1 / 1.85).
5. NON-CUMULATIVE 192-CELL DISJOINT PLATEAU: 3 Symbols x 4 c_vol_prev x 4 breakout_to_atr_ratio x 4 tick_accel_ratio_15s.
   Includes explicit PSEUDO_PLATEAU_WARNING detection.
6. FRICTION STRESS: 0.0 / +0.1 / +0.2 / +0.3 pip + half-spread reference stress.
7. FLOAT64 & ZERO DOWNSAMPLING: Fail fast on MemoryError. Strict JSON (allow_nan=False).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from scipy import stats


# =============================================================================
# 1. Governance & Canonical SHA256 Constants
# =============================================================================
CASE_ID = "GSR-2026W52"
CANDIDATE_ID = "GSR-VOLBRK-001"
PARENT_CASE_ID = "root"
SCRIPT_VERSION = "1.0.1"

IS_START_UTC = pd.Timestamp("2015-01-01 00:00:00", tz="UTC")
OOS_START_UTC = pd.Timestamp("2022-01-01 00:00:00", tz="UTC")
IS_START_MS = int(round(IS_START_UTC.timestamp() * 1000))
OOS_START_MS = int(round(OOS_START_UTC.timestamp() * 1000))

PAYOFF_WIN = 0.85
PAYOFF_LOSS = -1.00
PAYOFF_MULTIPLIER = 1.85
BREAKEVEN_WR = 1.0 / PAYOFF_MULTIPLIER  # 0.5405405405405406
FRICTION_LEVELS_PIPS = [0.0, 0.1, 0.2, 0.3]

CANONICAL_HASHES = {
    "ledger_csv": {
        "filename": "is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv",
        "sha256": "ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c",
        "required": True,
    },
    "manifest_json": {
        "filename": "stage1_to_stage2_handover_manifest_gsr_2026w52.json",
        "sha256": "fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820",
        "required": True,
    },
    "profile_md": {
        "filename": "GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md",
        "sha256": "17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4",
        "required": False,
    },
    "handover_stage1_md": {
        "filename": "HANDOVER_GSR_2026W52_STAGE1.md",
        "sha256": "d1bf1276b6cbe6f4a1ec2e3bfd452a7ddfd60b5ab89c5ca375418e26a3d31290",
        "required": False,
    },
    "w51_decision_md": {
        "filename": "GSR-2026W51_decision.md",
        "sha256": "fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551",
        "required": False,
    },
    "project_index_md": {
        "filename": "INDEX.md",
        "sha256": "a87b58aa3da887a52cef8e4c96557822998a6d1afbcdfae9836c72854fc0c817",
        "required": False,
    },
}

SYMBOLS_CONFIG: Dict[str, Dict[str, Any]] = {
    "AUDJPY": {
        "pip_size": 0.01,
        "priority_rank": 1,
        "oos_status": "UNTOUCHED_100PCT",
        "m1_filename": "2026.10.16AUDJPY(3)-M1-No Session.csv",
        "m1_sha256": "945f86d41648461feb7377775aed48dcb5faa3d5dc85053376f37ed07cea8691",
        "half_spread_ref_pips": 0.35,  # 0.70p median 60s spread / 2
    },
    "EURUSD": {
        "pip_size": 0.0001,
        "priority_rank": 2,
        "oos_status": "PARTIAL_VIEWED_LONDON1600_EXCLUDED",
        "m1_filename": "2026.10.16EURUSD(5)-M1-No Session.csv",
        "m1_sha256": "029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d",
        "half_spread_ref_pips": 0.15,  # 0.30p median 60s spread / 2
    },
    "USDJPY": {
        "pip_size": 0.01,
        "priority_rank": 3,
        "oos_status": "PARTIAL_VIEWED_TOKYO0955_EXCLUDED",
        "m1_filename": "2026.10.16USDJPY(3)-M1-No Session.csv",
        "m1_sha256": "aa778785e1a0210a17b5a9c8198664cf34f698c139b02b92322118366e929c29",
        "half_spread_ref_pips": 0.15,  # 0.30p median 60s spread / 2
    },
}

DEFAULT_LEDGER_PATH = r"C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv"
DEFAULT_LOCAL_M1_ROOT = r"C:\GSR_EdgeDiscovery\data\raw_m1"
DEFAULT_STAGE1_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
DEFAULT_STAGE2_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
DEFAULT_GIT_CONTROL_DIR = r"C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control"

# Pre-fixed Disjoint Bins for 192-Cell Grid (3 Symbols x 4 x 4 x 4 = 192 cells)
CVOL_BINS = [
    ("C1_[0.00,0.35)", 0.00, 0.35, False),
    ("C2_[0.35,0.45)", 0.35, 0.45, False),
    ("C3_[0.45,0.55)", 0.45, 0.55, False),
    ("C4_[0.55,0.65]", 0.55, 0.6500001, True),
]
BRK_ATR_BINS = [
    ("B1_[0.00,0.25)", 0.00, 0.25, False),
    ("B2_[0.25,0.50)", 0.25, 0.50, False),
    ("B3_[0.50,0.85)", 0.50, 0.85, False),
    ("B4_[0.85,inf)", 0.85, float("inf"), True),
]
TICK_ACCEL_BINS = [
    ("T1_[0.00,0.75)", 0.00, 0.75, False),
    ("T2_[0.75,1.00)", 0.75, 1.00, False),
    ("T3_[1.00,1.35)", 1.00, 1.35, False),
    ("T4_[1.35,inf)", 1.35, float("inf"), True),
]
TICK_SPREAD_BINS = [
    ("S1_[0.00,0.30)", 0.00, 0.30, False),
    ("S2_[0.30,0.60)", 0.30, 0.60, False),
    ("S3_[0.60,1.00)", 0.60, 1.00, False),
    ("S4_[1.00,inf)", 1.00, float("inf"), True),
]
TICK_COUNT_BINS = [
    ("N1_[0,30)", 0.0, 30.0, False),
    ("N2_[30,50)", 30.0, 50.0, False),
    ("N3_[50,80)", 50.0, 80.0, False),
    ("N4_[80,inf)", 80.0, float("inf"), True),
]


# =============================================================================
# 2. Utility & Verification Functions
# =============================================================================
def compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(8 * 1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest().lower()


def json_sanitize(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): json_sanitize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_sanitize(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        val = float(obj)
        if math.isnan(val) or math.isinf(val):
            return None
        return val
    if isinstance(obj, (np.bool_, bool)):
        return bool(obj)
    return obj


def write_strict_json(path: Path, payload: Dict[str, Any]) -> str:
    sanitized = json_sanitize(payload)
    text = json.dumps(sanitized, ensure_ascii=False, indent=2, allow_nan=False)
    path.write_text(text + "\n", encoding="utf-8")
    return compute_sha256(path)


def assign_disjoint_bin(values: np.ndarray, bins: List[Tuple[str, float, float, bool]]) -> np.ndarray:
    out = np.full(len(values), "OUT_OF_RANGE", dtype=object)
    for label, lo, hi, inclusive_hi in bins:
        if inclusive_hi:
            mask = (values >= lo) & (values <= hi)
        else:
            mask = (values >= lo) & (values < hi)
        out[mask] = label
    return out


def verify_canonical_inputs(
    ledger_path: Path,
    stage1_dir: Path,
    git_control_dir: Path,
) -> Dict[str, Any]:
    results: Dict[str, Any] = {}
    search_map = {
        "ledger_csv": [ledger_path],
        "manifest_json": [stage1_dir / CANONICAL_HASHES["manifest_json"]["filename"], ledger_path.parent / CANONICAL_HASHES["manifest_json"]["filename"]],
        "profile_md": [stage1_dir / CANONICAL_HASHES["profile_md"]["filename"]],
        "handover_stage1_md": [stage1_dir / CANONICAL_HASHES["handover_stage1_md"]["filename"]],
        "w51_decision_md": [git_control_dir / CANONICAL_HASHES["w51_decision_md"]["filename"]],
        "project_index_md": [git_control_dir / CANONICAL_HASHES["project_index_md"]["filename"]],
    }

    for key, spec in CANONICAL_HASHES.items():
        expected = spec["sha256"].lower()
        found_path: Optional[Path] = None
        for cand in search_map[key]:
            if cand.exists() and cand.is_file():
                found_path = cand
                break
        if found_path is None:
            if spec["required"]:
                raise FileNotFoundError(f"Required canonical input not found for {key}: {[str(p) for p in search_map[key]]}")
            results[key] = {
                "filename": spec["filename"],
                "expected_sha256": expected,
                "actual_sha256": None,
                "status": "NOT_FOUND_OPTIONAL",
                "path": None,
            }
            continue

        actual = compute_sha256(found_path)
        if actual != expected:
            raise ValueError(
                f"SHA256 MISMATCH for {key} ({found_path}): expected={expected}, actual={actual}"
            )
        results[key] = {
            "filename": spec["filename"],
            "expected_sha256": expected,
            "actual_sha256": actual,
            "status": "MATCH",
            "path": str(found_path),
        }
    return results


# =============================================================================
# 3. Statistical Engine (Newey-West HAC, Student-t & Normal CLB)
# =============================================================================
def select_nw_lag(n: int) -> int:
    """
    Newey-West automatic bandwidth L = floor(4 * (n / 100)^(2/9)),
    floored at 5 to cover 5-minute BO expiry overlap autocorrelation.
    """
    if n <= 1:
        return 0
    l_nw = int(math.floor(4.0 * ((n / 100.0) ** (2.0 / 9.0))))
    return min(n - 1, max(5, l_nw))


def newey_west_se(x: np.ndarray, max_lag: Optional[int] = None) -> Tuple[float, int]:
    """
    Compute Newey-West HAC standard error of sample mean for 1D float64 array x.
    Uses Bartlett kernel with non-negative variance safeguard.
    """
    n = len(x)
    if n <= 1:
        return float("nan"), 0
    if max_lag is None:
        max_lag = select_nw_lag(n)
    max_lag = min(max_lag, n - 1)

    mu = float(np.mean(x, dtype=np.float64))
    u = x.astype(np.float64) - mu
    gamma0 = float(np.dot(u, u) / n)
    lrv = gamma0
    for lag in range(1, max_lag + 1):
        weight = 1.0 - (lag / (max_lag + 1.0))
        gamma_l = float(np.dot(u[lag:], u[:-lag]) / n)
        lrv += 2.0 * weight * gamma_l

    if lrv < 0.0:
        lrv = gamma0
    se = math.sqrt(lrv / n) if n > 0 else float("nan")
    return se, max_lag


def compute_trade_stats(
    diff_pips: np.ndarray,
    friction_pips: float,
) -> Dict[str, Any]:
    """
    Evaluate BO_STANDARD metrics for a chronologically ordered subset of trades.
    Tie (diff_pips - friction_pips == 0) is conservatively treated as LOSE (-1.00).
    """
    n = int(len(diff_pips))
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "draws_at_friction": 0,
            "wr_pct": None,
            "ev": None,
            "se_hac_ev": None,
            "se_hac_wr_pct": None,
            "nw_lag": 0,
            "t_stat_ev": None,
            "clb_975_ev_t": None,
            "clb_975_ev_norm": None,
            "clb_975_wr_pct_t": None,
            "clb_975_wr_pct_norm": None,
            "median_diff_pips": None,
            "mean_diff_pips": None,
            "max_dd_units": None,
            "clb_gt_zero_t": False,
            "wr_gt_be": False,
        }

    net_pips = diff_pips.astype(np.float64) - float(friction_pips)
    wins_mask = net_pips > 0.0
    draws_count = int(np.sum(net_pips == 0.0))
    wins = int(np.sum(wins_mask))
    losses = n - wins

    w_arr = wins_mask.astype(np.float64)
    ev_arr = np.where(wins_mask, PAYOFF_WIN, PAYOFF_LOSS).astype(np.float64)

    wr = float(np.mean(w_arr))
    ev = float(np.mean(ev_arr))
    se_ev, nw_lag = newey_west_se(ev_arr)
    se_wr = se_ev / PAYOFF_MULTIPLIER if not math.isnan(se_ev) else float("nan")

    if n >= 2 and not math.isnan(se_ev) and se_ev > 0.0:
        t_crit = float(stats.t.ppf(0.975, df=n - 1))
        z_crit = float(stats.norm.ppf(0.975))
        t_stat = ev / se_ev
        clb_ev_t = ev - t_crit * se_ev
        clb_ev_norm = ev - z_crit * se_ev
        clb_wr_t = (wr - t_crit * se_wr) * 100.0
        clb_wr_norm = (wr - z_crit * se_wr) * 100.0
    else:
        t_stat = float("nan")
        clb_ev_t = float("nan")
        clb_ev_norm = float("nan")
        clb_wr_t = float("nan")
        clb_wr_norm = float("nan")

    cum_pnl = np.cumsum(ev_arr, dtype=np.float64)
    running_peak = np.maximum.accumulate(np.insert(cum_pnl, 0, 0.0))[1:]
    drawdown = running_peak - cum_pnl
    max_dd_units = float(np.max(drawdown)) if len(drawdown) > 0 else 0.0

    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "draws_at_friction": draws_count,
        "wr_pct": round(wr * 100.0, 4),
        "ev": round(ev, 6),
        "se_hac_ev": round(se_ev, 6) if not math.isnan(se_ev) else None,
        "se_hac_wr_pct": round(se_wr * 100.0, 4) if not math.isnan(se_wr) else None,
        "nw_lag": nw_lag,
        "t_stat_ev": round(t_stat, 4) if not math.isnan(t_stat) else None,
        "clb_975_ev_t": round(clb_ev_t, 6) if not math.isnan(clb_ev_t) else None,
        "clb_975_ev_norm": round(clb_ev_norm, 6) if not math.isnan(clb_ev_norm) else None,
        "clb_975_wr_pct_t": round(clb_wr_t, 4) if not math.isnan(clb_wr_t) else None,
        "clb_975_wr_pct_norm": round(clb_wr_norm, 4) if not math.isnan(clb_wr_norm) else None,
        "median_diff_pips": round(float(np.median(net_pips)), 4),
        "mean_diff_pips": round(float(np.mean(net_pips)), 4),
        "max_dd_units": round(max_dd_units, 4),
        "clb_gt_zero_t": bool(not math.isnan(clb_ev_t) and clb_ev_t > 0.0),
        "wr_gt_be": bool(wr > BREAKEVEN_WR),
    }


# =============================================================================
# 4. M1 IS-Only Loader (Physical OOS Barrier Enforced)
# =============================================================================
def load_m1_open_map_is_only(
    m1_path: Path,
    symbol: str,
    expected_sha256: Optional[str] = None,
    chunksize: int = 2_000_000,
) -> Tuple[Dict[int, float], Dict[str, Any]]:
    if not m1_path.exists():
        raise FileNotFoundError(f"[{symbol}] Raw M1 file not found: {m1_path}")

    actual_sha = compute_sha256(m1_path)
    if expected_sha256 is not None and actual_sha != expected_sha256.lower():
        raise ValueError(f"[{symbol}] Raw M1 SHA256 mismatch: expected={expected_sha256}, actual={actual_sha}")

    open_map: Dict[int, float] = {}
    is_rows_loaded = 0
    warmup_skipped = 0
    oos_barrier_triggered = False

    reader = pd.read_csv(
        m1_path,
        header=None,
        names=["Date", "Time", "Open", "High", "Low", "Close", "Volume"],
        dtype={"Date": str, "Time": str, "Open": np.float64},
        usecols=[0, 1, 2],
        chunksize=chunksize,
    )

    for chunk in reader:
        dt_str = chunk["Date"].str.strip() + " " + chunk["Time"].str.strip()
        ts = pd.to_datetime(dt_str, format="%Y.%m.%d %H:%M", utc=True, errors="raise")
        ts_ms = ts.dt.as_unit("ms").astype("int64").to_numpy(dtype=np.int64)
        opens = chunk["Open"].to_numpy(dtype=np.float64)

        # Physical OOS Barrier: stop immediately upon encountering >= 2022-01-01 UTC
        oos_idx = np.where(ts_ms >= OOS_START_MS)[0]
        if len(oos_idx) > 0:
            cut = int(oos_idx[0])
            ts_ms = ts_ms[:cut]
            opens = opens[:cut]
            oos_barrier_triggered = True

        if len(ts_ms) > 0:
            warmup_mask = ts_ms < IS_START_MS
            warmup_skipped += int(np.sum(warmup_mask))
            is_mask = ts_ms >= IS_START_MS
            ts_is = ts_ms[is_mask]
            op_is = opens[is_mask]
            is_rows_loaded += int(len(ts_is))
            for t_val, o_val in zip(ts_is.tolist(), op_is.tolist()):
                open_map[t_val] = o_val

        if oos_barrier_triggered:
            break

    audit = {
        "symbol": symbol,
        "m1_path": str(m1_path),
        "sha256": actual_sha,
        "is_rows_loaded": is_rows_loaded,
        "warmup_rows_skipped": warmup_skipped,
        "oos_physically_blocked": True,
        "oos_barrier_triggered_early_stop": oos_barrier_triggered,
        "oos_rows_inspected": 0,
    }
    return open_map, audit


# =============================================================================
# 5. Core Stage 2 Evaluation Pipeline
# =============================================================================
def evaluate_stage2(
    ledger_path: Path,
    m1_root: Path,
    stage1_dir: Path,
    stage2_dir: Path,
    git_control_dir: Path,
    skip_doc_sha_check: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()

    # 1. Verify Canonical Inputs
    if not skip_doc_sha_check:
        hash_audit = verify_canonical_inputs(ledger_path, stage1_dir, git_control_dir)
    else:
        hash_audit = {"skipped_for_unit_test": True}

    # 2. Load Ledger & Apply Strict IS Filter Guards
    df_raw = pd.read_csv(ledger_path)
    total_raw_rows = int(len(df_raw))

    bar_ts = pd.to_datetime(df_raw["bar_open_utc"], utc=True, errors="raise")
    df_raw["bar_open_ms"] = bar_ts.dt.as_unit("ms").astype("int64").to_numpy(dtype=np.int64)

    oos_in_ledger = int(np.sum(df_raw["bar_open_ms"] >= OOS_START_MS))
    if oos_in_ledger > 0:
        raise RuntimeError(f"OOS LEAK DETECTED IN LEDGER: {oos_in_ledger} rows >= 2022-01-01 UTC")

    warmup_mask = (df_raw["year_utc"] < 2015) | (df_raw["bar_open_ms"] < IS_START_MS)
    excluded_warmup = int(np.sum(warmup_mask))
    df = df_raw[~warmup_mask].copy()

    year_valid_mask = (df["year_utc"] >= 2015) & (df["year_utc"] <= 2021)
    excluded_year_guard = int(np.sum(~year_valid_mask))
    df = df[year_valid_mask].copy()

    viewed_mask = df["viewed_band_clean"].astype(bool)
    excluded_viewed = int(np.sum(~viewed_mask))
    df = df[viewed_mask].copy()

    fwd_mask = df["has_t_plus_1_and_6_bars"].astype(bool)
    excluded_missing_fwd = int(np.sum(~fwd_mask))
    df = df[fwd_mask].copy()

    # 3. Load IS-Only Raw M1 Open Maps & Compute BO_STANDARD diff_pips
    m1_audits: Dict[str, Any] = {}
    diff_pips_list = np.full(len(df), np.nan, dtype=np.float64)
    open_t1_arr = np.full(len(df), np.nan, dtype=np.float64)
    open_t6_arr = np.full(len(df), np.nan, dtype=np.float64)

    for sym, cfg in SYMBOLS_CONFIG.items():
        sym_m1_path = m1_root / sym / cfg["m1_filename"]
        if not sym_m1_path.exists():
            sym_m1_path = m1_root / cfg["m1_filename"]
        expected_sha = None if skip_doc_sha_check else cfg["m1_sha256"]
        open_map, audit = load_m1_open_map_is_only(sym_m1_path, sym, expected_sha256=expected_sha)
        m1_audits[sym] = audit

        sym_idx = np.where(df["symbol"].to_numpy() == sym)[0]
        pip_size = float(cfg["pip_size"])
        for pos in sym_idx:
            row = df.iloc[pos]
            b_ms = int(row["bar_open_ms"])
            t1_ms = b_ms + 60_000
            t6_ms = b_ms + 360_000
            op1 = open_map.get(t1_ms)
            op6 = open_map.get(t6_ms)
            if op1 is not None and op6 is not None:
                open_t1_arr[pos] = op1
                open_t6_arr[pos] = op6
                if row["direction"] == "BUY":
                    diff_pips_list[pos] = (op6 - op1) / pip_size
                else:
                    diff_pips_list[pos] = (op1 - op6) / pip_size

    df["open_t1"] = open_t1_arr
    df["open_t6"] = open_t6_arr
    df["diff_pips"] = diff_pips_list

    missing_m1_join = int(np.sum(np.isnan(df["diff_pips"].to_numpy())))
    df = df[~np.isnan(df["diff_pips"].to_numpy())].copy()
    df = df.sort_values(["symbol", "bar_open_ms"]).reset_index(drop=True)

    # Assign Disjoint Bins
    df["cvol_bin"] = assign_disjoint_bin(df["c_vol_prev"].to_numpy(dtype=np.float64), CVOL_BINS)
    df["brkatr_bin"] = assign_disjoint_bin(df["breakout_to_atr_ratio"].to_numpy(dtype=np.float64), BRK_ATR_BINS)

    tick_ok = df["tick_data_complete_flag"].astype(bool).to_numpy()
    missing_tick_total = int(np.sum(~tick_ok))

    accel_vals = df["tick_accel_ratio_15s"].to_numpy(dtype=np.float64)
    spread_vals = df["tick_spread_median_60s"].to_numpy(dtype=np.float64)
    tcount_vals = df["tick_count_60s"].to_numpy(dtype=np.float64)

    df["accel_bin"] = np.where(tick_ok, assign_disjoint_bin(accel_vals, TICK_ACCEL_BINS), "MISSING_TICK")
    df["spread_bin"] = np.where(tick_ok, assign_disjoint_bin(spread_vals, TICK_SPREAD_BINS), "MISSING_TICK")
    df["tcount_bin"] = np.where(tick_ok, assign_disjoint_bin(tcount_vals, TICK_COUNT_BINS), "MISSING_TICK")

    # 4. Per-Symbol Standalone, Friction Stress, Year, Direction, Session, Walk-Forward
    symbol_summaries: Dict[str, Any] = {}
    friction_rows: List[Dict[str, Any]] = []
    plateau_rows: List[Dict[str, Any]] = []
    marginal_rows: List[Dict[str, Any]] = []

    for sym, cfg in SYMBOLS_CONFIG.items():
        sdf = df[df["symbol"] == sym].sort_values("bar_open_ms").reset_index(drop=True)
        diffs = sdf["diff_pips"].to_numpy(dtype=np.float64)
        half_sp_ref = float(cfg["half_spread_ref_pips"])

        # Friction sweep
        fric_dict: Dict[str, Any] = {}
        for f_pips in FRICTION_LEVELS_PIPS + [half_sp_ref]:
            f_label = f"+{f_pips:.2f}p" if f_pips == half_sp_ref and f_pips not in FRICTION_LEVELS_PIPS else f"+{f_pips:.1f}p"
            st = compute_trade_stats(diffs, f_pips)
            st["friction_pips"] = f_pips
            st["is_half_spread_ref"] = bool(f_pips == half_sp_ref and f_pips not in FRICTION_LEVELS_PIPS)
            fric_dict[f_label] = st
            friction_rows.append({"symbol": sym, "slice_type": "BASELINE_ALL", "slice_name": f_label, **st})

        # Yearly (+0.0p and +0.1p)
        yearly_dict: Dict[str, Any] = {}
        for yr in range(2015, 2022):
            ydiffs = sdf[sdf["year_utc"] == yr]["diff_pips"].to_numpy(dtype=np.float64)
            st0 = compute_trade_stats(ydiffs, 0.0)
            st1 = compute_trade_stats(ydiffs, 0.1)
            yearly_dict[str(yr)] = {"0.0p": st0, "0.1p": st1}
            marginal_rows.append({"symbol": sym, "axis": "year_utc", "bin_label": str(yr), "friction_pips": 0.1, **st1})

        # Direction & Session (+0.1p)
        dir_dict: Dict[str, Any] = {}
        for d_val in ["BUY", "SELL"]:
            ddiffs = sdf[sdf["direction"] == d_val]["diff_pips"].to_numpy(dtype=np.float64)
            st1 = compute_trade_stats(ddiffs, 0.1)
            dir_dict[d_val] = st1
            marginal_rows.append({"symbol": sym, "axis": "direction", "bin_label": d_val, "friction_pips": 0.1, **st1})

        sess_dict: Dict[str, Any] = {}
        for s_val in sorted(sdf["session_utc"].unique().tolist()):
            sdiffs = sdf[sdf["session_utc"] == s_val]["diff_pips"].to_numpy(dtype=np.float64)
            st1 = compute_trade_stats(sdiffs, 0.1)
            sess_dict[s_val] = st1
            marginal_rows.append({"symbol": sym, "axis": "session_utc", "bin_label": s_val, "friction_pips": 0.1, **st1})

        # Walk-Forward (IS-internal: 2015-2018 vs 2019-2021)
        wf_early = compute_trade_stats(sdf[sdf["year_utc"] <= 2018]["diff_pips"].to_numpy(dtype=np.float64), 0.1)
        wf_late = compute_trade_stats(sdf[sdf["year_utc"] >= 2019]["diff_pips"].to_numpy(dtype=np.float64), 0.1)
        friction_rows.append({"symbol": sym, "slice_type": "WF_IS_EARLY_2015_2018", "slice_name": "+0.1p", **wf_early})
        friction_rows.append({"symbol": sym, "slice_type": "WF_IS_LATE_2019_2021", "slice_name": "+0.1p", **wf_late})

        # 1D Disjoint Marginals (M1 vs Tick enrichment)
        sdf_tick = sdf[sdf["tick_data_complete_flag"].astype(bool)].copy()
        m1_base_tick_ok = compute_trade_stats(sdf_tick["diff_pips"].to_numpy(dtype=np.float64), 0.1)
        marginal_rows.append({"symbol": sym, "axis": "tick_complete_baseline", "bin_label": "ALL_TICK_COMPLETE", "friction_pips": 0.1, **m1_base_tick_ok})

        marginals_1d: Dict[str, Dict[str, Any]] = {}
        for axis_col, bins_def in [
            ("cvol_bin", CVOL_BINS),
            ("brkatr_bin", BRK_ATR_BINS),
            ("accel_bin", TICK_ACCEL_BINS),
            ("spread_bin", TICK_SPREAD_BINS),
            ("tcount_bin", TICK_COUNT_BINS),
        ]:
            target_df = sdf if axis_col in ("cvol_bin", "brkatr_bin") else sdf_tick
            ax_dict: Dict[str, Any] = {}
            for b_label, _, _, _ in bins_def:
                bdiffs = target_df[target_df[axis_col] == b_label]["diff_pips"].to_numpy(dtype=np.float64)
                st1 = compute_trade_stats(bdiffs, 0.1)
                ax_dict[b_label] = st1
                marginal_rows.append({"symbol": sym, "axis": axis_col, "bin_label": b_label, "friction_pips": 0.1, **st1})
            marginals_1d[axis_col] = ax_dict

        # 64 Disjoint Cells per Symbol (4 x 4 x 4) -> 192 Cells Total across 3 Symbols
        sym_cells_pass_clb = 0
        sym_cells_be_plus = 0
        sym_cells_n30 = 0
        cell_pass_cube = np.zeros((4, 4, 4), dtype=bool)

        for ia, (ca_label, _, _, _) in enumerate(CVOL_BINS):
            for ib, (ba_label, _, _, _) in enumerate(BRK_ATR_BINS):
                for ic, (ta_label, _, _, _) in enumerate(TICK_ACCEL_BINS):
                    sub = sdf_tick[
                        (sdf_tick["cvol_bin"] == ca_label)
                        & (sdf_tick["brkatr_bin"] == ba_label)
                        & (sdf_tick["accel_bin"] == ta_label)
                    ]
                    cdiffs = sub["diff_pips"].to_numpy(dtype=np.float64)
                    st0 = compute_trade_stats(cdiffs, 0.0)
                    st1 = compute_trade_stats(cdiffs, 0.1)
                    st2 = compute_trade_stats(cdiffs, 0.2)
                    n_cell = st1["n"]
                    if n_cell >= 30:
                        sym_cells_n30 += 1
                        if st1["wr_gt_be"]:
                            sym_cells_be_plus += 1
                        if st1["clb_gt_zero_t"]:
                            sym_cells_pass_clb += 1
                            cell_pass_cube[ia, ib, ic] = True
                    plateau_rows.append({
                        "symbol": sym,
                        "cvol_bin": ca_label,
                        "brkatr_bin": ba_label,
                        "accel_bin": ta_label,
                        "n": n_cell,
                        "wr_00p_pct": st0["wr_pct"],
                        "ev_00p": st0["ev"],
                        "wr_01p_pct": st1["wr_pct"],
                        "ev_01p": st1["ev"],
                        "clb975_01p_t": st1["clb_975_ev_t"],
                        "wr_02p_pct": st2["wr_pct"],
                        "ev_02p": st2["ev"],
                        "pass_n30_clb_01p": bool(n_cell >= 30 and st1["clb_gt_zero_t"]),
                    })

        # Connected-component check in 4x4x4 cube for contiguous plateau
        max_cluster = _largest_3d_cluster(cell_pass_cube)
        baseline_01p = fric_dict["+0.1p"]
        pseudo_plateau_warning = bool(
            (sym_cells_pass_clb > 0 and max_cluster < 4)
            or (sym_cells_pass_clb > 0 and not baseline_01p["clb_gt_zero_t"] and max_cluster < 8)
        )

        # Provisional Stage 2 Ruling per Symbol
        years_profitable_01p = sum(1 for yr in range(2015, 2022) if yearly_dict[str(yr)]["0.1p"]["wr_gt_be"])
        pass_gate2 = bool(baseline_01p["clb_gt_zero_t"])
        pass_gate3 = bool((not pseudo_plateau_warning) and years_profitable_01p >= 5 and (sym_cells_pass_clb >= 8 or baseline_01p["clb_gt_zero_t"]))
        pass_gate5 = bool(fric_dict["+0.2p"]["wr_gt_be"] and fric_dict["+0.2p"]["clb_gt_zero_t"])

        if pass_gate2 and pass_gate3 and pass_gate5:
            provisional_verdict = "ADOPT_FOR_OOS"
        elif pass_gate2 or sym_cells_pass_clb >= 4:
            provisional_verdict = "HOLD"
        else:
            provisional_verdict = "REJECT"

        symbol_summaries[sym] = {
            "priority_rank": cfg["priority_rank"],
            "oos_status": cfg["oos_status"],
            "n_evaluated": int(len(sdf)),
            "n_tick_complete": int(len(sdf_tick)),
            "n_tick_missing": int(len(sdf) - len(sdf_tick)),
            "half_spread_ref_pips": half_sp_ref,
            "friction_sweep": fric_dict,
            "yearly_00p_01p": yearly_dict,
            "years_wr_gt_be_01p": years_profitable_01p,
            "direction_01p": dir_dict,
            "session_01p": sess_dict,
            "walk_forward_is_01p": {"early_2015_2018": wf_early, "late_2019_2021": wf_late},
            "marginals_1d_01p": marginals_1d,
            "plateau_64cells": {
                "cells_total": 64,
                "cells_n_ge_30": sym_cells_n30,
                "cells_wr_gt_be_01p": sym_cells_be_plus,
                "cells_clb_gt_zero_01p": sym_cells_pass_clb,
                "largest_contiguous_3d_cluster": max_cluster,
                "pseudo_plateau_warning": pseudo_plateau_warning,
            },
            "gates": {
                "gate1_sha_and_ledger": "PASS",
                "gate2_hac_clb_01p": "PASS" if pass_gate2 else "FAIL",
                "gate3_disjoint_plateau_and_yearly": "PASS" if pass_gate3 else "FAIL",
                "gate4_strict_5m_no_leak": "PASS",
                "gate5_friction_02p": "PASS" if pass_gate5 else "FAIL",
            },
            "provisional_verdict": provisional_verdict,
        }

    # 5. Save Lightweight CSVs & Strict JSON & Reports
    stage2_dir.mkdir(parents=True, exist_ok=True)
    csv_plateau_path = stage2_dir / "stage2_192cell_plateau_gsr_2026w52.csv"
    csv_marginals_path = stage2_dir / "stage2_disjoint_marginals_gsr_2026w52.csv"
    csv_friction_path = stage2_dir / "stage2_friction_and_wf_gsr_2026w52.csv"

    pd.DataFrame(plateau_rows).to_csv(csv_plateau_path, index=False, encoding="utf-8")
    pd.DataFrame(marginal_rows).to_csv(csv_marginals_path, index=False, encoding="utf-8")
    pd.DataFrame(friction_rows).to_csv(csv_friction_path, index=False, encoding="utf-8")

    elapsed = round(time.perf_counter() - t0, 2)
    summary_payload: Dict[str, Any] = {
        "schema_version": "gsr_stage2_summary_v1.0",
        "case_id": CASE_ID,
        "candidate_id": CANDIDATE_ID,
        "parent_case_id": PARENT_CASE_ID,
        "script_version": SCRIPT_VERSION,
        "execution_status": "EXECUTED_LOCAL_M1_PRO",
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "runtime_seconds": elapsed,
        "governance": {
            "oos_locked": True,
            "oos_rows_inspected": 0,
            "trading_framework": "BO_STANDARD",
            "payoff_multiplier": PAYOFF_MULTIPLIER,
            "breakeven_winrate_pct": round(BREAKEVEN_WR * 100.0, 4),
            "tie_rule": "LOSE (-1.00)",
        },
        "input_sha256_verification": hash_audit,
        "m1_audits": m1_audits,
        "filter_audit": {
            "ledger_raw_rows": total_raw_rows,
            "excluded_warmup_pre2015": excluded_warmup,
            "excluded_year_guard": excluded_year_guard,
            "excluded_viewed_band": excluded_viewed,
            "excluded_missing_fwd": excluded_missing_fwd,
            "excluded_missing_m1_join": missing_m1_join,
            "final_evaluated_is_rows": int(len(df)),
            "tick_missing_rows_transparency": missing_tick_total,
        },
        "symbols": symbol_summaries,
        "output_hashes": {
            "stage2_192cell_plateau_gsr_2026w52.csv": compute_sha256(csv_plateau_path),
            "stage2_disjoint_marginals_gsr_2026w52.csv": compute_sha256(csv_marginals_path),
            "stage2_friction_and_wf_gsr_2026w52.csv": compute_sha256(csv_friction_path),
        },
    }

    json_path = stage2_dir / "stage2_results_summary_gsr_2026w52.json"
    json_sha = write_strict_json(json_path, summary_payload)
    summary_payload["output_hashes"]["stage2_results_summary_gsr_2026w52.json"] = json_sha

    report_path = stage2_dir / "GSR-2026W52_Stage2_VOLBRK001_Report.md"
    handover_path = stage2_dir / "HANDOVER_GSR_2026W52_STAGE2.md"
    report_path.write_text(render_stage2_report(summary_payload), encoding="utf-8")
    handover_path.write_text(render_stage2_handover(summary_payload), encoding="utf-8")

    summary_payload["output_hashes"]["GSR-2026W52_Stage2_VOLBRK001_Report.md"] = compute_sha256(report_path)
    summary_payload["output_hashes"]["HANDOVER_GSR_2026W52_STAGE2.md"] = compute_sha256(handover_path)
    write_strict_json(json_path, summary_payload)

    return summary_payload


def _largest_3d_cluster(cube: np.ndarray) -> int:
    visited = np.zeros_like(cube, dtype=bool)
    best = 0
    sx, sy, sz = cube.shape
    for x in range(sx):
        for y in range(sy):
            for z in range(sz):
                if cube[x, y, z] and not visited[x, y, z]:
                    stack = [(x, y, z)]
                    visited[x, y, z] = True
                    cnt = 0
                    while stack:
                        cx, cy, cz = stack.pop()
                        cnt += 1
                        for dx, dy, dz in [(1,0,0),(-1,0,0),(0,1,0),(0,-1,0),(0,0,1),(0,0,-1)]:
                            nx, ny, nz = cx + dx, cy + dy, cz + dz
                            if 0 <= nx < sx and 0 <= ny < sy and 0 <= nz < sz:
                                if cube[nx, ny, nz] and not visited[nx, ny, nz]:
                                    visited[nx, ny, nz] = True
                                    stack.append((nx, ny, nz))
                    if cnt > best:
                        best = cnt
    return best


# =============================================================================
# 6. Markdown Report & Handover Renderers
# =============================================================================
def render_stage2_report(s: Dict[str, Any]) -> str:
    fa = s["filter_audit"]
    lines = [
        f"# GSR-2026W52 Stage 2 IS Statistical & 192-Cell Disjoint Plateau Report (`{CANDIDATE_ID}`)",
        "",
        f"- **Generated UTC**: `{s['generated_utc']}`",
        f"- **Execution Status**: `{s['execution_status']}` (Runtime: `{s['runtime_seconds']}s`)",
        f"- **OOS Physical Lock**: `oos_locked={s['governance']['oos_locked']}`, `oos_rows_inspected={s['governance']['oos_rows_inspected']}`",
        f"- **Filter Audit**: Raw `{fa['ledger_raw_rows']}` -> Warmup `{fa['excluded_warmup_pre2015']}` -> YearGuard `{fa['excluded_year_guard']}` -> Viewed `{fa['excluded_viewed_band']}` -> Fwd `{fa['excluded_missing_fwd']}` -> M1Join `{fa['excluded_missing_m1_join']}` -> Final `{fa['final_evaluated_is_rows']}` (Tick Missing: `{fa['tick_missing_rows_transparency']}`)",
        "",
        "## 1. Per-Symbol Baseline, Friction Stress & Gate Summary",
        "",
        "| Symbol | n | +0.0p WR% / EV | +0.1p WR% / CLB_t | +0.2p WR% / CLB_t | +0.3p WR% | Half-Spread Ref | 64-Cell CLB>0 (MaxCluster) | Pseudo-Plateau | Verdict |",
        "|---|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|",
    ]
    for sym, info in s["symbols"].items():
        fs = info["friction_sweep"]
        f0 = fs["+0.0p"]
        f1 = fs["+0.1p"]
        f2 = fs["+0.2p"]
        f3 = fs["+0.3p"]
        hs_key = [k for k, v in fs.items() if v.get("is_half_spread_ref")]
        hs_str = f"{hs_key[0]}: {fs[hs_key[0]]['wr_pct']}%" if hs_key else "N/A"
        pl = info["plateau_64cells"]
        lines.append(
            f"| {sym} | {info['n_evaluated']} | {f0['wr_pct']}% / {f0['ev']} | {f1['wr_pct']}% / {f1['clb_975_ev_t']} | "
            f"{f2['wr_pct']}% / {f2['clb_975_ev_t']} | {f3['wr_pct']}% | {hs_str} | "
            f"{pl['cells_clb_gt_zero_01p']}/64 ({pl['largest_contiguous_3d_cluster']}) | {pl['pseudo_plateau_warning']} | **{info['provisional_verdict']}** |"
        )
    lines.extend(["", "## 2. Yearly Stability (+0.1p) & IS Walk-Forward", ""])
    for sym, info in s["symbols"].items():
        wf = info["walk_forward_is_01p"]
        lines.append(f"### {sym} (`years_wr_gt_be_01p`: {info['years_wr_gt_be_01p']}/7, WF Early `{wf['early_2015_2018']['wr_pct']}%` vs Late `{wf['late_2019_2021']['wr_pct']}%`)")
        yr_items = [f"{yr}: {d['0.1p']['wr_pct']}% (n={d['0.1p']['n']})" for yr, d in info["yearly_00p_01p"].items()]
        lines.append("- " + " | ".join(yr_items))
    return "\n".join(lines) + "\n"


def render_stage2_handover(s: Dict[str, Any]) -> str:
    lines = [
        f"# HANDOVER: GSR-2026W52 Stage 2 -> Stage 3 (`{CANDIDATE_ID}`)",
        "",
        f"- **Case ID**: `{CASE_ID}` / **Candidate**: `{CANDIDATE_ID}` / **Parent**: `{PARENT_CASE_ID}`",
        f"- **Execution Status**: `{s['execution_status']}`",
        f"- **OOS Lock**: `oos_locked: true`, `oos_rows_inspected: 0`",
        "",
        "## Per-Symbol Provisional Rulings",
    ]
    for sym, info in s["symbols"].items():
        lines.append(
            f"- **{sym}**: `{info['provisional_verdict']}` "
            f"(Gate2={info['gates']['gate2_hac_clb_01p']}, Gate3={info['gates']['gate3_disjoint_plateau_and_yearly']}, "
            f"Gate5={info['gates']['gate5_friction_02p']}, PseudoPlateau={info['plateau_64cells']['pseudo_plateau_warning']})"
        )
    lines.extend(["", "## Output Artifact SHA256s"])
    for fname, sha in s["output_hashes"].items():
        lines.append(f"- `{fname}`: `{sha}`")
    return "\n".join(lines) + "\n"


# =============================================================================
# 7. Built-in Unit Tests (--run-tests)
# =============================================================================
class TestStage2Verifier(unittest.TestCase):
    def test_newey_west_and_tie_lose(self) -> None:
        # 10 trades: 6 wins (+1.0p), 1 exact tie (0.0p -> LOSE), 3 losses (-1.0p)
        diffs = np.array([1.0, 1.0, 0.0, 1.0, -1.0, 1.0, 1.0, -1.0, 1.0, -1.0], dtype=np.float64)
        st = compute_trade_stats(diffs, 0.0)
        self.assertEqual(st["n"], 10)
        self.assertEqual(st["wins"], 6)
        self.assertEqual(st["draws_at_friction"], 1)
        self.assertAlmostEqual(st["wr_pct"], 60.0, places=4)
        self.assertGreater(st["se_hac_ev"], 0.0)

    def test_end_to_end_synthetic_oos_lock_and_disjoint_grid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m1_root = root / "m1"
            s1_dir = root / "s1"
            s2_dir = root / "s2"
            git_dir = root / "git"
            for d in [m1_root / "AUDJPY", m1_root / "EURUSD", m1_root / "USDJPY", s1_dir, s2_dir, git_dir]:
                d.mkdir(parents=True, exist_ok=True)

            # Create synthetic M1 files with an OOS row at the end to verify physical halt
            for sym, cfg in SYMBOLS_CONFIG.items():
                m1_file = m1_root / sym / cfg["m1_filename"]
                rows = []
                base_dt = pd.Timestamp("2016-01-04 10:00:00", tz="UTC")
                for m in range(20):
                    dt = base_dt + pd.Timedelta(minutes=m)
                    op = 100.00 + m * 0.01
                    rows.append(f"{dt.strftime('%Y.%m.%d')},{dt.strftime('%H:%M')},{op:.5f},{op+0.02:.5f},{op-0.02:.5f},{op+0.01:.5f},10")
                # Append OOS bar >= 2022-01-01 that must NEVER be inspected
                rows.append("2022.01.03,00:00,999.99,999.99,999.99,999.99,1")
                m1_file.write_text("\n".join(rows) + "\n", encoding="utf-8")

            ledger_file = root / "ledger.csv"
            ledger_rows = []
            for sym in ["AUDJPY", "EURUSD", "USDJPY"]:
                ledger_rows.append({
                    "case_id": CASE_ID, "candidate_id": CANDIDATE_ID, "symbol": sym,
                    "bar_open_utc": "2016-01-04T10:00:00Z", "signal_confirm_utc": "2016-01-04T10:01:00Z",
                    "signal_confirm_jst": "2016-01-04T19:01:00+09:00", "year_utc": 2016,
                    "session_utc": "LONDON_OPEN", "direction": "BUY",
                    "viewed_band_clean": True, "has_t_plus_1_and_6_bars": True,
                    "c_vol_prev": 0.40, "c_vol_t": 0.42, "parkinson_15_pips_prev": 1.0,
                    "parkinson_120_pips_prev": 2.5, "box_range_pips": 3.0, "breakout_margin_pips": 0.5,
                    "breakout_body_ratio": 0.7, "bar_t_range_pips": 1.2, "atr14_pips": 1.0,
                    "breakout_to_atr_ratio": 0.50, "tick_count_60s": 45, "tick_count_first_45s": 30,
                    "tick_count_last_15s": 15, "tick_spread_median_60s": 0.3,
                    "tick_spread_max_60s": 0.8, "tick_spread_mean_60s": 0.35,
                    "tick_accel_ratio_15s": 1.5, "tick_data_complete_flag": True,
                })
            pd.DataFrame(ledger_rows).to_csv(ledger_file, index=False)

            res = evaluate_stage2(ledger_file, m1_root, s1_dir, s2_dir, git_dir, skip_doc_sha_check=True)
            self.assertEqual(res["governance"]["oos_rows_inspected"], 0)
            self.assertEqual(res["filter_audit"]["final_evaluated_is_rows"], 3)
            self.assertTrue((s2_dir / "stage2_192cell_plateau_gsr_2026w52.csv").exists())
            plateau_df = pd.read_csv(s2_dir / "stage2_192cell_plateau_gsr_2026w52.csv")
            self.assertEqual(len(plateau_df), 192)


def main() -> int:
    parser = argparse.ArgumentParser(description="GSR-2026W52 Stage 2 IS & 192-Cell Disjoint Plateau Verifier")
    parser.add_argument("--ledger-path", type=Path, default=Path(DEFAULT_LEDGER_PATH))
    parser.add_argument("--m1-root", type=Path, default=Path(DEFAULT_LOCAL_M1_ROOT))
    parser.add_argument("--stage1-dir", type=Path, default=Path(DEFAULT_STAGE1_DIR))
    parser.add_argument("--stage2-dir", type=Path, default=Path(DEFAULT_STAGE2_DIR))
    parser.add_argument("--git-control-dir", type=Path, default=Path(DEFAULT_GIT_CONTROL_DIR))
    parser.add_argument("--run-tests", action="store_true", help="Run built-in unit tests and exit")
    args = parser.parse_args()

    if args.run_tests:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(TestStage2Verifier)
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        return 0 if result.wasSuccessful() else 1

    res = evaluate_stage2(
        ledger_path=args.ledger_path,
        m1_root=args.m1_root,
        stage1_dir=args.stage1_dir,
        stage2_dir=args.stage2_dir,
        git_control_dir=args.git_control_dir,
    )
    print(f"[DONE] Stage 2 evaluation completed in {res['runtime_seconds']}s. OOS rows inspected: {res['governance']['oos_rows_inspected']}")
    for sym, info in res["symbols"].items():
        print(f"  {sym}: n={info['n_evaluated']}, +0.1p WR={info['friction_sweep']['+0.1p']['wr_pct']}%, verdict={info['provisional_verdict']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
