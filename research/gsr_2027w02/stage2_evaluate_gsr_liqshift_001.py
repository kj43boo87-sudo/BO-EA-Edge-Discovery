#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w02/stage2_evaluate_gsr_liqshift_001.py

GSR-2027W02 Stage 2: IS 2015-2021 Statistical Evaluation, 192-Cell Non-Cumulative 3D Plateau,
11-Axis Disjoint Marginals & WF Split, Friction Stress, and Official 50,000 JPY Capital Audit.

Candidate: GSR-LIQSHIFT-001 (BO_STANDARD)
Order:     GSR-2027W02-S2-LIQSHIFT-001

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL ISOLATION (oos_locked=True, oos_rows_inspected=0):
   - Reads ONLY IS M1 Parquet files (2015-01-01 .. 2021-12-31 UTC) under C:\\GSR_EdgeDiscovery\\data\\parquet_is.
   - Never accesses raw CSV files.
   - Executes gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000
     on EVERY loaded M1 Parquet file and ledger timestamp column.
2. DIRECT USE OF FROZEN gsr_audit_core v1.0:
   - Imports and calls stats_engine, capital_sim, stress_tests, contracts, integrity, resource_guard directly.
   - Never modifies gsr_audit_core/*.
3. GATE 1 SHA-256 FAIL-CLOSED:
   - Verifies SHA-256 of all 6 required Stage 1 / Parquet inputs via gsr_audit_core.integrity.verify_sha256.
4. STANDALONE PER-SYMBOL DISCIPLINE & PERMANENT EPS=1e-9:
   - Evaluates AUDJPY (PRIMARY), EURUSD (SECONDARY), USDJPY (SECONDARY) independently.
   - Enforces W52 permanent EPS=1e-9 rule (net_pips > EPS -> WIN, abs <= EPS -> DRAW_AS_LOSE, < -EPS -> STRICT_LOSE).
5. HYGIENE & COEXISTENCE:
   - ResourceGuard (warning=22.0 GiB, hard=24.0 GiB, avail floor=10.0 GiB), max_workers <= 4,
     internal single-thread pinning, pure LF outputs, zero large trade CSVs in Git or Google Drive.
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
from gsr_audit_core.capital_sim import (
    simulate_bo_standard,
    validate_official_eligibility,
)
from gsr_audit_core.contracts import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    IS_START_MS,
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
from gsr_audit_core.integrity import (
    compute_sha256,
    dumps_strict_json,
    verify_sha256,
    write_strict_json,
)
from gsr_audit_core.resource_guard import (
    ResourceGuard,
    ResourceLimitBreachError,
    enforce_single_thread_env,
)
from gsr_audit_core.stats_engine import (
    classify_bo_outcomes,
    compute_bo_stats,
    compute_disjoint_3d_marginals,
    compute_hac_clb_975,
    detect_pseudo_plateau_along_axis,
    newey_west_hac_se,
    select_nw_lag,
)
from gsr_audit_core.stress_tests import (
    block_bootstrap_test,
    friction_stress_test,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W02-S2-LIQSHIFT-001"
STAGE1_ORDER_ID = "GSR-2027W02-S1-LIQSHIFT-001"
WEEK_ID = "GSR-2027W02"
CANDIDATE_ID = "GSR-LIQSHIFT-001"
STRATEGY_TRACK = "BO_STANDARD"
STAGE_NAME = "STAGE2_IS_STATISTICAL_AND_PLATEAU_EVALUATION"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS = tuple(range(2015, 2022))

DEFAULT_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
PRIMARY_SYMBOLS: Tuple[str, ...] = ("AUDJPY",)
SECONDARY_SYMBOLS: Tuple[str, ...] = ("EURUSD", "USDJPY")

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w02"
DEFAULT_DRIVE_STAGE2_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
)

# Gate 1 Frozen SHA-256 Contract (Fail-Closed on any mismatch)
GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "parquet_is_manifest.json",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "stage1_profile_gsr_liqshift_001.py",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "stage1_profile_gsr_liqshift_001.py"),
        "sha256": "7cde49522da952f99d0a85ee88c9758d52e44a898ea9bf0cf1500090c7dc261e",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_2027w02.json",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "stage1_to_stage2_handover_manifest_gsr_2027w02.json"),
        "sha256": "273b9e4dd3bd3135f4a46fd5abb5f691fc3fa123ec67cf341a1809d7988e7924",
    },
    {
        "name": "GSR-2027W02_Stage1_Profile_Report.md",
        "path": str(REPO_ROOT / "research" / "gsr_2027w02" / "GSR-2027W02_Stage1_Profile_Report.md"),
        "sha256": "c8a97356cc43e83d58d2b3787cb59102f130594980e7177250a48cd30d90182d",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
        "sha256": "eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_liqshift_001.csv",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.csv",
        "sha256": "4f499751ce464438d9ba7b1b34e640532cffdf0a8c25c75c360ca1e5b24d0e49",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, Any] = {
    "total_accepted": 117_513,
    "total_continuity_pass_6m": 117_188,
    "total_continuity_fail_6m": 325,
    "by_symbol_continuity_pass_6m": {
        "AUDJPY": 38_133,
        "EURUSD": 36_460,
        "USDJPY": 42_595,
    },
}

# Frozen Capital & Bootstrap Contract
INITIAL_CAPITAL_JPY = 50_000.0
STAKE_JPY = 1_000.0
MAX_DD_LIMIT_PCT = 25.0
BOOT_BLOCK_LENGTH = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270201

# Frozen Friction Scenarios
FRICTION_SCENARIOS: Tuple[Dict[str, Any], ...] = (
    {"id": "p00", "label": "+0.0p", "type": "fixed", "pips": 0.0, "role": "baseline"},
    {"id": "p01", "label": "+0.1p", "type": "fixed", "pips": 0.1, "role": "PRIMARY_GATE"},
    {"id": "p02", "label": "+0.2p", "type": "fixed", "pips": 0.2, "role": "stress"},
    {"id": "p03", "label": "+0.3p", "type": "fixed", "pips": 0.3, "role": "stress"},
    {
        "id": "real_half_spread",
        "label": "real_half_spread",
        "type": "dynamic_column",
        "column": "spread_now_pips",
        "multiplier": 0.5,
        "role": "real_cost_stress",
    },
)

# Pre-registered 3D Disjoint Plateau Axes (identical to Stage 1)
AXIS1_LEVELS: Tuple[str, ...] = ("[1.50,2.00)", "[2.00,2.75)", "[2.75,4.00)", "[4.00,inf)")
AXIS2_LEVELS: Tuple[str, ...] = ("(-inf,0.70)", "[0.70,0.80)", "[0.80,0.88)", "[0.88,0.95]")
AXIS3_LEVELS: Tuple[str, ...] = ("[1.25,1.75)", "[1.75,2.35)", "[2.35,3.20)", "[3.20,inf)")

ORDERED_3D_LEVELS: Dict[str, Tuple[str, ...]] = {
    "axis1_bin": AXIS1_LEVELS,
    "axis2_bin": AXIS2_LEVELS,
    "axis3_bin": AXIS3_LEVELS,
}

SESSION_ORDER: Tuple[str, ...] = (
    "ASIA_OPEN",
    "TOKYO_MAIN",
    "PRE_LONDON_SHIFT",
    "LONDON_CORE",
    "NY_OVERLAP_SHIFT",
    "NY_AFTERNOON",
)

DIRECTION_ORDER: Tuple[str, ...] = ("BUY", "SELL")
YEAR_ORDER: Tuple[str, ...] = tuple(str(y) for y in IS_YEARS)
WF_SPLIT_ORDER: Tuple[str, ...] = ("EARLY_2015_2018", "LATE_2019_2021")

OPP_WICK_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("[0.00,0.10)", -1e-12, 0.10, False),
    ("[0.10,0.25)", 0.10, 0.25, False),
    ("[0.25,0.45)", 0.25, 0.45, False),
    ("[0.45,1.00]", 0.45, 1.0 + 1e-9, True),
)

TICK_IMBALANCE_BINS: Tuple[Tuple[str, float, float, bool], ...] = (
    ("(-inf,-0.10)", float("-inf"), -0.10, False),
    ("[-0.10,0.10]", -0.10, 0.10, True),
    ("(0.10,inf)", 0.10, float("inf"), True),
)

SPREAD_NOW_BANDS_BY_SYMBOL: Dict[str, Tuple[Tuple[str, float, float, bool], ...]] = {
    "AUDJPY": (
        ("(-inf,0.50)", float("-inf"), 0.50, False),
        ("[0.50,0.80)", 0.50, 0.80, False),
        ("[0.80,1.20)", 0.80, 1.20, False),
        ("[1.20,inf)", 1.20, float("inf"), True),
    ),
    "EURUSD": (
        ("(-inf,0.20)", float("-inf"), 0.20, False),
        ("[0.20,0.30)", 0.20, 0.30, False),
        ("[0.30,0.50)", 0.30, 0.50, False),
        ("[0.50,inf)", 0.50, float("inf"), True),
    ),
    "USDJPY": (
        ("(-inf,0.20)", float("-inf"), 0.20, False),
        ("[0.20,0.30)", 0.20, 0.30, False),
        ("[0.30,0.50)", 0.30, 0.50, False),
        ("[0.50,inf)", 0.50, float("inf"), True),
    ),
}

IMPORTED_GSR_AUDIT_CORE_APIS: List[str] = [
    "gsr_audit_core.contracts.BREAKEVEN_WR",
    "gsr_audit_core.contracts.DEFAULT_WORKERS",
    "gsr_audit_core.contracts.EPS",
    "gsr_audit_core.contracts.IS_START_MS",
    "gsr_audit_core.contracts.MAX_PROCESS_TREE_RAM_GIB",
    "gsr_audit_core.contracts.MIN_SYSTEM_AVAIL_RAM_GIB",
    "gsr_audit_core.contracts.OOS_START_MS",
    "gsr_audit_core.contracts.PAYOFF",
    "gsr_audit_core.contracts.PAYOFF_LOSS",
    "gsr_audit_core.contracts.PAYOFF_WIN",
    "gsr_audit_core.contracts.PIP_SIZES",
    "gsr_audit_core.contracts.WARNING_PROCESS_TREE_RAM_GIB",
    "gsr_audit_core.contracts.assert_is_only",
    "gsr_audit_core.contracts.validate_max_workers",
    "gsr_audit_core.integrity.compute_sha256",
    "gsr_audit_core.integrity.dumps_strict_json",
    "gsr_audit_core.integrity.verify_sha256",
    "gsr_audit_core.integrity.write_strict_json",
    "gsr_audit_core.resource_guard.ResourceGuard",
    "gsr_audit_core.resource_guard.ResourceLimitBreachError",
    "gsr_audit_core.resource_guard.enforce_single_thread_env",
    "gsr_audit_core.stats_engine.classify_bo_outcomes",
    "gsr_audit_core.stats_engine.compute_bo_stats",
    "gsr_audit_core.stats_engine.compute_disjoint_3d_marginals",
    "gsr_audit_core.stats_engine.compute_hac_clb_975",
    "gsr_audit_core.stats_engine.detect_pseudo_plateau_along_axis",
    "gsr_audit_core.stats_engine.newey_west_hac_se",
    "gsr_audit_core.stats_engine.select_nw_lag",
    "gsr_audit_core.stress_tests.block_bootstrap_test",
    "gsr_audit_core.stress_tests.friction_stress_test",
    "gsr_audit_core.capital_sim.simulate_bo_standard",
    "gsr_audit_core.capital_sim.validate_official_eligibility",
]


# =============================================================================
# 2. Gate 1 & OOS Guards
# =============================================================================
def verify_gate1_inputs(
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
) -> List[Dict[str, Any]]:
    """Fail-Closed Gate 1 verification of all required input files via gsr_audit_core.integrity.verify_sha256."""
    results: List[Dict[str, Any]] = []
    for entry in required_files:
        res = verify_sha256(entry["path"], entry["sha256"], raise_on_mismatch=True)
        res["name"] = entry["name"]
        res["size_bytes"] = Path(entry["path"]).stat().st_size
        results.append(res)
    return results


def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    """Enforce OOS barrier strictly via gsr_audit_core.contracts.assert_is_only."""
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


def load_is_m1_open_series(
    symbol: str,
    parquet_is_root: Path,
    years: Sequence[int] = IS_YEARS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Load IS-only M1 Parquet (timestamp_ms, open) for one symbol with strict OOS guard."""
    frames: List[pd.DataFrame] = []
    files_loaded: List[str] = []
    max_ts = -1
    min_ts = 10**18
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
            min_ts = min(min_ts, int(np.min(ts_np)))
        total_rows += int(ts_np.size)
        frames.append(tbl.to_pandas())
        files_loaded.append(str(p))
        del tbl

    m1_df = pd.concat(frames, ignore_index=True)
    del frames
    m1_df["timestamp_ms"] = m1_df["timestamp_ms"].astype(np.int64)
    m1_df["open"] = m1_df["open"].astype(np.float64)

    if not m1_df["timestamp_ms"].is_monotonic_increasing:
        m1_df = m1_df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    if bool(m1_df["timestamp_ms"].duplicated().any()):
        raise RuntimeError(f"[{symbol}] Duplicate timestamp_ms detected in IS M1 Parquet.")

    if not bool(np.all(np.isfinite(m1_df["open"].to_numpy(dtype=np.float64)))):
        raise RuntimeError(f"[{symbol}] Non-finite open price detected in IS M1 Parquet.")

    meta = {
        "symbol": symbol,
        "m1_files_count": len(files_loaded),
        "m1_total_rows": total_rows,
        "m1_min_ts_ms": min_ts if total_rows > 0 else None,
        "m1_max_ts_ms": max_ts if total_rows > 0 else None,
        "oos_verified_lt_2022": bool(max_ts < OOS_START_MS),
    }
    return m1_df, meta


def join_entry_expiry_opens(
    ledger_sym: pd.DataFrame,
    m1_open_df: pd.DataFrame,
    *,
    symbol: str,
    pip_size: float,
) -> pd.DataFrame:
    """
    Strictly join Open[entry_ts_ms] (= Open[t+1]) and Open[expiry_ts_ms] (= Open[t+6])
    onto continuity_pass_6m == True rows of one symbol, compute float64 raw_pips,
    and assert zero missing joins and exact chronological ordering.
    """
    df = ledger_sym.copy()
    for ts_col in ("bar_t_ms", "entry_ts_ms", "expiry_ts_ms"):
        assert_strict_is_ts(df[ts_col].to_numpy(dtype=np.int64), context=f"ledger/{symbol}/{ts_col}")

    m1_ts = m1_open_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    m1_op = m1_open_df["open"].to_numpy(dtype=np.float64, copy=False)
    assert_strict_is_ts(m1_ts, context=f"m1_join/{symbol}")

    # Filter strictly to continuity_pass_6m == True
    cont_mask = df["continuity_pass_6m"].astype(bool)
    df = df.loc[cont_mask].copy()
    df = df.sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)

    n_rows = int(len(df))
    if n_rows == 0:
        df["entry_open"] = np.array([], dtype=np.float64)
        df["expiry_open"] = np.array([], dtype=np.float64)
        df["raw_pips"] = np.array([], dtype=np.float64)
        df["net_pips_hs"] = np.array([], dtype=np.float64)
        return df

    # Verify exact 300s expiry contract (expiry_ts_ms - entry_ts_ms == 300,000 ms)
    delta_ms = df["expiry_ts_ms"].to_numpy(dtype=np.int64) - df["entry_ts_ms"].to_numpy(dtype=np.int64)
    if not bool(np.all(delta_ms == 300_000)):
        bad = delta_ms[delta_ms != 300_000][:5].tolist()
        raise RuntimeError(f"[{symbol}] Expiry contract violation (expected 300,000 ms): {bad}")

    # Fast exact searchsorted lookup on strictly sorted unique m1_ts
    entry_ts = df["entry_ts_ms"].to_numpy(dtype=np.int64)
    expiry_ts = df["expiry_ts_ms"].to_numpy(dtype=np.int64)

    idx_e = np.searchsorted(m1_ts, entry_ts)
    idx_x = np.searchsorted(m1_ts, expiry_ts)

    ok_e = (idx_e < m1_ts.size) & (m1_ts[np.minimum(idx_e, m1_ts.size - 1)] == entry_ts)
    ok_x = (idx_x < m1_ts.size) & (m1_ts[np.minimum(idx_x, m1_ts.size - 1)] == expiry_ts)

    missing_e = int(np.sum(~ok_e))
    missing_x = int(np.sum(~ok_x))
    if missing_e > 0 or missing_x > 0:
        raise RuntimeError(
            f"[{symbol}] Missing M1 Open join on continuity_pass_6m==True rows: "
            f"missing_entry={missing_e}, missing_expiry={missing_x}."
        )

    entry_open = m1_op[idx_e].astype(np.float64)
    expiry_open = m1_op[idx_x].astype(np.float64)

    if not (bool(np.all(np.isfinite(entry_open))) and bool(np.all(np.isfinite(expiry_open)))):
        raise RuntimeError(f"[{symbol}] Non-finite joined entry_open or expiry_open detected.")

    direction = df["direction"].astype(str).to_numpy()
    valid_dir = np.isin(direction, ("BUY", "SELL"))
    if not bool(np.all(valid_dir)):
        raise RuntimeError(f"[{symbol}] Invalid direction values detected.")

    raw_pips = np.where(
        direction == "BUY",
        (expiry_open - entry_open) / float(pip_size),
        (entry_open - expiry_open) / float(pip_size),
    ).astype(np.float64)

    spread_now = df["spread_now_pips"].to_numpy(dtype=np.float64)
    if not bool(np.all(np.isfinite(spread_now))) or bool(np.any(spread_now < 0.0)):
        raise RuntimeError(f"[{symbol}] Invalid spread_now_pips (NaN/Inf/negative) detected.")

    net_pips_hs = (raw_pips - 0.5 * spread_now).astype(np.float64)

    df["entry_open"] = entry_open
    df["expiry_open"] = expiry_open
    df["raw_pips"] = raw_pips
    df["net_pips_hs"] = net_pips_hs
    return df


# =============================================================================
# 3. Statistical, Bootstrap, Capital, Plateau & Marginal Engines
# =============================================================================
def _stats_for_scenario(
    raw_pips: np.ndarray,
    net_pips_hs: np.ndarray,
    scenario: Dict[str, Any],
) -> Tuple[Dict[str, Any], np.ndarray]:
    """Compute gsr_audit_core.stats_engine.compute_bo_stats for one friction scenario."""
    if scenario["type"] == "fixed":
        fp = float(scenario["pips"])
        st = compute_bo_stats(raw_pips, friction_pips=fp, payoff=PAYOFF, eps=EPS)
        net = raw_pips - fp
    elif scenario["type"] == "dynamic_column":
        st = compute_bo_stats(net_pips_hs, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
        net = net_pips_hs
    else:
        raise ValueError(f"Unknown scenario type: {scenario['type']}")

    strict_losses = int(st["losses"]) - int(st["draws"])
    assert int(st["wins"]) + strict_losses + int(st["draws"]) == int(st["n"])
    st_ext = dict(st)
    st_ext["strict_losses"] = strict_losses
    st_ext["draws_as_lose"] = int(st["draws"])
    return st_ext, net


def stationary_block_bootstrap_mdd_bo(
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
    guard: Optional[ResourceGuard] = None,
) -> Dict[str, Any]:
    """
    Stationary Block Bootstrap (Politis & Romano 1994; geometric block length with mean=block_length)
    evaluating ruin-aware 50,000 JPY / 1,000 JPY stake Peak Max DD and Ruin Probability in float64.

    Mathematical equivalence to gsr_audit_core.capital_sim.simulate_bo_standard:
    - Each WIN pays +stake*(payoff-1), each LOSE/DRAW pays -stake.
    - Execution halts permanently as soon as balance + eps < stake (or <= 0).
    - Max DD is strictly capped at 100.0% (and cannot exceed 100% since equity >= 0 before halt).
    """
    wins_mask, _, _ = classify_bo_outcomes(net_pips, eps=eps)
    n = int(wins_mask.size)
    if n == 0:
        return {
            "n_trades": 0,
            "n_boot": int(n_boot),
            "block_length": int(block_length),
            "seed": int(seed),
            "mdd_mean_pct": 0.0,
            "mdd_p50_pct": 0.0,
            "mdd_p90_pct": 0.0,
            "mdd_p95_pct": 0.0,
            "mdd_p99_pct": 0.0,
            "mdd_max_pct": 0.0,
            "prob_dd_gt_limit": 0.0,
            "prob_ruin": 0.0,
            "final_cap_p05_jpy": float(initial_capital_jpy),
            "final_cap_p50_jpy": float(initial_capital_jpy),
            "final_cap_p95_jpy": float(initial_capital_jpy),
        }

    win_pnl = float(stake_jpy) * (float(payoff) - 1.0)
    loss_pnl = -float(stake_jpy)
    pnl_obs = np.where(wins_mask, win_pnl, loss_pnl).astype(np.float64)

    p_new_block = 1.0 / float(max(1, int(block_length)))
    rng = np.random.default_rng(int(seed))

    mdd_pcts = np.empty(n_boot, dtype=np.float64)
    ruined_flags = np.empty(n_boot, dtype=bool)
    final_caps = np.empty(n_boot, dtype=np.float64)

    # Bounded batch size keeps working RAM tiny (~40-80 MB)
    batch_sz = min(n_boot, max(16, min(256, 4_000_000 // max(1, n))))
    halt_threshold = float(stake_jpy) - float(eps)

    pos = 0
    while pos < n_boot:
        if guard is not None:
            guard.check(stage=f"sbb_mdd_batch_{pos}")
        cur = min(batch_sz, n_boot - pos)

        # Generate Stationary Block Bootstrap indices:
        # At t=0 choose uniform start in [0, n); at each t>0 start new block with prob p_new_block,
        # otherwise advance previous index circularly by +1 mod n.
        u = rng.random((cur, n), dtype=np.float64)
        new_block = u < p_new_block
        new_block[:, 0] = True

        # Vectorized stationary block index construction:
        # Within each block segment starting at column s with random start r_s,
        # index at column t is (r_s + (t - s)) % n.
        # Compute last-True column index via np.maximum.accumulate on column positions!
        col_idx = np.arange(n, dtype=np.int64)
        seg_start_col = np.maximum.accumulate(np.where(new_block, col_idx[None, :], 0), axis=1)
        rand_starts = rng.integers(0, n, size=(cur, n), dtype=np.int64)
        row_arange = np.arange(cur, dtype=np.int64)[:, None]
        chosen_start = rand_starts[row_arange, seg_start_col]
        boot_idx = (chosen_start + (col_idx[None, :] - seg_start_col)) % n

        pnl_batch = pnl_obs[boot_idx]

        # Cumulative equity from initial_capital_jpy (before checking halt)
        eq_raw = float(initial_capital_jpy) + np.cumsum(pnl_batch, axis=1, dtype=np.float64)

        # Detect first trade after which equity < stake_jpy - eps (or <= 0)
        # Note: equity[t] is balance AFTER trade t (0-indexed). If equity[t] < halt_threshold,
        # trade t+1 cannot execute, so all subsequent balances equal equity[t].
        below = (eq_raw <= 0.0) | (eq_raw < halt_threshold)
        any_below = np.any(below, axis=1)
        first_below_col = np.argmax(below, axis=1)  # valid where any_below is True

        # Freeze equity after first_below_col
        eq_adj = eq_raw
        if bool(np.any(any_below)):
            # Clamp any negative balance (defensive; impossible when stake <= balance before trade)
            for r_i in np.flatnonzero(any_below):
                h_col = int(first_below_col[r_i])
                halt_val = max(0.0, float(eq_adj[r_i, h_col]))
                eq_adj[r_i, h_col:] = halt_val

        # Prepend initial_capital_jpy for Peak Max DD computation
        peaks = np.maximum(float(initial_capital_jpy), np.maximum.accumulate(eq_adj, axis=1))
        dd_pct_mat = np.where(peaks > 0.0, ((peaks - eq_adj) / peaks) * 100.0, 0.0)
        batch_mdd = np.clip(np.max(dd_pct_mat, axis=1), 0.0, 100.0)

        mdd_pcts[pos : pos + cur] = batch_mdd
        ruined_flags[pos : pos + cur] = any_below
        final_caps[pos : pos + cur] = eq_adj[:, -1]
        pos += cur

    return {
        "n_trades": n,
        "n_boot": int(n_boot),
        "block_length": int(block_length),
        "seed": int(seed),
        "mdd_mean_pct": float(np.mean(mdd_pcts, dtype=np.float64)),
        "mdd_p50_pct": float(np.percentile(mdd_pcts, 50.0)),
        "mdd_p90_pct": float(np.percentile(mdd_pcts, 90.0)),
        "mdd_p95_pct": float(np.percentile(mdd_pcts, 95.0)),
        "mdd_p99_pct": float(np.percentile(mdd_pcts, 99.0)),
        "mdd_max_pct": float(np.max(mdd_pcts)),
        "prob_dd_gt_limit": float(np.mean(mdd_pcts > float(max_dd_limit_pct), dtype=np.float64)),
        "prob_ruin": float(np.mean(ruined_flags, dtype=np.float64)),
        "final_cap_p05_jpy": float(np.percentile(final_caps, 5.0)),
        "final_cap_p50_jpy": float(np.percentile(final_caps, 50.0)),
        "final_cap_p95_jpy": float(np.percentile(final_caps, 95.0)),
    }


def compute_largest_6connected_component(
    active_coords: Sequence[Tuple[int, int, int]],
) -> int:
    """Compute the largest 6-connected (face-adjacent) component size in the 4x4x4 3D grid."""
    coord_set = set(active_coords)
    visited = set()
    best = 0
    neighbors = ((1, 0, 0), (-1, 0, 0), (0, 1, 0), (0, -1, 0), (0, 0, 1), (0, 0, -1))
    for start in coord_set:
        if start in visited:
            continue
        q = deque([start])
        visited.add(start)
        size = 0
        while q:
            i, j, k = q.popleft()
            size += 1
            for di, dj, dk in neighbors:
                nxt = (i + di, j + dj, k + dk)
                if nxt in coord_set and nxt not in visited:
                    visited.add(nxt)
                    q.append(nxt)
        if size > best:
            best = size
    return best


def assign_disjoint_numeric_bins(
    values: np.ndarray,
    bins: Tuple[Tuple[str, float, float, bool], ...],
    axis_name: str,
) -> np.ndarray:
    """Assign finite float64 values to strictly disjoint numeric bins."""
    arr = np.asarray(values, dtype=np.float64)
    out = np.full(arr.shape, "", dtype=object)
    for label, lo, hi, inc_hi in bins:
        if inc_hi:
            mask = (arr >= lo) & (arr <= hi)
        else:
            mask = (arr >= lo) & (arr < hi)
        out[mask] = label
    if bool(np.any(out == "")):
        bad = arr[out == ""][:5].tolist()
        raise ValueError(f"[{axis_name}] Values fell outside disjoint bins: {bad}")
    return out


def assign_pre15m_thinness_quartiles(values: np.ndarray) -> Tuple[np.ndarray, Dict[str, Any]]:
    """
    Partition pre15m_thinness_ratio into IS-fixed per-symbol disjoint quartiles (Q1..Q4)
    plus an explicit MISSING_NAN bucket so 100% of rows are conserved.
    """
    arr = np.asarray(values, dtype=np.float64)
    finite_mask = np.isfinite(arr)
    out = np.full(arr.shape, "MISSING_NAN", dtype=object)
    finite_vals = arr[finite_mask]

    if finite_vals.size == 0:
        return out, {"q25": None, "q50": None, "q75": None, "levels": ["MISSING_NAN"]}

    q25, q50, q75 = [float(x) for x in np.percentile(finite_vals, [25.0, 50.0, 75.0])]
    labels = [
        f"Q1_LOW (<{q25:.4f})",
        f"Q2_MIDLOW ([{q25:.4f},{q50:.4f}))",
        f"Q3_MIDHIGH ([{q50:.4f},{q75:.4f}))",
        f"Q4_HIGH (>={q75:.4f})",
    ]
    out[finite_mask & (arr < q25)] = labels[0]
    out[finite_mask & (arr >= q25) & (arr < q50)] = labels[1]
    out[finite_mask & (arr >= q50) & (arr < q75)] = labels[2]
    out[finite_mask & (arr >= q75)] = labels[3]

    all_levels = labels + ["MISSING_NAN"]
    return out, {"q25": q25, "q50": q50, "q75": q75, "levels": all_levels}


def evaluate_192cell_plateau_for_symbol(
    sym_df: pd.DataFrame,
    symbol: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Evaluate all 64 disjoint 3D Plateau cells for one symbol using
    gsr_audit_core.stats_engine.compute_disjoint_3d_marginals (at +0.1p primary gate)
    plus exact 5-friction metrics per cell.
    """
    audit_p01 = compute_disjoint_3d_marginals(
        sym_df,
        ("axis1_bin", "axis2_bin", "axis3_bin"),
        diff_pips_col="raw_pips",
        ordered_levels_map=ORDERED_3D_LEVELS,
        friction_pips=0.1,
        payoff=PAYOFF,
        eps=EPS,
        min_cell_n=30,
        min_slice_n=10,
    )

    # Identify which (axis, level) pairs triggered PSEUDO_PLATEAU_WARNING
    warned_axis_levels = {
        (w["axis"], str(w["level"])) for w in audit_p01["warnings"]
    }

    rows: List[Dict[str, Any]] = []
    clb_pass_coords: List[Tuple[int, int, int]] = []
    raw_pos_coords: List[Tuple[int, int, int]] = []
    n_sum_check = 0

    for i1, b1 in enumerate(AXIS1_LEVELS):
        m1 = sym_df["axis1_bin"] == b1
        for i2, b2 in enumerate(AXIS2_LEVELS):
            m12 = m1 & (sym_df["axis2_bin"] == b2)
            for i3, b3 in enumerate(AXIS3_LEVELS):
                sub = sym_df.loc[m12 & (sym_df["axis3_bin"] == b3)]
                raw_arr = sub["raw_pips"].to_numpy(dtype=np.float64)
                hs_arr = sub["net_pips_hs"].to_numpy(dtype=np.float64)

                n_cell = int(raw_arr.size)
                n_sum_check += n_cell

                st00 = compute_bo_stats(raw_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
                st01 = compute_bo_stats(raw_arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
                st02 = compute_bo_stats(raw_arr, friction_pips=0.2, payoff=PAYOFF, eps=EPS)
                st03 = compute_bo_stats(raw_arr, friction_pips=0.3, payoff=PAYOFF, eps=EPS)
                sths = compute_bo_stats(hs_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)

                wins_p01 = int(st01["wins"])
                draws_p01 = int(st01["draws"])
                strict_losses_p01 = int(st01["losses"]) - draws_p01
                assert wins_p01 + strict_losses_p01 + draws_p01 == n_cell

                cell_pseudo_flag = (
                    ("axis1_bin", b1) in warned_axis_levels
                    or ("axis2_bin", b2) in warned_axis_levels
                    or ("axis3_bin", b3) in warned_axis_levels
                )

                clb_pass = bool(st01["beats_be_clb975_t"])
                if n_cell >= 30 and clb_pass:
                    clb_pass_coords.append((i1, i2, i3))
                if n_cell >= 30 and bool(st01["beats_be_raw"]):
                    raw_pos_coords.append((i1, i2, i3))

                rows.append(
                    {
                        "symbol": symbol,
                        "axis1_bin": b1,
                        "axis2_bin": b2,
                        "axis3_bin": b3,
                        "plateau_cell_id": f"{b1}|{b2}|{b3}",
                        "n": n_cell,
                        "wins": wins_p01,
                        "strict_losses": strict_losses_p01,
                        "draws_as_lose": draws_p01,
                        "wr_p00": st00["win_rate"],
                        "ev_p00": st00["ev"],
                        "clb_p00": st00["clb_975_ev_t"],
                        "wr_p01": st01["win_rate"],
                        "ev_p01": st01["ev"],
                        "hac_se_p01": st01["se_hac_ev"],
                        "clb_p01": st01["clb_975_ev_t"],
                        "clb_pass_p01": clb_pass,
                        "wr_p02": st02["win_rate"],
                        "ev_p02": st02["ev"],
                        "clb_p02": st02["clb_975_ev_t"],
                        "wr_p03": st03["win_rate"],
                        "ev_p03": st03["ev"],
                        "clb_p03": st03["clb_975_ev_t"],
                        "wr_hs": sths["win_rate"],
                        "ev_hs": sths["ev"],
                        "clb_hs": sths["clb_975_ev_t"],
                        "mean_raw_pips": float(np.mean(raw_arr, dtype=np.float64)) if n_cell > 0 else None,
                        "median_raw_pips": float(np.median(raw_arr)) if n_cell > 0 else None,
                        "pseudo_plateau_flag": bool(cell_pseudo_flag),
                    }
                )

    if n_sum_check != int(len(sym_df)):
        raise RuntimeError(
            f"[{symbol}] 64-cell plateau population conservation mismatch: sum={n_sum_check} != {len(sym_df)}"
        )

    largest_clb_cc = compute_largest_6connected_component(clb_pass_coords)
    largest_raw_pos_cc = compute_largest_6connected_component(raw_pos_coords)

    # Check if ALL 3 axes have positive disjoint marginal increments anywhere & no PSEUDO_PLATEAU_WARNING
    positive_marginal_axes_count = 0
    for ax_name in ("axis1_bin", "axis2_bin", "axis3_bin"):
        slices = audit_p01["marginals_1d"][ax_name]["disjoint_slices"]
        if any((s["n"] >= 30 and s["ev"] is not None and s["ev"] > 0.0) for s in slices):
            positive_marginal_axes_count += 1

    # Top 5 cells by clb_p01 (with n >= 30 first, fallback all)
    ranked = sorted(
        rows,
        key=lambda r: (
            r["clb_p01"] if r["clb_p01"] is not None else -1e9,
            r["ev_p01"] if r["ev_p01"] is not None else -1e9,
        ),
        reverse=True,
    )

    valid_cells_n30 = [r for r in rows if r["n"] >= 30]
    summary = {
        "symbol": symbol,
        "total_cells": len(rows),
        "population_sum_verified": n_sum_check,
        "valid_cells_n_ge_30": len(valid_cells_n30),
        "positive_ev_p01_cells_all": sum(1 for r in rows if r["ev_p01"] is not None and r["ev_p01"] > 0.0),
        "positive_ev_p01_cells_n_ge_30": sum(1 for r in valid_cells_n30 if r["ev_p01"] is not None and r["ev_p01"] > 0.0),
        "clb_pass_p01_cells_all": sum(1 for r in rows if r["clb_pass_p01"]),
        "clb_pass_p01_cells_n_ge_30": sum(1 for r in valid_cells_n30 if r["clb_pass_p01"]),
        "clb_pass_p02_cells_n_ge_30": sum(
            1 for r in valid_cells_n30 if r["clb_p02"] is not None and r["clb_p02"] > 0.0
        ),
        "largest_6connected_clb_p01_component": largest_clb_cc,
        "largest_6connected_raw_pos_p01_component": largest_raw_pos_cc,
        "positive_marginal_axes_count": positive_marginal_axes_count,
        "pseudo_plateau_warning": bool(audit_p01["pseudo_plateau_warning"]),
        "pseudo_plateau_warnings_count": len(audit_p01["warnings"]),
        "pseudo_plateau_warnings": audit_p01["warnings"],
        "gate3_pass": bool(
            (largest_clb_cc >= 2)
            and (positive_marginal_axes_count == 3)
            and (not bool(audit_p01["pseudo_plateau_warning"]))
        ),
        "top5_cells_by_clb_p01": ranked[:5],
        "worst3_cells_by_clb_p01": ranked[-3:],
    }
    return rows, summary


def evaluate_11axis_marginals_and_wf(
    sym_df: pd.DataFrame,
    symbol: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Evaluate all 11 pre-registered 1D disjoint marginal axes & WF split (EARLY 2015-2018 vs LATE 2019-2021)
    for one symbol, verifying exact population conservation on EVERY axis.
    """
    df = sym_df.copy()
    n_sym = int(len(df))

    thin_bins, thin_meta = assign_pre15m_thinness_quartiles(
        df["pre15m_thinness_ratio"].to_numpy(dtype=np.float64)
    )
    spread_bands = SPREAD_NOW_BANDS_BY_SYMBOL[symbol]
    spread_bins = assign_disjoint_numeric_bins(
        df["spread_now_pips"].to_numpy(dtype=np.float64),
        spread_bands,
        f"spread_now_pips/{symbol}",
    )
    wick_bins = assign_disjoint_numeric_bins(
        df["bar_t_opp_wick_ratio"].to_numpy(dtype=np.float64),
        OPP_WICK_BINS,
        f"bar_t_opp_wick_ratio/{symbol}",
    )
    imb_bins = assign_disjoint_numeric_bins(
        df["tick_imbalance_t"].to_numpy(dtype=np.float64),
        TICK_IMBALANCE_BINS,
        f"tick_imbalance_t/{symbol}",
    )
    year_str = df["year_utc"].astype(int).astype(str).to_numpy()
    wf_split = np.where(df["year_utc"].to_numpy(dtype=np.int32) <= 2018, "EARLY_2015_2018", "LATE_2019_2021")

    df["_pre15m_thinness_bin"] = thin_bins
    df["_spread_now_bin"] = spread_bins
    df["_opp_wick_bin"] = wick_bins
    df["_tick_imb_bin"] = imb_bins
    df["_year_str"] = year_str
    df["_wf_split"] = wf_split

    axes_spec: List[Tuple[str, str, Sequence[str], bool]] = [
        ("axis1_tick_surge_ratio", "axis1_bin", AXIS1_LEVELS, True),
        ("axis2_spread_compress_ratio", "axis2_bin", AXIS2_LEVELS, True),
        ("axis3_abs_sweep_atr_ratio", "axis3_bin", AXIS3_LEVELS, True),
        ("pre15m_thinness_ratio", "_pre15m_thinness_bin", thin_meta["levels"], False),
        ("spread_now_pips", "_spread_now_bin", [b[0] for b in spread_bands], True),
        ("bar_t_opp_wick_ratio", "_opp_wick_bin", [b[0] for b in OPP_WICK_BINS], True),
        ("tick_imbalance_t", "_tick_imb_bin", [b[0] for b in TICK_IMBALANCE_BINS], True),
        ("session_utc", "session_utc", SESSION_ORDER, False),
        ("direction", "direction", DIRECTION_ORDER, False),
        ("year_utc", "_year_str", YEAR_ORDER, False),
        ("wf_split", "_wf_split", WF_SPLIT_ORDER, False),
    ]

    all_rows: List[Dict[str, Any]] = []
    axis_summary: Dict[str, Any] = {
        "symbol": symbol,
        "expected_n": n_sym,
        "pre15m_thinness_quartiles": thin_meta,
        "axes_conservation": {},
        "pseudo_plateau_by_ordered_axis": {},
        "wf_split": {},
    }

    for axis_name, col_name, levels, run_pseudo_audit in axes_spec:
        pseudo_warned_levels = set()
        if run_pseudo_audit and n_sym > 0:
            p_audit = detect_pseudo_plateau_along_axis(
                df,
                col_name,
                diff_pips_col="raw_pips",
                ordered_levels=list(levels),
                friction_pips=0.1,
                payoff=PAYOFF,
                eps=EPS,
                min_slice_n=10,
            )
            axis_summary["pseudo_plateau_by_ordered_axis"][axis_name] = {
                "pseudo_plateau_warning": bool(p_audit["pseudo_plateau_warning"]),
                "warnings_count": len(p_audit["warnings"]),
                "warnings": p_audit["warnings"],
            }
            pseudo_warned_levels = {str(w["level"]) for w in p_audit["warnings"]}

        ax_n_sum = 0
        for order_idx, lvl in enumerate(levels):
            sub = df.loc[df[col_name] == lvl]
            raw_arr = sub["raw_pips"].to_numpy(dtype=np.float64)
            hs_arr = sub["net_pips_hs"].to_numpy(dtype=np.float64)
            n_slice = int(raw_arr.size)
            ax_n_sum += n_slice

            st00 = compute_bo_stats(raw_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
            st01 = compute_bo_stats(raw_arr, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
            st02 = compute_bo_stats(raw_arr, friction_pips=0.2, payoff=PAYOFF, eps=EPS)
            st03 = compute_bo_stats(raw_arr, friction_pips=0.3, payoff=PAYOFF, eps=EPS)
            sths = compute_bo_stats(hs_arr, friction_pips=0.0, payoff=PAYOFF, eps=EPS)

            wins_p01 = int(st01["wins"])
            draws_p01 = int(st01["draws"])
            strict_losses_p01 = int(st01["losses"]) - draws_p01
            assert wins_p01 + strict_losses_p01 + draws_p01 == n_slice

            row_rec = {
                "symbol": symbol,
                "axis_name": axis_name,
                "order_idx": order_idx,
                "bucket": str(lvl),
                "n": n_slice,
                "share_pct": round((n_slice / n_sym) * 100.0, 4) if n_sym > 0 else 0.0,
                "wins_p01": wins_p01,
                "strict_losses_p01": strict_losses_p01,
                "draws_as_lose_p01": draws_p01,
                "wr_p00": st00["win_rate"],
                "ev_p00": st00["ev"],
                "clb_p00": st00["clb_975_ev_t"],
                "wr_p01": st01["win_rate"],
                "ev_p01": st01["ev"],
                "hac_se_p01": st01["se_hac_ev"],
                "clb_p01": st01["clb_975_ev_t"],
                "clb_pass_p01": bool(st01["beats_be_clb975_t"]),
                "wr_p02": st02["win_rate"],
                "ev_p02": st02["ev"],
                "clb_p02": st02["clb_975_ev_t"],
                "wr_p03": st03["win_rate"],
                "ev_p03": st03["ev"],
                "clb_p03": st03["clb_975_ev_t"],
                "wr_hs": sths["win_rate"],
                "ev_hs": sths["ev"],
                "clb_hs": sths["clb_975_ev_t"],
                "mean_raw_pips": float(np.mean(raw_arr, dtype=np.float64)) if n_slice > 0 else None,
                "median_raw_pips": float(np.median(raw_arr)) if n_slice > 0 else None,
                "pseudo_plateau_flag": str(lvl) in pseudo_warned_levels,
            }
            all_rows.append(row_rec)

            if axis_name == "wf_split":
                axis_summary["wf_split"][str(lvl)] = row_rec

        if ax_n_sum != n_sym:
            raise RuntimeError(
                f"[{symbol}] 1D marginal conservation violation on axis '{axis_name}': sum={ax_n_sum} != {n_sym}"
            )
        axis_summary["axes_conservation"][axis_name] = {
            "sum_n": ax_n_sum,
            "expected_n": n_sym,
            "conserved": True,
        }

    return all_rows, axis_summary


def evaluate_symbol_stage2(
    sym_df: pd.DataFrame,
    *,
    symbol: str,
    symbol_idx: int,
    max_workers: int,
    n_boot: int,
    block_length: int,
    base_seed: int,
    guard: ResourceGuard,
) -> Dict[str, Any]:
    """Run complete standalone Stage 2 evaluation for one symbol."""
    guard.check(stage=f"eval_start_{symbol}")
    raw_pips = sym_df["raw_pips"].to_numpy(dtype=np.float64)
    net_pips_hs = sym_df["net_pips_hs"].to_numpy(dtype=np.float64)
    n_sym = int(raw_pips.size)

    # 1. Fixed friction stress test via gsr_audit_core.stress_tests.friction_stress_test
    fixed_stress = friction_stress_test(
        raw_pips,
        friction_levels=(0.0, 0.1, 0.2, 0.3),
        payoff=PAYOFF,
        eps=EPS,
    )

    # 2. Standalone 5 friction scenarios + Official 50,000 JPY Capital Sim + Block Bootstrap
    friction_capital_rows: List[Dict[str, Any]] = []
    scenario_details: Dict[str, Any] = {}

    for sc_idx, sc in enumerate(FRICTION_SCENARIOS):
        guard.check(stage=f"scenario_{symbol}_{sc['id']}")
        sc_id = sc["id"]
        st, net_arr = _stats_for_scenario(raw_pips, net_pips_hs, sc)

        # Official 50,000 JPY ruin-aware BO_STANDARD simulation (gsr_audit_core.capital_sim)
        cap = simulate_bo_standard(
            net_arr,
            is_wins_mask=False,
            stake_jpy=STAKE_JPY,
            initial_capital_jpy=INITIAL_CAPITAL_JPY,
            payoff=PAYOFF,
            eps=EPS,
            max_dd_limit_pct=MAX_DD_LIMIT_PCT,
        )
        eligible = validate_official_eligibility(cap, label=f"{symbol}/{sc_id}")
        if not eligible:
            raise RuntimeError(f"[{symbol}/{sc_id}] Capital sim failed official eligibility validation.")

        # Block bootstrap EV via gsr_audit_core.stress_tests.block_bootstrap_test
        # and Stationary Block Bootstrap MDD on official 50,000 JPY scale
        wins_mask, _, _ = classify_bo_outcomes(net_arr, eps=EPS)
        ev_series = np.where(wins_mask, PAYOFF_WIN, PAYOFF_LOSS).astype(np.float64)
        sc_seed = int(base_seed + symbol_idx * 100 + sc_idx)

        boot_ev = block_bootstrap_test(
            ev_series,
            n_resamples=n_boot,
            block_size=block_length,
            seed=sc_seed,
            max_workers=max_workers,
            guard=guard,
        )
        boot_mdd = stationary_block_bootstrap_mdd_bo(
            net_arr,
            initial_capital_jpy=INITIAL_CAPITAL_JPY,
            stake_jpy=STAKE_JPY,
            payoff=PAYOFF,
            eps=EPS,
            max_dd_limit_pct=MAX_DD_LIMIT_PCT,
            block_length=block_length,
            n_boot=n_boot,
            seed=sc_seed,
            guard=guard,
        )

        # Strip large equity_curve_jpy list before storing in lightweight summary
        cap_light = {k: v for k, v in cap.items() if k != "equity_curve_jpy"}
        cap_light["ruin_flag"] = bool(cap["ruined"])
        cap_light["ruin_trade_index"] = cap["halt_trade_index"]

        row_fc = {
            "symbol": symbol,
            "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
            "scenario_id": sc_id,
            "scenario_label": sc["label"],
            "role": sc["role"],
            "n": st["n"],
            "wins": st["wins"],
            "strict_losses": st["strict_losses"],
            "draws_as_lose": st["draws_as_lose"],
            "win_rate": st["win_rate"],
            "breakeven_wr": BREAKEVEN_WR,
            "ev": st["ev"],
            "se_hac_ev": st["se_hac_ev"],
            "nw_lag": st["nw_lag"],
            "t_stat_ev": st["t_stat_ev"],
            "clb_975_ev_norm": st["clb_975_ev_norm"],
            "clb_975_ev_t": st["clb_975_ev_t"],
            "beats_be_raw": bool(st["beats_be_raw"]),
            "beats_be_clb975_t": bool(st["beats_be_clb975_t"]),
            "mean_net_pips": st["mean_net_pips"],
            "median_net_pips": st["median_net_pips"],
            "boot_ev_ci_lower_975": boot_ev["ci_lower_975"],
            "boot_ev_ci_upper_975": boot_ev["ci_upper_975"],
            "boot_ev_p_value_le_zero": boot_ev["p_value_le_zero"],
            "boot_ev_beats_zero_975": bool(boot_ev["beats_zero_ci_975"]),
            "initial_capital_jpy": cap_light["initial_capital_jpy"],
            "stake_jpy": cap_light["stake_jpy"],
            "executed_trades": cap_light["executed_trades"],
            "skipped_insufficient_balance_trades": cap_light["skipped_insufficient_balance_trades"],
            "final_capital_jpy": cap_light["final_capital_jpy"],
            "net_profit_jpy": cap_light["net_profit_jpy"],
            "return_pct": cap_light["return_pct"],
            "profit_factor": cap_light["profit_factor"],
            "max_dd_jpy": cap_light["max_dd_jpy"],
            "max_dd_pct": cap_light["max_dd_pct"],
            "dd_within_25pct": bool(cap_light["dd_within_limit"]),
            "max_losing_streak": cap_light["max_losing_streak"],
            "ruin_flag": bool(cap_light["ruin_flag"]),
            "ruin_trade_index": cap_light["ruin_trade_index"],
            "boot_mdd_p50_pct": boot_mdd["mdd_p50_pct"],
            "boot_mdd_p95_pct": boot_mdd["mdd_p95_pct"],
            "boot_mdd_p99_pct": boot_mdd["mdd_p99_pct"],
            "boot_prob_dd_gt_25pct": boot_mdd["prob_dd_gt_limit"],
            "boot_prob_ruin": boot_mdd["prob_ruin"],
        }
        friction_capital_rows.append(row_fc)
        scenario_details[sc_id] = {
            "stats": st,
            "capital_official": cap_light,
            "bootstrap_ev": boot_ev,
            "bootstrap_mdd_stationary": boot_mdd,
        }

    # 3. 64-Cell Non-Cumulative 3D Plateau
    guard.check(stage=f"plateau_{symbol}")
    plateau_rows, plateau_summary = evaluate_192cell_plateau_for_symbol(sym_df, symbol)

    # 4. 11-Axis Disjoint Marginals & WF Split
    guard.check(stage=f"marginals_{symbol}")
    marginal_rows, marginal_summary = evaluate_11axis_marginals_and_wf(sym_df, symbol)

    # 5. Anti-False-Negative Diagnostic (Reverse direction at +0.0p & +0.1p — READ-ONLY)
    rev_raw_pips = -raw_pips
    rev_p00 = compute_bo_stats(rev_raw_pips, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
    rev_p01 = compute_bo_stats(rev_raw_pips, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
    anti_fn = {
        "read_only_diagnostic_only": True,
        "adoption_prohibited_note": "実装バグによる偽棄却の有無を証明するための読み取り専用診断（事後反転採用厳禁）。",
        "p00": {
            "n": rev_p00["n"],
            "wins": rev_p00["wins"],
            "draws": rev_p00["draws"],
            "win_rate": rev_p00["win_rate"],
            "ev": rev_p00["ev"],
            "se_hac_ev": rev_p00["se_hac_ev"],
            "clb_975_ev_t": rev_p00["clb_975_ev_t"],
            "beats_be_clb975_t": bool(rev_p00["beats_be_clb975_t"]),
        },
        "p01": {
            "n": rev_p01["n"],
            "wins": rev_p01["wins"],
            "draws": rev_p01["draws"],
            "win_rate": rev_p01["win_rate"],
            "ev": rev_p01["ev"],
            "se_hac_ev": rev_p01["se_hac_ev"],
            "clb_975_ev_t": rev_p01["clb_975_ev_t"],
            "beats_be_clb975_t": bool(rev_p01["beats_be_clb975_t"]),
        },
    }

    # 6. Formal Mechanical Gate Evaluation (Standalone per Symbol)
    p01_st = scenario_details["p01"]["stats"]
    p01_cap = scenario_details["p01"]["capital_official"]
    p02_st = scenario_details["p02"]["stats"]
    p02_cap = scenario_details["p02"]["capital_official"]

    gate2_pass = bool(p01_st["beats_be_clb975_t"])
    gate3_pass = bool(plateau_summary["gate3_pass"])
    gate5_p02_wr_pass = bool(p02_st["win_rate"] is not None and p02_st["win_rate"] > BREAKEVEN_WR)
    gate5_cap_p01_pass = bool((not p01_cap["ruin_flag"]) and p01_cap["dd_within_limit"])
    gate5_cap_p02_pass = bool((not p02_cap["ruin_flag"]) and p02_cap["dd_within_limit"])
    gate5_pass = bool(gate5_p02_wr_pass and gate5_cap_p01_pass)

    provisional_verdict = (
        "ADOPT_FOR_SPARK_AUDIT"
        if (gate2_pass and gate3_pass and gate5_pass)
        else "IS_FAIL_CANDIDATE_REJECT"
    )

    return {
        "symbol": symbol,
        "tier": "PRIMARY" if symbol in PRIMARY_SYMBOLS else "SECONDARY",
        "n_evaluated": n_sym,
        "mean_raw_pips": float(np.mean(raw_pips, dtype=np.float64)) if n_sym > 0 else None,
        "median_raw_pips": float(np.median(raw_pips)) if n_sym > 0 else None,
        "fixed_friction_stress_summary": {
            "surviving_levels_raw": fixed_stress["surviving_levels_raw"],
            "surviving_levels_clb975_t": fixed_stress["surviving_levels_clb975_t"],
            "survives_all_raw": fixed_stress["survives_all_raw"],
            "survives_all_clb975_t": fixed_stress["survives_all_clb975_t"],
        },
        "scenarios": scenario_details,
        "friction_capital_rows": friction_capital_rows,
        "plateau_rows": plateau_rows,
        "plateau_summary": plateau_summary,
        "marginal_rows": marginal_rows,
        "marginal_summary": marginal_summary,
        "anti_false_negative_reverse": anti_fn,
        "gates": {
            "gate2_hac_clb_p01_pass": gate2_pass,
            "gate3_disjoint_3d_plateau_pass": gate3_pass,
            "gate5_p02_wr_gt_be_pass": gate5_p02_wr_pass,
            "gate5_official_cap_p01_pass": gate5_cap_p01_pass,
            "gate5_official_cap_p02_pass": gate5_cap_p02_pass,
            "gate5_friction_and_capital_pass": gate5_pass,
            "all_gates_pass": bool(gate2_pass and gate3_pass and gate5_pass),
        },
        "provisional_verdict": provisional_verdict,
    }


# =============================================================================
# 4. Lightweight Report & Canonical Artifact Writers (Pure LF)
# =============================================================================
def _fmt_pct(val: Optional[float], digits: int = 2) -> str:
    return "N/A" if val is None else f"{val * 100.0:.{digits}f}%"


def _fmt_num(val: Optional[float], digits: int = 4, signed: bool = False) -> str:
    if val is None:
        return "N/A"
    return f"{val:+.{digits}f}" if signed else f"{val:.{digits}f}"


def _write_lf_csv(df: pd.DataFrame, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    csv_text = df.to_csv(index=False, lineterminator="\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(csv_text)
    return compute_sha256(path)


def _write_lf_text(text: str, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    clean = text.replace("\r\n", "\n").replace("\r", "\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(clean)
    return compute_sha256(path)


def render_stage2_markdown_report(summary: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append(f"# GSR-2027W02 Stage 2 統計・192セル3D Plateau・公式5万円資金検証報告書 (`{CANDIDATE_ID}`)")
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
    lines.append(f"| 評価母数 (`continuity_pass_6m == True`) | **`{summary['population']['total_continuity_pass_6m']:,}`** 件（Stage 1 受理 `{summary['population']['total_accepted']:,}` 件、6m不連続除外 `{summary['population']['total_continuity_fail_6m']:,}` 件、M1 Open 結合欠損 **`0`** 件） |")
    lines.append(f"| 恒久規約 (`PAYOFF / BE WR / EPS`) | `{PAYOFF:.2f}` / `{BREAKEVEN_WR*100:.4f}%` / `{EPS:.0e}`（同値 `abs(net_pips) <= EPS` は `DRAW_AS_LOSE (-1.00)`） |")
    lines.append(f"| 候補全体 仮判定 | **`{summary['overall_provisional_verdict']}`** |")
    lines.append("")

    lines.append("## 2. 通貨単体 総合判定（Gate 2 / Gate 3 / Gate 5）")
    lines.append("")
    lines.append("| 通貨 (区分) | 評価件数 | +0.1p WR | +0.1p EV | +0.1p CLB 97.5% (t) | Gate 2 (HAC) | Gate 3 (3D Plateau) | Gate 5 (+0.2p WR & 5万資金) | 単体仮判定 |")
    lines.append("|---|---:|---:|---:|---:|:---:|:---:|:---:|---|")
    for sym in DEFAULT_SYMBOLS:
        s = summary["symbols"][sym]
        p01 = s["scenarios"]["p01"]["stats"]
        g = s["gates"]
        lines.append(
            f"| `{sym}` ({s['tier']}) | {s['n_evaluated']:,} | {_fmt_pct(p01['win_rate'])} | "
            f"{_fmt_num(p01['ev'], 4, True)} | {_fmt_num(p01['clb_975_ev_t'], 4, True)} | "
            f"{'PASS' if g['gate2_hac_clb_p01_pass'] else 'FAIL'} | "
            f"{'PASS' if g['gate3_disjoint_3d_plateau_pass'] else 'FAIL'} | "
            f"{'PASS' if g['gate5_friction_and_capital_pass'] else 'FAIL'} | "
            f"**`{s['provisional_verdict']}`** |"
        )
    lines.append("")

    lines.append("## 3. 通貨別 5 摩擦水準成績 & 公式 50,000 円資金管理（`ruin_flag` / Block Bootstrap）")
    lines.append("")
    for sym in DEFAULT_SYMBOLS:
        s = summary["symbols"][sym]
        lines.append(f"### 3.{DEFAULT_SYMBOLS.index(sym)+1} `{sym}` ({s['tier']}, `n = {s['n_evaluated']:,}`, mean raw = `{_fmt_num(s['mean_raw_pips'], 4, True)}` pips, median raw = `{_fmt_num(s['median_raw_pips'], 4, True)}` pips)")
        lines.append("")
        lines.append("| 摩擦水準 | Wins / StrictLose / Draw | WR | EV | HAC SE | CLB 97.5% (t) | Boot EV 97.5% CI下限 | 5万最終残高 | Max DD% | `ruin_flag` (停止idx) | Boot MDD p50 / p95 / p99 | Boot Ruin確率 |")
        lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|:---:|---|---:|")
        for sc in FRICTION_SCENARIOS:
            sc_id = sc["id"]
            d = s["scenarios"][sc_id]
            st = d["stats"]
            cp = d["capital_official"]
            bev = d["bootstrap_ev"]
            bmdd = d["bootstrap_mdd_stationary"]
            ruin_str = f"**TRUE** (`{cp['ruin_trade_index']}`)" if cp["ruin_flag"] else "False (`-`)"
            lines.append(
                f"| `{sc['label']}` | {st['wins']:,} / {st['strict_losses']:,} / {st['draws_as_lose']:,} | "
                f"{_fmt_pct(st['win_rate'])} | {_fmt_num(st['ev'], 4, True)} | {_fmt_num(st['se_hac_ev'], 4)} | "
                f"{_fmt_num(st['clb_975_ev_t'], 4, True)} | {_fmt_num(bev['ci_lower_975'], 4, True)} | "
                f"{cp['final_capital_jpy']:,.0f}円 | {cp['max_dd_pct']:.2f}% | {ruin_str} | "
                f"{bmdd['mdd_p50_pct']:.2f}% / {bmdd['mdd_p95_pct']:.2f}% / {bmdd['mdd_p99_pct']:.2f}% | "
                f"{bmdd['prob_ruin']*100:.2f}% |"
            )
        lines.append("")

    lines.append("## 4. 192 セル非累積 3D Plateau 監査サマリー（`+0.1p` 主ゲート基準）")
    lines.append("")
    lines.append("| 通貨 | 総セル | 有効セル (`n>=30`) | `EV>0` (`n>=30`) | `CLB>0` (`n>=30`) | `+0.2p CLB>0` (`n>=30`) | 最大6連結 `CLB>0` 塊 | `PSEUDO_PLATEAU_WARNING` | Gate 3 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|:---:|:---:|")
    for sym in DEFAULT_SYMBOLS:
        ps = summary["symbols"][sym]["plateau_summary"]
        lines.append(
            f"| `{sym}` | {ps['total_cells']} | {ps['valid_cells_n_ge_30']} | "
            f"{ps['positive_ev_p01_cells_n_ge_30']} | **{ps['clb_pass_p01_cells_n_ge_30']}** | "
            f"{ps['clb_pass_p02_cells_n_ge_30']} | {ps['largest_6connected_clb_p01_component']} | "
            f"{'YES (' + str(ps['pseudo_plateau_warnings_count']) + ')' if ps['pseudo_plateau_warning'] else 'NO (0)'} | "
            f"{'PASS' if ps['gate3_pass'] else 'FAIL'} |"
        )
    lines.append("")

    lines.append("### 4.1 通貨別 上位 3 セル（`clb_p01` 降順）")
    lines.append("")
    lines.append("| 通貨 | `plateau_cell_id` | `n` | `+0.0p WR` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB (t)` | `+0.2p WR` | `real_hs WR` | `pseudo_flag` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|:---:|")
    for sym in DEFAULT_SYMBOLS:
        for c in summary["symbols"][sym]["plateau_summary"]["top5_cells_by_clb_p01"][:3]:
            lines.append(
                f"| `{sym}` | `{c['plateau_cell_id']}` | {c['n']:,} | {_fmt_pct(c['wr_p00'])} | "
                f"{_fmt_pct(c['wr_p01'])} | {_fmt_num(c['ev_p01'], 4, True)} | {_fmt_num(c['clb_p01'], 4, True)} | "
                f"{_fmt_pct(c['wr_p02'])} | {_fmt_pct(c['wr_hs'])} | {c['pseudo_plateau_flag']} |"
            )
    lines.append("")

    lines.append("## 5. WF 分割（EARLY 2015–2018 vs LATE 2019–2021）& 方向別サマリー（`+0.1p`）")
    lines.append("")
    lines.append("| 通貨 | 区分 | `n` | `+0.0p WR` | `+0.1p WR` | `+0.1p EV` | `+0.1p CLB (t)` | `+0.2p WR` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        wf = summary["symbols"][sym]["marginal_summary"]["wf_split"]
        for k in WF_SPLIT_ORDER:
            r = wf[k]
            lines.append(
                f"| `{sym}` | `{k}` | {r['n']:,} | {_fmt_pct(r['wr_p00'])} | {_fmt_pct(r['wr_p01'])} | "
                f"{_fmt_num(r['ev_p01'], 4, True)} | {_fmt_num(r['clb_p01'], 4, True)} | {_fmt_pct(r['wr_p02'])} |"
            )
    lines.append("")
    lines.append("> 全 11 軸の非累積 1D マージナル詳細（年次・セッション・方向・薄板比率・スプレッド・ヒゲ・ティック不均衡・3D各軸）は `stage2_disjoint_marginals_wf_gsr_2027w02.csv` に完全収録（全軸で母数保存則 100% 一致をアサート済み）。")
    lines.append("")

    lines.append("## 6. 逆方向 偽棄却反証診断（読み取り専用・事後反転採用厳禁）")
    lines.append("")
    lines.append("| 通貨 | 逆方向 `+0.0p WR` | 逆方向 `+0.0p EV` | 逆方向 `+0.0p CLB (t)` | 逆方向 `+0.1p WR` | 逆方向 `+0.1p EV` | 逆方向 `+0.1p CLB (t)` |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for sym in DEFAULT_SYMBOLS:
        afn = summary["symbols"][sym]["anti_false_negative_reverse"]
        lines.append(
            f"| `{sym}` | {_fmt_pct(afn['p00']['win_rate'])} | {_fmt_num(afn['p00']['ev'], 4, True)} | "
            f"{_fmt_num(afn['p00']['clb_975_ev_t'], 4, True)} | {_fmt_pct(afn['p01']['win_rate'])} | "
            f"{_fmt_num(afn['p01']['ev'], 4, True)} | {_fmt_num(afn['p01']['clb_975_ev_t'], 4, True)} |"
        )
    lines.append("")

    rg = summary["resource_guard_telemetry"]
    lines.append("## 7. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{summary['config']['max_workers']}` (全内部スレッド 1 固定) |")
    lines.append(f"| 総実行時間 | `{rg['elapsed_sec']:.3f} s` |")
    lines.append(f"| ピーク親・子合算 RSS | `{rg['peak_process_tree_rss_gib']:.4f} GiB` (警戒 `22.0 GiB` / 上限 `24.0 GiB`) |")
    lines.append(f"| システム最小空き RAM | `{rg['min_system_avail_ram_gib']:.4f} GiB` (下限 `10.0 GiB`) |")
    lines.append(f"| ピーク CPU 使用率 | `{rg['peak_cpu_percent']:.2f}%` |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# 5. Main Stage 2 Orchestrator
# =============================================================================
def run_stage2_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    ledger_parquet_path: Path = DEFAULT_LOCAL_LEDGER_DIR / "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    years: Sequence[int] = IS_YEARS,
    max_workers: int = DEFAULT_WORKERS,
    n_boot: int = BOOT_N_RESAMPLES,
    block_length: int = BOOT_BLOCK_LENGTH,
    base_seed: int = BOOT_BASE_SEED,
    verify_gate1: bool = True,
    gate1_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
    verify_expected_population: bool = True,
) -> Dict[str, Any]:
    """Run complete Stage 2 evaluation, write 6 lightweight canonical artifacts, and sync byte-identically."""
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    if workers > 4:
        raise ValueError(f"Order contract enforces max_workers <= 4, got {workers}")

    t_start = time.perf_counter()
    gate1_results: List[Dict[str, Any]] = []
    if verify_gate1:
        gate1_results = verify_gate1_inputs(gate1_files)

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=repo_out_dir,
        label="gsr_2027w02_stage2",
        enforce_threads=True,
    )

    m1_metas: Dict[str, Any] = {}
    symbol_results: Dict[str, Any] = {}
    all_plateau_rows: List[Dict[str, Any]] = []
    all_marginal_rows: List[Dict[str, Any]] = []
    all_fc_rows: List[Dict[str, Any]] = []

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
                    f"Stage 1 population mismatch: accepted={total_accepted}, "
                    f"cont_pass={total_cont_pass}, cont_fail={total_cont_fail}"
                )

        by_symbol_cont: Dict[str, int] = {}
        for sym_idx, sym in enumerate(symbols):
            guard.check(stage=f"load_m1_{sym}")
            m1_df, m1_meta = load_is_m1_open_series(sym, parquet_is_root, years=years)
            m1_metas[sym] = m1_meta

            ledger_sym = ledger_df.loc[ledger_df["symbol"] == sym].copy()
            joined_sym = join_entry_expiry_opens(
                ledger_sym,
                m1_df,
                symbol=sym,
                pip_size=PIP_SIZES[sym],
            )
            del m1_df, ledger_sym
            gc.collect()

            by_symbol_cont[sym] = int(len(joined_sym))
            if verify_expected_population and sym in EXPECTED_STAGE1_POPULATION["by_symbol_continuity_pass_6m"]:
                exp_n = EXPECTED_STAGE1_POPULATION["by_symbol_continuity_pass_6m"][sym]
                if by_symbol_cont[sym] != exp_n:
                    raise RuntimeError(
                        f"[{sym}] continuity_pass_6m count mismatch: actual={by_symbol_cont[sym]} != expected={exp_n}"
                    )

            sym_res = evaluate_symbol_stage2(
                joined_sym,
                symbol=sym,
                symbol_idx=sym_idx,
                max_workers=workers,
                n_boot=n_boot,
                block_length=block_length,
                base_seed=base_seed,
                guard=guard,
            )
            symbol_results[sym] = sym_res
            all_plateau_rows.extend(sym_res.pop("plateau_rows"))
            all_marginal_rows.extend(sym_res.pop("marginal_rows"))
            all_fc_rows.extend(sym_res.pop("friction_capital_rows"))

            del joined_sym
            gc.collect()

        del ledger_df
        gc.collect()

    telemetry = guard.telemetry()
    telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    # Determine overall provisional verdict strictly from standalone per-symbol results
    primary_passed = all(
        symbol_results[s]["provisional_verdict"] == "ADOPT_FOR_SPARK_AUDIT"
        for s in PRIMARY_SYMBOLS
        if s in symbol_results
    )
    any_symbol_passed = any(
        symbol_results[s]["provisional_verdict"] == "ADOPT_FOR_SPARK_AUDIT"
        for s in symbols
    )
    if primary_passed:
        overall_verdict = "ADOPT_FOR_SPARK_AUDIT"
    elif any_symbol_passed:
        overall_verdict = "SECONDARY_ONLY_PASS_PRIMARY_FAIL_HOLD"
    else:
        overall_verdict = "IS_FAIL_CANDIDATE_REJECT"

    generated_at_jst = datetime.now(JST).isoformat()

    # Build lightweight summary JSON (strict allow_nan=False)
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
        "packages": {
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "scipy": scipy.__version__,
            "pyarrow": pa.__version__,
        },
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "m1_parquet_audit": m1_metas,
        "gate1_verified": verify_gate1,
        "gate1_inputs": gate1_results,
        "imported_gsr_audit_core_apis": IMPORTED_GSR_AUDIT_CORE_APIS,
        "config": {
            "symbols": list(symbols),
            "years": list(years),
            "max_workers": workers,
            "payoff": PAYOFF,
            "breakeven_wr": BREAKEVEN_WR,
            "eps": EPS,
            "initial_capital_jpy": INITIAL_CAPITAL_JPY,
            "stake_jpy": STAKE_JPY,
            "max_dd_limit_pct": MAX_DD_LIMIT_PCT,
            "block_bootstrap": {
                "block_length": int(block_length),
                "n_boot": int(n_boot),
                "base_seed": int(base_seed),
            },
        },
        "population": {
            "total_accepted": total_accepted,
            "total_continuity_pass_6m": total_cont_pass,
            "total_continuity_fail_6m": total_cont_fail,
            "by_symbol_continuity_pass_6m": by_symbol_cont,
            "missing_m1_open_joins": 0,
            "conservation_verified": True,
        },
        "overall_provisional_verdict": overall_verdict,
        "symbols": symbol_results,
        "resource_guard_telemetry": telemetry,
    }

    # Write 5 artifacts first (CSVs, MD, Summary JSON), then handover manifest referencing their SHA-256s
    p_plateau_csv = repo_out_dir / "stage2_192cell_plateau_gsr_2027w02.csv"
    p_marginals_csv = repo_out_dir / "stage2_disjoint_marginals_wf_gsr_2027w02.csv"
    p_fc_csv = repo_out_dir / "stage2_friction_and_capital_gsr_2027w02.csv"
    p_summary_json = repo_out_dir / "stage2_results_summary_gsr_2027w02.json"
    p_report_md = repo_out_dir / "GSR-2027W02_Stage2_LIQSHIFT001_Report.md"
    p_handover_json = repo_out_dir / "spark_audit_handover_manifest_gsr_2027w02.json"

    df_plateau = pd.DataFrame(all_plateau_rows)
    df_marginals = pd.DataFrame(all_marginal_rows)
    df_fc = pd.DataFrame(all_fc_rows)

    sha_plateau = _write_lf_csv(df_plateau, p_plateau_csv)
    sha_marginals = _write_lf_csv(df_marginals, p_marginals_csv)
    sha_fc = _write_lf_csv(df_fc, p_fc_csv)

    report_md_text = render_stage2_markdown_report(summary_payload)
    sha_report = _write_lf_text(report_md_text, p_report_md)

    summary_payload["output_artifacts"] = {
        "stage2_192cell_plateau_gsr_2027w02.csv": {"path": str(p_plateau_csv), "rows": len(df_plateau), "sha256": sha_plateau},
        "stage2_disjoint_marginals_wf_gsr_2027w02.csv": {"path": str(p_marginals_csv), "rows": len(df_marginals), "sha256": sha_marginals},
        "stage2_friction_and_capital_gsr_2027w02.csv": {"path": str(p_fc_csv), "rows": len(df_fc), "sha256": sha_fc},
        "GSR-2027W02_Stage2_LIQSHIFT001_Report.md": {"path": str(p_report_md), "sha256": sha_report},
    }
    sha_summary = write_strict_json(p_summary_json, summary_payload)

    # Spark Audit Handover Manifest
    script_path = Path(__file__).resolve()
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
        "per_symbol_verdicts": {
            sym: {
                "tier": symbol_results[sym]["tier"],
                "n_evaluated": symbol_results[sym]["n_evaluated"],
                "gates": symbol_results[sym]["gates"],
                "provisional_verdict": symbol_results[sym]["provisional_verdict"],
                "p01_wr": symbol_results[sym]["scenarios"]["p01"]["stats"]["win_rate"],
                "p01_ev": symbol_results[sym]["scenarios"]["p01"]["stats"]["ev"],
                "p01_clb_975_t": symbol_results[sym]["scenarios"]["p01"]["stats"]["clb_975_ev_t"],
                "p02_wr": symbol_results[sym]["scenarios"]["p02"]["stats"]["win_rate"],
                "p01_official_max_dd_pct": symbol_results[sym]["scenarios"]["p01"]["capital_official"]["max_dd_pct"],
                "p01_official_ruin_flag": symbol_results[sym]["scenarios"]["p01"]["capital_official"]["ruin_flag"],
                "plateau_clb_p01_cells_n_ge_30": symbol_results[sym]["plateau_summary"]["clb_pass_p01_cells_n_ge_30"],
                "plateau_pseudo_warning": symbol_results[sym]["plateau_summary"]["pseudo_plateau_warning"],
            }
            for sym in symbols
        },
        "gate1_inputs_verified": gate1_results,
        "stage2_script": {
            "path": str(script_path),
            "sha256": compute_sha256(script_path),
        },
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "imported_gsr_audit_core_apis": IMPORTED_GSR_AUDIT_CORE_APIS,
        "canonical_artifacts_repo": {
            "stage2_results_summary_gsr_2027w02.json": {
                "path": str(p_summary_json),
                "size_bytes": p_summary_json.stat().st_size,
                "sha256": sha_summary,
            },
            "GSR-2027W02_Stage2_LIQSHIFT001_Report.md": {
                "path": str(p_report_md),
                "size_bytes": p_report_md.stat().st_size,
                "sha256": sha_report,
            },
            "stage2_192cell_plateau_gsr_2027w02.csv": {
                "path": str(p_plateau_csv),
                "size_bytes": p_plateau_csv.stat().st_size,
                "rows": len(df_plateau),
                "sha256": sha_plateau,
            },
            "stage2_disjoint_marginals_wf_gsr_2027w02.csv": {
                "path": str(p_marginals_csv),
                "size_bytes": p_marginals_csv.stat().st_size,
                "rows": len(df_marginals),
                "sha256": sha_marginals,
            },
            "stage2_friction_and_capital_gsr_2027w02.csv": {
                "path": str(p_fc_csv),
                "size_bytes": p_fc_csv.stat().st_size,
                "rows": len(df_fc),
                "sha256": sha_fc,
            },
        },
        "resource_guard_telemetry": telemetry,
    }
    sha_handover = write_strict_json(p_handover_json, handover_payload)

    # Sync all 6 lightweight canonical artifacts byte-identically to Google Drive Stage 2 folder
    drive_sync: Dict[str, Any] = {}
    canonical_files = [
        (p_summary_json, sha_summary),
        (p_handover_json, sha_handover),
        (p_report_md, sha_report),
        (p_plateau_csv, sha_plateau),
        (p_marginals_csv, sha_marginals),
        (p_fc_csv, sha_fc),
    ]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_path, expected_sha in canonical_files:
            dst_path = drive_stage2_dir / src_path.name
            shutil.copyfile(src_path, dst_path)
            dst_sha = compute_sha256(dst_path)
            if dst_sha != expected_sha:
                raise RuntimeError(
                    f"Google Drive byte-identity verification failed for {src_path.name}: "
                    f"repo={expected_sha} != drive={dst_sha}"
                )
            drive_sync[src_path.name] = {
                "path": str(dst_path),
                "size_bytes": dst_path.stat().st_size,
                "sha256": dst_sha,
                "byte_identical_to_repo": True,
            }

    return {
        "order_id": ORDER_ID,
        "overall_provisional_verdict": overall_verdict,
        "summary_path": str(p_summary_json),
        "handover_path": str(p_handover_json),
        "report_path": str(p_report_md),
        "plateau_csv_path": str(p_plateau_csv),
        "marginals_csv_path": str(p_marginals_csv),
        "friction_capital_csv_path": str(p_fc_csv),
        "hashes": {
            p_summary_json.name: sha_summary,
            p_handover_json.name: sha_handover,
            p_report_md.name: sha_report,
            p_plateau_csv.name: sha_plateau,
            p_marginals_csv.name: sha_marginals,
            p_fc_csv.name: sha_fc,
        },
        "drive_sync": drive_sync,
        "telemetry": telemetry,
        "summary": summary_payload,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GSR-2027W02 Stage 2 IS Statistical & 192-Cell 3D Plateau Evaluator (GSR-LIQSHIFT-001)"
    )
    parser.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    parser.add_argument(
        "--ledger-parquet",
        type=Path,
        default=DEFAULT_LOCAL_LEDGER_DIR / "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
    )
    parser.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    parser.add_argument("--drive-stage2-dir", type=Path, default=DEFAULT_DRIVE_STAGE2_DIR)
    parser.add_argument("--no-drive-sync", action="store_true")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--n-boot", type=int, default=BOOT_N_RESAMPLES)
    parser.add_argument("--block-length", type=int, default=BOOT_BLOCK_LENGTH)
    parser.add_argument("--seed", type=int, default=BOOT_BASE_SEED)
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_stage2_pipeline(
        parquet_is_root=args.parquet_is_root,
        ledger_parquet_path=args.ledger_parquet,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        max_workers=args.max_workers,
        n_boot=args.n_boot,
        block_length=args.block_length,
        base_seed=args.seed,
    )
    print(
        dumps_strict_json(
            {
                "order_id": res["order_id"],
                "overall_provisional_verdict": res["overall_provisional_verdict"],
                "hashes": res["hashes"],
                "drive_sync_count": len(res["drive_sync"]),
                "telemetry": res["telemetry"],
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
