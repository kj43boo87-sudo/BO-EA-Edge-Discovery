#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w05/stage2_evaluate_oos_gsr_fxreg_001_audjpy.py

Order GSR-2027W05-S2-FXREG001-AUDJPY-OOS:
GSR-2027W05 Stage 2 STRICT M=1 One-Shot OOS (2022-2026) Full-Tick Strict Bid/Ask Final Verdict
for GSR-FXREG-001 [AUDJPY ONLY / PRIMARY_PASS n=130 / CONTINUATION / EXIT_B_BE_TRAIL].

ABSOLUTE INVARIANTS:
1. AUDJPY ONLY (M=1 STRICT):
   - Authorized strictly once under Owner Policy A (POLICY_A_APPROVED_2026-12-29_JST).
   - USDJPY / EURUSD OOS are physically excluded; any non-AUDJPY symbol raises ValueError.
2. EXACT W04 EXECUTION ENGINE PARITY:
   - Directly imports simulate_single_trade_ticks, compute_fx_r_stats, compute_welch_complement_test,
     stationary_block_bootstrap_mdd_50k, simulate_mode1_via_audit_core, simulate_domestic_25x_single_symbol
     from frozen research/gsr_2027w04/stage2_evaluate_gsr_fxreg_001.py (SHA-256 24472b13...186b).
   - Auto-asserts W04 2021 AUDJPY IS parity (BASE_CORE +0.160423, PRIMARY +0.198942, tol <= 1e-5).
3. STRICT PRE-REGISTERED 4-CRITERIA FAIL-CLOSED VERDICT (ZERO POST-HOC LOOPHOLES):
   - Official verdict evaluates ONLY AUDJPY / PRIMARY_PASS (n=130) / CONTINUATION / EXIT_B_BE_TRAIL:
     (1) s01 (+0.1p) E[R] > 0.0
     (2) s01 (+0.1p) Newey-West HAC CLB_97.5%(t) > 0.0 (via gsr_audit_core v1.0.0)
     (3) s02 (+0.2p) E[R] > 0.0
     (4) Mode 1 (1R=500 JPY) Max DD <= 25.0% & ruin==False AND
         Mode 2-A (0.01 lot fixed 25x) Net Profit > 0 JPY & Max DD <= 25.0% & ruin==False
   - If ALL 4 pass -> OOS_PASS_PENDING_SPARK_AUDIT; else -> OOS_FAIL_PERMANENT_FREEZE.
   - Read-only diagnostics (SENS10, EXIT_A, sub-slices, Bayesian posterior, BOJ shock dates)
     NEVER override the official verdict.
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
import platform
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import stats

import gsr_audit_core
from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    EPS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    WARNING_PROCESS_TREE_RAM_GIB,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stress_tests import block_bootstrap_test

from research.gsr_2027w04.stage2_evaluate_gsr_fxreg_001 import (
    AXIS1_LEVELS,
    AXIS2_LEVELS,
    EXIT_MODES,
    GRID_9CELL_LABELS,
    INITIAL_CAPITAL_JPY,
    MAX_DD_LIMIT_PCT,
    RISK_1R_JPY,
    compute_fx_r_stats,
    compute_welch_complement_test,
    simulate_domestic_25x_single_symbol,
    simulate_mode1_via_audit_core,
    simulate_single_trade_ticks,
    stationary_block_bootstrap_mdd_50k,
)
from research.gsr_2027w05.stage1_profile_oos_gsr_fxreg_001_audjpy import (
    AUDJPY_PIP_SIZE,
    AUTHORIZED_SYMBOL,
    OOS_YEARS,
    PRIMARY_2X2_CELLS,
    validate_audjpy_only_symbol,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen W05 Stage 2 Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W05-S2-FXREG001-AUDJPY-OOS"
STAGE1_ORDER_ID = "GSR-2027W05-S1-FXREG001-AUDJPY-OOS"
WEEK_ID = "GSR-2027W05"
CANDIDATE_ID = "GSR-FXREG-001"
STRATEGY_TRACK = "FX_EXPANSION_ONESHOT_OOS"
STAGE_NAME = "STAGE2_AUDJPY_M1_ONESHOT_OOS_TICK_BIDASK_FINAL_VERDICT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_REFERENCE_ER_S01 = 0.246325
BAYES_PRIOR_SD = 0.5
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270502

BOJ_INTERVENTION_AND_SHOCK_DATES: Tuple[str, ...] = (
    "2022-09-22",
    "2022-10-21",
    "2022-10-24",
    "2024-04-29",
    "2024-05-01",
    "2024-07-11",
    "2024-07-12",
    "2024-08-05",
)

EXPECTED_STAGE1_OOS_POP: Dict[str, Any] = {
    "symbol": "AUDJPY",
    "total_accepted": 743,
    "base_core": 734,
    "excess_sl_gt_45p": 9,
    "primary_pass": 130,
    "sens10_pass": 65,
    "outside_primary_core": 604,
    "warmup_2021_rows": 0,
}

W04_2021_PARITY_EXPECTED: Dict[str, Any] = {
    "expected_2021_base_core_n": 154,
    "expected_2021_base_core_er_s01": 0.160423,
    "expected_2021_primary_n": 28,
    "expected_2021_primary_er_s01": 0.198942,
    "tolerance_abs": 1e-5,
}

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_OOS_PARQUET_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\oos_oneshot_audjpy_w05\parquet_oos")
DEFAULT_LOCAL_LEDGER_DIR_W05 = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w05")
DEFAULT_W04_IS_LEDGER_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet"
)
DEFAULT_W05_OOS_LEDGER_PARQUET = (
    DEFAULT_LOCAL_LEDGER_DIR_W05 / "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.parquet"
)
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w05"
DEFAULT_DRIVE_STAGE2_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "GSR-2027W04_decision.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W04_decision.md"),
        "sha256": "ac22047bf10fdd03383f7e4bf49a18b69ba20db83e418b39ef92bcfba4453f7c",
    },
    {
        "name": "GSR-2027W04_Stage3_to_W05_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W04_Stage3_to_W05_Stage1_Handover.md"),
        "sha256": "0cea07675b0d167d3aa8e962108d6768d061a1f6807136a2562568972849abae",
    },
    {
        "name": "stage2_evaluate_gsr_fxreg_001.py (W04 frozen execution engine parity reference)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "stage2_evaluate_gsr_fxreg_001.py"),
        "sha256": "24472b13bf4caf5204ba994f6049ccecafa5c7c542251b5f906780cc1ed1186b",
    },
    {
        "name": "stage1_profile_oos_gsr_fxreg_001_audjpy.py (W05 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w05" / "stage1_profile_oos_gsr_fxreg_001_audjpy.py"),
        "sha256": "8a5ef6a9e7d972d2aaff2525baa87f536ec9a4f2b18064dda9eaad5a2ad4f041",
    },
    {
        "name": "stage1_oos_to_stage2_handover_manifest_gsr_fxreg_001_audjpy.json (W05 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w05" / "stage1_oos_to_stage2_handover_manifest_gsr_fxreg_001_audjpy.json"),
        "sha256": "18d17af73eaf2c3dbc0ab1422de831a2e5e4d676f82b414039fbc1ec5c773d15",
    },
    {
        "name": "GSR-2027W05_Stage1_OOS_AUDJPY_Profile_Report.md (W05 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w05" / "GSR-2027W05_Stage1_OOS_AUDJPY_Profile_Report.md"),
        "sha256": "34435bb2e9f037085615a9eb9a6e71ad64d9a4dd20c69018fbe512b77120db3f",
    },
    {
        "name": "oos_audjpy_parquet_manifest.json (W05 OOS Parquet manifest)",
        "path": str(DEFAULT_OOS_PARQUET_ROOT / "oos_audjpy_parquet_manifest.json"),
        "sha256": "06c05d4fb3608e157cc587d7b242feb5dd9dd658a6d1b57139509f69901a6876",
    },
    {
        "name": "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.parquet",
        "path": str(DEFAULT_W05_OOS_LEDGER_PARQUET),
        "sha256": "389ce965b15fe992dd7e4c453170e11f95e7ee868a48e6b39a924eb943b7676f",
    },
    {
        "name": "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.csv",
        "path": str(DEFAULT_LOCAL_LEDGER_DIR_W05 / "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.csv"),
        "sha256": "98bd8496877376829ecedb81216440ed50e04059c950e17617ade55224052309",
    },
    {
        "name": "parquet_is/ticks/AUDJPY/2021.parquet (W04 2021 execution parity reference)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\ticks\AUDJPY\2021.parquet",
        "sha256": "a21c1d85793108eb4a5dc4d76861efd0c78b83285308f21d0e69486f17c2a06d",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet (W04 2021 execution parity reference)",
        "path": str(DEFAULT_W04_IS_LEDGER_PARQUET),
        "sha256": "feb1572b07e894fb6528893c5d2965398742a4c678687a28a05ff56a8e0e6c79",
    },
)


# =============================================================================
# 2. Gate 1 Verification & W04 2021 IS Execution Parity Assertion
# =============================================================================
def verify_gate1_w05_s2_inputs(
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for item in required_files:
        res = verify_sha256(item["path"], item["sha256"], raise_on_mismatch=True)
        res["name"] = item["name"]
        res["size_bytes"] = int(Path(item["path"]).stat().st_size)
        results.append(res)
    return results


def _simulate_ledger_df_against_ticks_by_year(
    ledger_df: pd.DataFrame,
    ticks_root: Path,
    *,
    years: Sequence[int],
    exit_modes: Sequence[str] = EXIT_MODES,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Strictly AUDJPY-only chronological year-by-year full-tick Bid/Ask simulator.
    Calls frozen W04 simulate_single_trade_ticks for 100% execution physics identity.
    """
    if len(ledger_df) > 0:
        for sym in ledger_df["symbol"].unique().tolist():
            validate_audjpy_only_symbol(sym)

    records_by_year: Dict[int, List[Dict[str, Any]]] = {int(yr): [] for yr in years}
    for rec in ledger_df.to_dict(orient="records"):
        yr = int(rec["year_utc"])
        if yr not in records_by_year:
            raise ValueError(f"Unexpected year_utc={yr} not in authorized years={years}")
        records_by_year[yr].append(rec)

    trade_rows: List[Dict[str, Any]] = []
    total_ticks_scanned = 0
    missing_entries = 0
    fc_fallbacks = 0

    for yr in sorted(int(y) for y in years):
        if guard is not None:
            guard.check(stage=f"load_ticks_{yr}")
        tk_p = ticks_root / "ticks" / AUTHORIZED_SYMBOL / f"{yr}.parquet"
        if not tk_p.is_file():
            raise FileNotFoundError(f"Missing tick Parquet: {tk_p}")
        tbl = pq.read_table(tk_p, columns=["timestamp_ms", "bid", "ask"])
        t_ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        t_bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        t_ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        total_ticks_scanned += int(t_ts.size)

        for r in records_by_year[yr]:
            entry_ms = int(r["entry_ts_ms"])
            fc_ms = int(r["forced_close_ts_ms"])
            sl_p = float(r["planned_sl_pips"])
            atr_h1 = float(r["atr14_h1_pips"])
            direction = str(r["dir_continuation"])

            for e_mode in exit_modes:
                sim = simulate_single_trade_ticks(
                    entry_ts_ms=entry_ms,
                    forced_close_ts_ms=fc_ms,
                    direction=direction,
                    planned_sl_pips=sl_p,
                    atr14_h1_pips=atr_h1,
                    pip_size=AUDJPY_PIP_SIZE,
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
                        "symbol": AUTHORIZED_SYMBOL,
                        "direction_mode": "CONTINUATION",
                        "exit_mode": e_mode,
                        "direction": direction,
                        "london_date": str(r["london_date"]),
                        "year_utc": int(r["year_utc"]),
                        "year_month": str(r["london_date"])[:7],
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

        del tbl, t_ts, t_bid, t_ask
        gc.collect()

    out_df = pd.DataFrame(trade_rows)
    if len(out_df) > 0:
        out_df = out_df.sort_values(["exit_mode", "entry_ts_ms"], kind="mergesort").reset_index(drop=True)
    meta = {
        "n_trade_rows": int(len(out_df)),
        "total_ticks_scanned": int(total_ticks_scanned),
        "missing_entries": int(missing_entries),
        "fc_fallbacks": int(fc_fallbacks),
    }
    return out_df, meta


def verify_w04_2021_execution_parity(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    w04_is_ledger_parquet: Path = DEFAULT_W04_IS_LEDGER_PARQUET,
    tol: float = W04_2021_PARITY_EXPECTED["tolerance_abs"],
) -> Dict[str, Any]:
    """
    Verify W05 Stage 2 execution engine matches W04 verified full-tick Bid/Ask results
    on 2021 AUDJPY IS rows (BASE_CORE n=154 +0.160423 R, PRIMARY n=28 +0.198942 R, diff <= 1e-5).
    """
    is_full = pq.read_table(w04_is_ledger_parquet).to_pandas()
    is_2021 = is_full[(is_full["symbol"] == AUTHORIZED_SYMBOL) & (is_full["year_utc"] == 2021)].reset_index(drop=True)
    sim_df, meta = _simulate_ledger_df_against_ticks_by_year(
        is_2021, parquet_is_root, years=(2021,), exit_modes=("EXIT_B_BE_TRAIL",)
    )
    if meta["missing_entries"] != 0:
        raise AssertionError(f"[W04_2021_EXEC_PARITY] Unexpected missing entries: {meta['missing_entries']}")

    base_df = sim_df[sim_df["fxreg_base_core"]]
    prim_df = sim_df[sim_df["fxreg_primary_pass"]]
    n_base = int(len(base_df))
    n_prim = int(len(prim_df))
    er_base = float(base_df["r_s01"].mean())
    er_prim = float(prim_df["r_s01"].mean())

    diff_base = abs(er_base - float(W04_2021_PARITY_EXPECTED["expected_2021_base_core_er_s01"]))
    diff_prim = abs(er_prim - float(W04_2021_PARITY_EXPECTED["expected_2021_primary_er_s01"]))

    if n_base != int(W04_2021_PARITY_EXPECTED["expected_2021_base_core_n"]):
        raise AssertionError(f"[W04_2021_EXEC_PARITY] BASE_CORE n mismatch: {n_base}")
    if n_prim != int(W04_2021_PARITY_EXPECTED["expected_2021_primary_n"]):
        raise AssertionError(f"[W04_2021_EXEC_PARITY] PRIMARY n mismatch: {n_prim}")
    if diff_base > tol or diff_prim > tol:
        raise AssertionError(
            f"[W04_2021_EXEC_PARITY] E[R] mismatch: base={er_base:.6f} (diff={diff_base:.2e}), "
            f"prim={er_prim:.6f} (diff={diff_prim:.2e})"
        )

    return {
        "passed": True,
        "base_core_n": n_base,
        "expected_base_core_er_s01": float(W04_2021_PARITY_EXPECTED["expected_2021_base_core_er_s01"]),
        "actual_base_core_er_s01": round(er_base, 6),
        "base_core_abs_diff": float(diff_base),
        "primary_n": n_prim,
        "expected_primary_er_s01": float(W04_2021_PARITY_EXPECTED["expected_2021_primary_er_s01"]),
        "actual_primary_er_s01": round(er_prim, 6),
        "primary_abs_diff": float(diff_prim),
        "tolerance_abs": float(tol),
        "ticks_scanned_2021": int(meta["total_ticks_scanned"]),
    }


# =============================================================================
# 3. Strict Pre-Registered 4-Criteria One-Shot OOS Verdict & Diagnostics
# =============================================================================
def evaluate_oneshot_oos_verdict(
    *,
    s01_er: Optional[float],
    s01_clb_975_t: Optional[float],
    s02_er: Optional[float],
    mode1_max_dd_pct: float,
    mode1_ruin: bool,
    mode2a_net_profit_jpy: float,
    mode2a_max_dd_pct: float,
    mode2a_ruin: bool,
) -> Dict[str, Any]:
    """
    Pre-registered strict M=1 One-Shot OOS Fail-Closed verdict (ALL 4 criteria required):
      1. s01 (+0.1p) E[R] > 0.0
      2. s01 (+0.1p) Newey-West HAC CLB_97.5%(t) > 0.0
      3. s02 (+0.2p) E[R] > 0.0
      4. Mode 1 Max DD <= 25.0% & ruin==False AND Mode 2-A Net Profit > 0 JPY & Max DD <= 25.0% & ruin==False
    """
    c1 = bool(s01_er is not None and float(s01_er) > 0.0 + EPS)
    c2 = bool(s01_clb_975_t is not None and float(s01_clb_975_t) > 0.0 + EPS)
    c3 = bool(s02_er is not None and float(s02_er) > 0.0 + EPS)
    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_max_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a = (
        (not bool(mode2a_ruin))
        and (float(mode2a_net_profit_jpy) > 0.0 + EPS)
        and (float(mode2a_max_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    )
    c4 = c4_m1 and c4_m2a
    all_pass = c1 and c2 and c3 and c4
    verdict = "OOS_PASS_PENDING_SPARK_AUDIT" if all_pass else "OOS_FAIL_PERMANENT_FREEZE"
    return {
        "criterion_1_primary_s01_er_gt_0": c1,
        "criterion_2_primary_s01_clb_gt_0": c2,
        "criterion_3_stress_s02_er_gt_0": c3,
        "criterion_4_capital_safety_50k_25x": c4,
        "criterion_4_breakdown": {
            "mode1_dd_le_25_and_no_ruin": c4_m1,
            "mode2a_net_profit_gt_0_dd_le_25_and_no_ruin": c4_m2a,
        },
        "criteria_passed_count": int(sum((c1, c2, c3, c4))),
        "criteria_total_count": 4,
        "all_criteria_passed": all_pass,
        "official_verdict": verdict,
    }


def compute_bayesian_and_decay_diagnostics(
    r_s01: np.ndarray,
    *,
    is_ref_er: float = IS_REFERENCE_ER_S01,
    prior_sd: float = BAYES_PRIOR_SD,
    boot_seed: int = BOOT_BASE_SEED,
) -> Dict[str, Any]:
    arr = np.asarray(r_s01, dtype=np.float64).ravel()
    st = compute_fx_r_stats(arr, bonferroni_m=1)
    n = int(st["n"])
    mean_r = st["mean_r"]
    se_hac = st["se_hac"]

    if n < 2 or mean_r is None or se_hac is None or se_hac <= 0.0:
        return {
            "n": n,
            "oos_er_s01": mean_r,
            "is_reference_er_s01": float(is_ref_er),
            "retention_ratio": None,
            "decay_pct": None,
            "bayes_flat_student_t_prob_gt_0": None,
            "bayes_normal_prior_0_05_post_mean": None,
            "bayes_normal_prior_0_05_post_sd": None,
            "bayes_normal_prior_0_05_prob_gt_0": None,
            "boot_er_ci_lower_975": None,
            "boot_mdd_50k": stationary_block_bootstrap_mdd_50k(arr, seed=boot_seed),
        }

    retention = float(mean_r) / float(is_ref_er)
    decay_pct = (1.0 - retention) * 100.0

    # (a) Flat/Jeffreys Student-t posterior P(mu_OOS > 0 | OOS)
    t_val = float(mean_r) / float(se_hac)
    prob_flat_t = float(stats.t.cdf(t_val, df=n - 1))

    # (b) Weakly informative Normal prior N(0, prior_sd^2) with HAC SE likelihood
    prior_var = float(prior_sd) ** 2
    lik_var = float(se_hac) ** 2
    post_var = 1.0 / ((1.0 / prior_var) + (1.0 / lik_var))
    post_mean = post_var * (float(mean_r) / lik_var)
    post_sd = math.sqrt(post_var)
    prob_norm_prior = float(1.0 - stats.norm.cdf(0.0, loc=post_mean, scale=post_sd))

    boot_er = block_bootstrap_test(
        arr, n_resamples=BOOT_N_RESAMPLES, block_size=BOOT_BLOCK_LEN, seed=boot_seed, max_workers=1
    )
    boot_mdd = stationary_block_bootstrap_mdd_50k(
        arr,
        risk_jpy=RISK_1R_JPY,
        initial_capital_jpy=INITIAL_CAPITAL_JPY,
        block_length=BOOT_BLOCK_LEN,
        n_boot=BOOT_N_RESAMPLES,
        seed=boot_seed,
    )

    return {
        "n": n,
        "oos_er_s01": round(float(mean_r), 6),
        "oos_se_hac": round(float(se_hac), 6),
        "is_reference_er_s01": float(is_ref_er),
        "retention_ratio": round(retention, 4),
        "decay_pct": round(decay_pct, 2),
        "bayes_flat_student_t_prob_gt_0": round(prob_flat_t, 6),
        "bayes_normal_prior_0_05_post_mean": round(post_mean, 6),
        "bayes_normal_prior_0_05_post_sd": round(post_sd, 6),
        "bayes_normal_prior_0_05_prob_gt_0": round(prob_norm_prior, 6),
        "boot_er_ci_lower_975": round(float(boot_er["ci_lower_975"]), 6)
        if boot_er.get("ci_lower_975") is not None
        else None,
        "boot_mdd_50k": boot_mdd,
    }


def audit_boj_intervention_dates(
    df_primary: pd.DataFrame,
    shock_dates: Sequence[str] = BOJ_INTERVENTION_AND_SHOCK_DATES,
) -> Dict[str, Any]:
    shock_set = set(str(d) for d in shock_dates)
    if len(df_primary) == 0:
        return {
            "shock_dates_monitored": list(shock_dates),
            "matched_count": 0,
            "matched_trades": [],
            "with_shock_stats": compute_fx_r_stats(np.array([], dtype=np.float64), bonferroni_m=1),
            "without_shock_stats": compute_fx_r_stats(np.array([], dtype=np.float64), bonferroni_m=1),
        }
    mask = df_primary["london_date"].astype(str).isin(shock_set)
    matched_df = df_primary[mask]
    excl_df = df_primary[~mask]
    matched_list = [
        {
            "london_date": str(r.london_date),
            "direction": str(r.direction),
            "exit_reason": str(r.exit_reason),
            "planned_sl_pips": round(float(r.planned_sl_pips), 4),
            "raw_bid_ask_pips": round(float(r.raw_bid_ask_pips), 4),
            "r_s01": round(float(r.r_s01), 6),
        }
        for r in matched_df.itertuples(index=False)
    ]
    return {
        "shock_dates_monitored": list(shock_dates),
        "matched_count": int(len(matched_df)),
        "matched_sum_r_s01": round(float(matched_df["r_s01"].sum()), 6) if len(matched_df) > 0 else 0.0,
        "matched_trades": matched_list,
        "with_shock_stats": compute_fx_r_stats(df_primary["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1),
        "without_shock_stats": compute_fx_r_stats(excl_df["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1),
    }


def _compute_streak_histogram_and_dd_episodes(df_primary: pd.DataFrame) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    if len(df_primary) == 0:
        return [], []
    arr = df_primary["r_s01"].to_numpy(dtype=np.float64)
    dates = df_primary["london_date"].astype(str).tolist()
    outcomes = ["WIN" if v > EPS else "NON_WIN" for v in arr]

    # RLE streak histogram
    streaks: Dict[Tuple[str, int], int] = {}
    cur_lbl = outcomes[0]
    cur_len = 1
    for lbl in outcomes[1:]:
        if lbl == cur_lbl:
            cur_len += 1
        else:
            streaks[(cur_lbl, cur_len)] = streaks.get((cur_lbl, cur_len), 0) + 1
            cur_lbl = lbl
            cur_len = 1
    streaks[(cur_lbl, cur_len)] = streaks.get((cur_lbl, cur_len), 0) + 1
    streak_rows = [
        {"streak_type": st_type, "streak_length": int(st_len), "count": int(cnt)}
        for (st_type, st_len), cnt in sorted(streaks.items())
    ]

    # Mode 1 peak-to-trough DD episodes
    eq = float(INITIAL_CAPITAL_JPY)
    peak = eq
    peak_date = dates[0]
    in_dd = False
    trough = eq
    trough_date = dates[0]
    dd_rows: List[Dict[str, Any]] = []
    ep_id = 0
    for d_str, r_v in zip(dates, arr):
        eq = max(0.0, eq + float(r_v) * RISK_1R_JPY)
        if eq >= peak - EPS:
            if in_dd:
                dd_jpy = peak - trough
                dd_pct = (dd_jpy / peak) * 100.0 if peak > 0 else 0.0
                ep_id += 1
                dd_rows.append(
                    {
                        "episode_id": ep_id,
                        "peak_date": peak_date,
                        "trough_date": trough_date,
                        "recovery_date": d_str,
                        "peak_jpy": round(peak, 2),
                        "trough_jpy": round(trough, 2),
                        "dd_jpy": round(dd_jpy, 2),
                        "dd_pct": round(dd_pct, 4),
                    }
                )
                in_dd = False
            peak = eq
            peak_date = d_str
            trough = eq
            trough_date = d_str
        else:
            in_dd = True
            if eq < trough:
                trough = eq
                trough_date = d_str
    if in_dd:
        dd_jpy = peak - trough
        dd_pct = (dd_jpy / peak) * 100.0 if peak > 0 else 0.0
        ep_id += 1
        dd_rows.append(
            {
                "episode_id": ep_id,
                "peak_date": peak_date,
                "trough_date": trough_date,
                "recovery_date": "UNRECOVERED_END_OF_OOS",
                "peak_jpy": round(peak, 2),
                "trough_jpy": round(trough, 2),
                "dd_jpy": round(dd_jpy, 2),
                "dd_pct": round(dd_pct, 4),
            }
        )
    return streak_rows, dd_rows


def _summarize_cohort_full(
    df_sub: pd.DataFrame,
    *,
    cohort_name: str,
    exit_mode: str,
) -> Dict[str, Any]:
    r_mid = df_sub["r_gross_mid"].to_numpy(dtype=np.float64) if len(df_sub) > 0 else np.array([], dtype=np.float64)
    r_s00 = df_sub["r_s00"].to_numpy(dtype=np.float64) if len(df_sub) > 0 else np.array([], dtype=np.float64)
    r_s01 = df_sub["r_s01"].to_numpy(dtype=np.float64) if len(df_sub) > 0 else np.array([], dtype=np.float64)
    r_s02 = df_sub["r_s02"].to_numpy(dtype=np.float64) if len(df_sub) > 0 else np.array([], dtype=np.float64)

    st_mid = compute_fx_r_stats(r_mid, bonferroni_m=1)
    st_s00 = compute_fx_r_stats(r_s00, bonferroni_m=1)
    st_s01 = compute_fx_r_stats(r_s01, bonferroni_m=1)
    st_s02 = compute_fx_r_stats(r_s02, bonferroni_m=1)

    m1 = simulate_mode1_via_audit_core(df_sub, slip_pips=0.1)
    m2a = simulate_domestic_25x_single_symbol(df_sub, dynamic_micro=False, slip_pips=0.1)
    m2b = simulate_domestic_25x_single_symbol(df_sub, dynamic_micro=True, slip_pips=0.1)

    sp_tax_r = (
        round(float(st_mid["mean_r"] - st_s00["mean_r"]), 6)
        if (st_mid["mean_r"] is not None and st_s00["mean_r"] is not None)
        else None
    )
    return {
        "cohort": cohort_name,
        "exit_mode": exit_mode,
        "n": int(len(df_sub)),
        "gross_mid": st_mid,
        "s00": st_s00,
        "s01": st_s01,
        "s02": st_s02,
        "realized_spread_tax_r": sp_tax_r,
        "capital_mode1_1r_500jpy": m1,
        "capital_mode2a_001lot_fixed_25x": m2a,
        "capital_mode2b_dynamic_micro_25x": m2b,
    }


def _subgroup_stats_table(df_sub: pd.DataFrame, group_col: str, ordered_values: Sequence[Any]) -> List[Dict[str, Any]]:
    total_sum_r = float(df_sub["r_s01"].sum()) if len(df_sub) > 0 else 0.0
    rows: List[Dict[str, Any]] = []
    for val in ordered_values:
        part = df_sub[df_sub[group_col] == val]
        st = compute_fx_r_stats(part["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1)
        share_pct = round((st["sum_r"] / total_sum_r) * 100.0, 2) if abs(total_sum_r) > 1e-9 else None
        rows.append(
            {
                "group_col": group_col,
                "group_val": str(val),
                "n": int(st["n"]),
                "wr": round(float(st["wr"]), 6) if st["wr"] is not None else None,
                "pf": round(float(st["pf"]), 4) if st["pf"] is not None else None,
                "er_s01": round(float(st["mean_r"]), 6) if st["mean_r"] is not None else None,
                "clb_975_t": round(float(st["clb_975_t"]), 6) if st["clb_975_t"] is not None else None,
                "sum_r_s01": round(float(st["sum_r"]), 6),
                "share_of_total_sum_r_pct": share_pct,
            }
        )
    return rows


# =============================================================================
# 4. Report Renderer (9 Mandatory Sections, Pure LF, Zero Embellishment)
# =============================================================================
def _fmt_f(val: Optional[float], digits: int = 4, signed: bool = False) -> str:
    if val is None:
        return "—"
    return f"{val:+.{digits}f}" if signed else f"{val:.{digits}f}"


def _fmt_pct(val: Optional[float], digits: int = 2) -> str:
    if val is None:
        return "—"
    return f"{val * 100.0:.{digits}f}%"


def render_stage2_oos_report(summary: Dict[str, Any]) -> str:
    par = summary["w04_2021_execution_parity"]
    ver = summary["official_m1_verdict"]
    prim = summary["cohorts"]["EXIT_B_BE_TRAIL"]["PRIMARY_PASS"]
    bayes = summary["bayesian_and_decay_diagnostics"]
    comp = summary["complement_welch_test_exit_b"]
    sub = summary["primary_disjoint_subgroups"]
    boj = summary["boj_intervention_audit"]
    g9 = summary["grid_9cell_base_core_exit_b"]
    p2x2_m = summary["primary_2x2_marginals_exit_b"]
    rg = summary["resource_guard"]

    m1 = prim["capital_mode1_1r_500jpy"]
    m2a = prim["capital_mode2a_001lot_fixed_25x"]
    m2b = prim["capital_mode2b_dynamic_micro_25x"]
    bmdd = bayes["boot_mdd_50k"]

    lines: List[str] = []
    lines.append("# GSR-2027W05 第2工程（厳格 `M=1` One-Shot OOS 2022–2026 最終審判）フルティック厳密 Bid/Ask 検証報告書 (`GSR-FXREG-001 [AUDJPY 単独]`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & 公式仮判定")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |")
    lines.append(f"| 公式評価単一系列 (`M = 1` 固定) | **`AUDJPY / PRIMARY_PASS (n={prim['n']}) / CONTINUATION / EXIT_B_BE_TRAIL`** |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| 走査規模 (`AUDJPY` OOS 2022–2026) | 全 `{summary['execution_meta']['input_opportunities']:,}` 機会 × 2 出口 = **`{summary['execution_meta']['n_trade_rows']:,}`** 厳密 Bid/Ask 走査（総ティック `{summary['execution_meta']['total_ticks_scanned']:,}`・欠損参入 `{summary['execution_meta']['missing_entries']}`） |")
    lines.append(f"| 他通貨 OOS 物理遮断 | `USDJPY` / `EURUSD` OOS 非接触 (`oos_locked=True` 維持) |")
    lines.append(f"| **公式仮判定 (`official_verdict`)** | **`{ver['official_verdict']}`**（事前登録 4 条件中 **`{ver['criteria_passed_count']} / 4`** 通過） |")
    lines.append("")
    lines.append("## 1. W04 凍結実行エンジン 2021 IS 再現パリティ確認（`EXIT_B_BE_TRAIL` × `+0.1p`）")
    lines.append("")
    lines.append("| コホート (`AUDJPY` 2021 IS) | `n` | W04 期待 `E[R]` (`+0.1p`) | W05 実測 `E[R]` (`+0.1p`) | 絶対誤差 (`<= 1e-5`) | 判定 |")
    lines.append("|---|---:|---:|---:|---:|:---:|")
    lines.append(f"| `BASE_CORE` | {par['base_core_n']} | `{par['expected_base_core_er_s01']:+.6f}` | `{par['actual_base_core_er_s01']:+.6f}` | `{par['base_core_abs_diff']:.2e}` | **`PASS`** |")
    lines.append(f"| `PRIMARY_PASS` | {par['primary_n']} | `{par['expected_primary_er_s01']:+.6f}` | `{par['actual_primary_er_s01']:+.6f}` | `{par['primary_abs_diff']:.2e}` | **`PASS`** |")
    lines.append("")
    lines.append("## 2. 公式主契約 `M=1`（`AUDJPY / PRIMARY_PASS n=130 / EXIT_B_BE_TRAIL`）事前登録 4 条件 厳格合否表")
    lines.append("")
    lines.append("| 事前登録条件 | 合格基準 | OOS 実測値 | 判定 |")
    lines.append("|---|---|---|:---:|")
    lines.append(f"| **条件 1**: 主摩擦 `+0.1p E[R]` | `> 0.0` | **`{_fmt_f(prim['s01']['mean_r'], 4, True)} R`**（WR `{_fmt_pct(prim['s01']['wr'])}`, PF `{_fmt_f(prim['s01']['pf'], 3)}`, sumR `{_fmt_f(prim['s01']['sum_r'], 3, True)} R`） | **{'PASS' if ver['criterion_1_primary_s01_er_gt_0'] else 'FAIL'}** |")
    lines.append(f"| **条件 2**: 主摩擦 `+0.1p HAC CLB_97.5%(t)` | `> 0.0` | **`{_fmt_f(prim['s01']['clb_975_t'], 4, True)} R`**（SE `{_fmt_f(prim['s01']['se_hac'], 4)}`, `t = {_fmt_f(prim['s01']['t_stat_hac'], 3, True)}`, `p1 = {_fmt_f(prim['s01']['p_1side_hac'], 4)}`） | **{'PASS' if ver['criterion_2_primary_s01_clb_gt_0'] else 'FAIL'}** |")
    lines.append(f"| **条件 3**: ストレス摩擦 `+0.2p E[R]` | `> 0.0` | **`{_fmt_f(prim['s02']['mean_r'], 4, True)} R`**（WR `{_fmt_pct(prim['s02']['wr'])}`, PF `{_fmt_f(prim['s02']['pf'], 3)}`） | **{'PASS' if ver['criterion_3_stress_s02_er_gt_0'] else 'FAIL'}** |")
    lines.append(f"| **条件 4**: 5万円国内25倍資金安全性 (`OFFICIAL_AUDIT`) | Mode 1 DD `<=25%` (`ruin=F`) かつ Mode 2-A 純損益 `>0円` & DD `<=25%` (`ruin=F`) | Mode 1: `{m1['final_capital_jpy']:,.0f}円` / DD **`{m1['max_dd_pct']:.2f}%`** (`ruin={m1['ruin_flag']}`) ; Mode 2-A: `{m2a['final_capital_jpy']:,.0f}円` (`{m2a['net_profit_jpy']:+,.0f}円`) / DD **`{m2a['max_dd_pct']:.2f}%`** (`ruin={m2a['ruin_flag']}`) | **{'PASS' if ver['criterion_4_capital_safety_50k_25x'] else 'FAIL'}** |")
    lines.append("")
    lines.append(f"- **公式仮判定**: **`{ver['official_verdict']}`**（Aegis 独立監査へ引き継ぎ確定）")
    lines.append("")
    lines.append("## 3. IS (W04: 2015–2021) vs OOS (W05: 2022–2026) 性能比較・減衰率・ベイズ事後確率")
    lines.append("")
    lines.append("| 指標 | W04 IS (`n=220`) | W05 OOS (`n=130`) | 備考 |")
    lines.append("|---|---:|---:|---|")
    lines.append(f"| 粗 Mid `E[R]` | `+0.2934 R` | `{_fmt_f(prim['gross_mid']['mean_r'], 4, True)} R` | 実スプレッド税 OOS `{_fmt_f(prim['realized_spread_tax_r'], 4)} R` (IS `0.0415 R`) |")
    lines.append(f"| `+0.1p E[R]` / 維持率・減衰率 | `+0.2463 R` | **`{_fmt_f(prim['s01']['mean_r'], 4, True)} R`** | 維持率 **`{bayes['retention_ratio']}x`** / 減衰率 **`{_fmt_f(bayes['decay_pct'], 2, True)}%`** |")
    lines.append(f"| `+0.1p WR` / `PF` | `48.18%` / `1.629` | `{_fmt_pct(prim['s01']['wr'])}` / `{_fmt_f(prim['s01']['pf'], 3)}` | `n=130` (`W={prim['s01']['wins']}, L={prim['s01']['losses']}, D={prim['s01']['draws']}`) |")
    lines.append(f"| `+0.1p CLB_97.5%(t)` / `Boot CI_97.5%` | `+0.0816` / `+0.0885` | `{_fmt_f(prim['s01']['clb_975_t'], 4, True)}` / `{_fmt_f(bayes['boot_er_ci_lower_975'], 4, True)}` | Stationary Block Bootstrap (`b=5, n=10,000, seed=20270502`) |")
    lines.append(f"| ベイズ事後確率 `P(mu_OOS > 0 | OOS)` (Flat Student-t) | — | **`{_fmt_pct(bayes['bayes_flat_student_t_prob_gt_0'])}`** | `df = {prim['n'] - 1}`, HAC SE `{_fmt_f(prim['s01']['se_hac'], 4)}` |")
    lines.append(f"| ベイズ事後確率 `P(mu_OOS > 0 | OOS)` (`N(0, 0.5^2)` 事前分布) | — | **`{_fmt_pct(bayes['bayes_normal_prior_0_05_prob_gt_0'])}`** | 事後平均 `{_fmt_f(bayes['bayes_normal_prior_0_05_post_mean'], 4, True)} R` ± `{_fmt_f(bayes['bayes_normal_prior_0_05_post_sd'], 4)}` |")
    lines.append("")
    lines.append("## 4. 読み取り専用アブレーション対比 ＆ 補集合 Welch 検定 ＆ 参考 `EXIT_A`（合否上書き禁止）")
    lines.append("")
    lines.append("| 出口 | コホート | `n` | WR (`+0.1p`) | PF | `+0.1p E[R]` | `+0.2p E[R]` | `CLB_97.5%(t)` | スプレッド税 | Mode 1 残高 / DD% | Mode 2-A 残高 / DD% |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|")
    for e_mode, cname in (
        ("EXIT_B_BE_TRAIL", "PRIMARY_PASS"),
        ("EXIT_B_BE_TRAIL", "SENS10_PASS"),
        ("EXIT_B_BE_TRAIL", "BASE_CORE"),
        ("EXIT_B_BE_TRAIL", "GATE_A_T00_CORE"),
        ("EXIT_B_BE_TRAIL", "GATE_B_CORE"),
        ("EXIT_B_BE_TRAIL", "OUTSIDE_PRIMARY_CORE"),
        ("EXIT_A_TIMESTOP", "PRIMARY_PASS"),
        ("EXIT_A_TIMESTOP", "BASE_CORE"),
    ):
        c = summary["cohorts"][e_mode][cname]
        cm1 = c["capital_mode1_1r_500jpy"]
        cm2a = c["capital_mode2a_001lot_fixed_25x"]
        el = "EXIT_B" if e_mode == "EXIT_B_BE_TRAIL" else "EXIT_A(参考)"
        lines.append(
            f"| `{el}` | `{cname}` | {c['n']:,} | {_fmt_pct(c['s01']['wr'])} | {_fmt_f(c['s01']['pf'], 3)} | **{_fmt_f(c['s01']['mean_r'], 4, True)}** | {_fmt_f(c['s02']['mean_r'], 4, True)} | {_fmt_f(c['s01']['clb_975_t'], 4, True)} | {_fmt_f(c['realized_spread_tax_r'], 4)} R | {cm1['final_capital_jpy']:,.0f}円 / {cm1['max_dd_pct']:.2f}% | {cm2a['final_capital_jpy']:,.0f}円 / {cm2a['max_dd_pct']:.2f}% |"
        )
    lines.append("")
    lines.append(f"- **補集合保存則 ＆ Welch 2標本検定 (`PRIMARY_PASS` vs `OUTSIDE_PRIMARY_CORE`)**: `n` 保存 `734 == {comp['n_primary']} + {comp['n_outside']}` (`PASS`), `sumR` 保存差 `{comp['sum_r_conservation_diff']:.2e}` | **`delta_er = {_fmt_f(comp['delta_er'], 4, True)} R`**, `Welch t = {_fmt_f(comp['welch_t'], 3, True)}`, 両側 `p = {_fmt_f(comp['welch_p_2side'], 4)}`, 片側 `p = {_fmt_f(comp['welch_p_1side_gt'], 4)}`")
    lines.append("")
    lines.append("## 5. 非重複サブグループ分解 ＆ 日銀介入日監査（`PRIMARY_PASS` × `EXIT_B`・読み取り専用）")
    lines.append("")
    lines.append("### 5.1 年次成績（2022–2026）")
    lines.append("")
    lines.append("| 年 | `n` | WR (`+0.1p`) | PF | `+0.1p E[R]` | `CLB_97.5%(t)` | 合計 `R` | シェア% |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in sub["yearly"]:
        lines.append(
            f"| `{r['group_val']}` | {r['n']} | {_fmt_pct(r['wr'])} | {_fmt_f(r['pf'], 3)} | {_fmt_f(r['er_s01'], 4, True)} | {_fmt_f(r['clb_975_t'], 4, True)} | {_fmt_f(r['sum_r_s01'], 3, True)} | {r['share_of_total_sum_r_pct'] if r['share_of_total_sum_r_pct'] is not None else '—'}% |"
        )
    lines.append(
        f"- **黒字年数**: **`{sub['yearly_summary']['positive_years_count']} / 5`** | 最良年 (`{sub['yearly_summary']['best_year']}`) 除外 `E[R]`: **`{_fmt_f(sub['yearly_summary']['best_year_excluded_er_s01'], 4, True)} R`**"
    )
    lines.append("")
    lines.append("### 5.2 曜日・方向・時間窓・DST・SL支配要素")
    lines.append("")
    lines.append("| 軸 | 区分 | `n` | WR (`+0.1p`) | `+0.1p E[R]` | `CLB_97.5%(t)` | 合計 `R` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|")
    for axis_label, key in (
        ("曜日", "day_of_week"),
        ("方向", "direction"),
        ("時間窓", "offset_window_bin"),
        ("London DST", "is_london_dst"),
        ("DSTズレ週", "is_dst_mismatch_week"),
        ("SL支配要素", "sl_binding_component"),
    ):
        for r in sub[key]:
            lines.append(
                f"| {axis_label} | `{r['group_val']}` | {r['n']} | {_fmt_pct(r['wr'])} | {_fmt_f(r['er_s01'], 4, True)} | {_fmt_f(r['clb_975_t'], 4, True)} | {_fmt_f(r['sum_r_s01'], 3, True)} |"
            )
    dow_s = sub["dow_stress_summary"]
    lines.append(
        f"- **曜日偏在ストレス**: 月曜除外 `Tue–Fri` (`n={dow_s['tue_fri']['n']}`): **`{_fmt_f(dow_s['tue_fri']['mean_r'], 4, True)} R`** (`CLB {_fmt_f(dow_s['tue_fri']['clb_975_t'], 4, True)}`) / 金曜除外 `Mon–Thu` (`n={dow_s['mon_thu']['n']}`): **`{_fmt_f(dow_s['mon_thu']['mean_r'], 4, True)} R`** (`CLB {_fmt_f(dow_s['mon_thu']['clb_975_t'], 4, True)}`)"
    )
    lines.append("")
    lines.append("### 5.3 日銀為替介入・円ショック日監査（8営業日照合）")
    lines.append("")
    lines.append(
        f"- 照合一致件数: **`{boj['matched_count']}` 件**（一致分 sumR `{boj['matched_sum_r_s01']:+.4f} R`）| ショック日込み `E[R]`: `{_fmt_f(boj['with_shock_stats']['mean_r'], 4, True)} R` (`n={boj['with_shock_stats']['n']}`) vs ショック日除外 `E[R]`: **`{_fmt_f(boj['without_shock_stats']['mean_r'], 4, True)} R`** (`n={boj['without_shock_stats']['n']}`, `CLB {_fmt_f(boj['without_shock_stats']['clb_975_t'], 4, True)}`)"
    )
    if boj["matched_trades"]:
        for mt in boj["matched_trades"]:
            lines.append(
                f"  - `{mt['london_date']}` | `{mt['direction']}` | `{mt['exit_reason']}` | SL `{mt['planned_sl_pips']:.2f}p` | raw `{mt['raw_bid_ask_pips']:+.2f}p` | `r_s01 = {mt['r_s01']:+.4f} R`"
            )
    else:
        lines.append("  - 該当トレードなし（`0` 件）")
    lines.append("")
    lines.append("## 6. 9セル（`BASE_CORE`）＆ 内部 2×2 マージナル（`PRIMARY_PASS`）")
    lines.append("")
    lines.append("| `grid_9cell_id` (`signed_z_trend_h4 | v_regime_h1`) | 領域 | `n` | WR (`+0.1p`) | `+0.1p E[R]` | `CLB_97.5%(t)` |")
    lines.append("|---|---|---:|---:|---:|---:|")
    for r in g9:
        tag = "**PRIMARY 2x2**" if r["in_primary_2x2"] else "Gate外 (対照)"
        lines.append(
            f"| `{r['grid_9cell_id']}` | {tag} | {r['n']} | {_fmt_pct(r['wr'])} | {_fmt_f(r['er_s01'], 4, True)} | {_fmt_f(r['clb_975_t'], 4, True)} |"
        )
    lines.append("")
    lines.append("- **内部 2×2 周辺マージナル (`PRIMARY_PASS n=130`)**:")
    for m_item in p2x2_m:
        lines.append(
            f"  - `{m_item['axis']}` = `{m_item['bin']}` (`n={m_item['n']}`): `E[R] = {_fmt_f(m_item['er_s01'], 4, True)} R`, `CLB = {_fmt_f(m_item['clb_975_t'], 4, True)}`"
        )
    lines.append("")
    lines.append("## 7. 50,000円 国内25倍 資金 3 モード ＆ Stationary Block Bootstrap MDD")
    lines.append("")
    lines.append("| 資金モード (`PRIMARY_PASS` × `EXIT_B` × `+0.1p`) | 実行数 | 最終残高 (円) | 純損益 (円) | PF | Max DD% (`<=25%`) | Max DD (円) | `ruin` | 最小証拠金維持率% |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|:---:|---:|")
    lines.append(f"| `MODE_1_STAT_1R_500JPY` (`OFFICIAL_AUDIT`) | {m1['executed_trades']} | **{m1['final_capital_jpy']:,.0f}** | **{m1['net_profit_jpy']:+,.0f}** | {_fmt_f(m1['profit_factor'], 3)} | **{m1['max_dd_pct']:.2f}%** | {m1['max_dd_jpy']:,.0f} | `{m1['ruin_flag']}` | — |")
    lines.append(f"| `MODE_2A_001LOT_FIXED_25X` (`OFFICIAL_AUDIT`) | {m2a['executed_trades']} | **{m2a['final_capital_jpy']:,.0f}** | **{m2a['net_profit_jpy']:+,.0f}** | {_fmt_f(m2a['profit_factor'], 3)} | **{m2a['max_dd_pct']:.2f}%** | {m2a['max_dd_jpy']:,.0f} | `{m2a['ruin_flag']}` | `{m2a['min_margin_maintenance_ratio_pct']}%` |")
    lines.append(f"| `MODE_2B_DYNAMIC_MICRO_003CAP_25X` | {m2b['executed_trades']} | **{m2b['final_capital_jpy']:,.0f}** | **{m2b['net_profit_jpy']:+,.0f}** | {_fmt_f(m2b['profit_factor'], 3)} | **{m2b['max_dd_pct']:.2f}%** | {m2b['max_dd_jpy']:,.0f} | `{m2b['ruin_flag']}` | `{m2b['min_margin_maintenance_ratio_pct']}%` |")
    lines.append(f"- **Stationary Block Bootstrap MDD (`Mode 1`, `b=5`, `n=10,000`, `seed=20270502`)**: `p50 = {bmdd['boot_mdd_p50_pct']:.2f}%`, **`p95 = {bmdd['boot_mdd_p95_pct']:.2f}%`**, `p99 = {bmdd['boot_mdd_p99_pct']:.2f}%`, `prob_ruin = {bmdd['boot_prob_ruin']:.6f}`")
    lines.append("")
    lines.append("## 8. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{rg['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['total_elapsed_sec']:.3f} s`（`sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    lines.append("## 9. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append(f"- **ちゃぶ台返し①：『100% 未開封だった AUDJPY 2022–2026 OOS の実測は、IS の構造を再現したか、それとも過去の固定フィキシング勢と同じ非定常の壁に沈んだか？』**:")
    lines.append(f"  - 公式契約 `PRIMARY_PASS`（`n={prim['n']}`）の `+0.1p E[R]` は **`{_fmt_f(prim['s01']['mean_r'], 4, True)} R`**（IS `+0.2463 R` 比 維持率 `{bayes['retention_ratio']}x`, `CLB_97.5%(t) = {_fmt_f(prim['s01']['clb_975_t'], 4, True)} R`, `t = {_fmt_f(prim['s01']['t_stat_hac'], 3, True)}`）、補集合 `OUTSIDE`（`n={comp['n_outside']}`, `{_fmt_f(comp['outside_er_s01'], 4, True)} R`）との純差分は **`delta_er = {_fmt_f(comp['delta_er'], 4, True)} R`**（`Welch t = {_fmt_f(comp['welch_t'], 3, True)}`, 片側 `p = {_fmt_f(comp['welch_p_1side_gt'], 4)}`）であった。W49 `TKYFIX-002` や W51 `LDNFIX-002` のような後付け救済を一切許さない Fail-Closed 4条件判定の下、公式仮判定は **`{ver['official_verdict']}`** と確定した。")
    lines.append(f"- **ちゃぶ台返し②：『OOS 標本数 `n={prim['n']}` における検出力・ベイズ事後確率と Aegis 独立監査の焦点』**:")
    lines.append(f"  - Flat Student-t 事後確率 `P(mu_OOS > 0 | OOS) = {_fmt_pct(bayes['bayes_flat_student_t_prob_gt_0'])}`、弱情報事前分布 `N(0, 0.5^2)` 下の事後確率 `{_fmt_pct(bayes['bayes_normal_prior_0_05_prob_gt_0'])}`（事後平均 `{_fmt_f(bayes['bayes_normal_prior_0_05_post_mean'], 4, True)} R`）、黒字年 `{sub['yearly_summary']['positive_years_count']}/5`、日銀介入日除外 `E[R] = {_fmt_f(boj['without_shock_stats']['mean_r'], 4, True)} R`、および Mode 1 Bootstrap `MDD p95 = {bmdd['boot_mdd_p95_pct']:.2f}%` を完全開示した。この全一次データをもって Aegis（Spark）の独立監査に委ねる。")
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 5. Main Orchestrator
# =============================================================================
def run_w05_stage2_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    oos_parquet_root: Path = DEFAULT_OOS_PARQUET_ROOT,
    w04_is_ledger_parquet: Path = DEFAULT_W04_IS_LEDGER_PARQUET,
    w05_oos_ledger_parquet: Path = DEFAULT_W05_OOS_LEDGER_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR_W05,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t_total = time.perf_counter()

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_ledger_dir,
        label="w05_stage2_audjpy_oos",
        enforce_threads=True,
    )
    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)
    guard.check(stage="pipeline_start")

    # 1. Gate 1 11-file SHA-256 verification
    gate1_res = verify_gate1_w05_s2_inputs()
    guard.check(stage="after_gate1")

    # 2. Verify Stage 1 OOS ledger exact population & AUDJPY-only contract
    oos_ledger_df = pq.read_table(w05_oos_ledger_parquet).to_pandas()
    for sym in oos_ledger_df["symbol"].unique().tolist():
        validate_audjpy_only_symbol(sym)
    n_all = int(len(oos_ledger_df))
    n_base = int(oos_ledger_df["fxreg_base_core"].sum())
    n_excess = n_all - n_base
    n_prim = int(oos_ledger_df["fxreg_primary_pass"].sum())
    n_sens = int(oos_ledger_df["fxreg_sens10_pass"].sum())
    n_out = n_base - n_prim
    n_warm = int((oos_ledger_df["year_utc"] <= 2021).sum())
    pop_actual = {
        "symbol": AUTHORIZED_SYMBOL,
        "total_accepted": n_all,
        "base_core": n_base,
        "excess_sl_gt_45p": n_excess,
        "primary_pass": n_prim,
        "sens10_pass": n_sens,
        "outside_primary_core": n_out,
        "warmup_2021_rows": n_warm,
    }
    if pop_actual != EXPECTED_STAGE1_OOS_POP:
        raise AssertionError(f"Stage 1 OOS population mismatch: actual={pop_actual} != expected={EXPECTED_STAGE1_OOS_POP}")

    # 3. W04 2021 IS Execution Engine Parity Assertion
    parity_res = verify_w04_2021_execution_parity(
        parquet_is_root=parquet_is_root,
        w04_is_ledger_parquet=w04_is_ledger_parquet,
    )
    guard.check(stage="after_w04_parity")

    # 4. Full-Tick Strict Bid/Ask Simulation on OOS 2022..2026 (743 opps x 2 exits = 1,486 scans)
    oos_trades_df, exec_meta = _simulate_ledger_df_against_ticks_by_year(
        oos_ledger_df, oos_parquet_root, years=OOS_YEARS, exit_modes=EXIT_MODES, guard=guard
    )
    exec_meta["input_opportunities"] = n_all
    if exec_meta["missing_entries"] != 0:
        raise RuntimeError(f"Unexpected missing entries in OOS tick scan: {exec_meta['missing_entries']}")
    if len(oos_trades_df) != n_all * len(EXIT_MODES):
        raise AssertionError(f"Trade row conservation failed: {len(oos_trades_df)} != {n_all * len(EXIT_MODES)}")

    # Write Local SSD-only full trade outcomes Parquet (NEVER Git or Drive!)
    outcomes_pq_path = local_ledger_dir / "oos_2022_2026_stage2_trade_outcomes_gsr_fxreg_001_audjpy.parquet"
    oos_trades_df.to_parquet(outcomes_pq_path, index=False, compression="zstd")
    outcomes_pq_sha = compute_sha256(outcomes_pq_path)

    # 5. Cohort Summaries (EXIT_B & read-only EXIT_A)
    df_b = oos_trades_df[oos_trades_df["exit_mode"] == "EXIT_B_BE_TRAIL"].sort_values("entry_ts_ms").reset_index(drop=True)
    df_a = oos_trades_df[oos_trades_df["exit_mode"] == "EXIT_A_TIMESTOP"].sort_values("entry_ts_ms").reset_index(drop=True)

    df_b_prim = df_b[df_b["fxreg_primary_pass"]].reset_index(drop=True)
    df_b_sens = df_b[df_b["fxreg_sens10_pass"]].reset_index(drop=True)
    df_b_base = df_b[df_b["fxreg_base_core"]].reset_index(drop=True)
    df_b_ga = df_b[df_b["fxreg_gate_a_t00_core"]].reset_index(drop=True)
    df_b_gb = df_b[df_b["fxreg_gate_b_core"]].reset_index(drop=True)
    df_b_out = df_b[df_b["fxreg_base_core"] & (~df_b["fxreg_primary_pass"])].reset_index(drop=True)

    df_a_prim = df_a[df_a["fxreg_primary_pass"]].reset_index(drop=True)
    df_a_base = df_a[df_a["fxreg_base_core"]].reset_index(drop=True)

    cohorts = {
        "EXIT_B_BE_TRAIL": {
            "PRIMARY_PASS": _summarize_cohort_full(df_b_prim, cohort_name="PRIMARY_PASS", exit_mode="EXIT_B_BE_TRAIL"),
            "SENS10_PASS": _summarize_cohort_full(df_b_sens, cohort_name="SENS10_PASS", exit_mode="EXIT_B_BE_TRAIL"),
            "BASE_CORE": _summarize_cohort_full(df_b_base, cohort_name="BASE_CORE", exit_mode="EXIT_B_BE_TRAIL"),
            "GATE_A_T00_CORE": _summarize_cohort_full(df_b_ga, cohort_name="GATE_A_T00_CORE", exit_mode="EXIT_B_BE_TRAIL"),
            "GATE_B_CORE": _summarize_cohort_full(df_b_gb, cohort_name="GATE_B_CORE", exit_mode="EXIT_B_BE_TRAIL"),
            "OUTSIDE_PRIMARY_CORE": _summarize_cohort_full(
                df_b_out, cohort_name="OUTSIDE_PRIMARY_CORE", exit_mode="EXIT_B_BE_TRAIL"
            ),
        },
        "EXIT_A_TIMESTOP": {
            "PRIMARY_PASS": _summarize_cohort_full(df_a_prim, cohort_name="PRIMARY_PASS", exit_mode="EXIT_A_TIMESTOP"),
            "BASE_CORE": _summarize_cohort_full(df_a_base, cohort_name="BASE_CORE", exit_mode="EXIT_A_TIMESTOP"),
        },
    }

    # Complement conservation & Welch 2-sample test
    sum_base = float(df_b_base["r_s01"].sum())
    sum_prim = float(df_b_prim["r_s01"].sum())
    sum_out = float(df_b_out["r_s01"].sum())
    sum_diff = abs(sum_base - (sum_prim + sum_out))
    if len(df_b_base) != len(df_b_prim) + len(df_b_out) or sum_diff > 1e-11:
        raise AssertionError(f"Complement conservation failed: diff={sum_diff}")
    welch_res = compute_welch_complement_test(
        df_b_prim["r_s01"].to_numpy(dtype=np.float64),
        df_b_out["r_s01"].to_numpy(dtype=np.float64),
    )
    complement_test = {
        "n_base_core": int(len(df_b_base)),
        "n_primary": int(len(df_b_prim)),
        "n_outside": int(len(df_b_out)),
        "sum_r_conservation_diff": float(sum_diff),
        "primary_er_s01": cohorts["EXIT_B_BE_TRAIL"]["PRIMARY_PASS"]["s01"]["mean_r"],
        "outside_er_s01": cohorts["EXIT_B_BE_TRAIL"]["OUTSIDE_PRIMARY_CORE"]["s01"]["mean_r"],
        **welch_res,
    }

    # 6. Official Strict M=1 Verdict (ONLY PRIMARY_PASS EXIT_B)
    prim_b = cohorts["EXIT_B_BE_TRAIL"]["PRIMARY_PASS"]
    official_verdict = evaluate_oneshot_oos_verdict(
        s01_er=prim_b["s01"]["mean_r"],
        s01_clb_975_t=prim_b["s01"]["clb_975_t"],
        s02_er=prim_b["s02"]["mean_r"],
        mode1_max_dd_pct=prim_b["capital_mode1_1r_500jpy"]["max_dd_pct"],
        mode1_ruin=prim_b["capital_mode1_1r_500jpy"]["ruin_flag"],
        mode2a_net_profit_jpy=prim_b["capital_mode2a_001lot_fixed_25x"]["net_profit_jpy"],
        mode2a_max_dd_pct=prim_b["capital_mode2a_001lot_fixed_25x"]["max_dd_pct"],
        mode2a_ruin=prim_b["capital_mode2a_001lot_fixed_25x"]["ruin_flag"],
    )

    # 7. Bayesian, Decay, Bootstrap, Subgroups, 9-cell, 2x2 Marginals, BOJ Shock Audit
    bayes_diag = compute_bayesian_and_decay_diagnostics(
        df_b_prim["r_s01"].to_numpy(dtype=np.float64),
        is_ref_er=IS_REFERENCE_ER_S01,
        prior_sd=BAYES_PRIOR_SD,
        boot_seed=BOOT_BASE_SEED,
    )

    yearly_rows = _subgroup_stats_table(df_b_prim, "year_utc", list(OOS_YEARS))
    pos_yrs = sum(1 for r in yearly_rows if r["er_s01"] is not None and r["er_s01"] > 0.0)
    best_yr_row = max(yearly_rows, key=lambda r: r["sum_r_s01"])
    best_yr_int = int(best_yr_row["group_val"])
    best_yr_excl_df = df_b_prim[df_b_prim["year_utc"] != best_yr_int]
    best_yr_excl_er = float(best_yr_excl_df["r_s01"].mean()) if len(best_yr_excl_df) > 0 else None

    dow_rows = _subgroup_stats_table(df_b_prim, "day_of_week", [0, 1, 2, 3, 4])
    tue_fri_stats = compute_fx_r_stats(
        df_b_prim[df_b_prim["day_of_week"] != 0]["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1
    )
    mon_thu_stats = compute_fx_r_stats(
        df_b_prim[df_b_prim["day_of_week"] != 4]["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1
    )

    primary_subgroups = {
        "yearly": yearly_rows,
        "yearly_summary": {
            "positive_years_count": int(pos_yrs),
            "total_years": len(OOS_YEARS),
            "best_year": best_yr_int,
            "best_year_excluded_er_s01": round(best_yr_excl_er, 6) if best_yr_excl_er is not None else None,
        },
        "day_of_week": dow_rows,
        "dow_stress_summary": {
            "tue_fri": tue_fri_stats,
            "mon_thu": mon_thu_stats,
        },
        "direction": _subgroup_stats_table(df_b_prim, "direction", ["BUY", "SELL"]),
        "offset_window_bin": _subgroup_stats_table(
            df_b_prim, "offset_window_bin", ["EARLY_30M", "MID_60_90M", "LATE_120_210M"]
        ),
        "is_london_dst": _subgroup_stats_table(df_b_prim, "is_london_dst", [True, False]),
        "is_dst_mismatch_week": _subgroup_stats_table(df_b_prim, "is_dst_mismatch_week", [True, False]),
        "sl_binding_component": _subgroup_stats_table(
            df_b_prim, "sl_binding_component", ["ATR14_H1", "FLOOR_15P", "SPREAD_15X"]
        ),
    }

    # 9-cell on BASE_CORE & internal 2x2 marginals on PRIMARY_PASS
    grid9_rows: List[Dict[str, Any]] = []
    for cid in GRID_9CELL_LABELS:
        part = df_b_base[df_b_base["grid_9cell_id"] == cid]
        st = compute_fx_r_stats(part["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1)
        grid9_rows.append(
            {
                "grid_9cell_id": cid,
                "in_primary_2x2": bool(cid in PRIMARY_2X2_CELLS),
                "n": int(st["n"]),
                "wr": round(float(st["wr"]), 6) if st["wr"] is not None else None,
                "er_s01": round(float(st["mean_r"]), 6) if st["mean_r"] is not None else None,
                "clb_975_t": round(float(st["clb_975_t"]), 6) if st["clb_975_t"] is not None else None,
                "sum_r_s01": round(float(st["sum_r"]), 6),
            }
        )

    p2x2_marginals: List[Dict[str, Any]] = []
    for axis_col, bins in (
        ("axis1_signed_z_trend_bin", ("(0.00,0.10]", "(0.10,inf)")),
        ("axis2_v_regime_bin", ("[1.00,1.30)", "[1.30,inf)")),
    ):
        for b in bins:
            part = df_b_prim[df_b_prim[axis_col] == b]
            st = compute_fx_r_stats(part["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1)
            p2x2_marginals.append(
                {
                    "axis": axis_col,
                    "bin": b,
                    "n": int(st["n"]),
                    "er_s01": round(float(st["mean_r"]), 6) if st["mean_r"] is not None else None,
                    "clb_975_t": round(float(st["clb_975_t"]), 6) if st["clb_975_t"] is not None else None,
                    "sum_r_s01": round(float(st["sum_r"]), 6),
                }
            )

    boj_audit = audit_boj_intervention_dates(df_b_prim)
    streak_rows, dd_episode_rows = _compute_streak_histogram_and_dd_episodes(df_b_prim)

    # Monthly breakdown
    monthly_rows: List[Dict[str, Any]] = []
    for ym in sorted(df_b_prim["year_month"].unique().tolist()):
        part = df_b_prim[df_b_prim["year_month"] == ym]
        st = compute_fx_r_stats(part["r_s01"].to_numpy(dtype=np.float64), bonferroni_m=1)
        monthly_rows.append(
            {
                "section": "MONTHLY_PRIMARY_EXIT_B",
                "key_a": ym,
                "key_b": "PRIMARY_PASS",
                "n_or_len": int(st["n"]),
                "val_1": round(float(st["wr"]), 6) if st["wr"] is not None else None,
                "val_2": round(float(st["mean_r"]), 6) if st["mean_r"] is not None else None,
                "val_3": round(float(st["sum_r"]), 6),
                "note": f"W={st['wins']},L={st['losses']},D={st['draws']}",
            }
        )

    # Write 3 lightweight CSVs (pure LF)
    ablation_csv_rows = []
    for e_mode, cmap in cohorts.items():
        for cname, c in cmap.items():
            ablation_csv_rows.append(
                {
                    "symbol": AUTHORIZED_SYMBOL,
                    "exit_mode": e_mode,
                    "cohort": cname,
                    "n": c["n"],
                    "wr_s01": c["s01"]["wr"],
                    "pf_s01": c["s01"]["pf"],
                    "er_gross_mid": c["gross_mid"]["mean_r"],
                    "er_s00": c["s00"]["mean_r"],
                    "er_s01": c["s01"]["mean_r"],
                    "er_s02": c["s02"]["mean_r"],
                    "se_hac_s01": c["s01"]["se_hac"],
                    "t_stat_s01": c["s01"]["t_stat_hac"],
                    "p_1side_s01": c["s01"]["p_1side_hac"],
                    "clb_975_t_s01": c["s01"]["clb_975_t"],
                    "sum_r_s01": c["s01"]["sum_r"],
                    "realized_spread_tax_r": c["realized_spread_tax_r"],
                    "mode1_final_jpy": c["capital_mode1_1r_500jpy"]["final_capital_jpy"],
                    "mode1_net_profit_jpy": c["capital_mode1_1r_500jpy"]["net_profit_jpy"],
                    "mode1_max_dd_pct": c["capital_mode1_1r_500jpy"]["max_dd_pct"],
                    "mode1_ruin": c["capital_mode1_1r_500jpy"]["ruin_flag"],
                    "mode2a_final_jpy": c["capital_mode2a_001lot_fixed_25x"]["final_capital_jpy"],
                    "mode2a_net_profit_jpy": c["capital_mode2a_001lot_fixed_25x"]["net_profit_jpy"],
                    "mode2a_max_dd_pct": c["capital_mode2a_001lot_fixed_25x"]["max_dd_pct"],
                    "mode2a_ruin": c["capital_mode2a_001lot_fixed_25x"]["ruin_flag"],
                    "mode2a_min_mmr_pct": c["capital_mode2a_001lot_fixed_25x"]["min_margin_maintenance_ratio_pct"],
                    "mode2b_final_jpy": c["capital_mode2b_dynamic_micro_25x"]["final_capital_jpy"],
                    "mode2b_net_profit_jpy": c["capital_mode2b_dynamic_micro_25x"]["net_profit_jpy"],
                    "mode2b_max_dd_pct": c["capital_mode2b_dynamic_micro_25x"]["max_dd_pct"],
                    "mode2b_ruin": c["capital_mode2b_dynamic_micro_25x"]["ruin_flag"],
                    "mode2b_min_mmr_pct": c["capital_mode2b_dynamic_micro_25x"]["min_margin_maintenance_ratio_pct"],
                }
            )
    csv1_path = repo_out_dir / "stage2_oos_ablation_and_capital_gsr_2027w05.csv"
    pd.DataFrame(ablation_csv_rows).to_csv(csv1_path, index=False, lineterminator="\n")

    csv2_rows = []
    for r in grid9_rows:
        csv2_rows.append(
            {
                "section": "GRID_9CELL_BASE_CORE",
                "group_col": "grid_9cell_id",
                "group_val": r["grid_9cell_id"],
                "in_primary_2x2": r["in_primary_2x2"],
                "n": r["n"],
                "wr_s01": r["wr"],
                "er_s01": r["er_s01"],
                "clb_975_t": r["clb_975_t"],
                "sum_r_s01": r["sum_r_s01"],
            }
        )
    for m in p2x2_marginals:
        csv2_rows.append(
            {
                "section": "PRIMARY_2X2_MARGINAL",
                "group_col": m["axis"],
                "group_val": m["bin"],
                "in_primary_2x2": True,
                "n": m["n"],
                "wr_s01": None,
                "er_s01": m["er_s01"],
                "clb_975_t": m["clb_975_t"],
                "sum_r_s01": m["sum_r_s01"],
            }
        )
    for sec_key in ("yearly", "day_of_week", "direction", "offset_window_bin", "is_london_dst", "is_dst_mismatch_week", "sl_binding_component"):
        for r in primary_subgroups[sec_key]:
            csv2_rows.append(
                {
                    "section": f"PRIMARY_{sec_key.upper()}",
                    "group_col": r["group_col"],
                    "group_val": r["group_val"],
                    "in_primary_2x2": True,
                    "n": r["n"],
                    "wr_s01": r["wr"],
                    "er_s01": r["er_s01"],
                    "clb_975_t": r["clb_975_t"],
                    "sum_r_s01": r["sum_r_s01"],
                }
            )
    csv2_path = repo_out_dir / "stage2_oos_9cell_yearly_dow_gsr_2027w05.csv"
    pd.DataFrame(csv2_rows).to_csv(csv2_path, index=False, lineterminator="\n")

    csv3_rows = list(monthly_rows)
    for sr in streak_rows:
        csv3_rows.append(
            {
                "section": "STREAK_HISTOGRAM_PRIMARY",
                "key_a": sr["streak_type"],
                "key_b": f"len={sr['streak_length']}",
                "n_or_len": sr["count"],
                "val_1": sr["streak_length"],
                "val_2": None,
                "val_3": None,
                "note": "RLE_STREAK",
            }
        )
    for dd in dd_episode_rows:
        csv3_rows.append(
            {
                "section": "MODE1_DD_EPISODE_PRIMARY",
                "key_a": dd["peak_date"],
                "key_b": dd["trough_date"],
                "n_or_len": dd["episode_id"],
                "val_1": dd["dd_pct"],
                "val_2": dd["dd_jpy"],
                "val_3": dd["trough_jpy"],
                "note": f"recovery={dd['recovery_date']}",
            }
        )
    csv3_path = repo_out_dir / "stage2_oos_monthly_streaks_dd_gsr_2027w05.csv"
    pd.DataFrame(csv3_rows).to_csv(csv3_path, index=False, lineterminator="\n")

    guard.check(stage="pipeline_end")
    rg_summary = guard.telemetry()
    rg_summary["max_workers"] = int(max_workers)
    rg_summary["total_elapsed_sec"] = round(time.perf_counter() - t_total, 3)

    summary_json: Dict[str, Any] = {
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
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "symbol": AUTHORIZED_SYMBOL,
        "m": 1,
        "oos_one_shot_irreversible_opened": True,
        "other_symbols_oos_locked": True,
        "gate1_inputs": gate1_res,
        "stage1_oos_population_verified": pop_actual,
        "w04_2021_execution_parity": parity_res,
        "execution_meta": exec_meta,
        "local_ssd_trade_outcomes_never_git_or_drive": {
            "parquet_path": str(outcomes_pq_path),
            "size_bytes": int(outcomes_pq_path.stat().st_size),
            "sha256": outcomes_pq_sha,
            "rows": int(len(oos_trades_df)),
        },
        "official_m1_verdict": official_verdict,
        "cohorts": cohorts,
        "complement_welch_test_exit_b": complement_test,
        "bayesian_and_decay_diagnostics": bayes_diag,
        "primary_disjoint_subgroups": primary_subgroups,
        "grid_9cell_base_core_exit_b": grid9_rows,
        "primary_2x2_marginals_exit_b": p2x2_marginals,
        "boj_intervention_audit": boj_audit,
        "streak_histogram_primary": streak_rows,
        "mode1_dd_episodes_primary": dd_episode_rows,
        "resource_guard": rg_summary,
    }

    summary_path = repo_out_dir / "stage2_oos_results_summary_gsr_fxreg_001_audjpy.json"
    summary_sha = write_strict_json(summary_path, summary_json, indent=2)

    report_md = render_stage2_oos_report(summary_json)
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in Stage 2 OOS report")
    report_path = repo_out_dir / "GSR-2027W05_Stage2_OOS_AUDJPY_Report.md"
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    spark_handover = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "symbol": AUTHORIZED_SYMBOL,
        "m": 1,
        "official_series": "AUDJPY / PRIMARY_PASS (n=130) / CONTINUATION / EXIT_B_BE_TRAIL",
        "official_verdict": official_verdict["official_verdict"],
        "verdict_breakdown": official_verdict,
        "w04_2021_execution_parity": parity_res,
        "primary_s01_headline": {
            "n": prim_b["n"],
            "wr": prim_b["s01"]["wr"],
            "pf": prim_b["s01"]["pf"],
            "er_s01": prim_b["s01"]["mean_r"],
            "clb_975_t": prim_b["s01"]["clb_975_t"],
            "er_s02": prim_b["s02"]["mean_r"],
            "mode1_final_jpy": prim_b["capital_mode1_1r_500jpy"]["final_capital_jpy"],
            "mode1_max_dd_pct": prim_b["capital_mode1_1r_500jpy"]["max_dd_pct"],
            "mode2a_final_jpy": prim_b["capital_mode2a_001lot_fixed_25x"]["final_capital_jpy"],
            "mode2a_net_profit_jpy": prim_b["capital_mode2a_001lot_fixed_25x"]["net_profit_jpy"],
            "mode2a_max_dd_pct": prim_b["capital_mode2a_001lot_fixed_25x"]["max_dd_pct"],
            "bayes_flat_t_prob_gt_0": bayes_diag["bayes_flat_student_t_prob_gt_0"],
            "bayes_norm_prior_prob_gt_0": bayes_diag["bayes_normal_prior_0_05_prob_gt_0"],
        },
        "deliverable_hashes": {
            p.name: {"size_bytes": int(p.stat().st_size), "sha256": compute_sha256(p)}
            for p in (summary_path, report_path, csv1_path, csv2_path, csv3_path)
        },
        "local_ssd_trade_outcomes_sha256": outcomes_pq_sha,
    }
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_fxreg_001_audjpy_oos.json"
    spark_sha = write_strict_json(spark_path, spark_handover, indent=2)

    # Sync all 6 deliverables byte-identically to Drive Stage 2 folder
    deliverables = (summary_path, spark_path, report_path, csv1_path, csv2_path, csv3_path)
    drive_synced: List[Dict[str, Any]] = []
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p in deliverables:
            r_sha = compute_sha256(src_p)
            dst_p = drive_stage2_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            d_sha = compute_sha256(dst_p)
            if d_sha != r_sha:
                raise RuntimeError(f"Drive S2 sync SHA mismatch: {dst_p}")
            drive_synced.append(
                {
                    "name": src_p.name,
                    "size_bytes": int(src_p.stat().st_size),
                    "sha256": d_sha,
                    "byte_identical": True,
                }
            )

    print(
        f"[W05 STAGE 2 COMPLETE] VERDICT={official_verdict['official_verdict']} ({official_verdict['criteria_passed_count']}/4) | "
        f"PRIMARY(n={prim_b['n']}): s01_ER={prim_b['s01']['mean_r']:+.4f}R CLB={prim_b['s01']['clb_975_t']:+.4f}R "
        f"s02_ER={prim_b['s02']['mean_r']:+.4f}R | M1_DD={prim_b['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}% "
        f"M2A_NET={prim_b['capital_mode2a_001lot_fixed_25x']['net_profit_jpy']:+,.0f}JPY | "
        f"elapsed={rg_summary['total_elapsed_sec']}s peak_rss={rg_summary['peak_process_tree_rss_gib']:.4f}GiB"
    )
    for src_p in deliverables:
        print(f"  [OUT] {src_p.name} | {src_p.stat().st_size} B | {compute_sha256(src_p)}")
    return {
        "official_verdict": official_verdict,
        "summary_path": str(summary_path),
        "summary_sha256": summary_sha,
        "spark_path": str(spark_path),
        "spark_sha256": spark_sha,
        "report_path": str(report_path),
        "report_sha256": report_sha,
        "drive_synced": drive_synced,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="GSR-2027W05 Stage 2 Strict M=1 One-Shot OOS Evaluator (AUDJPY ONLY)"
    )
    parser.add_argument("--no-drive-sync", action="store_true", help="Skip Drive Stage 2 sync")
    args = parser.parse_args(argv)
    run_w05_stage2_pipeline(
        drive_stage2_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE2_DIR,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
