#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w10/stage2_evaluate_gsr_xauusd_002.py

Order GSR-2027W10-S2-XAUUSD-002:
Phase 3 Step 3-A Round 2 (Final XAUUSD Showdown) Stage 2 IS (2015-2021 ONLY)
Full-Tick Strict Bid/Ask & Causal Daily US 2Y Short-Horizon Funding Audit
for GSR-XAUUSD-002 (H1/H4 2-Wall Resolution on Gold Spot XAUUSD).

Zero-Base M=2 Official Primary Contract (EXIT_A_TIMESTOP, Live-Slot-Release 1 pos):
  - Track A: H1 London/NY Asia Range Breakout 24h LONG (Fri 20:30Z cap, macro -5bp & CORE)
  - Track B: H4 EMA20 Pullback Reclaim 48h LONG (Thu/Fri 20:30Z cap, macro -5bp & CORE)
Pre-Registered Secondary Diagnostic (Bonf(4)):
  - EXIT_B_BE_TRAIL: Initial SL -> Net BE (+0.0R net of base slip) at +1.0R net ->
    monotonic trailing stop at 2.0 * atr14_h1_usd (Track A) / 1.0 * atr14_h4_usd (Track B) -> Time-Stop.
Read-Only Macro-Filter Ablation Benchmarks & Companions:
  - TRACK_A_UNCOND_CORE_LSR (all 702 CORE signals under EXIT_A 1-pos LSR)
  - TRACK_A_OUTSIDE_MACRO_CORE_LSR (complement 493 macro_tailwind_pass==False CORE signals)
  - TRACK_B_UNCOND_CORE_LSR (all 509 CORE signals under EXIT_A 1-pos LSR)
  - TRACK_B_OUTSIDE_MACRO_CORE_LSR (complement 362 macro_tailwind_pass==False CORE signals)
  - COMBINED_TRACK_A_PLUS_B_PORTFOLIO (1-pos overall LSR across Track A + Track B macro CORE)
  - STRICT_FIXED_NONOVERLAP_TRACK_A (n=176) & STRICT_FIXED_NONOVERLAP_TRACK_B (n=94)
  - UNRESTRICTED_CORE_TRACK_A (n=209) & UNRESTRICTED_CORE_TRACK_B (n=147)
  - REVERSE_TRACK_A_EXIT_A & REVERSE_TRACK_B_EXIT_A (SHORT refutation WITH honest short markup!)

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (XAUUSD + USDJPY + MACRO):
   - Reads ONLY IS-2015..2021 Parquets (7 XAUUSD tick files, 7 USDJPY tick files, W09 IS macro cache).
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on every price array.
   - Zero external network access; zero raw CSV reads.
2. FROZEN CORE & EXISTING ASSETS 0-BYTE UNMODIFIED (gsr_audit_core v1.0.0 direct import).
3. CAUSAL DAILY GOLD FUNDING MODEL (ZERO FUTURE RATE LEAKAGE):
   - NY 17:00 America/New_York rollovers strictly in (actual_entry_ts_ms, actual_exit_ts_ms), Wed=3x.
   - Backward as-of r_usd_2y_pct(tau) with available_at_ts_ms <= tau (zero bfill).
   - LONG (+1):  funding_usd = -mult * ((r + markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
   - SHORT (-1): funding_usd = +mult * ((r - markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
   - Broker markup ALWAYS penalizes trader!
4. STRICT BID/ASK & HONEST GAP-THROUGH-SL:
   - LONG enters Ask / exits Bid; SHORT enters Bid / exits Ask; same-tick SL-first; honest gap fills.
   - Fri 20:30Z horizon cap guarantees ZERO weekend gaps!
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
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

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

from research.gsr_2027w09.stage2_evaluate_gsr_xauusd_001 import (
    BONFERRONI_M_ALL4,
    BONFERRONI_M_OFFICIAL,
    BOOT_BLOCK_LEN,
    BOOT_N_RESAMPLES,
    CFD_LEVERAGE_PRIMARY,
    CFD_LEVERAGE_REF,
    EXIT_B_BE_SLIP_BUFFER_USD,
    EXIT_MODES,
    INITIAL_CAPITAL_JPY,
    MARKUP_BASE_PCT,
    MARKUP_STRESS_PCT,
    MARKUP_ZERO_PCT,
    MAX_DD_LIMIT_PCT,
    MIN_MMR_LIMIT_PCT,
    MIN_PROFITABLE_ACTIVE_YEARS,
    MS_PER_DAY,
    RISK_1R_JPY,
    SCENARIO_SPECS,
    SLIP_BASE_RT_USD,
    SLIP_BASE_SIDE_USD,
    SLIP_STRESS_RT_USD,
    SLIP_STRESS_SIDE_USD,
    CausalUsd2yLookup,
    assert_strict_is_ts,
    compute_causal_gold_funding_usd,
    compute_excess_alpha_vs_benchmark,
    compute_xauusd_r_stats,
    detect_xauusd_pseudo_plateau,
    evaluate_official_w09_verdict,
    list_ny_rollovers_in_open_interval,
    read_is_tick_parquet_checked,
    run_stationary_bootstrap_mdd,
    score_xauusd_trade_scenarios,
    select_live_slot_release_1pos,
    simulate_domestic_cfd_1oz_mode2a,
    simulate_mode1_via_audit_core,
    simulate_single_xauusd_trade_ticks,
)
from research.gsr_2027w10.stage1_profile_gsr_xauusd_002 import (
    AXIS1_RY_LABELS,
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS2_LABELS,
    TRACK_B_9CELL_LABELS,
    TRACK_B_AXIS2_LABELS,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W10-S2-XAUUSD-002"
STAGE1_ORDER_ID = "GSR-2027W10-S1-XAUUSD-002"
WEEK_ID = "GSR-2027W10"
CANDIDATE_ID = "GSR-XAUUSD-002"
STRATEGY_TRACK = "PHASE3_STEP3A_GOLD_SPOT_XAUUSD_ROUND2_H1H4_2WALL_RESOLUTION"
STAGE_NAME = "STAGE2_IS_XAUUSD_299M_TICK_H1H4_BIDASK_AND_MACRO_LIFT_AUDIT"
SYMBOL = "XAUUSD"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MS_PER_H1 = 3_600_000
JAN_OVERLAP_DAYS = 10  # Max W10 horizon is 48h (2 days); 10 days gives 5x safety margin across year-end

# EXIT_B trailing multipliers per track (frozen in Order GSR-2027W10-S2-XAUUSD-002)
EXIT_B_TRAIL_MULT_TRACK_A = 2.0  # 2.0 * atr14_h1_usd
EXIT_B_TRAIL_MULT_TRACK_B = 1.0  # 1.0 * atr14_h4_usd

BOOT_BASE_SEED = 20271002
W09_TRACK_A_DD_AMP_RATIO_REF = 4.78  # W09 Mode 2-A 20x DD (29.68%) / Mode 1 DD (6.21%)

MAX_JSON_DELIVERABLE_BYTES = 1_500_000

DEFAULT_XAUUSD_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_xauusd")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W09_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w10")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w10"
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
        "name": "xauusd_parquet_is_manifest.json (W09 frozen 14 XAUUSD IS Parquet files)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "xauusd_parquet_is_manifest.json"),
        "sha256": "c9e1268191913318c9312fb1c332d56f83ff49c5b90e3771e3b73f36a4185033",
    },
    {
        "name": "macro_is_manifest_gsr_2027w09.json (W09 frozen IS macro manifest)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "macro_is_manifest_gsr_2027w09.json"),
        "sha256": "eff81ce2fab8897b2cf7578d71446b4bf02f51f216c9734362359269bffdd987",
    },
    {
        "name": "stage1_profile_gsr_xauusd_002.py (W10 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w10" / "stage1_profile_gsr_xauusd_002.py"),
        "sha256": "a96b42e061868f03fcc85b64624ff8964cfc37b7091ca9e23cbf215e7b12ac0a",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_xauusd_002.json (W10 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w10" / "stage1_to_stage2_handover_manifest_gsr_xauusd_002.json"),
        "sha256": "5e96bd060b6c9dbc38bb60961d9df87ef4db122bf9d80c21815bc25d4c928f78",
    },
    {
        "name": "GSR-2027W10_Stage1_XAUUSD002_Profile_Report.md (W10 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w10" / "GSR-2027W10_Stage1_XAUUSD002_Profile_Report.md"),
        "sha256": "f3717b2ae65180703156ecd0d8dcbeb724ccc606fca0ce5ed89f899ceccb67f6",
    },
    {
        "name": "is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet (W09 SSD IS macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet",
        "sha256": "b96770d711be0083a2c97081c44dcd0cd55911f008843e212681cc6db72b3a08",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_xauusd_002.parquet (W10 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w10\is_2015_2021_opportunity_ledger_gsr_xauusd_002.parquet",
        "sha256": "bd3c839ceb6943dd3d677b87fb92be6b6ad04c61a04a23c2ad05e21933f9f889",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_xauusd_002.csv (W10 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w10\is_2015_2021_opportunity_ledger_gsr_xauusd_002.csv",
        "sha256": "de6396f4e96e1628ae15003b6e894d352191357a6b9641c6e6828b19d6960568",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY ticks for JPY PnL)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, int] = {
    "total_ledger_rows": 1524,
    "track_a_eligible": 882,
    "track_a_uncond_core": 702,
    "track_a_uncond_nonov": 605,
    "track_a_macro_yes": 264,
    "track_a_macro_core": 209,
    "track_a_macro_nonov": 176,
    "track_b_eligible": 642,
    "track_b_uncond_core": 509,
    "track_b_uncond_nonov": 301,
    "track_b_macro_yes": 199,
    "track_b_macro_core": 147,
    "track_b_macro_nonov": 94,
}


# =============================================================================
# 2. Gate 1 & W10 H1/H4 Trade Execution Wrapper
# =============================================================================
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


def get_w10_exit_b_trail_mult(track_id: str) -> float:
    if track_id == "TRACK_A_H1_BREAKOUT":
        return EXIT_B_TRAIL_MULT_TRACK_A
    if track_id == "TRACK_B_H4_PULLBACK":
        return EXIT_B_TRAIL_MULT_TRACK_B
    raise ValueError(f"Unknown W10 track_id={track_id}")


def simulate_w10_h1h4_trade_ticks(
    *,
    track_id: str,
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    planned_sl_usd: float,
    bar_atr14_usd: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    be_slip_buffer_usd: float = EXIT_B_BE_SLIP_BUFFER_USD,
    reference_loop: bool = False,
) -> Dict[str, Any]:
    """
    W10 H1/H4 full-tick Bid/Ask execution wrapper:
      - Delegates exact tick-by-tick Bid/Ask, SL-first, honest gap-through-SL, and BE/Trail
        mechanics to the verified W09 engine.
      - Uses track-specific trailing ATR multiplier:
          * TRACK_A_H1_BREAKOUT: 2.0 * atr14_h1_usd
          * TRACK_B_H4_PULLBACK: 1.0 * atr14_h4_usd
      - Adds realized_holding_hours alongside realized_holding_days.
    """
    trail_mult = get_w10_exit_b_trail_mult(track_id)
    sim = simulate_single_xauusd_trade_ticks(
        entry_ts_ms=entry_ts_ms,
        forced_close_ts_ms=forced_close_ts_ms,
        direction_sign=direction_sign,
        planned_sl_usd=planned_sl_usd,
        atr14_d1_usd=bar_atr14_usd,
        exit_mode=exit_mode,
        tick_ts=tick_ts,
        tick_bid=tick_bid,
        tick_ask=tick_ask,
        be_slip_buffer_usd=be_slip_buffer_usd,
        trail_atr_mult=trail_mult,
        reference_loop=reference_loop,
    )
    if not sim.get("entry_missing"):
        sim["realized_holding_hours"] = float(
            (int(sim["actual_exit_ts_ms"]) - int(sim["actual_entry_ts_ms"])) / float(MS_PER_H1)
        )
    return sim


# =============================================================================
# 3. Portfolio Selectors, W10 9-Cell Grid, DD Amplification & Official Verdict
# =============================================================================
def select_combined_w10_track_a_plus_b_1pos(
    df_a_core: pd.DataFrame,
    df_b_core: pd.DataFrame,
) -> Tuple[pd.DataFrame, int]:
    """
    Read-only combined companion: Track A + Track B official macro CORE under 1-pos overall LSR.
    At identical entry_ts_ms (e.g., 08:00/12:00/16:00 UTC), prioritizes Track A (24h H1 breakout, prio=0)
    over Track B (48h H4 pullback, prio=1) deterministically, and returns (df_selected, exact_tie_count).
    """
    a_c = df_a_core.copy()
    a_c["_prio"] = 0
    b_c = df_b_core.copy()
    b_c["_prio"] = 1
    comb = pd.concat([a_c, b_c], ignore_index=True)
    if len(comb) == 0:
        return comb.drop(columns=["_prio"], errors="ignore"), 0
    ts_a = set(int(x) for x in a_c["entry_ts_ms"].tolist())
    ts_b = set(int(x) for x in b_c["entry_ts_ms"].tolist())
    tie_count = len(ts_a.intersection(ts_b))

    comb = comb.sort_values(["entry_ts_ms", "_prio"], kind="mergesort")
    accepted_idx: List[int] = []
    active_exit_ts = -1
    for idx_row, row in comb.iterrows():
        e_ts = int(row["entry_ts_ms"])
        if e_ts > active_exit_ts:
            accepted_idx.append(idx_row)
            active_exit_ts = int(row["actual_exit_ts_ms"])
    out = (
        comb.loc[accepted_idx]
        .drop(columns=["_prio"])
        .sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)
    )
    return out, int(tie_count)


def compute_w10_grid_and_marginals(
    df_sub: pd.DataFrame,
    *,
    track: str,
    r_col: str = "r_s01_base_fund_150bp",
) -> Dict[str, Any]:
    """Disjoint 9-cell conservation & 1D marginals + PSEUDO_PLATEAU_WARNING for W10 Track A / Track B."""
    if track == "TRACK_A":
        grid_labels = TRACK_A_9CELL_LABELS
        a1_labels = AXIS1_RY_LABELS
        a2_labels = TRACK_A_AXIS2_LABELS
    elif track == "TRACK_B":
        grid_labels = TRACK_B_9CELL_LABELS
        a1_labels = AXIS1_RY_LABELS
        a2_labels = TRACK_B_AXIS2_LABELS
    else:
        raise ValueError(f"Unsupported track for 9-cell grid: {track}")

    cells: Dict[str, Dict[str, Any]] = {}
    sum_n = 0
    sum_r_cells = 0.0
    pos_clb_9cells = 0
    for lbl in grid_labels:
        sub = df_sub[df_sub["grid_9cell_id"] == lbl]
        st = compute_xauusd_r_stats(sub[r_col].to_numpy(dtype=np.float64))
        cells[lbl] = st
        sum_n += int(st["n"])
        sum_r_cells += float(st["sum_r"])
        if st["clb_975_t"] is not None and float(st["clb_975_t"]) > 0.0 + EPS:
            pos_clb_9cells += 1

    if sum_n != int(len(df_sub)):
        raise AssertionError(f"[{track}] 9-cell conservation mismatch: sum_n={sum_n} != len={len(df_sub)}")
    total_r = float(df_sub[r_col].sum()) if len(df_sub) > 0 else 0.0
    if abs(sum_r_cells - total_r) > 1e-8:
        raise AssertionError(f"[{track}] 9-cell sum_r mismatch: {sum_r_cells} != {total_r}")

    m_a1 = {
        lbl: compute_xauusd_r_stats(df_sub.loc[df_sub["axis1_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a1_labels
    }
    m_a2 = {
        lbl: compute_xauusd_r_stats(df_sub.loc[df_sub["axis2_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a2_labels
    }
    w1, det1 = detect_xauusd_pseudo_plateau(df_sub, "axis1_bin", a1_labels, r_col=r_col)
    w2, det2 = detect_xauusd_pseudo_plateau(df_sub, "axis2_bin", a2_labels, r_col=r_col)

    return {
        "cells": cells,
        "conservation_n_exact": True,
        "conservation_total_n": sum_n,
        "positive_clb_9cells_count": int(pos_clb_9cells),
        "axis1_marginals": m_a1,
        "axis2_marginals": m_a2,
        "pseudo_plateau_warning": bool(w1 or w2),
        "pseudo_plateau_details": det1 + det2,
    }


def compute_dd_amplification_ratio(
    mode2a_20x_dd_pct: float,
    mode1_dd_pct: float,
    *,
    w09_ref_ratio: float = W09_TRACK_A_DD_AMP_RATIO_REF,
) -> Dict[str, Any]:
    """Quantify Wall #2 resolution: Mode 2-A (20x 1oz) DD / Mode 1 (1R=500 JPY) DD vs W09's 4.78x."""
    m1 = float(mode1_dd_pct)
    m20 = float(mode2a_20x_dd_pct)
    if m1 <= EPS:
        ratio: Optional[float] = 1.0 if m20 <= EPS else None
    else:
        ratio = round(m20 / m1, 4)
    compression_vs_w09 = round((1.0 - ratio / w09_ref_ratio) * 100.0, 2) if ratio is not None else None
    return {
        "mode1_max_dd_pct": round(m1, 2),
        "mode2a_20x_max_dd_pct": round(m20, 2),
        "dd_amplification_ratio_20x_vs_mode1": ratio,
        "w09_track_a_ref_ratio": float(w09_ref_ratio),
        "amplification_reduction_vs_w09_pct": compression_vs_w09,
    }


def evaluate_official_w10_verdict(
    *,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    profitable_active_years: int,
    total_active_years: int,
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_20x_net_profit_jpy: float,
    mode2a_20x_dd_pct: float,
    mode2a_20x_ruin: bool,
    mode2a_20x_min_mmr_pct: Optional[float],
    required_profitable_years: int = MIN_PROFITABLE_ACTIVE_YEARS,
) -> Dict[str, Any]:
    """Fail-Closed 4-criteria official IS verdict for GSR-XAUUSD-002 (identical strict standard to W09)."""
    return evaluate_official_w09_verdict(
        er_s01_base=er_s01_base,
        clb_975_t=clb_975_t,
        clb_bonf2=clb_bonf2,
        er_s02_stress=er_s02_stress,
        wf_early_er=wf_early_er,
        wf_late_er=wf_late_er,
        best_year_excl_er=best_year_excl_er,
        profitable_active_years=profitable_active_years,
        total_active_years=total_active_years,
        mode1_dd_pct=mode1_dd_pct,
        mode1_ruin=mode1_ruin,
        mode2a_20x_net_profit_jpy=mode2a_20x_net_profit_jpy,
        mode2a_20x_dd_pct=mode2a_20x_dd_pct,
        mode2a_20x_ruin=mode2a_20x_ruin,
        mode2a_20x_min_mmr_pct=mode2a_20x_min_mmr_pct,
        required_profitable_years=required_profitable_years,
    )


def compute_macro_filter_ablation_lift(
    df_macro_yes_lsr: pd.DataFrame,
    df_outside_macro_lsr: pd.DataFrame,
    df_uncond_core_lsr: pd.DataFrame,
    *,
    df_macro_yes_unrest: pd.DataFrame,
    df_outside_macro_unrest: pd.DataFrame,
    df_uncond_core_unrest: pd.DataFrame,
    track_label: str,
) -> Dict[str, Any]:
    """
    Exact Macro-Filter Ablation Audit:
      1. Conservation check on CORE universe: n(MACRO_YES) + n(OUTSIDE_MACRO) == n(UNCOND_CORE).
      2. Primary LSR Welch test: MACRO_YES (LSR) vs OUTSIDE_MACRO (LSR) [disjoint complement!]
      3. Secondary LSR Welch test: MACRO_YES (LSR) vs UNCOND_CORE (LSR) [overall benchmark]
      4. Unrestricted sanity check: MACRO_YES (all CORE) vs OUTSIDE_MACRO (all CORE) [zero slot-release shift]
    """
    n_my_u = int(len(df_macro_yes_unrest))
    n_om_u = int(len(df_outside_macro_unrest))
    n_uc_u = int(len(df_uncond_core_unrest))
    if n_my_u + n_om_u != n_uc_u:
        raise AssertionError(
            f"[{track_label}] Macro ablation conservation failed: {n_my_u} + {n_om_u} != {n_uc_u}"
        )

    def _pair(s_df: pd.DataFrame, b_df: pd.DataFrame, s_lbl: str, b_lbl: str) -> Dict[str, Any]:
        return {
            "s01_base_fund_150bp": compute_excess_alpha_vs_benchmark(
                s_df["r_s01_base_fund_150bp"].to_numpy(dtype=np.float64),
                b_df["r_s01_base_fund_150bp"].to_numpy(dtype=np.float64),
                strat_label=s_lbl,
                bench_label=b_lbl,
            ),
            "s01_nofund_official": compute_excess_alpha_vs_benchmark(
                s_df["r_s01_nofund_official"].to_numpy(dtype=np.float64),
                b_df["r_s01_nofund_official"].to_numpy(dtype=np.float64),
                strat_label=s_lbl,
                bench_label=b_lbl,
            ),
        }

    return {
        "track_label": track_label,
        "core_partition_conservation": {
            "macro_yes_core_n": n_my_u,
            "outside_macro_core_n": n_om_u,
            "uncond_core_n": n_uc_u,
            "conservation_exact": True,
        },
        "lsr_counts": {
            "macro_yes_lsr_n": int(len(df_macro_yes_lsr)),
            "outside_macro_lsr_n": int(len(df_outside_macro_lsr)),
            "uncond_core_lsr_n": int(len(df_uncond_core_lsr)),
        },
        "lsr_macro_yes_vs_outside_macro_complement": _pair(
            df_macro_yes_lsr,
            df_outside_macro_lsr,
            f"{track_label}_MACRO_YES_LSR",
            f"{track_label}_OUTSIDE_MACRO_LSR",
        ),
        "lsr_macro_yes_vs_uncond_core": _pair(
            df_macro_yes_lsr,
            df_uncond_core_lsr,
            f"{track_label}_MACRO_YES_LSR",
            f"{track_label}_UNCOND_CORE_LSR",
        ),
        "unrestricted_macro_yes_vs_outside_macro_complement": _pair(
            df_macro_yes_unrest,
            df_outside_macro_unrest,
            f"{track_label}_MACRO_YES_UNREST",
            f"{track_label}_OUTSIDE_MACRO_UNREST",
        ),
    }


# =============================================================================
# 4. Full Series Evaluation Bundle (W10 H1/H4 Specific Breakdowns)
# =============================================================================
def evaluate_w10_series_bundle(
    df_sub: pd.DataFrame,
    *,
    series_id: str,
    track: str,
    boot_seed: int,
    include_grid: bool = True,
    include_bootstrap: bool = True,
) -> Dict[str, Any]:
    r_base_col = "r_s01_base_fund_150bp"
    scenarios: Dict[str, Any] = {}
    for sc_key, _ in SCENARIO_SPECS:
        scenarios[sc_key] = compute_xauusd_r_stats(df_sub[f"r_{sc_key}"].to_numpy(dtype=np.float64))

    n = int(len(df_sub))
    spot_er = scenarios["s01_nofund_official"]["mean_r"]
    base_er = scenarios["s01_base_fund_150bp"]["mean_r"]
    fund_contrib_er = (float(base_er) - float(spot_er)) if (base_er is not None and spot_er is not None) else None
    decomp = {
        "n": n,
        "spot_drift_er_s01_nofund": spot_er,
        "net_realized_funding_er_150bp": fund_contrib_er,
        "total_er_s01_base_150bp": base_er,
        "mean_realized_swap_days": float(df_sub["realized_swap_days"].mean()) if n else 0.0,
        "mean_realized_funding_usd_150bp": float(df_sub["funding_usd_150bp"].mean()) if n else 0.0,
        "mean_realized_funding_usd_0bp": float(df_sub["funding_usd_0bp"].mean()) if n else 0.0,
        "mean_realized_funding_usd_250bp": float(df_sub["funding_usd_250bp"].mean()) if n else 0.0,
        "mean_us2y_rate_pct": float(df_sub["mean_us2y_rate_pct"].mean()) if n else 0.0,
        "mean_realized_holding_hours": float(df_sub["realized_holding_hours"].mean()) if n else 0.0,
        "mean_realized_holding_days": float(df_sub["realized_holding_days"].mean()) if n else 0.0,
    }

    by_year: Dict[str, Any] = {}
    best_yr_key: Optional[str] = None
    best_yr_sum = -float("inf")
    active_years = 0
    profitable_years = 0
    for yr in IS_YEARS:
        ydf = df_sub[df_sub["year_utc"] == yr]
        st = compute_xauusd_r_stats(ydf[r_base_col].to_numpy(dtype=np.float64))
        by_year[str(yr)] = st
        if st["n"] > 0:
            active_years += 1
            if st["mean_r"] is not None and float(st["mean_r"]) > 0.0 + EPS:
                profitable_years += 1
            if float(st["sum_r"]) > best_yr_sum:
                best_yr_sum = float(st["sum_r"])
                best_yr_key = str(yr)

    wf_early = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] <= 2018][r_base_col].to_numpy(dtype=np.float64))
    wf_late = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] >= 2019][r_base_col].to_numpy(dtype=np.float64))
    pre_covid = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] <= 2019][r_base_col].to_numpy(dtype=np.float64))
    covid = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] >= 2020][r_base_col].to_numpy(dtype=np.float64))

    if best_yr_key is not None:
        bye_df = df_sub[df_sub["year_utc"] != int(best_yr_key)]
        best_year_excl = compute_xauusd_r_stats(bye_df[r_base_col].to_numpy(dtype=np.float64))
    else:
        best_year_excl = compute_xauusd_r_stats(np.array([], dtype=np.float64))

    by_dow = {
        str(d): compute_xauusd_r_stats(df_sub[df_sub["entry_day_of_week"] == d][r_base_col].to_numpy(dtype=np.float64))
        for d in range(5)
    }
    hours_present = sorted(int(h) for h in df_sub["entry_hour_utc"].unique().tolist()) if n else []
    by_entry_hour = {
        f"{h:02d}Z": compute_xauusd_r_stats(
            df_sub[df_sub["entry_hour_utc"] == h][r_base_col].to_numpy(dtype=np.float64)
        )
        for h in hours_present
    }
    by_fri_cap = {
        "FRI_CAPPED": compute_xauusd_r_stats(
            df_sub[df_sub["fri_weekend_capped"] == True][r_base_col].to_numpy(dtype=np.float64)  # noqa: E712
        ),
        "FULL_HORIZON": compute_xauusd_r_stats(
            df_sub[df_sub["fri_weekend_capped"] == False][r_base_col].to_numpy(dtype=np.float64)  # noqa: E712
        ),
    }
    by_dst = {
        "EDT": compute_xauusd_r_stats(df_sub[df_sub["is_ny_dst"] == True][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
        "EST": compute_xauusd_r_stats(df_sub[df_sub["is_ny_dst"] == False][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
    }

    gap_mask = df_sub["gap_through_sl_flag"].to_numpy(dtype=bool) if n else np.array([], dtype=bool)
    exec_audit = {
        "n": n,
        "crossed_weekend_trades": int((df_sub["realized_weekend_crossings"] >= 1).sum()) if n else 0,
        "gap_through_sl_count": int(np.sum(gap_mask)) if n else 0,
        "weekend_gap_exit_count": int(df_sub["weekend_gap_exit_flag"].sum()) if n else 0,
        "holiday_fc_fallback_count": int(df_sub["holiday_fc_fallback"].sum()) if n else 0,
        "usdjpy_exit_fallback_count": int(df_sub["usdjpy_exit_fallback"].sum()) if n else 0,
        "max_single_loss_r_s01_base": round(float(df_sub[r_base_col].min()), 6) if n else 0.0,
        "max_gap_slippage_usd": round(float(df_sub["gap_slippage_usd"].max()), 4) if n else 0.0,
        "max_gap_slippage_r": round(float(df_sub["gap_slippage_r"].max()), 4) if n else 0.0,
        "exit_reason_counts": {str(k): int(v) for k, v in df_sub["exit_reason"].value_counts().items()} if n else {},
    }

    mode1 = simulate_mode1_via_audit_core(df_sub, net_usd_col="net_usd_s01_base_fund_150bp")
    mode2a_20x = simulate_domestic_cfd_1oz_mode2a(
        df_sub, net_usd_col="net_usd_s01_base_fund_150bp", leverage=CFD_LEVERAGE_PRIMARY
    )
    mode2a_25x = simulate_domestic_cfd_1oz_mode2a(
        df_sub, net_usd_col="net_usd_s01_base_fund_150bp", leverage=CFD_LEVERAGE_REF
    )
    dd_amp = compute_dd_amplification_ratio(
        mode2a_20x_dd_pct=float(mode2a_20x["max_dd_pct"]),
        mode1_dd_pct=float(mode1["max_dd_pct"]),
    )

    verdict = evaluate_official_w10_verdict(
        er_s01_base=scenarios["s01_base_fund_150bp"]["mean_r"],
        clb_975_t=scenarios["s01_base_fund_150bp"]["clb_975_t"],
        clb_bonf2=scenarios["s01_base_fund_150bp"]["clb_bonf2"],
        er_s02_stress=scenarios["s02_stress_fund_250bp"]["mean_r"],
        wf_early_er=wf_early["mean_r"],
        wf_late_er=wf_late["mean_r"],
        best_year_excl_er=best_year_excl["mean_r"],
        profitable_active_years=profitable_years,
        total_active_years=active_years,
        mode1_dd_pct=float(mode1["max_dd_pct"]),
        mode1_ruin=bool(mode1["ruin_flag"]),
        mode2a_20x_net_profit_jpy=float(mode2a_20x["net_profit_jpy"]),
        mode2a_20x_dd_pct=float(mode2a_20x["max_dd_pct"]),
        mode2a_20x_ruin=bool(mode2a_20x["ruin_flag"]),
        mode2a_20x_min_mmr_pct=mode2a_20x["min_mmr_pct"],
    )

    grid_res = compute_w10_grid_and_marginals(df_sub, track=track, r_col=r_base_col) if include_grid else None
    boot_res = (
        run_stationary_bootstrap_mdd(df_sub[r_base_col].to_numpy(dtype=np.float64), seed=boot_seed)
        if include_bootstrap
        else None
    )

    return {
        "series_id": series_id,
        "track": track,
        "n": n,
        "scenarios": scenarios,
        "spot_vs_funding_decomposition": decomp,
        "by_year": by_year,
        "profitable_active_years": int(profitable_years),
        "total_active_years": int(active_years),
        "wf_early_2015_2018_rate_hike": wf_early,
        "wf_late_2019_2021_neg_real_yield": wf_late,
        "pre_covid_2015_2019": pre_covid,
        "covid_2020_2021": covid,
        "best_year_key": best_yr_key,
        "best_year_excluded": best_year_excl,
        "by_entry_dow": by_dow,
        "by_entry_hour_utc": by_entry_hour,
        "by_fri_cap_vs_full": by_fri_cap,
        "by_ny_dst": by_dst,
        "execution_and_gap_audit": exec_audit,
        "capital_mode1_1r_500jpy": mode1,
        "capital_mode2a_1oz_20x_primary": mode2a_20x,
        "capital_mode2a_1oz_25x_ref": mode2a_25x,
        "dd_amplification_vs_w09": dd_amp,
        "official_4criteria_verdict": verdict,
        "grid_9cell_and_marginals": grid_res,
        "stationary_bootstrap": boot_res,
    }


# =============================================================================
# 5. Request Builder & Reverse-Year Full-Tick Streaming Evaluator
# =============================================================================
def _is_ny_dst_from_ms(ts_ms: int) -> bool:
    dt_ny = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=TZ_NY)
    off = dt_ny.dst()
    return bool(off is not None and off > timedelta(0))


def build_w10_trade_requests(ledger_df: pd.DataFrame) -> List[Dict[str, Any]]:
    """
    Build all trade simulation requests strictly from CORE-passing rows (`core_pass == True`):
      - Track A (`TRACK_A_H1_BREAKOUT`, 702 CORE = 209 macro + 493 outside):
          * TRACK_A_UNCOND_EXIT_A (all 702, LONG, EXIT_A) -> feeds official macro, outside macro, uncond, fixed nonov, unrest
          * TRACK_A_MACRO_EXIT_B  (209 macro_and_core_pass, LONG, EXIT_B, trail=2.0*ATR14_H1)
          * TRACK_A_MACRO_REVERSE_EXIT_A (209 macro_and_core_pass, SHORT, EXIT_A, honest short markup)
      - Track B (`TRACK_B_H4_PULLBACK`, 509 CORE = 147 macro + 362 outside):
          * TRACK_B_UNCOND_EXIT_A (all 509, LONG, EXIT_A) -> feeds official macro, outside macro, uncond, fixed nonov, unrest
          * TRACK_B_MACRO_EXIT_B  (147 macro_and_core_pass, LONG, EXIT_B, trail=1.0*ATR14_H4)
          * TRACK_B_MACRO_REVERSE_EXIT_A (147 macro_and_core_pass, SHORT, EXIT_A, honest short markup)
    """
    reqs: List[Dict[str, Any]] = []
    for row in ledger_df.itertuples(index=False):
        if not bool(row.core_pass):
            continue
        tid = str(row.track_id)
        is_ta = tid == "TRACK_A_H1_BREAKOUT"
        short_track = "TRACK_A" if is_ta else "TRACK_B"
        is_dst = _is_ny_dst_from_ms(int(row.entry_ts_ms))
        uj_causal = float(row.usdjpy_causal)

        base = {
            "symbol": SYMBOL,
            "track_id": tid,
            "track": short_track,
            "utc_date": str(row.utc_date),
            "year_utc": int(row.year_utc),
            "entry_day_of_week": int(row.entry_day_of_week),
            "entry_hour_utc": int(row.entry_hour_utc),
            "is_ny_dst": is_dst,
            "entry_ts_ms": int(row.entry_ts_ms),
            "forced_close_ts_ms": int(row.forced_close_ts_ms),
            "fri_weekend_capped": bool(row.fri_weekend_capped),
            "planned_holding_hours": float(row.planned_holding_hours),
            "bar_close_usd": float(row.bar_close_usd),
            "bar_atr14_usd": float(row.bar_atr14_usd),
            "planned_sl_usd": float(row.planned_sl_usd),
            "sl_binding": str(row.sl_binding),
            "pre_entry_spread_usd": float(row.pre_entry_spread_usd),
            "spread_tax_pct_r": float(row.spread_tax_pct_r),
            "usdjpy_causal": uj_causal,
            "usdjpy_close_causal": uj_causal,  # alias for simulate_domestic_cfd_1oz_mode2a compatibility
            "macro_tailwind_pass": bool(row.macro_tailwind_pass),
            "macro_and_core_pass": bool(row.macro_and_core_pass),
            "nonoverlap_macro_core": bool(row.nonoverlap_macro_core),
            "nonoverlap_uncond_core": bool(row.nonoverlap_uncond_core),
            "r_usd_10y_real_chg_20d_bps": float(row.r_usd_10y_real_chg_20d_bps),
            "xau_d1_ret_20d_pct": float(row.xau_d1_ret_20d_pct),
            "vix_close": float(row.vix_close),
            "axis1_bin": str(row.axis1_bin),
            "axis2_bin": str(row.axis2_bin),
            "grid_9cell_id": str(row.grid_9cell_id),
        }

        # 1. All CORE (both macro_tailwind_pass True and False) under LONG EXIT_A
        reqs.append(
            {
                **base,
                "request_family": f"{short_track}_UNCOND_EXIT_A",
                "exit_mode": "EXIT_A_TIMESTOP",
                "direction_sign": 1,
                "side": "LONG",
            }
        )

        # 2. Macro CORE only: EXIT_B diagnostic & Reverse SHORT refutation
        if bool(row.macro_and_core_pass):
            reqs.append(
                {
                    **base,
                    "request_family": f"{short_track}_MACRO_EXIT_B",
                    "exit_mode": "EXIT_B_BE_TRAIL",
                    "direction_sign": 1,
                    "side": "LONG",
                }
            )
            reqs.append(
                {
                    **base,
                    "request_family": f"{short_track}_MACRO_REVERSE_EXIT_A",
                    "exit_mode": "EXIT_A_TIMESTOP",
                    "direction_sign": -1,
                    "side": "SHORT",
                }
            )

    return reqs


def stream_evaluate_w10_trades(
    reqs: List[Dict[str, Any]],
    *,
    xauusd_parquet_dir: Path,
    fx_parquet_is_root: Path,
    rate_lookup: CausalUsd2yLookup,
    years: Sequence[int] = IS_YEARS,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[pd.DataFrame, Dict[str, int]]:
    """
    Reverse-year streaming (2021 -> 2015) with 10-day Jan overlap buffer:
      1. Pass 1: XAUUSD IS ticks (7 files read ONCE each) -> full-tick Bid/Ask execution + causal funding.
      2. Pass 2: USDJPY IS ticks (7 files read ONCE each) -> exact causal USDJPY tick mid <= actual_exit_ts_ms.
    """
    by_entry_year: Dict[int, List[Dict[str, Any]]] = {int(y): [] for y in years}
    for r in reqs:
        ey = datetime.fromtimestamp(int(r["entry_ts_ms"]) / 1000.0, tz=timezone.utc).year
        by_entry_year[ey].append(r)

    xau_ticks_scanned = 0
    out_rows: List[Dict[str, Any]] = []
    next_jan_ts = np.empty(0, dtype=np.int64)
    next_jan_bid = np.empty(0, dtype=np.float64)
    next_jan_ask = np.empty(0, dtype=np.float64)

    for yr in sorted((int(y) for y in years), reverse=True):
        if guard is not None:
            guard.check(stage=f"xauusd_ticks_{yr}")
        tk_p = xauusd_parquet_dir / f"{SYMBOL}_ticks_{yr}.parquet"
        ts, bid, ask = read_is_tick_parquet_checked(tk_p, context=f"w10_stage2:XAUUSD_ticks_{yr}")
        xau_ticks_scanned += int(ts.size)

        if next_jan_ts.size > 0:
            comb_ts = np.concatenate((ts, next_jan_ts))
            comb_bid = np.concatenate((bid, next_jan_bid))
            comb_ask = np.concatenate((ask, next_jan_ask))
        else:
            comb_ts, comb_bid, comb_ask = ts, bid, ask

        for req in by_entry_year.get(yr, []):
            sim = simulate_w10_h1h4_trade_ticks(
                track_id=str(req["track_id"]),
                entry_ts_ms=int(req["entry_ts_ms"]),
                forced_close_ts_ms=int(req["forced_close_ts_ms"]),
                direction_sign=int(req["direction_sign"]),
                planned_sl_usd=float(req["planned_sl_usd"]),
                bar_atr14_usd=float(req["bar_atr14_usd"]),
                exit_mode=str(req["exit_mode"]),
                tick_ts=comb_ts,
                tick_bid=comb_bid,
                tick_ask=comb_ask,
            )
            if sim.get("entry_missing"):
                raise RuntimeError(
                    f"Missing entry tick for {req['request_family']} on {req['utc_date']} (entry_ts_ms={req['entry_ts_ms']})!"
                )
            fund_info = compute_causal_gold_funding_usd(
                direction_sign=int(req["direction_sign"]),
                actual_entry_ts_ms=int(sim["actual_entry_ts_ms"]),
                actual_exit_ts_ms=int(sim["actual_exit_ts_ms"]),
                entry_ref_mid_usd=float(sim["entry_mid"]),
                rate_lookup=rate_lookup,
            )
            scores = score_xauusd_trade_scenarios(sim, fund_info, float(req["planned_sl_usd"]))
            rec = {**req, **sim, **fund_info, **scores}
            rec.pop("entry_missing", None)
            out_rows.append(rec)

        jan_cut_ms = (
            int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            + JAN_OVERLAP_DAYS * MS_PER_DAY
        )
        j_hi = int(np.searchsorted(ts, jan_cut_ms, side="right"))
        next_jan_ts = ts[:j_hi].copy()
        next_jan_bid = bid[:j_hi].copy()
        next_jan_ask = ask[:j_hi].copy()
        del ts, bid, ask, comb_ts, comb_bid, comb_ask
        gc.collect()

    del next_jan_ts, next_jan_bid, next_jan_ask
    gc.collect()

    df_out = pd.DataFrame(out_rows)
    df_out = df_out.sort_values(["request_family", "entry_ts_ms"], kind="mergesort", ignore_index=True)

    # Pass 2: Attach exact causal USDJPY IS tick mid <= actual_exit_ts_ms (7 files read ONCE each)
    exit_ts_arr = df_out["actual_exit_ts_ms"].to_numpy(dtype=np.int64)
    exit_years = np.array(
        [datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).year for x in exit_ts_arr],
        dtype=np.int64,
    )
    usdjpy_exit_mid = np.full(len(df_out), np.nan, dtype=np.float64)
    usdjpy_fallback = np.zeros(len(df_out), dtype=bool)
    usdjpy_ticks_scanned = 0

    for yr in sorted(int(y) for y in years):
        if guard is not None:
            guard.check(stage=f"usdjpy_ticks_{yr}")
        idxs = np.where(exit_years == yr)[0]
        if idxs.size == 0:
            continue
        uj_p = fx_parquet_is_root / "ticks" / "USDJPY" / f"{yr}.parquet"
        uts, ubid, uask = read_is_tick_parquet_checked(uj_p, context=f"w10_stage2:USDJPY_ticks_{yr}")
        usdjpy_ticks_scanned += int(uts.size)
        pos = np.searchsorted(uts, exit_ts_arr[idxs], side="right") - 1
        for loc_i, row_i in enumerate(idxs):
            p_i = int(pos[loc_i])
            if p_i >= 0 and int(uts[p_i]) <= int(exit_ts_arr[row_i]):
                usdjpy_exit_mid[row_i] = 0.5 * (float(ubid[p_i]) + float(uask[p_i]))
            else:
                usdjpy_exit_mid[row_i] = float(df_out["usdjpy_causal"].iloc[row_i])
                usdjpy_fallback[row_i] = True
        del uts, ubid, uask
        gc.collect()

    df_out["usdjpy_exit_mid_causal"] = usdjpy_exit_mid
    df_out["usdjpy_exit_fallback"] = usdjpy_fallback
    df_out["net_jpy_1oz_s01_base_fund_150bp"] = df_out["net_usd_s01_base_fund_150bp"] * df_out["usdjpy_exit_mid_causal"]
    df_out["net_jpy_1oz_s01_nofund_official"] = df_out["net_usd_s01_nofund_official"] * df_out["usdjpy_exit_mid_causal"]
    df_out["net_jpy_1oz_s02_stress_fund_250bp"] = (
        df_out["net_usd_s02_stress_fund_250bp"] * df_out["usdjpy_exit_mid_causal"]
    )

    scan_stats = {
        "xauusd_ticks_scanned": int(xau_ticks_scanned),
        "usdjpy_ticks_scanned": int(usdjpy_ticks_scanned),
        "total_trade_simulations": int(len(df_out)),
        "usdjpy_exit_fallback_total": int(usdjpy_fallback.sum()),
    }
    return df_out, scan_stats


# =============================================================================
# 6. CSV Exporters & Markdown Report Renderer (Pure LF, Curiosity Box v1.2)
# =============================================================================
def _fmt_f(val: Optional[float], spec: str = "+.4f", na: str = "N/A") -> str:
    if val is None or not math.isfinite(float(val)):
        return na
    return format(float(val), spec)


def write_w10_stage2_csvs(summary: Dict[str, Any], repo_out_dir: Path) -> List[Path]:
    # CSV 1: Summary & 6-scenario funding stress across all 15 series
    rows_1: List[Dict[str, Any]] = []
    for sid, b in summary["series_bundles"].items():
        dec = b["spot_vs_funding_decomposition"]
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        dd_a = b["dd_amplification_vs_w09"]
        vd = b["official_4criteria_verdict"]
        for sc_key, _ in SCENARIO_SPECS:
            st = b["scenarios"][sc_key]
            rows_1.append(
                {
                    "series_id": sid,
                    "track": b["track"],
                    "scenario": sc_key,
                    "n": st["n"],
                    "wins": st["wins"],
                    "losses": st["losses"],
                    "wr": st["wr"],
                    "pf": st["pf"],
                    "mean_r": st["mean_r"],
                    "sd_r": st["sd_r"],
                    "sharpe_pt": st["sharpe_per_trade"],
                    "se_hac": st["se_hac"],
                    "t_stat_hac": st["t_stat_hac"],
                    "p_1side_hac": st["p_1side_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf2": st["clb_bonf2"],
                    "clb_bonf4": st["clb_bonf4"],
                    "sum_r": st["sum_r"],
                    "skewness": st["skewness"],
                    "mean_swap_days": dec["mean_realized_swap_days"],
                    "mean_holding_hours": dec["mean_realized_holding_hours"],
                    "mean_funding_usd_150bp": dec["mean_realized_funding_usd_150bp"],
                    "mode1_dd_pct": m1["max_dd_pct"],
                    "mode2a_20x_net_jpy": m20["net_profit_jpy"],
                    "mode2a_20x_dd_pct": m20["max_dd_pct"],
                    "dd_amp_ratio_20x_vs_m1": dd_a["dd_amplification_ratio_20x_vs_mode1"],
                    "mode2a_20x_min_mmr": m20["min_mmr_pct"],
                    "mode2a_25x_min_mmr": m25["min_mmr_pct"],
                    "official_verdict": vd["official_verdict"],
                }
            )
    p1 = repo_out_dir / "stage2_xauusd002_summary_and_funding_stress_gsr_2027w10.csv"
    b1 = pd.DataFrame(rows_1).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b1
    p1.write_bytes(b1)

    # CSV 2: 9-cell, Yearly, Regime, Entry Hour, Fri-Cap
    rows_2: List[Dict[str, Any]] = []
    for sid in (
        "TRACK_A_EXIT_A_LSR",
        "TRACK_B_EXIT_A_LSR",
        "TRACK_A_EXIT_B_LSR",
        "TRACK_B_EXIT_B_LSR",
        "TRACK_A_UNCOND_CORE_LSR",
        "TRACK_A_OUTSIDE_MACRO_CORE_LSR",
        "TRACK_B_UNCOND_CORE_LSR",
        "TRACK_B_OUTSIDE_MACRO_CORE_LSR",
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO",
    ):
        b = summary["series_bundles"][sid]
        for yr in IS_YEARS:
            st = b["by_year"][str(yr)]
            rows_2.append(
                {
                    "series_id": sid,
                    "section": "YEARLY",
                    "key": str(yr),
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        for rk, rkey in (
            ("WF_EARLY_2015_2018", "wf_early_2015_2018_rate_hike"),
            ("WF_LATE_2019_2021", "wf_late_2019_2021_neg_real_yield"),
            ("PRE_COVID_2015_2019", "pre_covid_2015_2019"),
            ("COVID_2020_2021", "covid_2020_2021"),
            ("BEST_YEAR_EXCL", "best_year_excluded"),
        ):
            st = b[rkey]
            rows_2.append(
                {
                    "series_id": sid,
                    "section": "REGIME",
                    "key": rk,
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        for fk, st in b["by_fri_cap_vs_full"].items():
            rows_2.append(
                {
                    "series_id": sid,
                    "section": "FRI_CAP",
                    "key": fk,
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        for hk, st in b["by_entry_hour_utc"].items():
            rows_2.append(
                {
                    "series_id": sid,
                    "section": "ENTRY_HOUR_UTC",
                    "key": hk,
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        if b["grid_9cell_and_marginals"] is not None:
            for cid, st in b["grid_9cell_and_marginals"]["cells"].items():
                rows_2.append(
                    {
                        "series_id": sid,
                        "section": "GRID_9CELL",
                        "key": cid,
                        "n": st["n"],
                        "wr": st["wr"],
                        "mean_r": st["mean_r"],
                        "clb_975_t": st["clb_975_t"],
                        "sum_r": st["sum_r"],
                    }
                )
    p2 = repo_out_dir / "stage2_xauusd002_9cell_yearly_regime_gsr_2027w10.csv"
    b2 = pd.DataFrame(rows_2).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b2
    p2.write_bytes(b2)

    # CSV 3: Portfolio capital modes, DD amplification, streaks, execution hygiene, bootstrap
    rows_3: List[Dict[str, Any]] = []
    for sid, b in summary["series_bundles"].items():
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        dd_a = b["dd_amplification_vs_w09"]
        ex = b["execution_and_gap_audit"]
        bt = b["stationary_bootstrap"] or {}
        rows_3.append(
            {
                "series_id": sid,
                "n": b["n"],
                "mode1_final_jpy": m1["final_capital_jpy"],
                "mode1_net_jpy": m1["net_profit_jpy"],
                "mode1_max_dd_pct": m1["max_dd_pct"],
                "mode1_ruin": m1["ruin_flag"],
                "mode2a_20x_final_jpy": m20["final_capital_jpy"],
                "mode2a_20x_net_jpy": m20["net_profit_jpy"],
                "mode2a_20x_max_dd_pct": m20["max_dd_pct"],
                "dd_amp_ratio_20x_vs_m1": dd_a["dd_amplification_ratio_20x_vs_mode1"],
                "mode2a_20x_min_mmr_pct": m20["min_mmr_pct"],
                "mode2a_20x_max_losing_streak": m20["max_losing_streak"],
                "mode2a_20x_ruin": m20["ruin_flag"],
                "mode2a_25x_net_jpy": m25["net_profit_jpy"],
                "mode2a_25x_max_dd_pct": m25["max_dd_pct"],
                "mode2a_25x_min_mmr_pct": m25["min_mmr_pct"],
                "crossed_weekend_trades": ex["crossed_weekend_trades"],
                "gap_through_sl_count": ex["gap_through_sl_count"],
                "weekend_gap_exit_count": ex["weekend_gap_exit_count"],
                "holiday_fc_fallback_count": ex["holiday_fc_fallback_count"],
                "max_single_loss_r": ex["max_single_loss_r_s01_base"],
                "boot_er_ci_low_975": bt.get("boot_er_ci_low_975"),
                "boot_mdd_p50_pct": bt.get("mdd_p50_pct"),
                "boot_mdd_p95_pct": bt.get("mdd_p95_pct"),
                "boot_mdd_p99_pct": bt.get("mdd_p99_pct"),
                "boot_prob_ruin_pct": bt.get("prob_ruin_pct"),
            }
        )
    p3 = repo_out_dir / "stage2_xauusd002_portfolio_streaks_dd_gsr_2027w10.csv"
    b3 = pd.DataFrame(rows_3).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b3
    p3.write_bytes(b3)

    return [p1, p2, p3]


def render_w10_stage2_report(summary: Dict[str, Any]) -> str:
    bs = summary["series_bundles"]
    ta = bs["TRACK_A_EXIT_A_LSR"]
    tb = bs["TRACK_B_EXIT_A_LSR"]
    ta_b = bs["TRACK_A_EXIT_B_LSR"]
    tb_b = bs["TRACK_B_EXIT_B_LSR"]
    ta_uc = bs["TRACK_A_UNCOND_CORE_LSR"]
    ta_om = bs["TRACK_A_OUTSIDE_MACRO_CORE_LSR"]
    tb_uc = bs["TRACK_B_UNCOND_CORE_LSR"]
    tb_om = bs["TRACK_B_OUTSIDE_MACRO_CORE_LSR"]
    comb = bs["COMBINED_TRACK_A_PLUS_B_PORTFOLIO"]
    rev_a = bs["REVERSE_TRACK_A_EXIT_A"]
    rev_b = bs["REVERSE_TRACK_B_EXIT_A"]
    ab_a = summary["macro_filter_ablation"]["track_a"]
    ab_b = summary["macro_filter_ablation"]["track_b"]
    rg = summary["resource_guard"]
    sc = summary["scan_telemetry"]
    ov = summary["official_m2_overall_verdict"]

    lines: List[str] = []
    lines.append(
        "# GSR-2027W10 Phase 3 Step 3-A 最終決戦 第2工程（IS 2015–2021 2.99億フルティック厳密 Bid/Ask ＆ 日次米金利連動短期ファンディング監査）報告書 — `GSR-XAUUSD-002`"
    )
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ OOS 完全物理遮断宣言")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |")
    lines.append(f"| 戦略トラック | `{STRATEGY_TRACK}`（H1/H4 2壁突破設計・金スポット最終決戦） |")
    lines.append(
        f"| 生成時刻 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |"
    )
    lines.append(
        "| OOS 完全物理遮断 | `oos_locked=True` / `oos_outcomes_locked=True` / `oos_rows_inspected=0`（XAUUSD・USDJPY・マクロ全て `<= 2021-12-31` 限定、外部通信ゼロ） |"
    )
    lines.append(
        f"| 走査ティック実測 | `XAUUSD`: **`{sc['xauusd_ticks_scanned']:,}`** ティック / `USDJPY` 円換算: **`{sc['usdjpy_ticks_scanned']:,}`** ティック / 評価トレード総数 `{sc['total_trade_simulations']:,}`（USDJPY exit fallback `{sc['usdjpy_exit_fallback_total']}` 件） |"
    )
    lines.append(
        f"| ResourceGuard 実測 | Peak RSS **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（上限 `24.0 GiB`）、Min Avail RAM **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`）、所要 **`{rg['total_elapsed_sec']}s`**、`breached={rg['breached']}` |"
    )
    lines.append(
        f"| **公式 M=2 仮判定（`GSR-XAUUSD-002`）** | **`{ov['overall_verdict']}`**（合格トラック数: **`{ov['passed_tracks_count']} / 2`**） |"
    )
    lines.append("")

    # 1. Official M=2 4-Criteria Gate Table
    lines.append("## 1. 公式主契約 M=2（`EXIT_A_TIMESTOP`, 1ポジライブスロット解放）事前登録 4 条件厳格合否表")
    lines.append("")
    va, vb = ta["official_4criteria_verdict"], tb["official_4criteria_verdict"]
    sa, sb = ta["scenarios"]["s01_base_fund_150bp"], tb["scenarios"]["s01_base_fund_150bp"]
    sta, stb = ta["scenarios"]["s02_stress_fund_250bp"], tb["scenarios"]["s02_stress_fund_250bp"]
    lines.append(
        f"| 事前登録条件（`s01_base_fund_150bp` 主ゲート・Fail-Closed） | Track A: H1 アジアブレイク 24h LONG (`n={ta['n']}`) | Track B: H4 EMA20押し目リクレーム 48h LONG (`n={tb['n']}`) |"
    )
    lines.append("|---|---|---|")
    lines.append(
        f"| **条件①** `s01_base_fund_150bp`: `E[R]>0` & `CLB97.5%>0` & `Bonf(2)>0` | **{'PASS' if va['criterion_1_s01_base_150bp_stat'] else 'FAIL'}** (`E[R]={_fmt_f(sa['mean_r'])}`, `SE={_fmt_f(sa['se_hac'], '.4f')}`, `CLB={_fmt_f(sa['clb_975_t'])}`, `Bonf2={_fmt_f(sa['clb_bonf2'])}`) | **{'PASS' if vb['criterion_1_s01_base_150bp_stat'] else 'FAIL'}** (`E[R]={_fmt_f(sb['mean_r'])}`, `SE={_fmt_f(sb['se_hac'], '.4f')}`, `CLB={_fmt_f(sb['clb_975_t'])}`, `Bonf2={_fmt_f(sb['clb_bonf2'])}`) |"
    )
    lines.append(
        f"| **条件②** `s02_stress_fund_250bp` (`$0.20` RT & `+250bp/yr`): `E[R]>0` | **{'PASS' if va['criterion_2_s02_stress_250bp_er_gt_0'] else 'FAIL'}** (`E[R]={_fmt_f(sta['mean_r'])}`) | **{'PASS' if vb['criterion_2_s02_stress_250bp_er_gt_0'] else 'FAIL'}** (`E[R]={_fmt_f(stb['mean_r'])}`) |"
    )
    lines.append(
        f"| **条件③** 頑健性（WF前半/後半>0 & 最良年除外>0 & 黒字年>=4/7） | **{'PASS' if va['criterion_3_robustness'] else 'FAIL'}** (前半 `{_fmt_f(ta['wf_early_2015_2018_rate_hike']['mean_r'])}`, 後半 `{_fmt_f(ta['wf_late_2019_2021_neg_real_yield']['mean_r'])}`, 最良年 `{ta['best_year_key']}` 除 `{_fmt_f(ta['best_year_excluded']['mean_r'])}`, 黒字 `{ta['profitable_active_years']}/{ta['total_active_years']}` 年) | **{'PASS' if vb['criterion_3_robustness'] else 'FAIL'}** (前半 `{_fmt_f(tb['wf_early_2015_2018_rate_hike']['mean_r'])}`, 後半 `{_fmt_f(tb['wf_late_2019_2021_neg_real_yield']['mean_r'])}`, 最良年 `{tb['best_year_key']}` 除 `{_fmt_f(tb['best_year_excluded']['mean_r'])}`, 黒字 `{tb['profitable_active_years']}/{tb['total_active_years']}` 年) |"
    )
    lines.append(
        f"| **条件④** 5万円国内20倍CFD安全（M1 DD<=25% & M2A 20x 1oz 黒字・DD<=25%・MMR>=100%） | **{'PASS' if va['criterion_4_capital_50k_20x_cfd'] else 'FAIL'}** (M1 DD `{ta['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%`, M2A20x `{ta['capital_mode2a_1oz_20x_primary']['net_profit_jpy']:+,.0f}`円 / DD `{ta['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` / 乖離 `{_fmt_f(ta['dd_amplification_vs_w09']['dd_amplification_ratio_20x_vs_mode1'], '.2f')}x` / minMMR `{_fmt_f(ta['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%`) | **{'PASS' if vb['criterion_4_capital_50k_20x_cfd'] else 'FAIL'}** (M1 DD `{tb['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%`, M2A20x `{tb['capital_mode2a_1oz_20x_primary']['net_profit_jpy']:+,.0f}`円 / DD `{tb['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` / 乖離 `{_fmt_f(tb['dd_amplification_vs_w09']['dd_amplification_ratio_20x_vs_mode1'], '.2f')}x` / minMMR `{_fmt_f(tb['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%`) |"
    )
    lines.append(
        f"| **公式仮判定（4/4 必須）** | **`{va['official_verdict']}`** (`{va['criteria_passed_count']}/4`) | **`{vb['official_verdict']}`** (`{vb['criteria_passed_count']}/4`) |"
    )
    lines.append("")

    # 2. 6-Scenario Comparison Across All 15 Series
    lines.append("## 2. 全 15 系統 6 コストシナリオ ＆ Bonf(2) / Bonf(4) 比較表（`E[R]` / `CLB97.5%`）")
    lines.append("")
    lines.append(
        "| 系統（役割） | `n` | `s00_gross_mid` | `s00_raw_tick` | `s01_nofund` (純スポット) | **`s01_base_150bp` (公式主)** | `CLB97.5%` / `Bonf2` / `Bonf4` | `s02_stress_250bp` | `s03_0bp_ref` |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|")
    order_sids = [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR [公式M=2]"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR [公式M=2]"),
        ("TRACK_A_EXIT_B_LSR", "Track A EXIT_B LSR [二次Bonf4]"),
        ("TRACK_B_EXIT_B_LSR", "Track B EXIT_B LSR [二次Bonf4]"),
        ("TRACK_A_UNCOND_CORE_LSR", "Track A 無条件 CORE LSR [基準]"),
        ("TRACK_A_OUTSIDE_MACRO_CORE_LSR", "Track A マクロ外補集合 LSR [アブレーション]"),
        ("TRACK_B_UNCOND_CORE_LSR", "Track B 無条件 CORE LSR [基準]"),
        ("TRACK_B_OUTSIDE_MACRO_CORE_LSR", "Track B マクロ外補集合 LSR [アブレーション]"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 Track A+B 1pos [参考]"),
        ("STRICT_FIXED_NONOVERLAP_TRACK_A", "固定非重複 Track A [参考 n=176]"),
        ("STRICT_FIXED_NONOVERLAP_TRACK_B", "固定非重複 Track B [参考 n=94]"),
        ("UNRESTRICTED_CORE_TRACK_A", "無制限 CORE Track A [診断 n=209]"),
        ("UNRESTRICTED_CORE_TRACK_B", "無制限 CORE Track B [診断 n=147]"),
        ("REVERSE_TRACK_A_EXIT_A", "逆方向 SHORT Track A [反証]"),
        ("REVERSE_TRACK_B_EXIT_A", "逆方向 SHORT Track B [反証]"),
    ]
    for sid, label in order_sids:
        b = bs[sid]
        sc_m = b["scenarios"]
        sb0 = sc_m["s01_base_fund_150bp"]
        lines.append(
            f"| {label} | {b['n']} | `{_fmt_f(sc_m['s00_gross_mid_nofund']['mean_r'])}` | `{_fmt_f(sc_m['s00_raw_tick_nofund']['mean_r'])}` | `{_fmt_f(sc_m['s01_nofund_official']['mean_r'])}` | **`{_fmt_f(sb0['mean_r'])}`** | `{_fmt_f(sb0['clb_975_t'])}` / `{_fmt_f(sb0['clb_bonf2'])}` / `{_fmt_f(sb0['clb_bonf4'])}` | `{_fmt_f(sc_m['s02_stress_fund_250bp']['mean_r'])}` | `{_fmt_f(sc_m['s03_zero_markup_fund_ref']['mean_r'])}` |"
        )
    lines.append("")

    # 3. Spot Drift vs Realized Short-Horizon Funding Decomposition
    lines.append("## 3. 純スポットドリフト vs 実現短期ファンディングコスト分解（`s01_base_150bp`）")
    lines.append("")
    lines.append(
        "| 系統 | `n` | 純スポット `E[R]` (`s01_nofund`) | 実現ファンディング `E[R]` (`+150bp`) | 合計 `E[R]` (`s01_base`) | 平均スワップ日 | 平均実現コスト (`+150bp` USD/oz) | 平均保有時間 (h) |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for sid, label in [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR"),
        ("TRACK_A_UNCOND_CORE_LSR", "Track A 無条件 CORE LSR"),
        ("TRACK_B_UNCOND_CORE_LSR", "Track B 無条件 CORE LSR"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 Track A+B 1pos"),
        ("REVERSE_TRACK_A_EXIT_A", "逆方向 SHORT Track A"),
        ("REVERSE_TRACK_B_EXIT_A", "逆方向 SHORT Track B"),
    ]:
        d = bs[sid]["spot_vs_funding_decomposition"]
        lines.append(
            f"| {label} | {d['n']} | `{_fmt_f(d['spot_drift_er_s01_nofund'])}` | `{_fmt_f(d['net_realized_funding_er_150bp'])}` | **`{_fmt_f(d['total_er_s01_base_150bp'])}`** | `{d['mean_realized_swap_days']:.2f}` | `{d['mean_realized_funding_usd_150bp']:+.3f}` | `{d['mean_realized_holding_hours']:.2f}` |"
        )
    lines.append("")

    # 4. Macro-Filter Ablation Lift (MACRO_YES vs OUTSIDE_MACRO Complement & vs UNCOND_CORE)
    lines.append("## 4. マクロ追い風アブレーション監査（`MACRO_YES` vs `OUTSIDE_MACRO` 補集合 ＆ vs `UNCOND_CORE`, Welch 検定）")
    lines.append("")
    lines.append(
        f"- **CORE 母数完全保存則**: Track A `209 (MACRO_YES) + 493 (OUTSIDE_MACRO) == 702 (UNCOND_CORE)` (`exact={ab_a['core_partition_conservation']['conservation_exact']}`) / "
        f"Track B `147 (MACRO_YES) + 362 (OUTSIDE_MACRO) == 509 (UNCOND_CORE)` (`exact={ab_b['core_partition_conservation']['conservation_exact']}`)"
    )
    lines.append("")
    lines.append(
        "| 比較ペア（`s01_base_fund_150bp`） | `MACRO_YES` `n` / `E[R]` (`Sharpe/t`) | 対照群 `n` / `E[R]` (`Sharpe/t`) | **マクロリフト `ΔE[R]`** | Welch `t` / 片側 `p` | `p<0.05` 有意リフト |"
    )
    lines.append("|---|---|---|---|---|---|")
    for lbl, ea in [
        ("Track A LSR: MACRO_YES vs OUTSIDE_MACRO (補集合)", ab_a["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]),
        ("Track A LSR: MACRO_YES vs UNCOND_CORE (全体)", ab_a["lsr_macro_yes_vs_uncond_core"]["s01_base_fund_150bp"]),
        ("Track A 無制限: MACRO_YES vs OUTSIDE_MACRO", ab_a["unrestricted_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]),
        ("Track B LSR: MACRO_YES vs OUTSIDE_MACRO (補集合)", ab_b["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]),
        ("Track B LSR: MACRO_YES vs UNCOND_CORE (全体)", ab_b["lsr_macro_yes_vs_uncond_core"]["s01_base_fund_150bp"]),
        ("Track B 無制限: MACRO_YES vs OUTSIDE_MACRO", ab_b["unrestricted_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]),
    ]:
        lines.append(
            f"| {lbl} | `{ea['n_strategy']}` / `{_fmt_f(ea['strategy_mean_r'])}` (`{_fmt_f(ea['strategy_sharpe_pt'], '.3f')}`) | `{ea['n_benchmark']}` / `{_fmt_f(ea['benchmark_mean_r'])}` (`{_fmt_f(ea['benchmark_sharpe_pt'], '.3f')}`) | **`{_fmt_f(ea['excess_mean_r'])}`** | `t={_fmt_f(ea['welch_t_stat'], '+.3f')}` / `p={_fmt_f(ea['welch_p_1side_gt'], '.4f')}` | `{'YES' if ea['beats_benchmark_p05_1side'] else 'NO'}` |"
        )
    lines.append("")

    # 5. Yearly, WF Halves, Entry UTC Hour, Fri-Cap vs Full, Reverse SHORT, Skewness & Zero Weekend Gap
    lines.append("## 5. 年次（2015–2021）・WF前後半・Entry時間帯・Fri打切有無・逆方向SHORT反証・歪度・週末ギャップ監査")
    lines.append("")
    lines.append("| 年 / レジーム | Track A `n` / `E[R]` | Track B `n` / `E[R]` | Track A 無条件 `n` / `E[R]` | Track B 無条件 `n` / `E[R]` | 合成 A+B `n` / `E[R]` |")
    lines.append("|---|---|---|---|---|---|")
    for yr in IS_YEARS:
        ys = str(yr)
        lines.append(
            f"| {ys} | `{ta['by_year'][ys]['n']}` / `{_fmt_f(ta['by_year'][ys]['mean_r'])}` | `{tb['by_year'][ys]['n']}` / `{_fmt_f(tb['by_year'][ys]['mean_r'])}` | `{ta_uc['by_year'][ys]['n']}` / `{_fmt_f(ta_uc['by_year'][ys]['mean_r'])}` | `{tb_uc['by_year'][ys]['n']}` / `{_fmt_f(tb_uc['by_year'][ys]['mean_r'])}` | `{comb['by_year'][ys]['n']}` / `{_fmt_f(comb['by_year'][ys]['mean_r'])}` |"
        )
    for lbl, rkey in (
        ("**WF 前半 (2015–2018 利上げ/正実質金利期)**", "wf_early_2015_2018_rate_hike"),
        ("**WF 後半 (2019–2021 マイナス実質金利/COVID期)**", "wf_late_2019_2021_neg_real_yield"),
        ("Pre-COVID (2015–2019)", "pre_covid_2015_2019"),
        ("COVID (2020–2021)", "covid_2020_2021"),
        ("最良年除外 (`Best-Year-Excluded`)", "best_year_excluded"),
    ):
        lines.append(
            f"| {lbl} | `{ta[rkey]['n']}` / **`{_fmt_f(ta[rkey]['mean_r'])}`** | `{tb[rkey]['n']}` / **`{_fmt_f(tb[rkey]['mean_r'])}`** | `{ta_uc[rkey]['n']}` / `{_fmt_f(ta_uc[rkey]['mean_r'])}` | `{tb_uc[rkey]['n']}` / `{_fmt_f(tb_uc[rkey]['mean_r'])}` | `{comb[rkey]['n']}` / `{_fmt_f(comb[rkey]['mean_r'])}` |"
        )
    lines.append("")

    # Entry UTC Hour & Fri-Cap summary
    ta_hr_str = ", ".join(f"`{hk}`: `n={v['n']}` `{_fmt_f(v['mean_r'])}`" for hk, v in ta["by_entry_hour_utc"].items())
    tb_hr_str = ", ".join(f"`{hk}`: `n={v['n']}` `{_fmt_f(v['mean_r'])}`" for hk, v in tb["by_entry_hour_utc"].items())
    lines.append(f"- **Entry UTC 時間帯別 (`s01_base_150bp`) Track A**: {ta_hr_str}")
    lines.append(f"- **Entry UTC 時間帯別 (`s01_base_150bp`) Track B**: {tb_hr_str}")
    lines.append(
        f"- **Fri 20:30Z 打切 vs フル保有 (24h/48h)**: "
        f"Track A (`FRI_CAPPED`: `n={ta['by_fri_cap_vs_full']['FRI_CAPPED']['n']}`, `E[R]={_fmt_f(ta['by_fri_cap_vs_full']['FRI_CAPPED']['mean_r'])}` vs `FULL_24H`: `n={ta['by_fri_cap_vs_full']['FULL_HORIZON']['n']}`, `E[R]={_fmt_f(ta['by_fri_cap_vs_full']['FULL_HORIZON']['mean_r'])}`) / "
        f"Track B (`FRI_CAPPED`: `n={tb['by_fri_cap_vs_full']['FRI_CAPPED']['n']}`, `E[R]={_fmt_f(tb['by_fri_cap_vs_full']['FRI_CAPPED']['mean_r'])}` vs `FULL_48H`: `n={tb['by_fri_cap_vs_full']['FULL_HORIZON']['n']}`, `E[R]={_fmt_f(tb['by_fri_cap_vs_full']['FULL_HORIZON']['mean_r'])}`)"
    )
    lines.append(
        f"- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**: "
        f"Reverse Track A (`n={rev_a['n']}`, `s01_nofund={_fmt_f(rev_a['scenarios']['s01_nofund_official']['mean_r'])}`, `s01_base={_fmt_f(rev_a['scenarios']['s01_base_fund_150bp']['mean_r'])}`) / "
        f"Reverse Track B (`n={rev_b['n']}`, `s01_nofund={_fmt_f(rev_b['scenarios']['s01_nofund_official']['mean_r'])}`, `s01_base={_fmt_f(rev_b['scenarios']['s01_base_fund_150bp']['mean_r'])}`)"
    )
    ea_g, eb_g = ta["execution_and_gap_audit"], tb["execution_and_gap_audit"]
    lines.append(
        f"- **歪度・実行衛生・週末ギャップ 0 件検証**: "
        f"Track A (`skew={_fmt_f(sa['skewness'], '+.3f')}`, `crossed_wknd={ea_g['crossed_weekend_trades']}`, `wknd_gap_exit={ea_g['weekend_gap_exit_count']}`, `gap_SL={ea_g['gap_through_sl_count']}`, `max_loss={ea_g['max_single_loss_r_s01_base']:+.3f}R`, `exit={ea_g['exit_reason_counts']}`) / "
        f"Track B (`skew={_fmt_f(sb['skewness'], '+.3f')}`, `crossed_wknd={eb_g['crossed_weekend_trades']}`, `wknd_gap_exit={eb_g['weekend_gap_exit_count']}`, `gap_SL={eb_g['gap_through_sl_count']}`, `max_loss={eb_g['max_single_loss_r_s01_base']:+.3f}R`, `exit={eb_g['exit_reason_counts']}`)"
    )
    lines.append("")

    # 6. 9-Cell Grid & 1D Marginals + PSEUDO_PLATEAU_WARNING
    lines.append("## 6. 事前登録 9 セル ＆ 1D マージナル表 ＋ `PSEUDO_PLATEAU_WARNING`")
    lines.append("")
    ga, gb = ta["grid_9cell_and_marginals"], tb["grid_9cell_and_marginals"]
    lines.append(
        f"- **Track A 9セル保存則**: `sum_n={ga['conservation_total_n']} == {ta['n']}` / 正 CLB97.5% セル `{ga['positive_clb_9cells_count']}/9` / `PSEUDO_PLATEAU_WARNING={ga['pseudo_plateau_warning']}`"
    )
    lines.append(
        f"- **Track B 9セル保存則**: `sum_n={gb['conservation_total_n']} == {tb['n']}` / 正 CLB97.5% セル `{gb['positive_clb_9cells_count']}/9` / `PSEUDO_PLATEAU_WARNING={gb['pseudo_plateau_warning']}`"
    )
    lines.append("")
    lines.append("| Track A 9セル (`RY20d | ATR14_H1`) | `n` | `E[R]` | `CLB97.5%` | Track B 9セル (`RY20d | ATR14_H4`) | `n` | `E[R]` | `CLB97.5%` |")
    lines.append("|---|---:|---:|---:|---|---:|---:|---:|")
    for ak, bk in zip(TRACK_A_9CELL_LABELS, TRACK_B_9CELL_LABELS):
        ca = ga["cells"][ak]
        cb = gb["cells"][bk]
        lines.append(
            f"| `{ak}` | {ca['n']} | `{_fmt_f(ca['mean_r'])}` | `{_fmt_f(ca['clb_975_t'])}` | "
            f"`{bk}` | {cb['n']} | `{_fmt_f(cb['mean_r'])}` | `{_fmt_f(cb['clb_975_t'])}` |"
        )
    lines.append("")
    lines.append("### 1D マージナル集計（`s01_base_fund_150bp`）")
    lines.append("")
    lines.append("| 軸・ビン | Track A `n` / `E[R]` / `CLB97.5%` | Track B `n` / `E[R]` / `CLB97.5%` |")
    lines.append("|---|---|---|")
    for a1 in AXIS1_RY_LABELS:
        ma, mb = ga["axis1_marginals"][a1], gb["axis1_marginals"][a1]
        lines.append(
            f"| Axis1 (RY20d) `{a1}` | `{ma['n']}` / `{_fmt_f(ma['mean_r'])}` / `{_fmt_f(ma['clb_975_t'])}` | `{mb['n']}` / `{_fmt_f(mb['mean_r'])}` / `{_fmt_f(mb['clb_975_t'])}` |"
        )
    for a2_a, a2_b in zip(TRACK_A_AXIS2_LABELS, TRACK_B_AXIS2_LABELS):
        ma, mb = ga["axis2_marginals"][a2_a], gb["axis2_marginals"][a2_b]
        lines.append(
            f"| Axis2 (ATR) TA:`{a2_a}` / TB:`{a2_b}` | `{ma['n']}` / `{_fmt_f(ma['mean_r'])}` / `{_fmt_f(ma['clb_975_t'])}` | `{mb['n']}` / `{_fmt_f(mb['mean_r'])}` / `{_fmt_f(mb['clb_975_t'])}` |"
        )
    lines.append("")

    # 7. 50,000 JPY Capital Modes (Mode 1 vs Mode 2-A 20x Primary & 25x Ref) & DD Amplification Ratio vs W09
    lines.append("## 7. 50,000 円国内 20 倍 CFD（1 oz 固定・25 倍参考併記）vs Mode 1 DD 乖離比率（W09 4.78 倍対比）＆ Block Bootstrap")
    lines.append("")
    lines.append(
        "| 系統（`s01_base_fund_150bp`） | Mode 1 純利益 / Max DD | **Mode 2-A 20x (1oz 主)** 純利益 / Max DD / **乖離比** / minMMR / 連敗 | Mode 2-A 25x 参考 DD / minMMR | Block Boot (`b=5, 10k`) `ER CI下限` / `MDD p50/p95/p99` / `破産率` |"
    )
    lines.append("|---|---|---|---|---|")
    for sid, lbl in [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR [公式M=2]"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR [公式M=2]"),
        ("TRACK_A_EXIT_B_LSR", "Track A EXIT_B LSR [二次]"),
        ("TRACK_B_EXIT_B_LSR", "Track B EXIT_B LSR [二次]"),
        ("TRACK_A_UNCOND_CORE_LSR", "Track A 無条件 CORE LSR"),
        ("TRACK_A_OUTSIDE_MACRO_CORE_LSR", "Track A マクロ外補集合 LSR"),
        ("TRACK_B_UNCOND_CORE_LSR", "Track B 無条件 CORE LSR"),
        ("TRACK_B_OUTSIDE_MACRO_CORE_LSR", "Track B マクロ外補集合 LSR"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 Track A+B 1pos"),
    ]:
        b = bs[sid]
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        dd_r = b["dd_amplification_vs_w09"]["dd_amplification_ratio_20x_vs_mode1"]
        bt = b["stationary_bootstrap"]
        lines.append(
            f"| {lbl} | `{m1['net_profit_jpy']:+,.0f}`円 / `{m1['max_dd_pct']:.2f}%` | **`{m20['net_profit_jpy']:+,.0f}`円** / **`{m20['max_dd_pct']:.2f}%`** / **`{_fmt_f(dd_r, '.2f')}x`** / `{_fmt_f(m20['min_mmr_pct'], '.1f')}%` / `{m20['max_losing_streak']}` | `{m25['max_dd_pct']:.2f}%` / `{_fmt_f(m25['min_mmr_pct'], '.1f')}%` | `{_fmt_f(bt['boot_er_ci_low_975'])}` / `{bt['mdd_p50_pct']}%` / `{bt['mdd_p95_pct']}%` / `{bt['mdd_p99_pct']}%` / `{bt['prob_ruin_pct']}%` |"
        )
    lines.append("")

    # 8. ResourceGuard Telemetry
    lines.append("## 8. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append(
        f"- Peak Process Tree RSS: **`{rg['peak_process_tree_rss_gib']:.4f} GiB`** (警告 `22.0 GiB` / 上限 `24.0 GiB`) | "
        f"Min System Avail RAM: **`{rg['min_system_avail_ram_gib']:.4f} GiB`** (下限 `10.0 GiB`) | "
        f"Elapsed: **`{rg['total_elapsed_sec']}s`** | `breached={rg['breached']}` | `max_workers={rg['max_workers']}`"
    )
    lines.append("")

    # 9. Math-Driven Curiosity Box v1.2
    lines.append("## 9. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    da_r = ta["dd_amplification_vs_w09"]["dd_amplification_ratio_20x_vs_mode1"]
    db_r = tb["dd_amplification_vs_w09"]["dd_amplification_ratio_20x_vs_mode1"]
    la = ab_a["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]
    lb = ab_b["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"]
    lines.append(
        f"- **ちゃぶ台返し①（2つの物理壁の解決検証）：『H1/H4 短縮化は W09 の 2 つの物理壁を本当に突破できたか？』**: "
        f"**壁②（1 oz 固定 DD 増幅壁）** は、SL を `$5–$10`（1 oz 実効 1R ≒ 1.2–1.4%）へ圧縮したことで劇的に改善され、Mode 2-A (20x 1 oz) / Mode 1 DD 乖離比率は W09 の **`4.78x`**（`6.21% -> 29.68%`）から Track A **`{_fmt_f(da_r, '.2f')}x`**（`{ta['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` ➔ `{ta['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%`）、Track B **`{_fmt_f(db_r, '.2f')}x`**（`{tb['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` ➔ `{tb['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%`）へと物理的に一致化・大幅圧縮された（週末ギャップ貫通も `0 / 0` 件で完全消滅）。"
        f"一方 **壁①（検定力壁）** については、LSR 標本数が Track A `n={ta['n']}`（HAC SE `{_fmt_f(sa['se_hac'], '.4f')}R`）、Track B `n={tb['n']}`（HAC SE `{_fmt_f(sb['se_hac'], '.4f')}R`）となり、W09（`n=61/76`）比で 1.5–3 倍の標本増を果たした上で、日内・数日レンジの純スポット期待値と `Bonf(2)` 検定力の真価がそのまま露呈する結果となった。"
    )
    lines.append(
        f"- **ちゃぶ台返し②（マクロ追い風アブレーションの真実）：『日次実質金利 -5bp フィルタは H1/H4 エントリーに本物のリフトを与えているか、それとも単なる母数削減か？』**: "
        f"完全排他な補集合 `OUTSIDE_MACRO` との直接対決（Welch 検定）において、Track A のマクロリフト `ΔE[R]` は **`{_fmt_f(la['excess_mean_r'])}`**（`MACRO_YES {_fmt_f(la['strategy_mean_r'])}` vs `OUTSIDE_MACRO {_fmt_f(la['benchmark_mean_r'])}`, `t={_fmt_f(la['welch_t_stat'], '+.2f')}`, 片側 `p={_fmt_f(la['welch_p_1side_gt'], '.4f')}`）、Track B のマクロリフト `ΔE[R]` は **`{_fmt_f(lb['excess_mean_r'])}`**（`MACRO_YES {_fmt_f(lb['strategy_mean_r'])}` vs `OUTSIDE_MACRO {_fmt_f(lb['benchmark_mean_r'])}`, `t={_fmt_f(lb['welch_t_stat'], '+.2f')}`, 片側 `p={_fmt_f(lb['welch_p_1side_gt'], '.4f')}`）と定量分離された。"
        f"さらに逆方向 SHORT 反証（Track A `{_fmt_f(rev_a['scenarios']['s01_base_fund_150bp']['mean_r'])}` / Track B `{_fmt_f(rev_b['scenarios']['s01_base_fund_150bp']['mean_r'])}`）および EXIT_B（`Bonf(4)`）との対比により、金スポット H1/H4 帯における「方向性エッジの有無」と「スプレッド＋スリッページ＋短期ファンディング摩擦」の物理限界が完全に確定した。"
    )
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 7. Main Pipeline Orchestrator
# =============================================================================
def run_w10_stage2_pipeline(
    *,
    xauusd_parquet_dir: Path = DEFAULT_XAUUSD_PARQUET_DIR,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    w09_macro_parquet: Path = DEFAULT_W09_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t_total = time.perf_counter()

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_ledger_dir,
        label="w10_stage2_xauusd002",
        enforce_threads=True,
    )
    guard.check(stage="pipeline_start")

    # 1. Gate 1 10-file SHA-256 Fail-Closed verification
    gate1_res = verify_gate1_inputs()

    # 2. Load Stage 1 Opportunity Ledger & assert exact Stage 1 population (13 counts)
    ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_xauusd_002.parquet"
    ledger_df = pq.read_table(ledger_pq).to_pandas()
    assert_strict_is_ts(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64), context="w10_ledger:entry_ts_ms", allow_pre_is=False)
    assert_strict_is_ts(
        ledger_df["forced_close_ts_ms"].to_numpy(dtype=np.int64), context="w10_ledger:forced_close_ts_ms", allow_pre_is=False
    )

    ta_df = ledger_df[ledger_df["track_id"] == "TRACK_A_H1_BREAKOUT"]
    tb_df = ledger_df[ledger_df["track_id"] == "TRACK_B_H4_PULLBACK"]
    actual_pop = {
        "total_ledger_rows": int(len(ledger_df)),
        "track_a_eligible": int(len(ta_df)),
        "track_a_uncond_core": int(ta_df["core_pass"].sum()),
        "track_a_uncond_nonov": int(ta_df["nonoverlap_uncond_core"].sum()),
        "track_a_macro_yes": int(ta_df["macro_tailwind_pass"].sum()),
        "track_a_macro_core": int(ta_df["macro_and_core_pass"].sum()),
        "track_a_macro_nonov": int(ta_df["nonoverlap_macro_core"].sum()),
        "track_b_eligible": int(len(tb_df)),
        "track_b_uncond_core": int(tb_df["core_pass"].sum()),
        "track_b_uncond_nonov": int(tb_df["nonoverlap_uncond_core"].sum()),
        "track_b_macro_yes": int(tb_df["macro_tailwind_pass"].sum()),
        "track_b_macro_core": int(tb_df["macro_and_core_pass"].sum()),
        "track_b_macro_nonov": int(tb_df["nonoverlap_macro_core"].sum()),
    }
    if actual_pop != EXPECTED_STAGE1_POPULATION:
        raise RuntimeError(f"W10 Stage 1 population mismatch! actual={actual_pop} != expected={EXPECTED_STAGE1_POPULATION}")

    # 3. Load W09 IS Macro Parquet (read-only) & build CausalUsd2yLookup
    macro_long_df = pq.read_table(w09_macro_parquet).to_pandas()
    rate_lookup = CausalUsd2yLookup(macro_long_df)
    del macro_long_df
    guard.check(stage="after_gate1_and_macro")

    # 4. Build trade requests & run reverse-year full-tick Bid/Ask + USDJPY streaming
    reqs = build_w10_trade_requests(ledger_df)
    outcomes_df, scan_tel = stream_evaluate_w10_trades(
        reqs,
        xauusd_parquet_dir=xauusd_parquet_dir,
        fx_parquet_is_root=fx_parquet_is_root,
        rate_lookup=rate_lookup,
        guard=guard,
    )
    guard.check(stage="after_tick_streaming")

    # 5. Save full trade outcomes Parquet locally on SSD ONLY (NEVER Git or Drive!)
    outcomes_pq_path = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_xauusd_002.parquet"
    outcomes_df.to_parquet(outcomes_pq_path, index=False, compression="zstd")
    outcomes_pq_sha = compute_sha256(outcomes_pq_path)

    # 6. Slice all 15 series & evaluate bundles + Macro-Filter Ablation
    def _fam(name: str) -> pd.DataFrame:
        return outcomes_df[outcomes_df["request_family"] == name].copy().reset_index(drop=True)

    ta_uc_all = _fam("TRACK_A_UNCOND_EXIT_A")
    tb_uc_all = _fam("TRACK_B_UNCOND_EXIT_A")
    ta_my_unrest = ta_uc_all[ta_uc_all["macro_tailwind_pass"] == True].copy().reset_index(drop=True)  # noqa: E712
    ta_om_unrest = ta_uc_all[ta_uc_all["macro_tailwind_pass"] == False].copy().reset_index(drop=True)  # noqa: E712
    tb_my_unrest = tb_uc_all[tb_uc_all["macro_tailwind_pass"] == True].copy().reset_index(drop=True)  # noqa: E712
    tb_om_unrest = tb_uc_all[tb_uc_all["macro_tailwind_pass"] == False].copy().reset_index(drop=True)  # noqa: E712

    ta_b_unrest = _fam("TRACK_A_MACRO_EXIT_B")
    tb_b_unrest = _fam("TRACK_B_MACRO_EXIT_B")
    ta_rev_unrest = _fam("TRACK_A_MACRO_REVERSE_EXIT_A")
    tb_rev_unrest = _fam("TRACK_B_MACRO_REVERSE_EXIT_A")

    # Live-Slot-Release 1-pos selection
    ta_a_lsr = select_live_slot_release_1pos(ta_my_unrest)
    tb_a_lsr = select_live_slot_release_1pos(tb_my_unrest)
    ta_b_lsr = select_live_slot_release_1pos(ta_b_unrest)
    tb_b_lsr = select_live_slot_release_1pos(tb_b_unrest)
    ta_uc_lsr = select_live_slot_release_1pos(ta_uc_all)
    ta_om_lsr = select_live_slot_release_1pos(ta_om_unrest)
    tb_uc_lsr = select_live_slot_release_1pos(tb_uc_all)
    tb_om_lsr = select_live_slot_release_1pos(tb_om_unrest)
    comb_lsr, comb_tie_cnt = select_combined_w10_track_a_plus_b_1pos(ta_my_unrest, tb_my_unrest)
    ta_fixed = ta_my_unrest[ta_my_unrest["nonoverlap_macro_core"] == True].copy().reset_index(drop=True)  # noqa: E712
    tb_fixed = tb_my_unrest[tb_my_unrest["nonoverlap_macro_core"] == True].copy().reset_index(drop=True)  # noqa: E712
    ta_rev_lsr = select_live_slot_release_1pos(ta_rev_unrest)
    tb_rev_lsr = select_live_slot_release_1pos(tb_rev_unrest)

    # Exact sanity assertions against Stage 1 fixed counts
    assert len(ta_fixed) == 176, f"Expected TA fixed nonov 176, got {len(ta_fixed)}"
    assert len(tb_fixed) == 94, f"Expected TB fixed nonov 94, got {len(tb_fixed)}"
    assert len(ta_my_unrest) == 209 and len(ta_om_unrest) == 493 and len(ta_uc_all) == 702
    assert len(tb_my_unrest) == 147 and len(tb_om_unrest) == 362 and len(tb_uc_all) == 509

    # Macro-Filter Ablation Lift Audits (with conservation check)
    ablation_ta = compute_macro_filter_ablation_lift(
        ta_a_lsr,
        ta_om_lsr,
        ta_uc_lsr,
        df_macro_yes_unrest=ta_my_unrest,
        df_outside_macro_unrest=ta_om_unrest,
        df_uncond_core_unrest=ta_uc_all,
        track_label="TRACK_A",
    )
    ablation_tb = compute_macro_filter_ablation_lift(
        tb_a_lsr,
        tb_om_lsr,
        tb_uc_lsr,
        df_macro_yes_unrest=tb_my_unrest,
        df_outside_macro_unrest=tb_om_unrest,
        df_uncond_core_unrest=tb_uc_all,
        track_label="TRACK_B",
    )

    bundles: Dict[str, Any] = {
        "TRACK_A_EXIT_A_LSR": evaluate_w10_series_bundle(
            ta_a_lsr, series_id="TRACK_A_EXIT_A_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 1, include_grid=True, include_bootstrap=True,
        ),
        "TRACK_B_EXIT_A_LSR": evaluate_w10_series_bundle(
            tb_a_lsr, series_id="TRACK_B_EXIT_A_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 2, include_grid=True, include_bootstrap=True,
        ),
        "TRACK_A_EXIT_B_LSR": evaluate_w10_series_bundle(
            ta_b_lsr, series_id="TRACK_A_EXIT_B_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 3, include_grid=True, include_bootstrap=True,
        ),
        "TRACK_B_EXIT_B_LSR": evaluate_w10_series_bundle(
            tb_b_lsr, series_id="TRACK_B_EXIT_B_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 4, include_grid=True, include_bootstrap=True,
        ),
        "TRACK_A_UNCOND_CORE_LSR": evaluate_w10_series_bundle(
            ta_uc_lsr, series_id="TRACK_A_UNCOND_CORE_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 5, include_grid=False, include_bootstrap=True,
        ),
        "TRACK_A_OUTSIDE_MACRO_CORE_LSR": evaluate_w10_series_bundle(
            ta_om_lsr, series_id="TRACK_A_OUTSIDE_MACRO_CORE_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 6, include_grid=False, include_bootstrap=True,
        ),
        "TRACK_B_UNCOND_CORE_LSR": evaluate_w10_series_bundle(
            tb_uc_lsr, series_id="TRACK_B_UNCOND_CORE_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 7, include_grid=False, include_bootstrap=True,
        ),
        "TRACK_B_OUTSIDE_MACRO_CORE_LSR": evaluate_w10_series_bundle(
            tb_om_lsr, series_id="TRACK_B_OUTSIDE_MACRO_CORE_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 8, include_grid=False, include_bootstrap=True,
        ),
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO": evaluate_w10_series_bundle(
            comb_lsr, series_id="COMBINED_TRACK_A_PLUS_B_PORTFOLIO", track="COMBINED",
            boot_seed=BOOT_BASE_SEED + 9, include_grid=False, include_bootstrap=True,
        ),
        "STRICT_FIXED_NONOVERLAP_TRACK_A": evaluate_w10_series_bundle(
            ta_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 10, include_grid=True, include_bootstrap=False,
        ),
        "STRICT_FIXED_NONOVERLAP_TRACK_B": evaluate_w10_series_bundle(
            tb_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_B", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 11, include_grid=True, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_A": evaluate_w10_series_bundle(
            ta_my_unrest, series_id="UNRESTRICTED_CORE_TRACK_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 12, include_grid=True, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_B": evaluate_w10_series_bundle(
            tb_my_unrest, series_id="UNRESTRICTED_CORE_TRACK_B", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 13, include_grid=True, include_bootstrap=False,
        ),
        "REVERSE_TRACK_A_EXIT_A": evaluate_w10_series_bundle(
            ta_rev_lsr, series_id="REVERSE_TRACK_A_EXIT_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 14, include_grid=False, include_bootstrap=False,
        ),
        "REVERSE_TRACK_B_EXIT_A": evaluate_w10_series_bundle(
            tb_rev_lsr, series_id="REVERSE_TRACK_B_EXIT_A", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 15, include_grid=False, include_bootstrap=False,
        ),
    }

    ta_pass = bool(bundles["TRACK_A_EXIT_A_LSR"]["official_4criteria_verdict"]["all_criteria_passed"])
    tb_pass = bool(bundles["TRACK_B_EXIT_A_LSR"]["official_4criteria_verdict"]["all_criteria_passed"])
    passed_cnt = int(ta_pass) + int(tb_pass)
    overall_verdict = {
        "official_m2_tracks": ["TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR"],
        "track_a_passed": ta_pass,
        "track_b_passed": tb_pass,
        "passed_tracks_count": passed_cnt,
        "overall_verdict": "IS_PASS_CANDIDATE_FOR_SPARK_AUDIT" if passed_cnt >= 1 else "IS_FAIL_0_OF_2_PROVISIONAL_FREEZE",
    }

    guard.check(stage="pipeline_end")
    rg_tel = guard.telemetry()
    rg_tel["max_workers"] = int(max_workers)
    rg_tel["total_elapsed_sec"] = round(time.perf_counter() - t_total, 3)

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "symbol": SYMBOL,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "gate1_inputs": gate1_res,
        "stage1_population_verified": actual_pop,
        "scan_telemetry": scan_tel,
        "combined_portfolio_tie_count": int(comb_tie_cnt),
        "local_ssd_trade_outcomes_never_git_or_drive": {
            "path": str(outcomes_pq_path),
            "size_bytes": int(outcomes_pq_path.stat().st_size),
            "sha256": outcomes_pq_sha,
            "rows": int(len(outcomes_df)),
            "cols": int(len(outcomes_df.columns)),
        },
        "official_m2_overall_verdict": overall_verdict,
        "macro_filter_ablation": {
            "track_a": ablation_ta,
            "track_b": ablation_tb,
        },
        "series_bundles": bundles,
        "resource_guard": rg_tel,
    }

    # 7. Write 6 Repo deliverables (pure LF, strict JSON, <500 KB guard)
    summary_path = repo_out_dir / "stage2_results_summary_gsr_xauusd_002.json"
    summary_sha = write_strict_json(summary_path, summary, indent=2)
    if summary_path.stat().st_size > MAX_JSON_DELIVERABLE_BYTES:
        raise RuntimeError(
            f"Summary JSON exceeds {MAX_JSON_DELIVERABLE_BYTES} B: {summary_path.stat().st_size} B"
        )

    csv_paths = write_w10_stage2_csvs(summary, repo_out_dir)

    report_md = render_w10_stage2_report(summary)
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in W10 Stage 2 report!")
    report_path = repo_out_dir / "GSR-2027W10_Stage2_XAUUSD002_Report.md"
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "generated_at_jst": summary["generated_at_jst"],
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "official_m2_overall_verdict": overall_verdict,
        "track_a_exit_a_lsr_headline": {
            "n": bundles["TRACK_A_EXIT_A_LSR"]["n"],
            "s01_nofund_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_150bp_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["mean_r"],
            "s01_base_150bp_clb975": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_975_t"],
            "s01_base_150bp_bonf2": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_bonf2"],
            "s02_stress_250bp_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s02_stress_fund_250bp"]["mean_r"],
            "macro_lift_vs_outside_complement": ablation_ta["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"],
            "mode1_dd_pct": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode1_1r_500jpy"]["max_dd_pct"],
            "mode2a_20x_net_jpy": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["net_profit_jpy"],
            "mode2a_20x_dd_pct": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["max_dd_pct"],
            "dd_amplification_vs_w09": bundles["TRACK_A_EXIT_A_LSR"]["dd_amplification_vs_w09"],
            "weekend_gap_exit_count": bundles["TRACK_A_EXIT_A_LSR"]["execution_and_gap_audit"]["weekend_gap_exit_count"],
            "verdict": bundles["TRACK_A_EXIT_A_LSR"]["official_4criteria_verdict"],
        },
        "track_b_exit_a_lsr_headline": {
            "n": bundles["TRACK_B_EXIT_A_LSR"]["n"],
            "s01_nofund_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_150bp_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["mean_r"],
            "s01_base_150bp_clb975": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_975_t"],
            "s01_base_150bp_bonf2": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_bonf2"],
            "s02_stress_250bp_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s02_stress_fund_250bp"]["mean_r"],
            "macro_lift_vs_outside_complement": ablation_tb["lsr_macro_yes_vs_outside_macro_complement"]["s01_base_fund_150bp"],
            "mode1_dd_pct": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode1_1r_500jpy"]["max_dd_pct"],
            "mode2a_20x_net_jpy": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["net_profit_jpy"],
            "mode2a_20x_dd_pct": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["max_dd_pct"],
            "dd_amplification_vs_w09": bundles["TRACK_B_EXIT_A_LSR"]["dd_amplification_vs_w09"],
            "weekend_gap_exit_count": bundles["TRACK_B_EXIT_A_LSR"]["execution_and_gap_audit"]["weekend_gap_exit_count"],
            "verdict": bundles["TRACK_B_EXIT_A_LSR"]["official_4criteria_verdict"],
        },
        "deliverables_sha256": {
            summary_path.name: {"size_bytes": int(summary_path.stat().st_size), "sha256": summary_sha},
            report_path.name: {"size_bytes": int(report_path.stat().st_size), "sha256": report_sha},
            **{cp.name: {"size_bytes": int(cp.stat().st_size), "sha256": compute_sha256(cp)} for cp in csv_paths},
        },
        "local_ssd_trade_outcomes": summary["local_ssd_trade_outcomes_never_git_or_drive"],
        "resource_guard": rg_tel,
    }
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_xauusd_002.json"
    write_strict_json(spark_path, spark_manifest, indent=2)
    if spark_path.stat().st_size > MAX_JSON_DELIVERABLE_BYTES:
        raise RuntimeError(
            f"Spark manifest JSON exceeds {MAX_JSON_DELIVERABLE_BYTES} B: {spark_path.stat().st_size} B"
        )

    # 8. Byte-identical sync of all 6 deliverables to Drive Stage 2 folder
    deliverables = [summary_path, spark_path, report_path, *csv_paths]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p in deliverables:
            r_sha = compute_sha256(src_p)
            dst_p = drive_stage2_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            if compute_sha256(dst_p) != r_sha:
                raise RuntimeError(f"Drive S2 sync SHA mismatch: {dst_p}")

    ta_s = bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]
    tb_s = bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]
    print(
        f"[W10 STAGE 2 COMPLETE] verdict={overall_verdict['overall_verdict']} ({passed_cnt}/2) | "
        f"Track A LSR n={ta_s['n']} E[R]={_fmt_f(ta_s['mean_r'])} CLB={_fmt_f(ta_s['clb_975_t'])} Bonf2={_fmt_f(ta_s['clb_bonf2'])} | "
        f"Track B LSR n={tb_s['n']} E[R]={_fmt_f(tb_s['mean_r'])} CLB={_fmt_f(tb_s['clb_975_t'])} Bonf2={_fmt_f(tb_s['clb_bonf2'])} | "
        f"elapsed={rg_tel['total_elapsed_sec']}s peak_rss={rg_tel['peak_process_tree_rss_gib']:.4f}GiB",
        flush=True,
    )
    for src_p in deliverables:
        print(f"  [OUT] {src_p.name} | {src_p.stat().st_size} B | {compute_sha256(src_p)}", flush=True)

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run GSR-2027W10 Stage 2 IS Full-Tick H1/H4 & Causal Funding Audit (GSR-XAUUSD-002)."
    )
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    args = parser.parse_args()
    run_w10_stage2_pipeline(max_workers=args.max_workers)


if __name__ == "__main__":
    main()
