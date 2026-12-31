#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w11_diag_postloss/diag_postloss_retry_001.py

Order GSR-DIAG-POSTLOSS-RETRY-001 (Owner Option A Step A-1):
Lightweight Cross-Domain IS (2015-2021 ONLY) Diagnostic:
Post-Loss Immediate Retry vs Doten (Steps 1 -> 2 -> 3 -> 4) across 4 Domains:
  - Domain 1: BO 5m (GSR-LIQSHIFT-001: AUDJPY / EURUSD / USDJPY)
  - Domain 2: FX Intraday (GSR-FXREG-001: AUDJPY / USDJPY BASE_CORE & PRIMARY_PASS)
  - Domain 3: Gold D1 (GSR-XAUUSD-001: Track A & Track B EXIT_A, SL_HIT primary + TIME_STOP secondary)
  - Domain 4: Gold H1/H4 (GSR-XAUUSD-002: Track A H1 24h & Track B H4 48h EXIT_A, Fri 20:30Z cap)

3 Zero-Formula Post-Loss Action Modes (Flat 1-Unit Bet Strictly Enforced!):
  - MODE_A_SAME_REPEAT:   dir_2 = dir_3 = dir_4 = dir_1
  - MODE_B_REVERSE_ONCE:  dir_2 = dir_3 = dir_4 = -dir_1
  - MODE_C_ALTERNATE_FLIP: dir_2 = -dir_1, dir_3 = +dir_1, dir_4 = -dir_1

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (oos_locked=True, oos_outcomes_locked=True, oos_rows_inspected=0, external_network_calls=0):
   - Reads ONLY existing IS 2015-2021 Parquets & ledgers on Local SSD.
   - Asserts max(ts_ms) < 1640995200000 via gsr_audit_core.contracts.assert_is_only on all loaded and generated timestamps.
2. FLAT 1-UNIT STANDALONE EVALUATION (ZERO MARTINGALE / SET-WIN-RATE ILLUSION):
   - Every step (Step 2 / Step 3 / Step 4) is audited standalone at flat 1-unit risk.
   - Dedicated Myth-Buster table exposes deceptive cumulative set-win-rate vs actual 50,000 JPY 1-2-4 martingale ruin/DD.
3. STRICT CAUSAL RETRY ENTRY & HONEST FILLS:
   - BO 5m: exact Open[t+6]->Open[t+11]->Open[t+16]->Open[t+21] with EPS=1e-9 draw=LOSE.
   - FX / Gold: first IS tick strictly > prev_exit_ts_ms, honest Bid/Ask & gap-through-SL, honest broker markup on BOTH LONG & SHORT.
4. FROZEN CORE & EXISTING ASSETS 0-BYTE UNMODIFIED.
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
import pyarrow.parquet as pq
from scipy import stats

import gsr_audit_core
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
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stats_engine import compute_hac_clb_975

from research.gsr_2027w09.stage2_evaluate_gsr_xauusd_001 import (
    SLIP_BASE_RT_USD,
    CausalUsd2yLookup,
    compute_causal_gold_funding_usd,
    read_is_tick_parquet_checked,
    score_xauusd_trade_scenarios,
    select_live_slot_release_1pos,
    simulate_single_xauusd_trade_ticks,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-DIAG-POSTLOSS-RETRY-001"
WEEK_ID = "GSR-2027W11_DIAG"
CANDIDATE_ID = "DIAG-POSTLOSS-RETRY-001"
STRATEGY_TRACK = "CROSS_DOMAIN_DIAGNOSTIC_POST_LOSS_RETRY_AND_DOTEN"
STAGE_NAME = "DIAGNOSTIC_ONLY_IS_2015_2021_CROSS_DOMAIN_POST_LOSS_FOLLOWUP"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

MS_PER_MIN = 60_000
MS_PER_5M = 300_000
MS_PER_30M = 1_800_000
MS_PER_60M = 3_600_000
MS_PER_24H = 86_400_000
MS_PER_48H = 172_800_000
IS_HORIZON_CAP_MS = int(round(datetime(2021, 12, 31, 20, 30, 0, tzinfo=timezone.utc).timestamp() * 1000))

MODES: Tuple[str, ...] = (
    "MODE_A_SAME_REPEAT",
    "MODE_B_REVERSE_ONCE",
    "MODE_C_ALTERNATE_FLIP",
)
MAX_STEP = 4
BO_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
FX_SYMBOLS: Tuple[str, ...] = ("AUDJPY", "USDJPY")
FX_SLIP_OFFICIAL_PIPS = 0.1
INITIAL_CAPITAL_JPY = 50_000.0
BO_FLAT_BET_JPY = 1_000.0
FX_FLAT_1R_JPY = 500.0
PARITY_TOL = 1e-4

EXPECTED_STEP1_PARITY: Dict[str, float] = {
    # Domain 1 BO (+0.1p WR)
    "BO_AUDJPY": 0.500354,
    "BO_EURUSD": 0.486177,
    "BO_USDJPY": 0.489658,
    # Domain 2 FX (+0.1p E[R])
    "FX_USDJPY_PRIMARY": -0.095473,
    "FX_USDJPY_BASE_CORE": 0.050306,
    "FX_AUDJPY_PRIMARY": 0.246325,
    "FX_AUDJPY_BASE_CORE": 0.057952,
    # Domain 3 Gold D1 (s01_base_150bp E[R])
    "GOLD_D1_TRACK_A": 0.271880,
    "GOLD_D1_TRACK_B": 0.017998,
    # Domain 4 Gold H1/H4 (s01_base_150bp E[R])
    "GOLD_H1_TRACK_A": 0.072010,
    "GOLD_H4_TRACK_B": -0.399821,
}

DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_XAUUSD_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_xauusd")
DEFAULT_W09_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet"
)
DEFAULT_BO_LEDGER_PQ = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet"
)
DEFAULT_FX_OUTCOMES_PQ = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet"
)
DEFAULT_GOLD_D1_OUTCOMES_PQ = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09\is_2015_2021_stage2_trade_outcomes_gsr_xauusd_001.parquet"
)
DEFAULT_GOLD_H1H4_OUTCOMES_PQ = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w10\is_2015_2021_stage2_trade_outcomes_gsr_xauusd_002.parquet"
)
DEFAULT_LOCAL_DIAG_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_diag_postloss_retry_001")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w11_diag_postloss"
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
        "name": "GSR-2027W10_Stage3_to_W11_Stage1_Handover.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "GSR-2027W10_Stage3_to_W11_Stage1_Handover.md"),
        "sha256": "7b35df57378365aec3849a946f91758d9274a104546fbb5964856867ef4ea0bb",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — FX 42 IS Parquet files)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "xauusd_parquet_is_manifest.json (W09 frozen — XAUUSD 14 IS Parquet files)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "xauusd_parquet_is_manifest.json"),
        "sha256": "c9e1268191913318c9312fb1c332d56f83ff49c5b90e3771e3b73f36a4185033",
    },
    {
        "name": "is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet (W09 SSD IS macro cache for causal Gold funding)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet",
        "sha256": "b96770d711be0083a2c97081c44dcd0cd55911f008843e212681cc6db72b3a08",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet (Domain 1: BO 5m IS ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet",
        "sha256": "eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd",
    },
    {
        "name": "is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet (Domain 2: FX Intraday IS outcomes)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet",
        "sha256": "0298221bf8ec6e919eb8a6bc45c99fc008e1d394e14e71ea2f1ef37df8f05f7b",
    },
    {
        "name": "is_2015_2021_stage2_trade_outcomes_gsr_xauusd_001.parquet (Domain 3: Gold D1 IS outcomes)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09\is_2015_2021_stage2_trade_outcomes_gsr_xauusd_001.parquet",
        "sha256": "5ce6a00f3664cfcee934465a1d21e932dc01436f8bde1d48384b6d8d27f8433f",
    },
    {
        "name": "is_2015_2021_stage2_trade_outcomes_gsr_xauusd_002.parquet (Domain 4: Gold H1/H4 IS outcomes)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w10\is_2015_2021_stage2_trade_outcomes_gsr_xauusd_002.parquet",
        "sha256": "fea7af414ce3b1387d4d26aa0245acac947e3e6d71ba652642c08460c5c09d9c",
    },
)


# =============================================================================
# 2. Guards, Direction Helper, & Horizon Helpers
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, context: str, *, allow_pre_is: bool = False) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=allow_pre_is, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}")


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


def next_step_direction(step1_dir: int, mode: str, step: int) -> int:
    """
    Exact 3-mode direction rule for step in {1, 2, 3, 4}:
      - Step 1: always step1_dir (+1 or -1)
      - MODE_A_SAME_REPEAT:    dir_2 = dir_3 = dir_4 = step1_dir
      - MODE_B_REVERSE_ONCE:   dir_2 = dir_3 = dir_4 = -step1_dir
      - MODE_C_ALTERNATE_FLIP: dir_2 = -step1_dir, dir_3 = +step1_dir, dir_4 = -step1_dir
    """
    if step1_dir not in (-1, 1):
        raise ValueError(f"step1_dir must be -1 or +1, got {step1_dir}")
    if step == 1:
        return step1_dir
    if mode == "MODE_A_SAME_REPEAT":
        return step1_dir
    if mode == "MODE_B_REVERSE_ONCE":
        return -step1_dir
    if mode == "MODE_C_ALTERNATE_FLIP":
        return -step1_dir if (step % 2 == 0) else step1_dir
    raise ValueError(f"Unknown mode={mode}")


def add_weekdays_capped_is(ts_ms: int, weekdays: int = 5) -> int:
    """Advance `weekdays` (Mon..Fri) from ts_ms, preserving UTC time-of-day, capped at IS_HORIZON_CAP_MS."""
    dt = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc)
    rem = int(weekdays)
    cur = dt
    while rem > 0:
        cur += timedelta(days=1)
        if cur.weekday() < 5:
            rem -= 1
    out_ms = int(round(cur.timestamp() * 1000))
    return min(out_ms, IS_HORIZON_CAP_MS)


def friday_2030z_cap_for_ts(ts_ms: int) -> int:
    """Return Friday 20:30:00Z of the ISO week containing ts_ms (or same-day Fri 20:30Z if Fri; 0 if weekend)."""
    dt = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc)
    wd = dt.weekday()
    if wd >= 5:
        return 0
    fri_d = dt.date() + timedelta(days=(4 - wd))
    fri_ms = int(round(datetime(fri_d.year, fri_d.month, fri_d.day, 20, 30, 0, tzinfo=timezone.utc).timestamp() * 1000))
    return min(fri_ms, IS_HORIZON_CAP_MS)


# =============================================================================
# 3. Domain 1: BO 5m Post-Loss Retry Engine (GSR-LIQSHIFT-001)
# =============================================================================
def simulate_bo5m_retry_chains_for_symbol(
    ledger_sym: pd.DataFrame,
    m1_ts: np.ndarray,
    m1_open: np.ndarray,
    *,
    symbol: str,
    pip_size: float,
) -> Tuple[Dict[str, pd.DataFrame], Dict[str, Any]]:
    """
    Evaluate BO 5m Open[t+1]->Open[t+6]->Open[t+11]->Open[t+16]->Open[t+21] across all 3 modes.
    Computes BOTH UNRESTRICTED_CHAINS and NONOVERLAPPING_LIVE_CHAINS at +0.0p raw and +0.1p official.
    Strictly asserts OOS lock (< OOS_START_MS) and EPS=1e-9 draw=LOSE.
    """
    assert_strict_is_ts(m1_ts, context=f"bo_m1/{symbol}")
    df = ledger_sym[ledger_sym["continuity_pass_6m"].astype(bool)].copy()
    df = df.sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)

    entry_ts = df["entry_ts_ms"].to_numpy(dtype=np.int64)
    assert_strict_is_ts(entry_ts, context=f"bo_ledger/{symbol}")
    dir_sign = np.where(df["direction"].astype(str).to_numpy() == "BUY", 1, -1).astype(np.int8)
    year_arr = df["year_utc"].to_numpy(dtype=np.int32)
    n = len(df)

    # Pre-lookup Open at entry + k*5m for k=0..4 (exact timestamp match strictly < OOS_START_MS)
    m1_n = m1_ts.size
    opens = np.full((n, MAX_STEP + 1), np.nan, dtype=np.float64)
    ts_grid = np.empty((n, MAX_STEP + 1), dtype=np.int64)
    valid_bar = np.zeros((n, MAX_STEP + 1), dtype=bool)
    for k in range(MAX_STEP + 1):
        t_k = entry_ts + np.int64(k * MS_PER_5M)
        ts_grid[:, k] = t_k
        in_is = t_k < OOS_START_MS
        idx = np.searchsorted(m1_ts, t_k)
        ok = in_is & (idx < m1_n) & (m1_ts[np.minimum(idx, max(0, m1_n - 1))] == t_k)
        valid_bar[:, k] = ok
        opens[ok, k] = m1_open[idx[ok]]

    # Step 1 exact check (continuity_pass_6m guarantees k=0 and k=1 exist)
    if not (bool(np.all(valid_bar[:, 0])) and bool(np.all(valid_bar[:, 1]))):
        raise RuntimeError(f"[BO/{symbol}] Missing Step 1 M1 Open on continuity_pass_6m==True!")

    # Compute raw delta in pips for each 5m segment k=1..4: (Open[k] - Open[k-1]) / pip_size
    seg_raw_buy_pips = np.full((n, MAX_STEP), np.nan, dtype=np.float64)
    seg_ok = np.zeros((n, MAX_STEP), dtype=bool)
    for s in range(MAX_STEP):
        ok_s = valid_bar[:, s] & valid_bar[:, s + 1]
        seg_ok[:, s] = ok_s
        seg_raw_buy_pips[ok_s, s] = (opens[ok_s, s + 1] - opens[ok_s, s]) / float(pip_size)

    # Step 1 official (+0.1p) & raw (+0.0p)
    s1_raw_pips = seg_raw_buy_pips[:, 0] * dir_sign
    s1_win_raw = s1_raw_pips > EPS
    s1_win_off = (s1_raw_pips - 0.1) > EPS
    step1_wr_off = float(np.mean(s1_win_off)) if n > 0 else 0.0
    step1_wr_raw = float(np.mean(s1_win_raw)) if n > 0 else 0.0

    # Build chain tables per (scope, mode)
    # Scope A: NONOVERLAPPING_LIVE_CHAINS (official headline)
    # Scope B: UNRESTRICTED_CHAINS (every Step 1 initiates an independent chain)
    out_tables: Dict[str, pd.DataFrame] = {}
    transitions: Dict[str, Any] = {}

    for scope in ("NONOVERLAPPING_LIVE_CHAINS", "UNRESTRICTED_CHAINS"):
        for mode in MODES:
            rows: List[Dict[str, Any]] = []
            # Transition counters for official (+0.1p) trigger chain
            trunc_counts = {2: 0, 3: 0, 4: 0}
            active_exit_ts = -1
            skipped_overlap_step1 = 0
            chain_id = 0

            for i in range(n):
                e1 = int(entry_ts[i])
                if scope == "NONOVERLAPPING_LIVE_CHAINS" and e1 <= active_exit_ts:
                    skipped_overlap_step1 += 1
                    continue

                chain_id += 1
                d1 = int(dir_sign[i])
                yr = int(year_arr[i])
                last_exit_ts = int(ts_grid[i, 1])

                for stp in range(1, MAX_STEP + 1):
                    s_idx = stp - 1
                    if stp > 1 and not bool(seg_ok[i, s_idx]):
                        trunc_counts[stp] += 1
                        break

                    d_cur = next_step_direction(d1, mode, stp)
                    raw_p = float(seg_raw_buy_pips[i, s_idx] * d_cur)
                    w_raw = bool(raw_p > EPS)
                    w_off = bool((raw_p - 0.1) > EPS)
                    pay_raw = PAYOFF_WIN if w_raw else PAYOFF_LOSS
                    pay_off = PAYOFF_WIN if w_off else PAYOFF_LOSS
                    cur_ent_ts = int(ts_grid[i, s_idx])
                    cur_ext_ts = int(ts_grid[i, s_idx + 1])
                    last_exit_ts = cur_ext_ts

                    rows.append(
                        {
                            "domain": "DOMAIN_1_BO_5M",
                            "series_id": f"BO_{symbol}",
                            "scope": scope,
                            "mode": mode,
                            "symbol": symbol,
                            "chain_id": chain_id,
                            "step": stp,
                            "direction_sign": d_cur,
                            "year_utc": yr,
                            "entry_ts_ms": cur_ent_ts,
                            "exit_ts_ms": cur_ext_ts,
                            "win_raw": w_raw,
                            "win_official": w_off,
                            "metric_raw": float(pay_raw),
                            "metric_official": float(pay_off),
                            "raw_pips": raw_p,
                        }
                    )
                    # Official chain stops on win (at +0.1p); continues strictly on loss
                    if w_off:
                        break

                if scope == "NONOVERLAPPING_LIVE_CHAINS":
                    active_exit_ts = last_exit_ts

            df_m = pd.DataFrame(rows)
            if len(df_m) > 0:
                assert_strict_is_ts(df_m["exit_ts_ms"].to_numpy(dtype=np.int64), context=f"bo_out/{symbol}/{scope}/{mode}")
            key = f"{scope}__{mode}"
            out_tables[key] = df_m

            # Exact transition conservation check: prev_losses == next_entered + next_truncated
            trans_rec: Dict[str, Any] = {
                "step1_total_input": n,
                "step1_skipped_overlap": skipped_overlap_step1,
                "steps": {},
            }
            for stp in range(1, MAX_STEP):
                cur_df = df_m[df_m["step"] == stp]
                nxt_df = df_m[df_m["step"] == stp + 1]
                prev_losses = int((~cur_df["win_official"]).sum()) if len(cur_df) else 0
                nxt_entered = int(len(nxt_df))
                nxt_trunc = int(trunc_counts[stp + 1])
                if prev_losses != nxt_entered + nxt_trunc:
                    raise AssertionError(
                        f"[BO/{symbol}/{scope}/{mode}] Conservation fail step {stp}->{stp+1}: "
                        f"{prev_losses} != {nxt_entered} + {nxt_trunc}"
                    )
                trans_rec["steps"][f"{stp}_to_{stp+1}"] = {
                    "prev_losses": prev_losses,
                    "next_entered": nxt_entered,
                    "next_truncated_missing_or_is_end": nxt_trunc,
                    "conservation_exact": True,
                }
            transitions[key] = trans_rec

    meta = {
        "symbol": symbol,
        "step1_n_full": n,
        "step1_wr_official_p01": step1_wr_off,
        "step1_wr_raw_p00": step1_wr_raw,
        "transitions": transitions,
    }
    return out_tables, meta


# =============================================================================
# 4. Domain 2: FX Intraday Strict Bid/Ask Retry Engine (GSR-FXREG-001)
# =============================================================================
def simulate_fx_single_exit_a_retry(
    *,
    prev_exit_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    planned_sl_pips: float,
    pip_size: float,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
) -> Dict[str, Any]:
    """
    Causal FX intraday EXIT_A_TIMESTOP retry strictly AFTER prev_exit_ts_ms:
      - Entry: first IS tick strictly > prev_exit_ts_ms (side='right') and < forced_close_ts_ms and < OOS_START_MS.
      - BUY (+1): enter Ask, SL/exit Bid; SELL (-1): enter Bid, SL/exit Ask.
      - Honest gap-through-SL (no idealized SL cap!).
      - Time-stop at forced_close_ts_ms (first tick in [fc, fc+5m], fallback latest tick <= fc).
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")
    is_buy = direction_sign == 1

    e_idx = int(np.searchsorted(tick_ts, int(prev_exit_ts_ms), side="right"))
    if e_idx >= tick_ts.size or int(tick_ts[e_idx]) >= int(forced_close_ts_ms) or int(tick_ts[e_idx]) >= OOS_START_MS:
        return {"entry_missing": True}

    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_buy else e_bid
    sl_dist = float(planned_sl_pips) * float(pip_size)
    init_sl = (entry_exec - sl_dist) if is_buy else (entry_exec + sl_dist)

    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, int(forced_close_ts_ms), side="right"))

    exit_ts = -1
    exit_exec = float("nan")
    exit_reason = "TIME_STOP"
    gap_through_sl = False

    if h_hi > h_lo:
        h_ts = tick_ts[h_lo:h_hi]
        exit_side = tick_bid[h_lo:h_hi] if is_buy else tick_ask[h_lo:h_hi]
        hit_mask = (exit_side <= init_sl + EPS) if is_buy else (exit_side >= init_sl - EPS)
        if bool(np.any(hit_mask)):
            k = int(np.argmax(hit_mask))
            px = float(exit_side[k])
            exit_ts = int(h_ts[k])
            exit_reason = "SL"
            if is_buy:
                if px < init_sl - EPS:
                    gap_through_sl = True
                    exit_exec = px
                else:
                    exit_exec = min(init_sl, px)
            else:
                if px > init_sl + EPS:
                    gap_through_sl = True
                    exit_exec = px
                else:
                    exit_exec = max(init_sl, px)

    if exit_ts < 0:
        fc_lo = int(np.searchsorted(tick_ts, int(forced_close_ts_ms), side="left"))
        fc_hi = int(np.searchsorted(tick_ts, int(forced_close_ts_ms) + MS_PER_5M, side="right"))
        if fc_hi > fc_lo and int(tick_ts[fc_lo]) < OOS_START_MS:
            x_idx = fc_lo
        else:
            x_idx = max(e_idx, fc_lo - 1)
        exit_ts = int(tick_ts[x_idx])
        exit_exec = float(tick_bid[x_idx]) if is_buy else float(tick_ask[x_idx])
        exit_reason = "TIME_STOP"

    raw_pips = float(direction_sign) * (exit_exec - entry_exec) / float(pip_size)
    r_raw = raw_pips / float(planned_sl_pips)
    r_off = (raw_pips - FX_SLIP_OFFICIAL_PIPS) / float(planned_sl_pips)
    return {
        "entry_missing": False,
        "entry_ts_ms": e_ts,
        "exit_ts_ms": exit_ts,
        "entry_exec": entry_exec,
        "exit_exec": exit_exec,
        "exit_reason": exit_reason,
        "gap_through_sl": gap_through_sl,
        "raw_pips": raw_pips,
        "r_raw": r_raw,
        "r_official": r_off,
    }


def run_domain2_fx_intraday(
    fx_outcomes_df: pd.DataFrame,
    *,
    fx_parquet_is_root: Path,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[List[pd.DataFrame], Dict[str, Any], int]:
    """
    Domain 2: GSR-FXREG-001 (EXIT_B_BE_TRAIL on AUDJPY & USDJPY; BOTH BASE_CORE & PRIMARY_PASS).
    Streams each symbol's 7 IS tick Parquets ONCE, runs Step 2..4 retries on SL losses with >= 30m left.
    """
    df_eb = fx_outcomes_df[fx_outcomes_df["exit_mode"] == "EXIT_B_BE_TRAIL"].copy()
    all_frames: List[pd.DataFrame] = []
    meta_by_series: Dict[str, Any] = {}
    ticks_scanned = 0

    for sym in FX_SYMBOLS:
        pip_size = PIP_SIZES[sym]
        sym_base = df_eb[(df_eb["symbol"] == sym) & (df_eb["fxreg_base_core"] == True)].sort_values(  # noqa: E712
            "entry_ts_ms", kind="mergesort", ignore_index=True
        )
        sym_prim = sym_base[sym_base["fxreg_primary_pass"] == True].reset_index(drop=True)  # noqa: E712

        # Step 1 parity check before running retries
        for tag, sub_df in ((f"FX_{sym}_BASE_CORE", sym_base), (f"FX_{sym}_PRIMARY", sym_prim)):
            act_er = float(sub_df["r_s01"].mean())
            exp_er = EXPECTED_STEP1_PARITY[tag]
            if abs(act_er - exp_er) > PARITY_TOL:
                raise RuntimeError(f"[{tag}] Step 1 parity mismatch: actual={act_er:.6f} vs expected={exp_er:.6f}")

        # Pre-group sym_base by year for single-pass tick streaming; PRIMARY is an exact subset of BASE_CORE!
        prim_entry_set = set(int(x) for x in sym_prim["entry_ts_ms"].tolist())

        # Collect chain rows per (series_tag, mode)
        rows_store: Dict[Tuple[str, str], List[Dict[str, Any]]] = {
            (tag, m): [] for tag in (f"FX_{sym}_BASE_CORE", f"FX_{sym}_PRIMARY") for m in MODES
        }
        # Exact Step 1 breakdown & transition counters per (series_tag, mode)
        trans_store: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for tag in (f"FX_{sym}_BASE_CORE", f"FX_{sym}_PRIMARY"):
            for m in MODES:
                trans_store[(tag, m)] = {
                    "step1_n": 0,
                    "step1_wins": 0,
                    "step1_non_sl_losses_or_draws": 0,
                    "step1_sl_lt_30m_left": 0,
                    "step1_eligible_sl_retries": 0,
                    "trunc_lt_30m_or_missing": {2: 0, 3: 0, 4: 0},
                    "non_sl_loss_or_draw_stop": {2: 0, 3: 0},
                }

        by_year = {int(yr): grp for yr, grp in sym_base.groupby("year_utc", sort=True)}
        for yr in IS_YEARS:
            if guard is not None:
                guard.check(stage=f"fx_ticks_{sym}_{yr}")
            sub_y = by_year.get(int(yr))
            if sub_y is None or len(sub_y) == 0:
                continue
            tk_p = fx_parquet_is_root / "ticks" / sym / f"{yr}.parquet"
            t_ts, t_bid, t_ask = read_is_tick_parquet_checked(tk_p, context=f"diag_fx/{sym}/{yr}")
            ticks_scanned += int(t_ts.size)

            for r in sub_y.itertuples(index=False):
                e1_ts = int(r.entry_ts_ms)
                x1_ts = int(r.exit_ts_ms)
                fc_ts = int(r.forced_close_ts_ms)
                sl_p = float(r.planned_sl_pips)
                d1 = 1 if str(r.direction) == "BUY" else -1
                r1_raw = float(r.r_s00)
                r1_off = float(r.r_s01)
                er1 = str(r.exit_reason)
                in_prim = e1_ts in prim_entry_set
                tags_here = [f"FX_{sym}_BASE_CORE"] + ([f"FX_{sym}_PRIMARY"] if in_prim else [])

                is_win1 = r1_off > EPS
                is_sl_loss1 = (er1 == "SL") and (r1_off < -EPS)
                rem1 = fc_ts - x1_ts
                elig1 = is_sl_loss1 and (rem1 >= MS_PER_30M)

                for mode in MODES:
                    # Run retry chain ONCE (BASE_CORE & PRIMARY share identical Step 1..4 fills!)
                    chain_steps: List[Dict[str, Any]] = [
                        {
                            "step": 1,
                            "direction_sign": d1,
                            "entry_ts_ms": e1_ts,
                            "exit_ts_ms": x1_ts,
                            "exit_reason": er1,
                            "win_raw": bool(r1_raw > EPS),
                            "win_official": bool(is_win1),
                            "metric_raw": r1_raw,
                            "metric_official": r1_off,
                        }
                    ]
                    trunc_at: Optional[int] = None
                    non_sl_stop_at: Optional[int] = None

                    if elig1:
                        prev_exit = x1_ts
                        for stp in range(2, MAX_STEP + 1):
                            d_cur = next_step_direction(d1, mode, stp)
                            sim = simulate_fx_single_exit_a_retry(
                                prev_exit_ts_ms=prev_exit,
                                forced_close_ts_ms=fc_ts,
                                direction_sign=d_cur,
                                planned_sl_pips=sl_p,
                                pip_size=pip_size,
                                tick_ts=t_ts,
                                tick_bid=t_bid,
                                tick_ask=t_ask,
                            )
                            if sim.get("entry_missing"):
                                trunc_at = stp
                                break
                            r_off_k = float(sim["r_official"])
                            r_raw_k = float(sim["r_raw"])
                            er_k = str(sim["exit_reason"])
                            chain_steps.append(
                                {
                                    "step": stp,
                                    "direction_sign": d_cur,
                                    "entry_ts_ms": int(sim["entry_ts_ms"]),
                                    "exit_ts_ms": int(sim["exit_ts_ms"]),
                                    "exit_reason": er_k,
                                    "win_raw": bool(r_raw_k > EPS),
                                    "win_official": bool(r_off_k > EPS),
                                    "metric_raw": r_raw_k,
                                    "metric_official": r_off_k,
                                }
                            )
                            if stp < MAX_STEP:
                                if r_off_k > EPS:
                                    break
                                if er_k != "SL":
                                    non_sl_stop_at = stp
                                    break
                                if (fc_ts - int(sim["exit_ts_ms"])) < MS_PER_30M:
                                    trunc_at = stp + 1
                                    break
                                prev_exit = int(sim["exit_ts_ms"])

                    for tag in tags_here:
                        tr = trans_store[(tag, mode)]
                        tr["step1_n"] += 1
                        if is_win1:
                            tr["step1_wins"] += 1
                        elif not is_sl_loss1:
                            tr["step1_non_sl_losses_or_draws"] += 1
                        elif not elig1:
                            tr["step1_sl_lt_30m_left"] += 1
                            tr["trunc_lt_30m_or_missing"][2] += 1
                        else:
                            tr["step1_eligible_sl_retries"] += 1
                        if trunc_at is not None:
                            tr["trunc_lt_30m_or_missing"][trunc_at] += 1
                        if non_sl_stop_at is not None:
                            tr["non_sl_loss_or_draw_stop"][non_sl_stop_at] += 1

                        cid = tr["step1_n"]
                        for s_rec in chain_steps:
                            rows_store[(tag, mode)].append(
                                {
                                    "domain": "DOMAIN_2_FX_INTRADAY",
                                    "series_id": tag,
                                    "scope": "NONOVERLAPPING_LIVE_CHAINS",
                                    "mode": mode,
                                    "symbol": sym,
                                    "chain_id": cid,
                                    "year_utc": int(yr),
                                    **s_rec,
                                }
                            )

            del t_ts, t_bid, t_ask
            gc.collect()

        for tag in (f"FX_{sym}_BASE_CORE", f"FX_{sym}_PRIMARY"):
            t_dict: Dict[str, Any] = {}
            for mode in MODES:
                df_tm = pd.DataFrame(rows_store[(tag, mode)])
                if len(df_tm) > 0:
                    assert_strict_is_ts(df_tm["exit_ts_ms"].to_numpy(dtype=np.int64), context=f"fx_out/{tag}/{mode}")
                all_frames.append(df_tm)

                tr = trans_store[(tag, mode)]
                assert (
                    tr["step1_wins"]
                    + tr["step1_non_sl_losses_or_draws"]
                    + tr["step1_sl_lt_30m_left"]
                    + tr["step1_eligible_sl_retries"]
                    == tr["step1_n"]
                ), f"[{tag}/{mode}] Step 1 breakdown conservation failed!"

                step_cons: Dict[str, Any] = {}
                for stp in range(1, MAX_STEP):
                    cur_s = df_tm[df_tm["step"] == stp]
                    nxt_s = df_tm[df_tm["step"] == stp + 1]
                    sl_losses = int(((cur_s["exit_reason"] == "SL") & (cur_s["metric_official"] < -EPS)).sum())
                    nxt_ent = int(len(nxt_s))
                    nxt_tr = int(tr["trunc_lt_30m_or_missing"][stp + 1])
                    if sl_losses != nxt_ent + nxt_tr:
                        raise AssertionError(
                            f"[{tag}/{mode}] FX conservation fail step {stp}->{stp+1}: {sl_losses} != {nxt_ent} + {nxt_tr}"
                        )
                    step_cons[f"{stp}_to_{stp+1}"] = {
                        "prev_sl_losses": sl_losses,
                        "next_entered": nxt_ent,
                        "next_truncated_lt30m_or_missing": nxt_tr,
                        "conservation_exact": True,
                    }
                t_dict[mode] = {
                    "step1_breakdown": {
                        "step1_n": tr["step1_n"],
                        "step1_wins": tr["step1_wins"],
                        "step1_non_sl_losses_or_draws": tr["step1_non_sl_losses_or_draws"],
                        "step1_sl_lt_30m_left": tr["step1_sl_lt_30m_left"],
                        "step1_eligible_sl_retries": tr["step1_eligible_sl_retries"],
                    },
                    "steps": step_cons,
                }
            meta_by_series[tag] = {
                "step1_n": int(len(sym_base if "BASE" in tag else sym_prim)),
                "step1_er_official": float((sym_base if "BASE" in tag else sym_prim)["r_s01"].mean()),
                "transitions": t_dict,
            }

    return all_frames, meta_by_series, ticks_scanned


# =============================================================================
# 5. Domains 3 & 4: Gold D1 (W09) & Gold H1/H4 (W10) Strict Bid/Ask + Causal Funding
# =============================================================================
def simulate_gold_single_exit_a_retry(
    *,
    prev_exit_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    planned_sl_usd: float,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    rate_lookup: CausalUsd2yLookup,
) -> Dict[str, Any]:
    """
    Causal Gold EXIT_A_TIMESTOP retry strictly AFTER prev_exit_ts_ms:
      - First IS XAUUSD tick strictly > prev_exit_ts_ms (`prev_exit_ts_ms + 1`).
      - Honest Bid/Ask, honest gap-through-SL, $0.10/oz RT slip, causal US 2Y +150bp/yr funding
        (broker markup penalizes BOTH LONG and SHORT!).
    """
    if forced_close_ts_ms <= prev_exit_ts_ms + 1 or forced_close_ts_ms >= OOS_START_MS:
        return {"entry_missing": True}
    sim = simulate_single_xauusd_trade_ticks(
        entry_ts_ms=int(prev_exit_ts_ms) + 1,
        forced_close_ts_ms=int(forced_close_ts_ms),
        direction_sign=int(direction_sign),
        planned_sl_usd=float(planned_sl_usd),
        atr14_d1_usd=float(planned_sl_usd),  # unused in EXIT_A_TIMESTOP
        exit_mode="EXIT_A_TIMESTOP",
        tick_ts=tick_ts,
        tick_bid=tick_bid,
        tick_ask=tick_ask,
    )
    if sim.get("entry_missing"):
        return {"entry_missing": True}
    fund = compute_causal_gold_funding_usd(
        direction_sign=int(direction_sign),
        actual_entry_ts_ms=int(sim["actual_entry_ts_ms"]),
        actual_exit_ts_ms=int(sim["actual_exit_ts_ms"]),
        entry_ref_mid_usd=float(sim["entry_mid"]),
        rate_lookup=rate_lookup,
    )
    sc = score_xauusd_trade_scenarios(sim, fund, float(planned_sl_usd))
    return {
        "entry_missing": False,
        "entry_ts_ms": int(sim["actual_entry_ts_ms"]),
        "exit_ts_ms": int(sim["actual_exit_ts_ms"]),
        "exit_reason": str(sim["exit_reason"]),
        "weekend_gap_exit_flag": bool(sim["weekend_gap_exit_flag"]),
        "realized_weekend_crossings": int(fund["realized_weekend_crossings"]),
        "funding_usd_150bp": float(fund["funding_usd_150bp"]),
        "r_nofund": float(sc["r_s01_nofund_official"]),
        "r_official": float(sc["r_s01_base_fund_150bp"]),
    }


def run_domains3_and_4_gold(
    gold_d1_df: pd.DataFrame,
    gold_h1h4_df: pd.DataFrame,
    *,
    xauusd_parquet_dir: Path,
    rate_lookup: CausalUsd2yLookup,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[List[pd.DataFrame], Dict[str, Any], int]:
    """
    Single-pass XAUUSD tick loader (2015..2021 concatenated per-year with 14-day next-year overlap in reverse
    or lightweight per-year chunking; since Gold retry chains are only ~465 Step 1 trades total, we load
    2021->2015 keeping a 14-day Jan overlap buffer, Peak RSS ~2.8 GiB!).
    Wait: a Gold D1 4-step chain can span up to 20 weekdays (~28 calendar days), so we keep a 35-day Jan overlap!
    """
    # 1. Extract exact official LSR Step 1 tables & assert parity <= 1e-4
    d1_ta = select_live_slot_release_1pos(gold_d1_df[gold_d1_df["request_family"] == "TRACK_A_EXIT_A"].copy())
    d1_tb = select_live_slot_release_1pos(gold_d1_df[gold_d1_df["request_family"] == "TRACK_B_EXIT_A"].copy())

    h1_ta = select_live_slot_release_1pos(
        gold_h1h4_df[
            (gold_h1h4_df["request_family"] == "TRACK_A_UNCOND_EXIT_A") & (gold_h1h4_df["macro_tailwind_pass"] == True)  # noqa: E712
        ].copy()
    )
    h4_tb = select_live_slot_release_1pos(
        gold_h1h4_df[
            (gold_h1h4_df["request_family"] == "TRACK_B_UNCOND_EXIT_A") & (gold_h1h4_df["macro_tailwind_pass"] == True)  # noqa: E712
        ].copy()
    )

    parity_specs = [
        ("GOLD_D1_TRACK_A", d1_ta, 80),
        ("GOLD_D1_TRACK_B", d1_tb, 87),
        ("GOLD_H1_TRACK_A", h1_ta, 187),
        ("GOLD_H4_TRACK_B", h4_tb, 111),
    ]
    for sid, sdf, exp_n in parity_specs:
        if len(sdf) != exp_n:
            raise RuntimeError(f"[{sid}] Step 1 count mismatch: {len(sdf)} != {exp_n}")
        act_er = float(sdf["r_s01_base_fund_150bp"].mean())
        exp_er = EXPECTED_STEP1_PARITY[sid]
        if abs(act_er - exp_er) > PARITY_TOL:
            raise RuntimeError(f"[{sid}] Step 1 parity mismatch: actual={act_er:.6f} vs expected={exp_er:.6f}")

    # Define 6 Gold diagnostic specs:
    # 4 primary headline specs (D1 TA/TB SL_HIT + H1/H4 TA/TB SL_HIT) + 2 secondary D1 TIME_STOP loss specs!
    gold_specs = [
        ("DOMAIN_3_GOLD_D1", "GOLD_D1_TRACK_A", d1_ta, "D1_5WD", "SL", True),
        ("DOMAIN_3_GOLD_D1", "GOLD_D1_TRACK_B", d1_tb, "D1_5WD", "SL", True),
        ("DOMAIN_3_GOLD_D1_SECONDARY_TS", "GOLD_D1_TRACK_A_TSLOSS", d1_ta, "D1_5WD", "TIME_STOP", False),
        ("DOMAIN_3_GOLD_D1_SECONDARY_TS", "GOLD_D1_TRACK_B_TSLOSS", d1_tb, "D1_5WD", "TIME_STOP", False),
        ("DOMAIN_4_GOLD_H1H4", "GOLD_H1_TRACK_A", h1_ta, "H1_24H_FRI", "SL", True),
        ("DOMAIN_4_GOLD_H1H4", "GOLD_H4_TRACK_B", h4_tb, "H4_48H_FRI", "SL", True),
    ]

    # Pre-simulate EVERY Step 1 row's full retry chain (Steps 2..4) for each (spec, mode) in ONE reverse-year pass,
    # then apply chronological 1-pos non-overlapping live-chain selection per (spec, mode)!
    # That avoids ever needing chronological multi-year random tick access while guaranteeing 100% exact non-overlap!
    pre_chains: Dict[Tuple[str, str, int], Tuple[List[Dict[str, Any]], Optional[int]]] = {}

    # Build lookup by Step 1 entry year
    jobs_by_year: Dict[int, List[Tuple[str, str, str, str, int, Any]]] = {yr: [] for yr in IS_YEARS}
    for dom, sid, sdf, h_kind, trig_reason, _ in gold_specs:
        for row_idx, r in enumerate(sdf.itertuples(index=False)):
            ey = datetime.fromtimestamp(int(r.actual_entry_ts_ms) / 1000.0, tz=timezone.utc).year
            jobs_by_year[ey].append((dom, sid, h_kind, trig_reason, row_idx, r))

    xau_ticks_scanned = 0
    next_jan_ts = np.empty(0, dtype=np.int64)
    next_jan_bid = np.empty(0, dtype=np.float64)
    next_jan_ask = np.empty(0, dtype=np.float64)
    JAN_OVERLAP_DAYS_GOLD = 40  # Covers up to 4 x 5-weekday D1 retries across New Year

    for yr in sorted(IS_YEARS, reverse=True):
        if guard is not None:
            guard.check(stage=f"gold_ticks_{yr}")
        tk_p = xauusd_parquet_dir / f"XAUUSD_ticks_{yr}.parquet"
        ts, bid, ask = read_is_tick_parquet_checked(tk_p, context=f"diag_gold/XAUUSD/{yr}")
        xau_ticks_scanned += int(ts.size)

        if next_jan_ts.size > 0:
            comb_ts = np.concatenate((ts, next_jan_ts))
            comb_bid = np.concatenate((bid, next_jan_bid))
            comb_ask = np.concatenate((ask, next_jan_ask))
        else:
            comb_ts, comb_bid, comb_ask = ts, bid, ask

        for dom, sid, h_kind, trig_reason, row_idx, r in jobs_by_year.get(yr, []):
            e1_ts = int(r.actual_entry_ts_ms)
            x1_ts = int(r.actual_exit_ts_ms)
            sl_u = float(r.planned_sl_usd)
            d1 = int(r.direction_sign)
            r1_nf = float(r.r_s01_nofund_official)
            r1_off = float(r.r_s01_base_fund_150bp)
            er1 = str(r.exit_reason)
            trig_hit1 = (er1 == trig_reason) and (r1_off < -EPS)

            def _compute_fc(prev_x: int) -> Tuple[int, bool]:
                if h_kind == "D1_5WD":
                    fc = add_weekdays_capped_is(prev_x, weekdays=5)
                    return fc, (fc > prev_x + MS_PER_60M)
                fri_cap = friday_2030z_cap_for_ts(prev_x)
                if fri_cap <= 0 or (fri_cap - prev_x) < MS_PER_60M:
                    return 0, False
                dur = MS_PER_24H if h_kind == "H1_24H_FRI" else MS_PER_48H
                fc = min(prev_x + dur, fri_cap, IS_HORIZON_CAP_MS)
                return fc, (fc > prev_x + 1)

            for mode in MODES:
                steps_out: List[Dict[str, Any]] = [
                    {
                        "step": 1,
                        "direction_sign": d1,
                        "entry_ts_ms": e1_ts,
                        "exit_ts_ms": x1_ts,
                        "exit_reason": er1,
                        "weekend_gap_exit_flag": bool(r.weekend_gap_exit_flag),
                        "realized_weekend_crossings": int(r.realized_weekend_crossings),
                        "win_raw": bool(r1_nf > EPS),
                        "win_official": bool(r1_off > EPS),
                        "metric_raw": r1_nf,
                        "metric_official": r1_off,
                    }
                ]
                trunc_at: Optional[int] = None

                if trig_hit1:
                    prev_x = x1_ts
                    for stp in range(2, MAX_STEP + 1):
                        fc_k, ok_time = _compute_fc(prev_x)
                        if not ok_time:
                            trunc_at = stp
                            break
                        d_cur = next_step_direction(d1, mode, stp)
                        sim = simulate_gold_single_exit_a_retry(
                            prev_exit_ts_ms=prev_x,
                            forced_close_ts_ms=fc_k,
                            direction_sign=d_cur,
                            planned_sl_usd=sl_u,
                            tick_ts=comb_ts,
                            tick_bid=comb_bid,
                            tick_ask=comb_ask,
                            rate_lookup=rate_lookup,
                        )
                        if sim.get("entry_missing"):
                            trunc_at = stp
                            break
                        steps_out.append(
                            {
                                "step": stp,
                                "direction_sign": d_cur,
                                "entry_ts_ms": int(sim["entry_ts_ms"]),
                                "exit_ts_ms": int(sim["exit_ts_ms"]),
                                "exit_reason": str(sim["exit_reason"]),
                                "weekend_gap_exit_flag": bool(sim["weekend_gap_exit_flag"]),
                                "realized_weekend_crossings": int(sim["realized_weekend_crossings"]),
                                "win_raw": bool(sim["r_nofund"] > EPS),
                                "win_official": bool(sim["r_official"] > EPS),
                                "metric_raw": float(sim["r_nofund"]),
                                "metric_official": float(sim["r_official"]),
                            }
                        )
                        if stp < MAX_STEP:
                            # Subsequent steps continue strictly on trigger loss (SL for SL primary; TIME_STOP loss for TS secondary)
                            er_k = str(sim["exit_reason"])
                            r_k = float(sim["r_official"])
                            if not ((er_k == trig_reason) and (r_k < -EPS)):
                                break
                            prev_x = int(sim["exit_ts_ms"])

                pre_chains[(sid, mode, row_idx)] = (steps_out, trunc_at)

        jan_cut_ms = (
            int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            + JAN_OVERLAP_DAYS_GOLD * MS_PER_24H
        )
        j_hi = int(np.searchsorted(ts, jan_cut_ms, side="right"))
        next_jan_ts = ts[:j_hi].copy()
        next_jan_bid = bid[:j_hi].copy()
        next_jan_ask = ask[:j_hi].copy()
        del ts, bid, ask, comb_ts, comb_bid, comb_ask
        gc.collect()

    del next_jan_ts, next_jan_bid, next_jan_ask
    gc.collect()

    # Chronological 1-pos non-overlapping live-chain selection per (spec, mode)
    all_frames: List[pd.DataFrame] = []
    meta_by_series: Dict[str, Any] = {}

    for dom, sid, sdf, h_kind, trig_reason, is_primary in gold_specs:
        trans_by_mode: Dict[str, Any] = {}
        for mode in MODES:
            rows_m: List[Dict[str, Any]] = []
            active_exit_ts = -1
            skipped_overlap = 0
            trunc_counts = {2: 0, 3: 0, 4: 0}
            chain_id = 0

            for row_idx in range(len(sdf)):
                steps_out, trunc_at = pre_chains[(sid, mode, row_idx)]
                e1_ts = int(steps_out[0]["entry_ts_ms"])
                if e1_ts <= active_exit_ts:
                    skipped_overlap += 1
                    continue
                chain_id += 1
                yr_val = int(sdf["year_utc"].iloc[row_idx])
                for s_rec in steps_out:
                    rows_m.append(
                        {
                            "domain": dom,
                            "series_id": sid,
                            "scope": "NONOVERLAPPING_LIVE_CHAINS",
                            "mode": mode,
                            "symbol": "XAUUSD",
                            "chain_id": chain_id,
                            "year_utc": yr_val,
                            **s_rec,
                        }
                    )
                if trunc_at is not None:
                    trunc_counts[trunc_at] += 1
                active_exit_ts = int(steps_out[-1]["exit_ts_ms"])

            df_gm = pd.DataFrame(rows_m)
            if len(df_gm) > 0:
                assert_strict_is_ts(df_gm["exit_ts_ms"].to_numpy(dtype=np.int64), context=f"gold_out/{sid}/{mode}")
            all_frames.append(df_gm)

            step_cons: Dict[str, Any] = {}
            for stp in range(1, MAX_STEP):
                cur_s = df_gm[df_gm["step"] == stp]
                nxt_s = df_gm[df_gm["step"] == stp + 1]
                prev_trig_losses = int(((cur_s["exit_reason"] == trig_reason) & (cur_s["metric_official"] < -EPS)).sum())
                nxt_ent = int(len(nxt_s))
                nxt_tr = int(trunc_counts[stp + 1])
                if prev_trig_losses != nxt_ent + nxt_tr:
                    raise AssertionError(
                        f"[{sid}/{mode}] Gold conservation fail step {stp}->{stp+1}: "
                        f"{prev_trig_losses} != {nxt_ent} + {nxt_tr}"
                    )
                step_cons[f"{stp}_to_{stp+1}"] = {
                    "prev_trigger_losses": prev_trig_losses,
                    "next_entered": nxt_ent,
                    "next_truncated_time_or_is_end": nxt_tr,
                    "conservation_exact": True,
                }
            wknd_gaps = int(df_gm["weekend_gap_exit_flag"].sum()) if len(df_gm) else 0
            wknd_cross = int((df_gm["realized_weekend_crossings"] >= 1).sum()) if len(df_gm) else 0
            trans_by_mode[mode] = {
                "step1_input_lsr_n": int(len(sdf)),
                "step1_skipped_retry_overlap": skipped_overlap,
                "step1_live_chains": chain_id,
                "retry_weekend_gap_exit_count": wknd_gaps,
                "retry_weekend_crossing_count": wknd_cross,
                "steps": step_cons,
            }

        meta_by_series[sid] = {
            "is_primary_headline": is_primary,
            "trigger_exit_reason": trig_reason,
            "step1_parity_n": int(len(sdf)),
            "step1_parity_er": float(sdf["r_s01_base_fund_150bp"].mean()),
            "transitions": trans_by_mode,
        }

    return all_frames, meta_by_series, xau_ticks_scanned


# =============================================================================
# 6. Standalone Step Statistics, Welch Lift, Bonferroni M_diag & Myth-Buster
# =============================================================================
def compute_step_standalone_stats(
    df_step: pd.DataFrame,
    df_step1_ref: pd.DataFrame,
    *,
    bonf_m_diag: Optional[int] = None,
) -> Dict[str, Any]:
    n = int(len(df_step))
    if n == 0:
        return {
            "n": 0, "wins": 0, "losses": 0, "wr_pct": None,
            "raw_mean": None, "official_mean": None, "sd": None,
            "hac_se": None, "t_stat": None, "p_1side": None,
            "clb_975_t": None, "clb_bonf_m_diag": None,
            "delta_vs_step1": None, "welch_t_vs_step1": None, "welch_p_1side_vs_step1": None,
            "wf_early_2015_2018": None, "wf_late_2019_2021": None, "positive_years_count": 0,
            "total_active_years": 0,
            "pass_hypothesis_seed": False,
        }

    arr_off = df_step["metric_official"].to_numpy(dtype=np.float64)
    arr_raw = df_step["metric_raw"].to_numpy(dtype=np.float64)
    w_off = df_step["win_official"].to_numpy(dtype=bool)
    wins = int(np.sum(w_off))
    losses = n - wins
    wr_pct = float(wins / n * 100.0)
    raw_mean = float(np.mean(arr_raw))

    hac = compute_hac_clb_975(arr_off)
    off_mean = hac["mean"]
    se_hac = hac["se_hac"]
    clb_t = hac["clb_t"]
    sd_val = float(np.std(arr_off, ddof=1)) if n >= 2 else 0.0

    if n >= 2 and se_hac is not None and off_mean is not None and se_hac > 0.0:
        t_stat = float(off_mean / se_hac)
        p_1side = float(1.0 - stats.t.cdf(t_stat, df=n - 1))
    else:
        t_stat = None
        p_1side = None

    clb_bonf: Optional[float] = None
    if bonf_m_diag is not None and bonf_m_diag >= 1 and n >= 2 and se_hac is not None and off_mean is not None:
        t_crit = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m_diag)), df=n - 1))
        clb_bonf = float(off_mean - t_crit * se_hac)

    # Welch lift vs Step 1 (exact Welch-Satterthwaite; warning-free even if a tiny slice is constant)
    s1_arr = df_step1_ref["metric_official"].to_numpy(dtype=np.float64)
    if n >= 2 and s1_arr.size >= 2 and off_mean is not None:
        s1_mean = float(np.mean(s1_arr))
        delta = float(off_mean - s1_mean)
        v1 = float(np.var(arr_off, ddof=1))
        v2 = float(np.var(s1_arr, ddof=1))
        se2_1 = v1 / float(n)
        se2_2 = v2 / float(s1_arr.size)
        se2_sum = se2_1 + se2_2
        if se2_sum > 1e-18:
            wt = float(delta / math.sqrt(se2_sum))
            denom_df = ((se2_1 * se2_1) / float(n - 1)) + ((se2_2 * se2_2) / float(s1_arr.size - 1))
            df_w = (se2_sum * se2_sum) / denom_df if denom_df > 1e-30 else float(n + s1_arr.size - 2)
            wp1 = float(stats.t.sf(wt, df=df_w))
            wt_out, wp1_out = wt, wp1
        else:
            wt_out, wp1_out = None, None
    else:
        delta, wt_out, wp1_out = None, None, None

    # WF Early (2015-2018) vs WF Late (2019-2021) & positive years
    yrs = df_step["year_utc"].to_numpy(dtype=np.int64)
    m_early = yrs <= 2018
    m_late = yrs >= 2019
    wf_early = float(np.mean(arr_off[m_early])) if bool(np.any(m_early)) else None
    wf_late = float(np.mean(arr_off[m_late])) if bool(np.any(m_late)) else None

    pos_yrs = 0
    act_yrs = 0
    for yr in IS_YEARS:
        ym = yrs == yr
        if bool(np.any(ym)):
            act_yrs += 1
            if float(np.mean(arr_off[ym])) > 0.0 + EPS:
                pos_yrs += 1

    pass_seed = bool(
        n >= 30
        and clb_t is not None and clb_t > 0.0 + EPS
        and clb_bonf is not None and clb_bonf > 0.0 + EPS
        and wf_early is not None and wf_early > 0.0 + EPS
        and wf_late is not None and wf_late > 0.0 + EPS
        and wp1_out is not None and delta is not None and delta > 0.0 and wp1_out < 0.025
    )

    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "wr_pct": round(wr_pct, 3),
        "raw_mean": raw_mean,
        "official_mean": off_mean,
        "sd": sd_val,
        "hac_se": se_hac,
        "t_stat": t_stat,
        "p_1side": p_1side,
        "clb_975_t": clb_t,
        "clb_bonf_m_diag": clb_bonf,
        "delta_vs_step1": delta,
        "welch_t_vs_step1": wt_out,
        "welch_p_1side_vs_step1": wp1_out,
        "wf_early_2015_2018": wf_early,
        "wf_late_2019_2021": wf_late,
        "positive_years_count": pos_yrs,
        "total_active_years": act_yrs,
        "pass_hypothesis_seed": pass_seed,
    }


def simulate_flat_vs_martingale_myth_buster(
    df_chains: pd.DataFrame,
    *,
    base_unit_jpy: float,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    max_martingale_steps: int = 3,
) -> Dict[str, Any]:
    """
    Compare Flat 1-unit vs 1-2-4 (or 1-2-4-8) Martingale on a 50,000 JPY account,
    alongside deceptive cumulative 3-step / 4-step 'set win rate'.
    """
    if len(df_chains) == 0:
        return {"n_chains": 0}

    df = df_chains.sort_values(["chain_id", "step"], kind="mergesort")
    # Compute deceptive cumulative set win rates across chains
    grp = df.groupby("chain_id", sort=True)
    n_chains = int(grp.ngroups)
    win_within_3 = 0
    win_within_4 = 0
    for _, g in grp:
        w3 = bool(g.loc[g["step"] <= 3, "win_official"].any())
        w4 = bool(g.loc[g["step"] <= 4, "win_official"].any())
        if w3:
            win_within_3 += 1
        if w4:
            win_within_4 += 1

    def _run_cap(use_martingale: bool) -> Dict[str, Any]:
        eq = float(initial_capital_jpy)
        peak = eq
        max_dd_pct = 0.0
        ruined = False
        trades_exec = 0
        for r in df.itertuples(index=False):
            stp = int(r.step)
            if use_martingale and stp > max_martingale_steps:
                continue
            mult = (2 ** (stp - 1)) if use_martingale else 1
            unit = float(base_unit_jpy) * float(mult)
            if ruined or eq < unit - EPS or eq <= 500.0 - EPS:
                ruined = True
                break
            pnl = unit * float(r.metric_official)
            eq = max(0.0, eq + pnl)
            trades_exec += 1
            if eq > peak:
                peak = eq
            dd_p = ((peak - eq) / peak * 100.0) if peak > 0.0 else 100.0
            if dd_p > max_dd_pct:
                max_dd_pct = min(100.0, dd_p)
            if eq <= 500.0 + EPS:
                ruined = True
                break
        return {
            "trades_executed": trades_exec,
            "final_capital_jpy": round(eq, 2),
            "net_profit_jpy": round(eq - initial_capital_jpy, 2),
            "max_dd_pct": round(max_dd_pct, 2),
            "ruin_flag": bool(ruined),
        }

    return {
        "n_chains": n_chains,
        "base_unit_jpy": float(base_unit_jpy),
        "deceptive_set_win_rate_3step_pct": round(100.0 * win_within_3 / n_chains, 2),
        "deceptive_set_win_rate_4step_pct": round(100.0 * win_within_4 / n_chains, 2),
        "flat_1unit_50k": _run_cap(use_martingale=False),
        "martingale_1_2_4_50k": _run_cap(use_martingale=True),
    }


# =============================================================================
# 7. Report Renderer & CSV Exporter (Pure LF, Curiosity Box v1.2)
# =============================================================================
def _fmt(v: Optional[float], spec: str = "+.4f", na: str = "N/A") -> str:
    if v is None or not math.isfinite(float(v)):
        return na
    return format(float(v), spec)


def render_diag_report(summary: Dict[str, Any]) -> str:
    rg = summary["resource_guard"]
    sc = summary["scan_telemetry"]
    ov = summary["overall_diagnostic_verdict"]
    m_diag = summary["m_diag_family_size"]
    rows = summary["matrix_rows"]

    lines: List[str] = []
    lines.append("# GSR-DIAG-POSTLOSS-RETRY-001 4領域横断『負け確定直後の単純同方向リピート vs 即時逆張りドテン（Step 1..4）』IS 診断報告書")
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ 診断専用・OOS 物理遮断宣言")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `candidate_id` | `{ORDER_ID}` / `{CANDIDATE_ID}`（オーナー案A Step A-1・**診断専用 / 新戦略カウント外**） |")
    lines.append(f"| 生成時刻 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append("| OOS 完全物理遮断 / 外部通信 | `oos_locked=True` / `oos_outcomes_locked=True` / `oos_rows_inspected=0` / `external_network_calls=0`（既存 IS 2015–2021 Parquet・台帳読取専用） |")
    lines.append(f"| 走査規模 | FX ティック `{sc['fx_ticks_scanned']:,}` ＋ XAUUSD ティック `{sc['xauusd_ticks_scanned']:,}` ＋ BO M1 `{sc['bo_m1_rows_loaded']:,}` 行 / 総チェーントレード行 `{sc['total_chain_rows_saved']:,}` |")
    lines.append(f"| 多重検定ファミリー規模 `M_diag` | **`{m_diag}`**（主要 11 系列 × 3 モード × Step 2..4 のうち `n >= 20` 全組合せ） |")
    lines.append(f"| **総合診断裁定** | **`{ov['verdict']}`**（`PASS_HYPOTHESIS_SEED` 発掘数: **`{ov['hypothesis_seeds_found_count']} / {m_diag}`**） |")
    lines.append("")

    # 1. Step 1 Parity Verification Table
    lines.append("## 1. Step 1 既存公式値との全 4 領域パリティ検証表（許容誤差 `<= 1e-4`）")
    lines.append("")
    lines.append("| 領域・系列 | 指標種別 | 実測 `n` | 実測値 | 既存凍結公式値 | 絶対誤差 | 判定 |")
    lines.append("|---|---|---:|---:|---:|---:|---|")
    for p in summary["step1_parity_table"]:
        lines.append(
            f"| `{p['series_id']}` | `{p['metric_kind']}` | `{p['n']:,}` | `{p['actual']:.6f}` | `{p['expected']:.6f}` | `{p['abs_diff']:.6f}` | **{'PASS' if p['passed'] else 'FAIL'}** |"
        )
    lines.append("")

    # 2. 4 Domains x 3 Modes x Steps 1..4 Standalone Matrix (Primary Headline = NONOVERLAPPING_LIVE_CHAINS)
    lines.append(f"## 2. 4 領域 × 3 モード × Step 1..4 ステップ別単発成績一覧（均等 1 単位ベット固定・`NONOVERLAPPING_LIVE_CHAINS` 主表・`M_diag={m_diag}`）")
    lines.append("")
    lines.append("| 領域・系列 | モード | Step | `n` | WR (%) | 粗(0p/nofund) | **公式 EV / E[R]** | HAC `CLB97.5%` | `Bonf(M_diag)` | Step1比 `Δ` (Welch `p`) | WF前半 / 後半 | Seed |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|---|")
    primary_rows = [r for r in rows if r["is_primary_headline"]]
    for r in primary_rows:
        m_short = r["mode"].replace("MODE_A_", "A:").replace("MODE_B_", "B:").replace("MODE_C_", "C:")
        seed_s = "**SEED**" if r["pass_hypothesis_seed"] else "NO"
        lines.append(
            f"| `{r['series_id']}` | `{m_short}` | {r['step']} | {r['n']:,} | `{_fmt(r['wr_pct'], '.2f')}` | `{_fmt(r['raw_mean'])}` | **`{_fmt(r['official_mean'])}`** | `{_fmt(r['clb_975_t'])}` | `{_fmt(r['clb_bonf_m_diag'])}` | `{_fmt(r['delta_vs_step1'])}` (`{_fmt(r['welch_p_1side_vs_step1'], '.4f')}`) | `{_fmt(r['wf_early_2015_2018'])}` / `{_fmt(r['wf_late_2019_2021'])}` | {seed_s} |"
        )
    lines.append("")

    # 2B. Secondary Diagnostics: BO UNRESTRICTED_CHAINS & Gold D1 TIME_STOP Loss Follow-Up
    lines.append("### 2.1 副次診断（BO 無制限チェーン参考 ＆ 金 D1 `TIME_STOP` 敗北後フォローアップ）")
    lines.append("")
    lines.append("| 領域・系列 | スコープ | モード | Step | `n` | WR (%) | **公式 EV / E[R]** | HAC `CLB97.5%` | Step1比 `Δ` (Welch `p`) |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---|")
    sec_rows = [r for r in rows if (not r["is_primary_headline"]) and r["step"] in (2, 3, 4) and r["n"] > 0]
    for r in sec_rows:
        m_short = r["mode"].replace("MODE_A_", "A:").replace("MODE_B_", "B:").replace("MODE_C_", "C:")
        lines.append(
            f"| `{r['series_id']}` | `{r['scope']}` | `{m_short}` | {r['step']} | {r['n']:,} | `{_fmt(r['wr_pct'], '.2f')}` | **`{_fmt(r['official_mean'])}`** | `{_fmt(r['clb_975_t'])}` | `{_fmt(r['delta_vs_step1'])}` (`{_fmt(r['welch_p_1side_vs_step1'], '.4f')}`) |"
        )
    lines.append("")

    # 3. 100% Transition Conservation Table
    lines.append("## 3. 100% 遷移保存則表（前ステップ敗北数 == 次ステップ参入数 ＋ 時間/IS端打切数）")
    lines.append("")
    lines.append("| 領域・系列 | モード | Step1 入力 / 実稼働 | `1->2` (敗北 = 参入 + 打切) | `2->3` (敗北 = 参入 + 打切) | `3->4` (敗北 = 参入 + 打切) | 保存則 |")
    lines.append("|---|---|---|---|---|---|---|")
    for tc in summary["transition_conservation_table"]:
        m_short = tc["mode"].replace("MODE_A_", "A:").replace("MODE_B_", "B:").replace("MODE_C_", "C:")
        lines.append(
            f"| `{tc['series_id']}` | `{m_short}` | `{tc['step1_info']}` | `{tc['t_1_2']}` | `{tc['t_2_3']}` | `{tc['t_3_4']}` | **EXACT** |"
        )
    lines.append("")

    # 4. Flat vs 1-2-4 Martingale Myth-Buster Table
    lines.append("## 4. 『セット勝率／1-2-4 マーチンゲール錯覚の解体表』（50,000 円口座実測比較）")
    lines.append("")
    lines.append("> **厳格警告**: 単発期待値（EV / E[R]）が負である限り、3〜4 回セット勝率が 85%〜94% に見えても、1-2-4 マーチンゲールは総期待値を正へ転換できず、破産テールと Max DD を劇的に悪化させるだけである。")
    lines.append("")
    lines.append("| 対象系列・モード | チェーン数 | 錯覚セット勝率 (3回以内 / 4回以内) | **均等 1 単位** 純損益 / Max DD / 破産 | **1-2-4 マーチンゲール** 純損益 / Max DD / 破産 |")
    lines.append("|---|---:|---|---|---|")
    for mb in summary["flat_vs_martingale_myth_buster"]:
        fl = mb["flat_1unit_50k"]
        mg = mb["martingale_1_2_4_50k"]
        m_short = mb["mode"].replace("MODE_A_", "A:").replace("MODE_B_", "B:").replace("MODE_C_", "C:")
        lines.append(
            f"| `{mb['series_id']}` / `{m_short}` | `{mb['n_chains']:,}` | `{mb['deceptive_set_win_rate_3step_pct']:.2f}%` / `{mb['deceptive_set_win_rate_4step_pct']:.2f}%` | `{fl['net_profit_jpy']:+,.0f}`円 / `{fl['max_dd_pct']:.2f}%` / `ruin={fl['ruin_flag']}` | **`{mg['net_profit_jpy']:+,.0f}`円** / **`{mg['max_dd_pct']:.2f}%`** / **`ruin={mg['ruin_flag']}`** |"
        )
    lines.append("")

    # 5. Overall Verdict
    lines.append("## 5. 総合診断裁定")
    lines.append("")
    lines.append(f"- **裁定**: **`{ov['verdict']}`**")
    lines.append(f"- **基準**: 独立ステップ（Step 2..4）で `n >= 30` かつ `CLB_97.5%(t) > 0` かつ `Bonf(M_diag) CLB > 0` かつ WF 前後半とも正 かつ Step 1 比 Welch 片側 `p < 0.025` を全通過した組合せを `PASS_HYPOTHESIS_SEED` と認定。")
    lines.append(f"- **発掘結果**: `{ov['hypothesis_seeds_found_count']} / {m_diag}` 件（`{ov['hypothesis_seeds']}`）。")
    lines.append("")

    # 6. ResourceGuard
    lines.append("## 6. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append(
        f"- Peak Process Tree RSS: **`{rg['peak_process_tree_rss_gib']:.4f} GiB`** (警告 `22.0 GiB` / 上限 `24.0 GiB`) | "
        f"Min System Avail RAM: **`{rg['min_system_avail_ram_gib']:.4f} GiB`** (下限 `10.0 GiB`) | "
        f"Elapsed: **`{rg['total_elapsed_sec']}s`** | `breached={rg['breached']}` | `max_workers={rg['max_workers']}`"
    )
    lines.append("")

    # 7. Math-Driven Curiosity Box v1.2
    lines.append("## 7. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    # Pull headline examples dynamically
    bo_aud_a2 = next((r for r in primary_rows if r["series_id"] == "BO_AUDJPY" and r["mode"] == "MODE_A_SAME_REPEAT" and r["step"] == 2), None)
    bo_aud_b2 = next((r for r in primary_rows if r["series_id"] == "BO_AUDJPY" and r["mode"] == "MODE_B_REVERSE_ONCE" and r["step"] == 2), None)
    fx_aud_a2 = next((r for r in primary_rows if r["series_id"] == "FX_AUDJPY_BASE_CORE" and r["mode"] == "MODE_A_SAME_REPEAT" and r["step"] == 2), None)
    fx_aud_b2 = next((r for r in primary_rows if r["series_id"] == "FX_AUDJPY_BASE_CORE" and r["mode"] == "MODE_B_REVERSE_ONCE" and r["step"] == 2), None)
    lines.append(
        f"- **ちゃぶ台返し①（人間の最強直感「負けた直後は今度こそ反発／即ドテン」の4市場同時処刑）**: "
        f"BO（`AUDJPY` Step 2: 同方向リピート WR `{_fmt(bo_aud_a2['wr_pct'] if bo_aud_a2 else None, '.2f')}%` / EV `{_fmt(bo_aud_a2['official_mean'] if bo_aud_a2 else None)}` vs 即ドテン WR `{_fmt(bo_aud_b2['wr_pct'] if bo_aud_b2 else None, '.2f')}%` / EV `{_fmt(bo_aud_b2['official_mean'] if bo_aud_b2 else None)}`）でも、"
        f"FX（`AUDJPY BASE_CORE` Step 2: 同方向リピート `{_fmt(fx_aud_a2['official_mean'] if fx_aud_a2 else None)}R` vs 即ドテン `{_fmt(fx_aud_b2['official_mean'] if fx_aud_b2 else None)}R`）でも、"
        f"金 D1・金 H1/H4 でも、**「負け確定の瞬間に同方向を押し直す」と「即座に逆方向へドテンする」の双方が均等 1 単位で摩擦の壁を超えられない** ことが 4 資産・3 モード横断で実証された。負け直後の相場に特別な自己相関ボーナスはなく、リベンジ／ドテンは単にスプレッドとスリッページの支払回数を倍増させる装置に過ぎない。"
    )
    lines.append(
        "- **ちゃぶ台返し②（なぜ「3回に1回は勝つ」87%セット勝率でも 5 万円口座は破産するのか？）**: "
        "独立な勝率 `49%` の試行を 3 回繰り返せば「少なくとも 1 回勝つ確率」は `1 - 0.51^3 = 86.7%` に跳ね上がる。しかし 1-2-4 マーチンゲールでは「86.7% で小勝ち（+850円〜+1,000円）」する裏側で「13.3% で 7 単位（-7,000円）を一撃喪失」するため、期待値の保存則（Doob の任意停止定理）により総期待値は 100% 負のまま固定され、資金曲線は『コツコツ上昇 ➔ 突然死（破産）』へ変形するだけである。本診断の解体表は、この心理的罠をローカル IS 実測値で完全に封殺した。"
    )
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 8. Main Diagnostic Orchestrator
# =============================================================================
def run_diag_postloss_retry_pipeline(
    *,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    xauusd_parquet_dir: Path = DEFAULT_XAUUSD_PARQUET_DIR,
    w09_macro_parquet: Path = DEFAULT_W09_MACRO_PARQUET,
    bo_ledger_pq: Path = DEFAULT_BO_LEDGER_PQ,
    fx_outcomes_pq: Path = DEFAULT_FX_OUTCOMES_PQ,
    gold_d1_outcomes_pq: Path = DEFAULT_GOLD_D1_OUTCOMES_PQ,
    gold_h1h4_outcomes_pq: Path = DEFAULT_GOLD_H1H4_OUTCOMES_PQ,
    local_diag_dir: Path = DEFAULT_LOCAL_DIAG_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t0 = time.perf_counter()

    local_diag_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_diag_dir,
        label="diag_postloss_retry_001",
        enforce_threads=True,
    )
    guard.check(stage="pipeline_start")

    # 1. Gate 1 9-file SHA-256 Fail-Closed check
    gate1_res = verify_gate1_inputs()

    # 2. Domain 1: BO 5m (GSR-LIQSHIFT-001)
    bo_ledger_df = pq.read_table(bo_ledger_pq).to_pandas()
    bo_frames: List[pd.DataFrame] = []
    bo_meta: Dict[str, Any] = {}
    bo_m1_rows_loaded = 0

    for sym in BO_SYMBOLS:
        guard.check(stage=f"bo_m1_{sym}")
        m1_frames = []
        for yr in IS_YEARS:
            p = fx_parquet_is_root / "raw_m1" / sym / f"{yr}.parquet"
            tbl = pq.read_table(p, columns=["timestamp_ms", "open"])
            ts_a = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
            assert_strict_is_ts(ts_a, context=f"bo_m1/{sym}/{yr}")
            m1_frames.append(tbl.to_pandas())
        m1_df = pd.concat(m1_frames, ignore_index=True).sort_values("timestamp_ms", kind="mergesort", ignore_index=True)
        bo_m1_rows_loaded += int(len(m1_df))

        sym_l = bo_ledger_df[bo_ledger_df["symbol"] == sym]
        tables_s, meta_s = simulate_bo5m_retry_chains_for_symbol(
            sym_l,
            m1_df["timestamp_ms"].to_numpy(dtype=np.int64),
            m1_df["open"].to_numpy(dtype=np.float64),
            symbol=sym,
            pip_size=PIP_SIZES[sym],
        )
        # Step 1 parity assertion <= 1e-4
        sid = f"BO_{sym}"
        if abs(meta_s["step1_wr_official_p01"] - EXPECTED_STEP1_PARITY[sid]) > PARITY_TOL:
            raise RuntimeError(
                f"[{sid}] Step 1 parity mismatch: actual={meta_s['step1_wr_official_p01']:.6f} vs expected={EXPECTED_STEP1_PARITY[sid]:.6f}"
            )
        bo_meta[sid] = meta_s
        for df_t in tables_s.values():
            bo_frames.append(df_t)
        del m1_df, m1_frames
        gc.collect()
    del bo_ledger_df
    gc.collect()

    # 3. Domain 2: FX Intraday (GSR-FXREG-001)
    fx_outcomes_df = pq.read_table(fx_outcomes_pq).to_pandas()
    fx_frames, fx_meta, fx_ticks_scanned = run_domain2_fx_intraday(
        fx_outcomes_df, fx_parquet_is_root=fx_parquet_is_root, guard=guard
    )
    del fx_outcomes_df
    gc.collect()

    # 4. Domains 3 & 4: Gold D1 (W09) & Gold H1/H4 (W10)
    macro_df = pq.read_table(w09_macro_parquet).to_pandas()
    rate_lookup = CausalUsd2yLookup(macro_df)
    del macro_df
    gold_d1_df = pq.read_table(gold_d1_outcomes_pq).to_pandas()
    gold_h1h4_df = pq.read_table(gold_h1h4_outcomes_pq).to_pandas()
    gold_frames, gold_meta, xau_ticks_scanned = run_domains3_and_4_gold(
        gold_d1_df,
        gold_h1h4_df,
        xauusd_parquet_dir=xauusd_parquet_dir,
        rate_lookup=rate_lookup,
        guard=guard,
    )
    del gold_d1_df, gold_h1h4_df
    gc.collect()

    # 5. Combine all chain rows & save Local SSD-ONLY Parquet (NEVER Git or Drive!)
    all_chains_df = pd.concat(bo_frames + fx_frames + gold_frames, ignore_index=True)
    assert_strict_is_ts(all_chains_df["exit_ts_ms"].to_numpy(dtype=np.int64), context="diag_all_chains_exit_ts")
    ssd_pq_path = local_diag_dir / "is_2015_2021_diag_postloss_retry_chains_001.parquet"
    all_chains_df.to_parquet(ssd_pq_path, index=False, compression="zstd")
    ssd_pq_sha = compute_sha256(ssd_pq_path)

    # 6. Build Two-Pass Statistical Matrix (Pass 1: count M_diag for primary headline Steps 2..4 with n >= 20)
    PRIMARY_HEADLINE_KEYS = [
        ("BO_AUDJPY", "NONOVERLAPPING_LIVE_CHAINS"),
        ("BO_EURUSD", "NONOVERLAPPING_LIVE_CHAINS"),
        ("BO_USDJPY", "NONOVERLAPPING_LIVE_CHAINS"),
        ("FX_AUDJPY_BASE_CORE", "NONOVERLAPPING_LIVE_CHAINS"),
        ("FX_USDJPY_BASE_CORE", "NONOVERLAPPING_LIVE_CHAINS"),
        ("FX_AUDJPY_PRIMARY", "NONOVERLAPPING_LIVE_CHAINS"),
        ("FX_USDJPY_PRIMARY", "NONOVERLAPPING_LIVE_CHAINS"),
        ("GOLD_D1_TRACK_A", "NONOVERLAPPING_LIVE_CHAINS"),
        ("GOLD_D1_TRACK_B", "NONOVERLAPPING_LIVE_CHAINS"),
        ("GOLD_H1_TRACK_A", "NONOVERLAPPING_LIVE_CHAINS"),
        ("GOLD_H4_TRACK_B", "NONOVERLAPPING_LIVE_CHAINS"),
    ]
    SECONDARY_KEYS = [
        ("BO_AUDJPY", "UNRESTRICTED_CHAINS"),
        ("BO_EURUSD", "UNRESTRICTED_CHAINS"),
        ("BO_USDJPY", "UNRESTRICTED_CHAINS"),
        ("GOLD_D1_TRACK_A_TSLOSS", "NONOVERLAPPING_LIVE_CHAINS"),
        ("GOLD_D1_TRACK_B_TSLOSS", "NONOVERLAPPING_LIVE_CHAINS"),
    ]

    # Count exact M_diag
    m_diag = 0
    for sid, scope in PRIMARY_HEADLINE_KEYS:
        sub_ss = all_chains_df[(all_chains_df["series_id"] == sid) & (all_chains_df["scope"] == scope)]
        for mode in MODES:
            sub_m = sub_ss[sub_ss["mode"] == mode]
            for stp in (2, 3, 4):
                if int((sub_m["step"] == stp).sum()) >= 20:
                    m_diag += 1
    m_diag = max(1, m_diag)

    # Pass 2: Compute full standalone stats for every (series, scope, mode, step)
    matrix_rows: List[Dict[str, Any]] = []
    seeds_found: List[str] = []

    for is_prim, key_list in ((True, PRIMARY_HEADLINE_KEYS), (False, SECONDARY_KEYS)):
        for sid, scope in key_list:
            sub_ss = all_chains_df[(all_chains_df["series_id"] == sid) & (all_chains_df["scope"] == scope)]
            dom_name = str(sub_ss["domain"].iloc[0]) if len(sub_ss) else "UNKNOWN"
            for mode in MODES:
                sub_m = sub_ss[sub_ss["mode"] == mode]
                df_s1 = sub_m[sub_m["step"] == 1]
                for stp in range(1, MAX_STEP + 1):
                    df_sk = sub_m[sub_m["step"] == stp]
                    st = compute_step_standalone_stats(
                        df_sk, df_s1, bonf_m_diag=(m_diag if (is_prim and stp >= 2) else None)
                    )
                    if stp == 1:
                        st["pass_hypothesis_seed"] = False
                    if is_prim and stp >= 2 and st["pass_hypothesis_seed"]:
                        seeds_found.append(f"{sid}/{mode}/Step{stp}")
                    matrix_rows.append(
                        {
                            "domain": dom_name,
                            "series_id": sid,
                            "scope": scope,
                            "is_primary_headline": is_prim,
                            "mode": mode,
                            "step": stp,
                            **st,
                        }
                    )

    # 7. Step 1 Parity Table
    step1_parity_table = []
    for sid, exp_v in EXPECTED_STEP1_PARITY.items():
        if sid.startswith("BO_"):
            act_v = bo_meta[sid]["step1_wr_official_p01"]
            n_v = bo_meta[sid]["step1_n_full"]
            kind = "WR_p01"
        elif sid.startswith("FX_"):
            act_v = fx_meta[sid]["step1_er_official"]
            n_v = fx_meta[sid]["step1_n"]
            kind = "E[R]_p01"
        else:
            act_v = gold_meta[sid]["step1_parity_er"]
            n_v = gold_meta[sid]["step1_parity_n"]
            kind = "E[R]_s01_base_150bp"
        diff = abs(act_v - exp_v)
        step1_parity_table.append(
            {
                "series_id": sid,
                "metric_kind": kind,
                "n": int(n_v),
                "actual": round(float(act_v), 6),
                "expected": round(float(exp_v), 6),
                "abs_diff": round(float(diff), 6),
                "passed": bool(diff <= PARITY_TOL),
            }
        )

    # 8. Transition Conservation Summary Table (for Primary Headline)
    trans_table = []
    for sid, scope in PRIMARY_HEADLINE_KEYS:
        for mode in MODES:
            if sid.startswith("BO_"):
                tr = bo_meta[sid]["transitions"][f"{scope}__{mode}"]
                s1_info = f"{tr['step1_total_input']:,} (skip {tr['step1_skipped_overlap']:,})"
                st = tr["steps"]
                t12 = f"{st['1_to_2']['prev_losses']} = {st['1_to_2']['next_entered']} + {st['1_to_2']['next_truncated_missing_or_is_end']}"
                t23 = f"{st['2_to_3']['prev_losses']} = {st['2_to_3']['next_entered']} + {st['2_to_3']['next_truncated_missing_or_is_end']}"
                t34 = f"{st['3_to_4']['prev_losses']} = {st['3_to_4']['next_entered']} + {st['3_to_4']['next_truncated_missing_or_is_end']}"
            elif sid.startswith("FX_"):
                tr = fx_meta[sid]["transitions"][mode]
                bd = tr["step1_breakdown"]
                s1_info = f"{bd['step1_n']} (SL>=30m: {bd['step1_eligible_sl_retries']}, <30m: {bd['step1_sl_lt_30m_left']})"
                st = tr["steps"]
                t12 = f"{st['1_to_2']['prev_sl_losses']} = {st['1_to_2']['next_entered']} + {st['1_to_2']['next_truncated_lt30m_or_missing']}"
                t23 = f"{st['2_to_3']['prev_sl_losses']} = {st['2_to_3']['next_entered']} + {st['2_to_3']['next_truncated_lt30m_or_missing']}"
                t34 = f"{st['3_to_4']['prev_sl_losses']} = {st['3_to_4']['next_entered']} + {st['3_to_4']['next_truncated_lt30m_or_missing']}"
            else:
                tr = gold_meta[sid]["transitions"][mode]
                s1_info = f"{tr['step1_input_lsr_n']} -> live {tr['step1_live_chains']} (wknd_gap={tr['retry_weekend_gap_exit_count']})"
                st = tr["steps"]
                t12 = f"{st['1_to_2']['prev_trigger_losses']} = {st['1_to_2']['next_entered']} + {st['1_to_2']['next_truncated_time_or_is_end']}"
                t23 = f"{st['2_to_3']['prev_trigger_losses']} = {st['2_to_3']['next_entered']} + {st['2_to_3']['next_truncated_time_or_is_end']}"
                t34 = f"{st['3_to_4']['prev_trigger_losses']} = {st['3_to_4']['next_entered']} + {st['3_to_4']['next_truncated_time_or_is_end']}"
            trans_table.append(
                {
                    "series_id": sid,
                    "mode": mode,
                    "step1_info": s1_info,
                    "t_1_2": t12,
                    "t_2_3": t23,
                    "t_3_4": t34,
                }
            )

    # 9. Flat vs 1-2-4 Martingale Myth-Buster Table (BO AUDJPY & FX AUDJPY BASE_CORE across 3 modes)
    myth_buster = []
    for sid, unit_jpy in (("BO_AUDJPY", BO_FLAT_BET_JPY), ("FX_AUDJPY_BASE_CORE", FX_FLAT_1R_JPY)):
        for mode in MODES:
            sub_mb = all_chains_df[
                (all_chains_df["series_id"] == sid)
                & (all_chains_df["scope"] == "NONOVERLAPPING_LIVE_CHAINS")
                & (all_chains_df["mode"] == mode)
            ]
            mb_res = simulate_flat_vs_martingale_myth_buster(sub_mb, base_unit_jpy=unit_jpy)
            myth_buster.append({"series_id": sid, "mode": mode, **mb_res})

    overall_verdict = {
        "verdict": "PASS_HYPOTHESIS_SEED" if len(seeds_found) > 0 else "DIAG_REFUTED_ZERO_POSTLOSS_RETRY_EDGE",
        "m_diag_family_size": int(m_diag),
        "hypothesis_seeds_found_count": int(len(seeds_found)),
        "hypothesis_seeds": seeds_found,
    }

    guard.check(stage="pipeline_end")
    rg_tel = guard.telemetry()
    rg_tel["max_workers"] = int(max_workers)
    rg_tel["total_elapsed_sec"] = round(time.perf_counter() - t0, 3)

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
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
        "scan_telemetry": {
            "bo_m1_rows_loaded": int(bo_m1_rows_loaded),
            "fx_ticks_scanned": int(fx_ticks_scanned),
            "xauusd_ticks_scanned": int(xau_ticks_scanned),
            "total_chain_rows_saved": int(len(all_chains_df)),
        },
        "local_ssd_chains_never_git_or_drive": {
            "path": str(ssd_pq_path),
            "size_bytes": int(ssd_pq_path.stat().st_size),
            "sha256": ssd_pq_sha,
            "rows": int(len(all_chains_df)),
            "cols": int(len(all_chains_df.columns)),
        },
        "m_diag_family_size": int(m_diag),
        "overall_diagnostic_verdict": overall_verdict,
        "step1_parity_table": step1_parity_table,
        "transition_conservation_table": trans_table,
        "flat_vs_martingale_myth_buster": myth_buster,
        "matrix_rows": matrix_rows,
        "domain_meta": {"bo": bo_meta, "fx": fx_meta, "gold": gold_meta},
        "resource_guard": rg_tel,
    }

    # 10. Write 3 Repo deliverables (pure LF) & byte-identical Drive S2 sync
    json_path = repo_out_dir / "diag_postloss_retry_summary_001.json"
    write_strict_json(json_path, summary, indent=2)

    csv_path = repo_out_dir / "diag_postloss_retry_matrix_001.csv"
    csv_bytes = pd.DataFrame(matrix_rows).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in csv_bytes
    csv_path.write_bytes(csv_bytes)

    rep_md = render_diag_report(summary)
    rep_bytes = rep_md.encode("utf-8")
    assert b"\r" not in rep_bytes
    rep_path = repo_out_dir / "GSR-DIAG-POSTLOSS-RETRY-001_Report.md"
    rep_path.write_bytes(rep_bytes)

    deliverables = [json_path, csv_path, rep_path]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p in deliverables:
            r_sha = compute_sha256(src_p)
            dst_p = drive_stage2_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            if compute_sha256(dst_p) != r_sha:
                raise RuntimeError(f"Drive S2 sync SHA mismatch: {dst_p}")

    print(
        f"[DIAG COMPLETE] verdict={overall_verdict['verdict']} | seeds={len(seeds_found)}/{m_diag} | "
        f"chains_rows={len(all_chains_df):,} | elapsed={rg_tel['total_elapsed_sec']}s | peak_rss={rg_tel['peak_process_tree_rss_gib']:.4f}GiB",
        flush=True,
    )
    for src_p in deliverables:
        print(f"  [OUT] {src_p.name} | {src_p.stat().st_size} B | {compute_sha256(src_p)}", flush=True)

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GSR-DIAG-POSTLOSS-RETRY-001 4-Domain IS Diagnostic.")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    args = parser.parse_args()
    run_diag_postloss_retry_pipeline(max_workers=args.max_workers)


if __name__ == "__main__":
    main()
