#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tools/export_historical_detailed_stats_is.py

TASK_A of Order GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT:
Export 100% measured (zero-fabrication) historical IS (2015-2021) detailed statistics
for spreadsheet ingestion:
  1. historical_monthly_winrates_is.csv       (Monthly WR, EV, PnL, max win/loss streaks)
  2. historical_streak_histogram_is.csv       (Exact RLE win/loss streak frequency distribution)
  3. historical_drawdown_points_is.csv        (Top 5 non-overlapping DD points in OFFICIAL_50K_RUIN_STOP
                                               & CONTINUOUS_UNBOUNDED_ALL modes)
  4. historical_detailed_stats_manifest_is.json (Discovery audit, Stage 2 reconciliation, SHA-256)

ABSOLUTE INVARIANTS:
- OOS PHYSICAL LOCK (oos_locked=True, oos_rows_inspected=0):
  * Reads ONLY IS M1 Parquet files under C:\\GSR_EdgeDiscovery\\data\\parquet_is (2015..2021).
  * NEVER reads raw CSV M1/tick archives or any oos_2022_2026_* ledger.
  * Runs gsr_audit_core.contracts.assert_is_only(..., allow_pre_is=False) on EVERY loaded M1 Parquet
    and EVERY ledger timestamp column.
- DIRECT USE OF FROZEN gsr_audit_core v1.0 (EPS=1e-9, PAYOFF=1.85, simulate_bo_standard, ResourceGuard).
- STRICT CONSERVATION LAWS:
  * sum(monthly n) == N, sum(monthly wins) == total_wins
  * RLE: sum(k * count_k for WIN) == total_wins AND sum(k * count_k for LOSE) == total_losses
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

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import argparse
import gc
import platform
import shutil
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import gsr_audit_core
from gsr_audit_core.capital_sim import simulate_bo_standard, validate_official_eligibility
from gsr_audit_core.contracts import (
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
    series_to_epoch_ms,
)
from gsr_audit_core.integrity import compute_sha256, dumps_strict_json, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stats_engine import classify_bo_outcomes, compute_bo_stats

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Reconciliation References
# =============================================================================
ORDER_ID = "GSR-2027W02-S1-EVTOPEN-001-AND-LEDGER-EXPORT"
TASK_ID = "TASK_A_HISTORICAL_DETAILED_LEDGER_EXPORT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS = tuple(range(2015, 2022))
SUPPORTED_IS_PARQUET_SYMBOLS = ("AUDJPY", "EURUSD", "USDJPY")

PRIMARY_FRICTION_PIPS = 0.1
FRICTION_LABEL = "+0.1p"
INITIAL_CAPITAL_JPY = 50_000.0
STAKE_JPY = 1_000.0
MAX_DD_LIMIT_PCT = 25.0
TOP_K_DD_EPISODES = 5

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_PARQUET_MANIFEST_PATH = DEFAULT_PARQUET_IS_ROOT / "parquet_is_manifest.json"
EXPECTED_PARQUET_MANIFEST_SHA256 = "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7"

DEFAULT_DRIVE_STAGE1_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w02" / "historical_ledger_exports"
DEFAULT_DRIVE_STAGE3_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\執行監査・週次総括・Git資産整理"
)

REQUIRED_LOCAL_LEDGERS: Tuple[Dict[str, Any], ...] = (
    {
        "case_id": "GSR-2027W02",
        "candidate_id": "GSR-LIQSHIFT-001",
        "path": Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w02\is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet"),
        "expected_sha256": "eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd",
        "symbols": ("AUDJPY", "EURUSD", "USDJPY"),
    },
    {
        "case_id": "GSR-2027W01",
        "candidate_id": "GSR-CROSSLL-001",
        "path": Path(r"C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv"),
        "expected_sha256": "d84d1869779e32fb9b815c86f8e5a33e1097b8ec55fad4f02ef2dc54b381c28c",
        "symbols": ("AUDJPY",),
    },
    {
        "case_id": "GSR-2026W52",
        "candidate_id": "GSR-VOLBRK-001",
        "path": Path(r"C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv"),
        "expected_sha256": "ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c",
        "symbols": ("AUDJPY", "EURUSD", "USDJPY"),
    },
)

# Exact Stage 2 confirmed references (under permanent EPS=1e-9 rule)
STAGE2_EXACT_RECONCILIATION_REFS: Dict[Tuple[str, str, str], Dict[str, Any]] = {
    ("GSR-2027W02", "GSR-LIQSHIFT-001", "AUDJPY"): {"n": 38_133, "wins_p01": 19_080, "strict_exact_wins": True},
    ("GSR-2027W02", "GSR-LIQSHIFT-001", "EURUSD"): {"n": 36_460, "wins_p01": 17_726, "strict_exact_wins": True},
    ("GSR-2027W02", "GSR-LIQSHIFT-001", "USDJPY"): {"n": 42_595, "wins_p01": 20_857, "strict_exact_wins": True},
    ("GSR-2027W01", "GSR-CROSSLL-001", "AUDJPY"): {"n": 148_944, "wins_p01": 69_413, "strict_exact_wins": True},
    # W52 JSON was generated before permanent EPS=1e-9 draw=LOSE; N and +0.0p wins match identically,
    # while +0.1p wins under EPS=1e-9 strictly demote IEEE-754 ~0.10p ties to DRAW_AS_LOSE.
    ("GSR-2026W52", "GSR-VOLBRK-001", "AUDJPY"): {"n": 26_345, "wins_p00_ref": 12_158, "strict_exact_wins": False},
    ("GSR-2026W52", "GSR-VOLBRK-001", "EURUSD"): {"n": 34_055, "wins_p00_ref": 15_841, "strict_exact_wins": False},
    ("GSR-2026W52", "GSR-VOLBRK-001", "USDJPY"): {"n": 33_577, "wins_p00_ref": 15_794, "strict_exact_wins": False},
    ("GSR-2026W48", "GSR-TKYFIX-002_IS_PURE_STRONG", "USDJPY"): {"n": 360, "strict_exact_wins": False},
}


# =============================================================================
# 2. Pure Calculation Engines (RLE Streaks, Monthly Aggregation, DD Episodes)
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, context: str) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=False, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}")


def compute_max_streaks_bool(wins_mask: np.ndarray) -> Tuple[int, int]:
    """Return (max_win_streak, max_loss_streak) for a 1D boolean wins array."""
    arr = np.asarray(wins_mask, dtype=bool).ravel()
    if arr.size == 0:
        return 0, 0
    max_w = 0
    max_l = 0
    cur_w = 0
    cur_l = 0
    for v in arr.tolist():
        if v:
            cur_w += 1
            cur_l = 0
            if cur_w > max_w:
                max_w = cur_w
        else:
            cur_l += 1
            cur_w = 0
            if cur_l > max_l:
                max_l = cur_l
    return max_w, max_l


def compute_rle_streak_histogram(
    wins_mask: np.ndarray,
    entry_ts_utc: Sequence[str],
    *,
    case_id: str,
    candidate_id: str,
    symbol: str,
    friction: str = FRICTION_LABEL,
) -> List[Dict[str, Any]]:
    """
    Exact Run-Length Encoding (RLE) streak histogram for WIN and LOSE runs.
    Asserts strict conservation:
      sum(k * occurrence_count for WIN)  == total_wins
      sum(k * occurrence_count for LOSE) == total_losses
    """
    arr = np.asarray(wins_mask, dtype=bool).ravel()
    n = int(arr.size)
    if n != len(entry_ts_utc):
        raise ValueError("wins_mask and entry_ts_utc must have equal length.")
    if n == 0:
        return []

    total_wins = int(np.sum(arr))
    total_losses = n - total_wins

    # Vectorized RLE boundaries
    change_idx = np.flatnonzero(arr[1:] != arr[:-1]) + 1
    starts = np.concatenate((np.array([0], dtype=np.int64), change_idx))
    ends = np.concatenate((change_idx, np.array([n], dtype=np.int64)))
    run_vals = arr[starts]
    run_lens = (ends - starts).astype(np.int64)

    rows: List[Dict[str, Any]] = []
    for st_type, target_val, total_type_trades in (
        ("WIN", True, total_wins),
        ("LOSE", False, total_losses),
    ):
        type_mask = run_vals == target_val
        if not bool(np.any(type_mask)):
            assert total_type_trades == 0
            continue

        t_starts = starts[type_mask]
        t_ends = ends[type_mask]
        t_lens = run_lens[type_mask]

        max_len = int(np.max(t_lens))
        first_max_pos = int(np.argmax(t_lens))
        max_start_utc = str(entry_ts_utc[int(t_starts[first_max_pos])])
        max_end_utc = str(entry_ts_utc[int(t_ends[first_max_pos]) - 1])

        uniq_k, counts_k = np.unique(t_lens, return_counts=True)
        trades_check = 0
        for k_val, cnt_val in zip(uniq_k.tolist(), counts_k.tolist()):
            tot_in_k = int(k_val) * int(cnt_val)
            trades_check += tot_in_k
            rows.append(
                {
                    "case_id": case_id,
                    "candidate_id": candidate_id,
                    "symbol": symbol,
                    "friction": friction,
                    "streak_type": st_type,
                    "streak_length_k": int(k_val),
                    "occurrence_count": int(cnt_val),
                    "total_trades_in_streak": tot_in_k,
                    "share_of_type_trades_pct": round((tot_in_k / total_type_trades) * 100.0, 4),
                    "max_streak_for_series": max_len,
                    "max_streak_start_utc": max_start_utc,
                    "max_streak_end_utc": max_end_utc,
                }
            )

        if trades_check != total_type_trades:
            raise RuntimeError(
                f"[{case_id}/{candidate_id}/{symbol}] RLE conservation failed for {st_type}: "
                f"sum(k*count)={trades_check} != {total_type_trades}"
            )

    return rows


def compute_monthly_winrates(
    net_pips: np.ndarray,
    entry_ts_ms: np.ndarray,
    *,
    case_id: str,
    candidate_id: str,
    symbol: str,
    friction: str = FRICTION_LABEL,
    stake_jpy: float = STAKE_JPY,
    payoff: float = PAYOFF,
    eps: float = EPS,
) -> List[Dict[str, Any]]:
    """
    Monthly breakdown (YYYY-MM UTC) with exact population & win/loss conservation assertions.
    """
    arr = np.asarray(net_pips, dtype=np.float64).ravel()
    ts = np.asarray(entry_ts_ms, dtype=np.int64).ravel()
    n_total = int(arr.size)
    if n_total == 0:
        return []

    wins_all, draws_all, _ = classify_bo_outcomes(arr, eps=eps)
    total_wins = int(np.sum(wins_all))
    total_draws = int(np.sum(draws_all))
    total_strict_losses = n_total - total_wins - total_draws

    ym_ser = pd.to_datetime(ts, unit="ms", utc=True).strftime("%Y-%m")
    win_pnl = float(stake_jpy) * (float(payoff) - 1.0)
    loss_pnl = -float(stake_jpy)

    df_tmp = pd.DataFrame(
        {
            "year_month": ym_ser,
            "win": wins_all,
            "draw": draws_all,
        }
    )

    rows: List[Dict[str, Any]] = []
    sum_n = 0
    sum_w = 0
    sum_sl = 0
    sum_dr = 0

    for ym, grp in df_tmp.groupby("year_month", sort=True):
        w_m = grp["win"].to_numpy(dtype=bool)
        d_m = grp["draw"].to_numpy(dtype=bool)
        n_m = int(w_m.size)
        w_cnt = int(np.sum(w_m))
        d_cnt = int(np.sum(d_m))
        sl_cnt = n_m - w_cnt - d_cnt
        assert w_cnt + sl_cnt + d_cnt == n_m

        wr_m = w_cnt / n_m
        ev_m = wr_m * (float(payoff) - 1.0) - (1.0 - wr_m)
        pnl_m = w_cnt * win_pnl + (n_m - w_cnt) * loss_pnl
        max_ws, max_ls = compute_max_streaks_bool(w_m)

        sum_n += n_m
        sum_w += w_cnt
        sum_sl += sl_cnt
        sum_dr += d_cnt

        rows.append(
            {
                "case_id": case_id,
                "candidate_id": candidate_id,
                "symbol": symbol,
                "friction": friction,
                "year_month": str(ym),
                "n": n_m,
                "wins": w_cnt,
                "strict_losses": sl_cnt,
                "draws_as_lose": d_cnt,
                "win_rate_pct": round(wr_m * 100.0, 4),
                "ev": round(ev_m, 6),
                "monthly_pnl_jpy": round(pnl_m, 2),
                "monthly_max_win_streak": max_ws,
                "monthly_max_loss_streak": max_ls,
            }
        )

    if not (sum_n == n_total and sum_w == total_wins and sum_sl == total_strict_losses and sum_dr == total_draws):
        raise RuntimeError(
            f"[{case_id}/{candidate_id}/{symbol}] Monthly conservation failed: "
            f"n={sum_n}/{n_total}, w={sum_w}/{total_wins}, sl={sum_sl}/{total_strict_losses}, d={sum_dr}/{total_draws}"
        )
    return rows


def extract_top_drawdown_episodes(
    equity_curve: np.ndarray,
    wins_executed: np.ndarray,
    entry_ts_utc_executed: Sequence[str],
    *,
    case_id: str,
    candidate_id: str,
    symbol: str,
    friction: str,
    sim_mode: str,
    ruin_flag_series: bool,
    ruin_trade_idx_series: Optional[int],
    ruin_utc_series: str,
    top_k: int = TOP_K_DD_EPISODES,
) -> List[Dict[str, Any]]:
    """
    Extract Top K non-overlapping peak-update drawdown episodes from equity_curve[0..M]
    where equity_curve[0] is initial capital before trade 0 and equity_curve[i+1] is equity after trade i.
    """
    eq = np.asarray(equity_curve, dtype=np.float64).ravel()
    w = np.asarray(wins_executed, dtype=bool).ravel()
    m = int(w.size)
    if eq.size != m + 1 or len(entry_ts_utc_executed) != m:
        raise ValueError(f"Shape mismatch: eq={eq.size}, wins={m}, ts={len(entry_ts_utc_executed)}")
    if m == 0:
        return []

    episodes: List[Dict[str, Any]] = []
    peak_val = float(eq[0])
    peak_pos = 0
    trough_val = peak_val
    trough_pos = 0

    def _finalize_episode(rec_pos: Optional[int]) -> None:
        if trough_val >= peak_val:
            return
        dd_jpy = peak_val - trough_val
        dd_pct = (dd_jpy / peak_val) * 100.0 if peak_val > 0.0 else 0.0
        if sim_mode == "OFFICIAL_50K_RUIN_STOP":
            dd_pct = min(dd_pct, 100.0)

        seg_wins = w[peak_pos:trough_pos]
        seg_n = int(seg_wins.size)
        seg_wr_pct = (float(np.mean(seg_wins)) * 100.0) if seg_n > 0 else 0.0

        pk_trade_idx = (peak_pos - 1) if peak_pos > 0 else -1
        pk_utc = str(entry_ts_utc_executed[peak_pos - 1]) if peak_pos > 0 else f"INIT_BEFORE_{entry_ts_utc_executed[0]}"
        tr_trade_idx = trough_pos - 1
        tr_utc = str(entry_ts_utc_executed[tr_trade_idx])
        rec_utc = str(entry_ts_utc_executed[rec_pos - 1]) if rec_pos is not None else "UNRECOVERED"

        ep_ruin = bool(ruin_flag_series and rec_pos is None)
        episodes.append(
            {
                "case_id": case_id,
                "candidate_id": candidate_id,
                "symbol": symbol,
                "friction": friction,
                "sim_mode": sim_mode,
                "peak_trade_idx": pk_trade_idx,
                "peak_utc": pk_utc,
                "peak_equity_jpy": round(peak_val, 2),
                "trough_trade_idx": tr_trade_idx,
                "trough_utc": tr_utc,
                "trough_equity_jpy": round(trough_val, 2),
                "dd_jpy": round(dd_jpy, 2),
                "dd_pct_of_peak": round(dd_pct, 4),
                "dd_trades_count": seg_n,
                "dd_segment_wr_pct": round(seg_wr_pct, 4),
                "ruin_flag": ep_ruin,
                "ruin_trade_idx": ruin_trade_idx_series if ep_ruin else None,
                "ruin_utc": ruin_utc_series if ep_ruin else "",
                "recovery_utc": rec_utc,
            }
        )

    for pos in range(1, m + 1):
        val = float(eq[pos])
        if val >= peak_val:
            _finalize_episode(rec_pos=pos)
            peak_val = val
            peak_pos = pos
            trough_val = val
            trough_pos = pos
        elif val < trough_val:
            trough_val = val
            trough_pos = pos

    _finalize_episode(rec_pos=None)

    episodes.sort(key=lambda e: (e["dd_jpy"], e["dd_pct_of_peak"]), reverse=True)
    top_eps: List[Dict[str, Any]] = []
    for rank_i, ep in enumerate(episodes[:top_k], start=1):
        rec = {"dd_rank": rank_i, **ep}
        top_eps.append(rec)
    return top_eps


def compute_drawdown_points_both_modes(
    net_pips: np.ndarray,
    entry_ts_utc: Sequence[str],
    *,
    case_id: str,
    candidate_id: str,
    symbol: str,
    friction: str = FRICTION_LABEL,
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    stake_jpy: float = STAKE_JPY,
    payoff: float = PAYOFF,
    eps: float = EPS,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Compute Top 5 DD episodes under BOTH:
      1. OFFICIAL_50K_RUIN_STOP   (gsr_audit_core.capital_sim.simulate_bo_standard)
      2. CONTINUOUS_UNBOUNDED_ALL (unbounded cumulative PnL across all N trades)
    """
    arr = np.asarray(net_pips, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return [], {}

    # Mode 1: OFFICIAL_50K_RUIN_STOP via frozen gsr_audit_core.capital_sim
    cap = simulate_bo_standard(
        arr,
        is_wins_mask=False,
        stake_jpy=stake_jpy,
        initial_capital_jpy=initial_capital_jpy,
        payoff=payoff,
        eps=eps,
        max_dd_limit_pct=MAX_DD_LIMIT_PCT,
    )
    if not validate_official_eligibility(cap, label=f"{case_id}/{candidate_id}/{symbol}"):
        raise RuntimeError("simulate_bo_standard failed official eligibility validation.")

    wins_all, _, _ = classify_bo_outcomes(arr, eps=eps)
    exec_n = int(cap["executed_trades"])
    ruin_flag = bool(cap["ruined"])
    halt_idx = cap["halt_trade_index"]
    # When ruined via insufficient balance at halt_idx (0-indexed skipped trade), last executed trade was halt_idx-1
    if ruin_flag and halt_idx is not None and halt_idx > 0:
        ruin_utc = str(entry_ts_utc[min(int(halt_idx) - 1, n - 1)])
    elif ruin_flag and exec_n > 0:
        ruin_utc = str(entry_ts_utc[exec_n - 1])
    else:
        ruin_utc = ""

    ep_official = extract_top_drawdown_episodes(
        np.asarray(cap["equity_curve_jpy"], dtype=np.float64),
        wins_all[:exec_n],
        entry_ts_utc[:exec_n],
        case_id=case_id,
        candidate_id=candidate_id,
        symbol=symbol,
        friction=friction,
        sim_mode="OFFICIAL_50K_RUIN_STOP",
        ruin_flag_series=ruin_flag,
        ruin_trade_idx_series=halt_idx,
        ruin_utc_series=ruin_utc,
    )

    # Mode 2: CONTINUOUS_UNBOUNDED_ALL
    win_pnl = float(stake_jpy) * (float(payoff) - 1.0)
    loss_pnl = -float(stake_jpy)
    pnl_all = np.where(wins_all, win_pnl, loss_pnl).astype(np.float64)
    eq_unbounded = np.empty(n + 1, dtype=np.float64)
    eq_unbounded[0] = float(initial_capital_jpy)
    eq_unbounded[1:] = float(initial_capital_jpy) + np.cumsum(pnl_all, dtype=np.float64)

    ep_unbounded = extract_top_drawdown_episodes(
        eq_unbounded,
        wins_all,
        entry_ts_utc,
        case_id=case_id,
        candidate_id=candidate_id,
        symbol=symbol,
        friction=friction,
        sim_mode="CONTINUOUS_UNBOUNDED_ALL",
        ruin_flag_series=False,
        ruin_trade_idx_series=None,
        ruin_utc_series="",
    )

    dd_summary = {
        "official_executed_trades": exec_n,
        "official_final_capital_jpy": round(float(cap["final_capital_jpy"]), 2),
        "official_max_dd_jpy": round(float(cap["max_dd_jpy"]), 2),
        "official_max_dd_pct": round(float(cap["max_dd_pct"]), 4),
        "official_ruin_flag": ruin_flag,
        "official_ruin_trade_idx": halt_idx,
        "official_ruin_utc": ruin_utc,
        "unbounded_final_equity_jpy": round(float(eq_unbounded[-1]), 2),
        "unbounded_top1_dd_jpy": ep_unbounded[0]["dd_jpy"] if ep_unbounded else 0.0,
        "unbounded_top1_peak_utc": ep_unbounded[0]["peak_utc"] if ep_unbounded else "",
        "unbounded_top1_trough_utc": ep_unbounded[0]["trough_utc"] if ep_unbounded else "",
    }
    return ep_official + ep_unbounded, dd_summary


# =============================================================================
# 3. IS M1 Parquet Loader & Historical Ledger Adapters
# =============================================================================
def load_all_is_m1_opens(parquet_is_root: Path) -> Tuple[Dict[str, Tuple[np.ndarray, np.ndarray]], Dict[str, Any]]:
    """Load ONLY IS M1 Parquet (timestamp_ms, open) for AUDJPY, EURUSD, USDJPY with strict OOS guard."""
    m1_map: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    meta: Dict[str, Any] = {}
    for sym in SUPPORTED_IS_PARQUET_SYMBOLS:
        frames = []
        max_ts = -1
        for yr in IS_YEARS:
            p = parquet_is_root / "raw_m1" / sym / f"{yr}.parquet"
            if not p.is_file():
                raise FileNotFoundError(f"Missing IS M1 Parquet: {p}")
            tbl = pq.read_table(p, columns=["timestamp_ms", "open"])
            ts_np = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
            assert_strict_is_ts(ts_np, context=f"raw_m1/{sym}/{yr}.parquet")
            if ts_np.size > 0:
                max_ts = max(max_ts, int(np.max(ts_np)))
            frames.append(tbl.to_pandas())
            del tbl
        df_m1 = pd.concat(frames, ignore_index=True)
        del frames
        df_m1["timestamp_ms"] = df_m1["timestamp_ms"].astype(np.int64)
        df_m1["open"] = df_m1["open"].astype(np.float64)
        if not df_m1["timestamp_ms"].is_monotonic_increasing:
            df_m1 = df_m1.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)
        m1_map[sym] = (
            df_m1["timestamp_ms"].to_numpy(dtype=np.int64, copy=True),
            df_m1["open"].to_numpy(dtype=np.float64, copy=True),
        )
        meta[sym] = {"rows": int(len(df_m1)), "max_ts_ms": max_ts, "oos_verified_lt_2022": bool(max_ts < OOS_START_MS)}
        del df_m1
        gc.collect()
    return m1_map, meta


def _parse_utc_series_ms(ser: pd.Series) -> np.ndarray:
    dt = pd.to_datetime(ser, utc=True)
    return series_to_epoch_ms(dt).to_numpy(dtype=np.int64)


def _normalize_direction(ser: pd.Series) -> np.ndarray:
    s = ser.astype(str).str.strip().str.upper()
    mapping = {
        "BUY": "BUY",
        "SELL": "SELL",
        "HIGH": "BUY",
        "LOW": "SELL",
        "1": "BUY",
        "+1": "BUY",
        "1.0": "BUY",
        "-1": "SELL",
        "-1.0": "SELL",
    }
    out = s.map(mapping)
    if bool(out.isna().any()):
        bad = s[out.isna()].unique()[:5].tolist()
        raise ValueError(f"Unsupported direction values: {bad}")
    return out.to_numpy(dtype=object)


def _join_raw_pips_from_m1(
    entry_ts_ms: np.ndarray,
    expiry_ts_ms: np.ndarray,
    directions: np.ndarray,
    symbol: str,
    m1_ts: np.ndarray,
    m1_op: np.ndarray,
) -> Tuple[np.ndarray, int]:
    """Join Open[entry_ts_ms] and Open[expiry_ts_ms] from IS M1 Parquet and compute raw_pips."""
    assert_strict_is_ts(entry_ts_ms, context=f"join_entry/{symbol}")
    assert_strict_is_ts(expiry_ts_ms, context=f"join_expiry/{symbol}")

    idx_e = np.searchsorted(m1_ts, entry_ts_ms)
    idx_x = np.searchsorted(m1_ts, expiry_ts_ms)
    ok_e = (idx_e < m1_ts.size) & (m1_ts[np.minimum(idx_e, m1_ts.size - 1)] == entry_ts_ms)
    ok_x = (idx_x < m1_ts.size) & (m1_ts[np.minimum(idx_x, m1_ts.size - 1)] == expiry_ts_ms)
    ok = ok_e & ok_x
    n_missing = int(np.sum(~ok))

    raw = np.full(entry_ts_ms.size, np.nan, dtype=np.float64)
    if bool(np.any(ok)):
        op_e = m1_op[idx_e[ok]]
        op_x = m1_op[idx_x[ok]]
        dir_ok = directions[ok]
        pip_size = PIP_SIZES[symbol]
        raw[ok] = np.where(dir_ok == "BUY", (op_x - op_e) / pip_size, (op_e - op_x) / pip_size)
    return raw, n_missing


def _find_optional_drive_csv(drive_stage1_dir: Optional[Path], pattern: str) -> Optional[Path]:
    if drive_stage1_dir is None or not drive_stage1_dir.is_dir():
        return None
    matches = [
        p
        for p in sorted(drive_stage1_dir.rglob(pattern))
        if p.is_file()
        and not p.name.startswith("_DEPRECATED")
        and "masked" not in p.name.lower()
        and not p.name.lower().startswith("oos_")
    ]
    return matches[0] if matches else None


def discover_and_load_historical_series(
    *,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    verify_required_sha256: bool = True,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Discover and normalize all available IS historical ledgers (W02, W01, W52 required +
    W50, W48, W47, W46 optional from Drive Stage 1 folder) into uniform series dictionaries.
    """
    series_list: List[Dict[str, Any]] = []
    discovery_log: List[Dict[str, Any]] = []

    # 1. Required Local Ledgers (W02, W01, W52)
    for spec in REQUIRED_LOCAL_LEDGERS:
        p: Path = spec["path"]
        if verify_required_sha256:
            verify_sha256(p, spec["expected_sha256"], raise_on_mismatch=True)
        sha = compute_sha256(p)
        cid = spec["case_id"]
        cand = spec["candidate_id"]

        if p.suffix.lower() == ".parquet":
            df = pq.read_table(p).to_pandas()
        else:
            df = pd.read_csv(p, low_memory=False)

        raw_rows = int(len(df))
        if cid == "GSR-2027W02":
            df = df.loc[df["continuity_pass_6m"].astype(bool)].copy()
            entry_col, expiry_col = "entry_ts_ms", "expiry_ts_ms"
            ts_is_ms = True
        else:
            df = df.loc[df["has_t_plus_1_and_6_bars"].astype(bool)].copy()
            entry_col, expiry_col = "signal_confirm_utc", None
            ts_is_ms = False

        for sym in spec["symbols"]:
            sub = df.loc[df["symbol"] == sym].copy()
            e_ms = sub[entry_col].to_numpy(dtype=np.int64) if ts_is_ms else _parse_utc_series_ms(sub[entry_col])
            x_ms = sub[expiry_col].to_numpy(dtype=np.int64) if (ts_is_ms and expiry_col) else (e_ms + 300_000)
            dirs = _normalize_direction(sub["direction"])
            series_list.append(
                {
                    "case_id": cid,
                    "candidate_id": cand,
                    "symbol": sym,
                    "source_path": str(p),
                    "source_sha256": sha,
                    "entry_ts_ms": e_ms,
                    "expiry_ts_ms": x_ms,
                    "direction": dirs,
                    "filter_note": "continuity_pass_6m==True" if cid == "GSR-2027W02" else "has_t_plus_1_and_6_bars==True",
                }
            )
        discovery_log.append(
            {
                "case_id": cid,
                "candidate_id": cand,
                "required": True,
                "status": "LOADED",
                "path": str(p),
                "sha256": sha,
                "raw_rows": raw_rows,
            }
        )

    # 2. Optional Drive Ledgers (W50, W48, W47, W46)
    # 2a. W50 LDNFIX-002
    p_w50 = _find_optional_drive_csv(drive_stage1_dir, "*ldnfix002*w50*.csv")
    if p_w50 is not None:
        sha = compute_sha256(p_w50)
        df50 = pd.read_csv(p_w50, low_memory=False)
        gbp_skipped = int(np.sum(df50["symbol"] == "GBPUSD"))
        sub_eur = df50.loc[
            (df50["symbol"] == "EURUSD")
            & (df50["m1_continuity_pass"].astype(bool))
            & (df50["cohort_role"].astype(str) == "CANDIDATE")
        ].copy()
        e_ms = _parse_utc_series_ms(sub_eur["entry_utc"])
        x_ms = _parse_utc_series_ms(sub_eur["expiry_utc"])
        dirs = _normalize_direction(sub_eur["direction"])
        series_list.append(
            {
                "case_id": "GSR-2026W50",
                "candidate_id": "GSR-LDNFIX-002_IS",
                "symbol": "EURUSD",
                "source_path": str(p_w50),
                "source_sha256": sha,
                "entry_ts_ms": e_ms,
                "expiry_ts_ms": x_ms,
                "direction": dirs,
                "filter_note": "EURUSD & m1_continuity_pass==True & cohort_role==CANDIDATE (GBPUSD skipped: not in 42 IS Parquet)",
            }
        )
        discovery_log.append(
            {
                "case_id": "GSR-2026W50",
                "candidate_id": "GSR-LDNFIX-002_IS",
                "required": False,
                "status": "LOADED_PARTIAL_SYMBOLS",
                "path": str(p_w50),
                "sha256": sha,
                "raw_rows": int(len(df50)),
                "loaded_eurusd_candidate_rows": int(len(sub_eur)),
                "skipped_gbpusd_rows_outside_42parquet": gbp_skipped,
            }
        )
    else:
        discovery_log.append({"case_id": "GSR-2026W50", "required": False, "status": "NOT_FOUND"})

    # 2b. W48 TKYFIX-002 PURE_STRONG (USDJPY, n=360)
    p_w48 = _find_optional_drive_csv(drive_stage1_dir, "is_2015_2021_opportunity_ledger_gsr_2026w48.csv")
    if p_w48 is not None:
        sha = compute_sha256(p_w48)
        df48 = pd.read_csv(p_w48, low_memory=False)
        sub48 = df48.loc[
            (df48["wick_rejection_grade"].astype(str) == "PURE_STRONG")
            & (df48["m1_continuity_pass"].astype(int) == 1)
        ].copy()
        dt_jst = pd.to_datetime(sub48["trade_date"].astype(str) + " " + sub48["entry_time"].astype(str)).dt.tz_localize(
            ZoneInfo("Asia/Tokyo")
        )
        e_ms = series_to_epoch_ms(dt_jst).to_numpy(dtype=np.int64)
        x_ms = e_ms + 300_000
        dirs = _normalize_direction(sub48["direction"])
        series_list.append(
            {
                "case_id": "GSR-2026W48",
                "candidate_id": "GSR-TKYFIX-002_IS_PURE_STRONG",
                "symbol": "USDJPY",
                "source_path": str(p_w48),
                "source_sha256": sha,
                "entry_ts_ms": e_ms,
                "expiry_ts_ms": x_ms,
                "direction": dirs,
                "filter_note": "USDJPY & wick_rejection_grade==PURE_STRONG & m1_continuity_pass==1 (09:55 JST -> 00:55 UTC)",
            }
        )
        discovery_log.append(
            {
                "case_id": "GSR-2026W48",
                "candidate_id": "GSR-TKYFIX-002_IS_PURE_STRONG",
                "required": False,
                "status": "LOADED",
                "path": str(p_w48),
                "sha256": sha,
                "raw_rows": int(len(df48)),
                "loaded_pure_strong_rows": int(len(sub48)),
            }
        )
    else:
        discovery_log.append({"case_id": "GSR-2026W48", "required": False, "status": "NOT_FOUND"})

    # 2c. W47 (GSR-EXHAUST-001 / GSR-SHOCKDECAY-001 / GSR-TKYFIX-001 on EURUSD/USDJPY)
    p_w47 = _find_optional_drive_csv(drive_stage1_dir, "is_2015_2021_opportunity_ledger_gsr_2026w47.csv")
    if p_w47 is not None:
        sha = compute_sha256(p_w47)
        df47 = pd.read_csv(p_w47, low_memory=False)
        sub47_all = df47.loc[
            (df47["continuity_6bar_status"].astype(str) == "PASS")
            & (df47["cohort_role"].astype(str) == "CANDIDATE")
            & (df47["symbol"].isin(SUPPORTED_IS_PARQUET_SYMBOLS))
        ].copy()
        loaded_groups = 0
        for (cand_47, sym_47), grp in sub47_all.groupby(["case_id", "symbol"], sort=True):
            e_ms = _parse_utc_series_ms(grp["expected_entry_utc"])
            x_ms = _parse_utc_series_ms(grp["expected_expiry_utc"])
            dirs = _normalize_direction(grp["direction"])
            series_list.append(
                {
                    "case_id": "GSR-2026W47",
                    "candidate_id": str(cand_47),
                    "symbol": str(sym_47),
                    "source_path": str(p_w47),
                    "source_sha256": sha,
                    "entry_ts_ms": e_ms,
                    "expiry_ts_ms": x_ms,
                    "direction": dirs,
                    "filter_note": "continuity_6bar_status==PASS & cohort_role==CANDIDATE",
                }
            )
            loaded_groups += 1
        discovery_log.append(
            {
                "case_id": "GSR-2026W47",
                "candidate_id": "GSR-2026W47_IS",
                "required": False,
                "status": "LOADED",
                "path": str(p_w47),
                "sha256": sha,
                "raw_rows": int(len(df47)),
                "loaded_candidate_rows": int(len(sub47_all)),
                "loaded_series_groups": loaded_groups,
            }
        )
    else:
        discovery_log.append({"case_id": "GSR-2026W47", "required": False, "status": "NOT_FOUND"})

    # 2d. W46 (GSR-CLIMAX-001 / GSR-PULLBACK-001 / GSR-FAKEOUT-001 on EURUSD)
    p_w46 = _find_optional_drive_csv(drive_stage1_dir, "is_2015_2021_opportunity_ledger_eurusd.csv")
    if p_w46 is not None:
        sha = compute_sha256(p_w46)
        df46 = pd.read_csv(p_w46, low_memory=False)
        sub46_all = df46.loc[df46["continuity_status"].astype(str) == "VALID_6BAR_CONTINUOUS"].copy()
        loaded_groups = 0
        for cand_46, grp in sub46_all.groupby("case_id", sort=True):
            e_ms = _parse_utc_series_ms(grp["expected_entry_utc"])
            x_ms = _parse_utc_series_ms(grp["expected_expiry_utc"])
            dirs = _normalize_direction(grp["direction"])
            series_list.append(
                {
                    "case_id": "GSR-2026W46",
                    "candidate_id": str(cand_46),
                    "symbol": "EURUSD",
                    "source_path": str(p_w46),
                    "source_sha256": sha,
                    "entry_ts_ms": e_ms,
                    "expiry_ts_ms": x_ms,
                    "direction": dirs,
                    "filter_note": "EURUSD & continuity_status==VALID_6BAR_CONTINUOUS",
                }
            )
            loaded_groups += 1
        discovery_log.append(
            {
                "case_id": "GSR-2026W46",
                "candidate_id": "GSR-2026W46_IS",
                "required": False,
                "status": "LOADED",
                "path": str(p_w46),
                "sha256": sha,
                "raw_rows": int(len(df46)),
                "loaded_valid_rows": int(len(sub46_all)),
                "loaded_series_groups": loaded_groups,
            }
        )
    else:
        discovery_log.append({"case_id": "GSR-2026W46", "required": False, "status": "NOT_FOUND"})

    return series_list, discovery_log


# =============================================================================
# 4. Main Exporter Orchestrator
# =============================================================================
def _write_lf_csv(df: pd.DataFrame, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = df.to_csv(index=False, lineterminator="\n")
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    return compute_sha256(path)


def run_historical_export_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    parquet_manifest_path: Path = DEFAULT_PARQUET_MANIFEST_PATH,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage3_dir: Optional[Path] = DEFAULT_DRIVE_STAGE3_DIR,
    verify_hashes: bool = True,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    t_start = time.perf_counter()

    if verify_hashes:
        verify_sha256(parquet_manifest_path, EXPECTED_PARQUET_MANIFEST_SHA256, raise_on_mismatch=True)

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=repo_out_dir,
        label="task_a_historical_export",
        enforce_threads=True,
    )

    monthly_rows: List[Dict[str, Any]] = []
    streak_rows: List[Dict[str, Any]] = []
    dd_rows: List[Dict[str, Any]] = []
    series_summaries: List[Dict[str, Any]] = []

    with guard:
        guard.check(stage="load_is_m1_parquets")
        m1_map, m1_meta = load_all_is_m1_opens(parquet_is_root)

        guard.check(stage="discover_ledgers")
        series_list, discovery_log = discover_and_load_historical_series(
            drive_stage1_dir=drive_stage1_dir,
            verify_required_sha256=verify_hashes,
        )

        for ser in series_list:
            cid = ser["case_id"]
            cand = ser["candidate_id"]
            sym = ser["symbol"]
            guard.check(stage=f"process_{cid}_{cand}_{sym}")

            e_ms = np.asarray(ser["entry_ts_ms"], dtype=np.int64)
            x_ms = np.asarray(ser["expiry_ts_ms"], dtype=np.int64)
            dirs = np.asarray(ser["direction"], dtype=object)

            # Strict chronological sort by entry_ts_ms
            order = np.argsort(e_ms, kind="mergesort")
            e_ms = e_ms[order]
            x_ms = x_ms[order]
            dirs = dirs[order]

            m1_ts, m1_op = m1_map[sym]
            raw_pips, n_missing = _join_raw_pips_from_m1(e_ms, x_ms, dirs, sym, m1_ts, m1_op)
            valid_mask = np.isfinite(raw_pips)
            if n_missing > 0:
                e_ms = e_ms[valid_mask]
                x_ms = x_ms[valid_mask]
                raw_pips = raw_pips[valid_mask]

            n_eval = int(raw_pips.size)
            net_p01 = (raw_pips - PRIMARY_FRICTION_PIPS).astype(np.float64)

            st00 = compute_bo_stats(raw_pips, friction_pips=0.0, payoff=PAYOFF, eps=EPS)
            st01 = compute_bo_stats(raw_pips, friction_pips=PRIMARY_FRICTION_PIPS, payoff=PAYOFF, eps=EPS)
            wins_p01, draws_p01, _ = classify_bo_outcomes(net_p01, eps=EPS)

            # Stage 2 exact reconciliation assertion where reference exists
            ref_key = (cid, cand, sym)
            recon: Dict[str, Any] = {"has_reference": False}
            if ref_key in STAGE2_EXACT_RECONCILIATION_REFS:
                ref = STAGE2_EXACT_RECONCILIATION_REFS[ref_key]
                if n_eval != ref["n"]:
                    raise RuntimeError(
                        f"Reconciliation N mismatch for {ref_key}: actual={n_eval} != expected={ref['n']}"
                    )
                if ref.get("strict_exact_wins"):
                    if int(st01["wins"]) != ref["wins_p01"]:
                        raise RuntimeError(
                            f"Reconciliation +0.1p wins mismatch for {ref_key}: "
                            f"actual={st01['wins']} != expected={ref['wins_p01']}"
                        )
                    recon = {
                        "has_reference": True,
                        "n_matched": True,
                        "wins_p01_matched": True,
                        "expected_n": ref["n"],
                        "expected_wins_p01": ref["wins_p01"],
                    }
                else:
                    p00_ok = ("wins_p00_ref" not in ref) or (int(st00["wins"]) == ref["wins_p00_ref"])
                    if not p00_ok:
                        raise RuntimeError(
                            f"Reconciliation +0.0p wins mismatch for {ref_key}: "
                            f"actual={st00['wins']} != expected={ref['wins_p00_ref']}"
                        )
                    recon = {
                        "has_reference": True,
                        "n_matched": True,
                        "wins_p00_matched": p00_ok,
                        "expected_n": ref["n"],
                        "note": "Evaluated strictly under permanent EPS=1e-9 draw=LOSE contract.",
                    }

            entry_utc_list = [t.strftime("%Y-%m-%dT%H:%M:%SZ") for t in pd.to_datetime(e_ms, unit="ms", utc=True)]

            m_rows = compute_monthly_winrates(
                net_p01, e_ms, case_id=cid, candidate_id=cand, symbol=sym, friction=FRICTION_LABEL
            )
            s_rows = compute_rle_streak_histogram(
                wins_p01, entry_utc_list, case_id=cid, candidate_id=cand, symbol=sym, friction=FRICTION_LABEL
            )
            d_rows, dd_sum = compute_drawdown_points_both_modes(
                net_p01, entry_utc_list, case_id=cid, candidate_id=cand, symbol=sym, friction=FRICTION_LABEL
            )

            monthly_rows.extend(m_rows)
            streak_rows.extend(s_rows)
            dd_rows.extend(d_rows)

            max_w_s, max_l_s = compute_max_streaks_bool(wins_p01)
            series_summaries.append(
                {
                    "case_id": cid,
                    "candidate_id": cand,
                    "symbol": sym,
                    "filter_note": ser["filter_note"],
                    "source_path": ser["source_path"],
                    "source_sha256": ser["source_sha256"],
                    "n_evaluated": n_eval,
                    "n_missing_m1_dropped": n_missing,
                    "wins_p00": int(st00["wins"]),
                    "wr_p00_pct": round(float(st00["win_rate"]) * 100.0, 4) if n_eval > 0 else None,
                    "wins_p01": int(st01["wins"]),
                    "strict_losses_p01": int(st01["losses"]) - int(st01["draws"]),
                    "draws_as_lose_p01": int(st01["draws"]),
                    "wr_p01_pct": round(float(st01["win_rate"]) * 100.0, 4) if n_eval > 0 else None,
                    "ev_p01": round(float(st01["ev"]), 6) if n_eval > 0 else None,
                    "clb_975_ev_t_p01": round(float(st01["clb_975_ev_t"]), 6) if st01["clb_975_ev_t"] is not None else None,
                    "max_win_streak_p01": max_w_s,
                    "max_loss_streak_p01": max_l_s,
                    "months_count": len(m_rows),
                    "dd_summary": dd_sum,
                    "stage2_reconciliation": recon,
                }
            )

    telemetry = guard.telemetry()
    telemetry["wall_clock_total_sec"] = round(time.perf_counter() - t_start, 4)

    # Exact column schemas per order
    monthly_cols = [
        "case_id", "candidate_id", "symbol", "friction", "year_month",
        "n", "wins", "strict_losses", "draws_as_lose", "win_rate_pct",
        "ev", "monthly_pnl_jpy", "monthly_max_win_streak", "monthly_max_loss_streak",
    ]
    streak_cols = [
        "case_id", "candidate_id", "symbol", "friction", "streak_type",
        "streak_length_k", "occurrence_count", "total_trades_in_streak",
        "share_of_type_trades_pct", "max_streak_for_series",
        "max_streak_start_utc", "max_streak_end_utc",
    ]
    dd_cols = [
        "case_id", "candidate_id", "symbol", "friction", "sim_mode", "dd_rank",
        "peak_trade_idx", "peak_utc", "peak_equity_jpy",
        "trough_trade_idx", "trough_utc", "trough_equity_jpy",
        "dd_jpy", "dd_pct_of_peak", "dd_trades_count", "dd_segment_wr_pct",
        "ruin_flag", "ruin_trade_idx", "ruin_utc", "recovery_utc",
    ]

    p_monthly = repo_out_dir / "historical_monthly_winrates_is.csv"
    p_streak = repo_out_dir / "historical_streak_histogram_is.csv"
    p_dd = repo_out_dir / "historical_drawdown_points_is.csv"
    p_manifest = repo_out_dir / "historical_detailed_stats_manifest_is.json"

    df_m = pd.DataFrame(monthly_rows, columns=monthly_cols)
    df_s = pd.DataFrame(streak_rows, columns=streak_cols)
    df_d = pd.DataFrame(dd_rows, columns=dd_cols)

    sha_m = _write_lf_csv(df_m, p_monthly)
    sha_s = _write_lf_csv(df_s, p_streak)
    sha_d = _write_lf_csv(df_d, p_dd)

    manifest_payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "task_id": TASK_ID,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "m1_parquet_audit": m1_meta,
        "evaluation_rules": {
            "primary_friction_pips": PRIMARY_FRICTION_PIPS,
            "payout": PAYOFF,
            "eps": EPS,
            "draw_as_lose": True,
            "initial_capital_jpy": INITIAL_CAPITAL_JPY,
            "stake_jpy": STAKE_JPY,
        },
        "discovery_log": discovery_log,
        "series_count": len(series_summaries),
        "series_summaries": series_summaries,
        "outputs": {
            p_monthly.name: {"path": str(p_monthly), "rows": len(df_m), "size_bytes": p_monthly.stat().st_size, "sha256": sha_m},
            p_streak.name: {"path": str(p_streak), "rows": len(df_s), "size_bytes": p_streak.stat().st_size, "sha256": sha_s},
            p_dd.name: {"path": str(p_dd), "rows": len(df_d), "size_bytes": p_dd.stat().st_size, "sha256": sha_d},
        },
        "resource_guard_telemetry": telemetry,
    }
    sha_manifest = write_strict_json(p_manifest, manifest_payload)

    drive_sync: Dict[str, Any] = {}
    if drive_stage3_dir is not None:
        drive_stage3_dir.mkdir(parents=True, exist_ok=True)
        for src_p, exp_sha in (
            (p_monthly, sha_m),
            (p_streak, sha_s),
            (p_dd, sha_d),
            (p_manifest, sha_manifest),
        ):
            dst_p = drive_stage3_dir / src_p.name
            shutil.copyfile(src_p, dst_p)
            dst_sha = compute_sha256(dst_p)
            if dst_sha != exp_sha:
                raise RuntimeError(f"Drive Stage 3 sync hash mismatch for {src_p.name}: {exp_sha} != {dst_sha}")
            drive_sync[src_p.name] = {"path": str(dst_p), "size_bytes": dst_p.stat().st_size, "sha256": dst_sha}

    return {
        "task_id": TASK_ID,
        "series_count": len(series_summaries),
        "hashes": {
            p_monthly.name: sha_m,
            p_streak.name: sha_s,
            p_dd.name: sha_d,
            p_manifest.name: sha_manifest,
        },
        "row_counts": {
            p_monthly.name: len(df_m),
            p_streak.name: len(df_s),
            p_dd.name: len(df_d),
        },
        "drive_sync_count": len(drive_sync),
        "telemetry": telemetry,
    }


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Export historical IS monthly WR, RLE streaks, and DD points.")
    p.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--drive-stage1-dir", type=Path, default=DEFAULT_DRIVE_STAGE1_DIR)
    p.add_argument("--drive-stage3-dir", type=Path, default=DEFAULT_DRIVE_STAGE3_DIR)
    p.add_argument("--no-drive-sync", action="store_true")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    res = run_historical_export_pipeline(
        parquet_is_root=args.parquet_is_root,
        drive_stage1_dir=args.drive_stage1_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage3_dir=None if args.no_drive_sync else args.drive_stage3_dir,
    )
    print(dumps_strict_json(res))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
