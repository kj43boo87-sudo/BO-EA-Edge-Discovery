#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2027W01 Stage 2 Verification Script (v1.0)
Track A: BO Mainline (GSR-CROSSLL-001 / AUDJPY 5m BO)
Track B: FX Comparison (GSR-FXVOL-001 / AUDJPY, EURUSD, USDJPY M15 Parkinson Compression Breakout / 50k JPY Unified)

Governance:
- MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
- IS Strictly Restricted (2015-01-01T00:00:00Z <= t < 2022-01-01T00:00:00Z)
- Physical OOS Block: break immediately upon reaching 2022-01-01T00:00:00Z (oos_rows_inspected == 0)
- W52 Permanent EPS Rule: EPS = 1e-9 (wins_mask = net_pips > EPS; draws = abs(net_pips) <= EPS -> LOSE)
- pandas 3.1.2 Timestamp Rule: dt.as_unit("ms").astype("int64")
- Strict JSON: allow_nan=False
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from scipy import stats

# =============================================================================
# Constants & Canonical M1 Pro Paths
# =============================================================================
CASE_ID = "GSR-2027W01"
SCRIPT_VERSION = "v1.0"
EPS = 1e-9

IS_START_UTC = datetime(2015, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
OOS_START_UTC = datetime(2022, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
IS_START_MS = int(round(IS_START_UTC.timestamp() * 1000))
OOS_START_MS = int(round(OOS_START_UTC.timestamp() * 1000))

BO_PAYOUT = 1.85
BO_WIN_PAYOFF = 0.85
BO_LOSS_PAYOFF = -1.00
BO_BREAKEVEN_WR = 1.0 / BO_PAYOUT  # 0.5405405405405406

INIT_CAPITAL_JPY = 50_000.0
RISK_PER_TRADE_JPY = 1_000.0
MAX_DD_LIMIT_PCT = 25.0

PIP_SIZE: Dict[str, float] = {
    "AUDJPY": 0.01,
    "USDJPY": 0.01,
    "EURUSD": 0.0001,
}

# Canonical M1 Pro Paths (old kj43b paths strictly forbidden)
DEFAULT_STAGE1_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
DEFAULT_OUTPUT_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
DEFAULT_LEDGER_DIR = r"C:\GSR_EdgeDiscovery\data\ledgers"
DEFAULT_RAW_M1_DIR = r"C:\GSR_EdgeDiscovery\data\raw_m1"
DEFAULT_CONTROL_DIR = r"C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control"

# Mandatory Input SHA256s (Fail-Closed)
EXPECTED_SHA256: Dict[str, str] = {
    "stage1_manifest": "1e8fe4e357a8a83e94cc22d9aaba7aebc64e582cfc396236fc5958aae1e72cfd",
    "track_a_ledger": "d84d1869779e32fb9b815c86f8e5a33e1097b8ec55fad4f02ef2dc54b381c28c",
    "track_b_ledger": "cf4977f654d8ea6d5745faca0668834ca48e51054977bf1ab8b50a2750cad4c7",
    "m1_AUDJPY": "945f86d41648461feb7377775aed48dcb5faa3d5dc85053376f37ed07cea8691",
    "m1_USDJPY": "aa778785e1a0210a17b5a9c8198664cf34f698c139b02b92322118366e929c29",
    "m1_EURUSD": "029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d",
    "decision_w52": "94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170",
    "master_prompt_v12": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
}

M1_REL_PATHS: Dict[str, Tuple[str, str]] = {
    "AUDJPY": ("AUDJPY", "2026.10.16AUDJPY(3)-M1-No Session.csv"),
    "USDJPY": ("USDJPY", "2026.10.16USDJPY(3)-M1-No Session.csv"),
    "EURUSD": ("EURUSD", "2026.10.16EURUSD(5)-M1-No Session.csv"),
}

# Disjoint 3D Grid Bins for Track A (non-cumulative [lo, hi) strictly)
TRACK_A_3D_BINS = {
    "abs_cross_lag_resid_z": [
        ("[0.75,1.00)", 0.75, 1.00),
        ("[1.00,1.35)", 1.00, 1.35),
        ("[1.35,1.80)", 1.35, 1.80),
        ("[1.80,inf)", 1.80, float("inf")),
    ],
    "lead_accel_15s_ratio": [
        ("(-inf,0.10)", float("-inf"), 0.10),
        ("[0.10,0.35)", 0.10, 0.35),
        ("[0.35,0.65)", 0.35, 0.65),
        ("[0.65,inf)", 0.65, float("inf")),
    ],
    "audjpy_spread_pips_now": [
        ("[0.00,0.50)", 0.00, 0.50),
        ("[0.50,0.80)", 0.50, 0.80),
        ("[0.80,1.20)", 0.80, 1.20),
        ("[1.20,inf)", 1.20, float("inf")),
    ],
}

# =============================================================================
# Utility Functions
# =============================================================================
def compute_sha256(path: Path, buf_size: int = 8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(buf_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_sha256_strict(label: str, path: Path, expected: str) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"[SHA256 FAIL] Missing required file ({label}): {path}")
    actual = compute_sha256(path)
    if actual.lower() != expected.lower():
        raise RuntimeError(
            f"[SHA256 MISMATCH] {label}: expected={expected}, actual={actual}, path={path}"
        )
    return {
        "label": label,
        "path": str(path),
        "size_bytes": int(path.stat().st_size),
        "expected_sha256": expected.lower(),
        "actual_sha256": actual.lower(),
        "status": "MATCH",
    }


def series_to_epoch_ms_utc(dt_series: pd.Series) -> np.ndarray:
    """pandas 3.1.2 mandatory UTC millisecond conversion."""
    if dt_series.dt.tz is None:
        dt_utc = dt_series.dt.tz_localize("UTC")
    else:
        dt_utc = dt_series.dt.tz_convert("UTC")
    return dt_utc.dt.as_unit("ms").astype("int64").to_numpy(dtype=np.int64)


def sanitize_json(obj: Any) -> Any:
    """Recursively convert NaN/Inf/numpy scalars so json.dumps(..., allow_nan=False) never fails."""
    if isinstance(obj, dict):
        return {str(k): sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_json(v) for v in obj]
    if isinstance(obj, (np.bool_, bool)):
        return bool(obj)
    if isinstance(obj, (np.integer, int)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        val = float(obj)
        if not math.isfinite(val):
            return None
        return val
    if isinstance(obj, Path):
        return str(obj)
    return obj


def write_strict_json(path: Path, payload: Dict[str, Any]) -> str:
    clean = sanitize_json(payload)
    text = json.dumps(clean, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    path.write_text(text, encoding="utf-8", newline="\n")
    return compute_sha256(path)


def fmt_num(val: Optional[float], digits: int = 4, pct: bool = False) -> str:
    if val is None or (isinstance(val, float) and not math.isfinite(val)):
        return "null"
    if pct:
        return f"{val * 100.0:.{digits}f}%"
    return f"{val:.{digits}f}"


# =============================================================================
# Statistical Core (EPS = 1e-9 & Newey-West HAC 97.5% One-Sided CLB)
# =============================================================================
def newey_west_hac_clb(x: np.ndarray, alpha: float = 0.025) -> Dict[str, Any]:
    """
    Newey-West HAC 97.5% one-sided confidence lower bound using Student-t critical value.
    Lag floor: L = max(5, floor(4 * (n / 100)^(2/9))), capped at n - 1.
    """
    arr = np.asarray(x, dtype=np.float64)
    arr = arr[np.isfinite(arr)]
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "se_hac": None,
            "clb_97_5": None,
            "lag": 0,
            "t_crit": None,
        }
    mean = float(np.mean(arr))
    if n < 2:
        return {
            "n": n,
            "mean": mean,
            "se_hac": None,
            "clb_97_5": None,
            "lag": 0,
            "t_crit": None,
        }

    lag = max(5, int(math.floor(4.0 * ((n / 100.0) ** (2.0 / 9.0)))))
    lag = min(lag, n - 1)

    u = arr - mean
    gamma0 = float(np.dot(u, u) / n)
    cov_sum = 0.0
    for k in range(1, lag + 1):
        w = 1.0 - (k / (lag + 1.0))
        gamma_k = float(np.dot(u[k:], u[:-k]) / n)
        cov_sum += 2.0 * w * gamma_k

    lrv = max(gamma0 + cov_sum, 0.0)
    se = math.sqrt(lrv / n)
    t_crit = float(stats.t.ppf(1.0 - alpha, df=n - 1))
    clb = mean - t_crit * se

    return {
        "n": n,
        "mean": mean,
        "se_hac": se,
        "clb_97_5": clb,
        "lag": lag,
        "t_crit": t_crit,
    }


def compute_equity_metrics(pnl_jpy: np.ndarray, init_capital: float = INIT_CAPITAL_JPY) -> Dict[str, Any]:
    arr = np.asarray(pnl_jpy, dtype=np.float64)
    n = int(arr.size)
    if n == 0:
        return {
            "total_pnl_jpy": 0.0,
            "final_equity_jpy": init_capital,
            "min_equity_jpy": init_capital,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "dd_pass_25pct": True,
            "ruin_flag": False,
            "profit_factor": None,
        }
    eq = np.empty(n + 1, dtype=np.float64)
    eq[0] = init_capital
    eq[1:] = init_capital + np.cumsum(arr)
    peaks = np.maximum.accumulate(eq)
    dd_jpy = peaks - eq
    with np.errstate(divide="ignore", invalid="ignore"):
        dd_pct = np.where(peaks > EPS, (dd_jpy / peaks) * 100.0, 0.0)
    max_dd_jpy = float(np.max(dd_jpy))
    max_dd_pct = float(np.max(dd_pct))
    gross_profit = float(np.sum(arr[arr > EPS]))
    gross_loss = float(-np.sum(arr[arr < -EPS]))
    pf = (gross_profit / gross_loss) if gross_loss > EPS else None
    return {
        "total_pnl_jpy": float(np.sum(arr)),
        "final_equity_jpy": float(eq[-1]),
        "min_equity_jpy": float(np.min(eq)),
        "max_dd_jpy": max_dd_jpy,
        "max_dd_pct": max_dd_pct,
        "dd_pass_25pct": bool(max_dd_pct <= MAX_DD_LIMIT_PCT + EPS),
        "ruin_flag": bool(np.any(eq <= EPS)),
        "profit_factor": pf,
    }


def evaluate_bo_net_pips(net_pips: np.ndarray) -> Dict[str, Any]:
    """
    Evaluate BO outcomes with mandatory W52 EPS = 1e-9 rule.
    Tie (abs(net_pips) <= EPS) is strictly counted as LOSE.
    """
    arr = np.asarray(net_pips, dtype=np.float64)
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses_strict": 0,
            "draws_as_lose": 0,
            "win_rate": None,
            "ev": None,
            "se_hac": None,
            "clb_97_5": None,
            "lag": 0,
            "mean_net_pips": None,
            "total_pnl_jpy": 0.0,
            "final_equity_jpy": INIT_CAPITAL_JPY,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "dd_pass_25pct": True,
            "profit_factor": None,
            "clb_pass": False,
        }

    wins_mask = arr > EPS
    draws_mask = np.abs(arr) <= EPS
    strict_loss_mask = arr < -EPS

    wins = int(np.sum(wins_mask))
    draws = int(np.sum(draws_mask))
    losses_strict = int(np.sum(strict_loss_mask))
    assert wins + draws + losses_strict == n, "Partition mismatch in BO outcome classification"

    payoff = np.where(wins_mask, BO_WIN_PAYOFF, BO_LOSS_PAYOFF)
    hac = newey_west_hac_clb(payoff, alpha=0.025)
    pnl_jpy = payoff * RISK_PER_TRADE_JPY
    eq = compute_equity_metrics(pnl_jpy, init_capital=INIT_CAPITAL_JPY)

    clb = hac["clb_97_5"]
    return {
        "n": n,
        "wins": wins,
        "losses_strict": losses_strict,
        "draws_as_lose": draws,
        "win_rate": float(wins / n),
        "ev": hac["mean"],
        "se_hac": hac["se_hac"],
        "clb_97_5": clb,
        "lag": hac["lag"],
        "mean_net_pips": float(np.mean(arr)),
        "total_pnl_jpy": eq["total_pnl_jpy"],
        "final_equity_jpy": eq["final_equity_jpy"],
        "max_dd_jpy": eq["max_dd_jpy"],
        "max_dd_pct": eq["max_dd_pct"],
        "dd_pass_25pct": eq["dd_pass_25pct"],
        "profit_factor": eq["profit_factor"],
        "clb_pass": bool(clb is not None and clb > 0.0),
    }


def evaluate_fx_r_series(
    pnl_r: np.ndarray,
    pnl_jpy_method2_fixed001: Optional[np.ndarray] = None,
    pnl_jpy_method2_capped003: Optional[np.ndarray] = None,
    exit_reasons: Optional[List[str]] = None,
) -> Dict[str, Any]:
    arr = np.asarray(pnl_r, dtype=np.float64)
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "draws_or_zero": 0,
            "win_rate": None,
            "mean_r": None,
            "se_hac_r": None,
            "clb_97_5_r": None,
            "lag": 0,
            "clb_pass": False,
            "m1_total_pnl_jpy": 0.0,
            "m1_final_equity_jpy": INIT_CAPITAL_JPY,
            "m1_max_dd_pct": 0.0,
            "m1_dd_pass_25pct": True,
            "m1_profit_factor": None,
            "m2_fixed001_total_pnl_jpy": None,
            "m2_fixed001_max_dd_pct": None,
            "m2_capped003_total_pnl_jpy": None,
            "m2_capped003_max_dd_pct": None,
            "timeout_rate": None,
            "sl_both_same_bar_count": 0,
        }

    wins_mask = arr > EPS
    draws_mask = np.abs(arr) <= EPS
    hac = newey_west_hac_clb(arr, alpha=0.025)
    m1_eq = compute_equity_metrics(arr * RISK_PER_TRADE_JPY, init_capital=INIT_CAPITAL_JPY)

    m2_f_pnl = None
    m2_f_dd = None
    if pnl_jpy_method2_fixed001 is not None and len(pnl_jpy_method2_fixed001) == n:
        eq_f = compute_equity_metrics(pnl_jpy_method2_fixed001, init_capital=INIT_CAPITAL_JPY)
        m2_f_pnl = eq_f["total_pnl_jpy"]
        m2_f_dd = eq_f["max_dd_pct"]

    m2_c_pnl = None
    m2_c_dd = None
    if pnl_jpy_method2_capped003 is not None and len(pnl_jpy_method2_capped003) == n:
        eq_c = compute_equity_metrics(pnl_jpy_method2_capped003, init_capital=INIT_CAPITAL_JPY)
        m2_c_pnl = eq_c["total_pnl_jpy"]
        m2_c_dd = eq_c["max_dd_pct"]

    timeout_rate = None
    sl_both_cnt = 0
    if exit_reasons is not None and len(exit_reasons) == n:
        to_cnt = sum(1 for r in exit_reasons if r in ("TIMEOUT_24H", "WEEKEND_CLOSE"))
        timeout_rate = float(to_cnt / n)
        sl_both_cnt = sum(1 for r in exit_reasons if r == "SL_BOTH_SAME_BAR")

    clb = hac["clb_97_5"]
    return {
        "n": n,
        "wins": int(np.sum(wins_mask)),
        "draws_or_zero": int(np.sum(draws_mask)),
        "win_rate": float(np.mean(wins_mask)),
        "mean_r": hac["mean"],
        "se_hac_r": hac["se_hac"],
        "clb_97_5_r": clb,
        "lag": hac["lag"],
        "clb_pass": bool(clb is not None and clb > 0.0),
        "m1_total_pnl_jpy": m1_eq["total_pnl_jpy"],
        "m1_final_equity_jpy": m1_eq["final_equity_jpy"],
        "m1_max_dd_pct": m1_eq["max_dd_pct"],
        "m1_dd_pass_25pct": m1_eq["dd_pass_25pct"],
        "m1_profit_factor": m1_eq["profit_factor"],
        "m2_fixed001_total_pnl_jpy": m2_f_pnl,
        "m2_fixed001_max_dd_pct": m2_f_dd,
        "m2_capped003_total_pnl_jpy": m2_c_pnl,
        "m2_capped003_max_dd_pct": m2_c_dd,
        "timeout_rate": timeout_rate,
        "sl_both_same_bar_count": sl_both_cnt,
    }


# =============================================================================
# Physical OOS-Blocked M1 Loader (IS 2015-2021 Only)
# =============================================================================
def load_m1_csv_is_only(m1_path: Path, symbol: str, chunksize: int = 500_000) -> Tuple[Dict[str, np.ndarray], Dict[str, Any]]:
    """
    Stream raw M1 CSV (Date,Time,Open,High,Low,Close,Volume) with physical OOS barrier.
    Immediately breaks upon hitting 2022-01-01T00:00:00Z (oos_rows_inspected == 0).
    """
    ts_parts: List[np.ndarray] = []
    open_parts: List[np.ndarray] = []
    high_parts: List[np.ndarray] = []
    low_parts: List[np.ndarray] = []
    close_parts: List[np.ndarray] = []

    oos_barrier_triggered = False
    invalid_ts_dropped = 0

    with m1_path.open("r", encoding="utf-8", errors="replace") as f:
        first_line = f.readline().strip()
    has_header = "Date" in first_line and "Open" in first_line

    read_kwargs: Dict[str, Any] = {
        "chunksize": chunksize,
        "header": 0 if has_header else None,
        "names": None if has_header else ["Date", "Time", "Open", "High", "Low", "Close", "Volume"],
        "usecols": ["Date", "Time", "Open", "High", "Low", "Close"] if has_header else [0, 1, 2, 3, 4, 5],
        "dtype": {"Date": "string", "Time": "string"} if has_header else {0: "string", 1: "string"},
        "low_memory": False,
    }

    for chunk in pd.read_csv(m1_path, **read_kwargs):
        raw_ts = chunk["Date"].astype(str) + " " + chunk["Time"].astype(str)
        dt_utc = pd.to_datetime(raw_ts, format="%Y.%m.%d %H:%M", utc=True, errors="coerce")
        valid_mask = dt_utc.notna()
        invalid_ts_dropped += int((~valid_mask).sum())
        if not valid_mask.any():
            continue

        chunk = chunk.loc[valid_mask]
        ts_ms = series_to_epoch_ms_utc(dt_utc.loc[valid_mask])

        # PHYSICAL OOS BARRIER: never inspect OOS rows
        if int(ts_ms.min()) >= OOS_START_MS:
            oos_barrier_triggered = True
            break

        has_oos_in_chunk = bool(int(ts_ms.max()) >= OOS_START_MS)
        is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)
        if np.any(is_mask):
            ts_parts.append(ts_ms[is_mask])
            open_parts.append(chunk["Open"].to_numpy(dtype=np.float64)[is_mask])
            high_parts.append(chunk["High"].to_numpy(dtype=np.float64)[is_mask])
            low_parts.append(chunk["Low"].to_numpy(dtype=np.float64)[is_mask])
            close_parts.append(chunk["Close"].to_numpy(dtype=np.float64)[is_mask])

        if has_oos_in_chunk:
            oos_barrier_triggered = True
            break

    if not ts_parts:
        raise RuntimeError(f"No IS M1 rows loaded for {symbol} from {m1_path}")

    ts_all = np.concatenate(ts_parts)
    o_all = np.concatenate(open_parts)
    h_all = np.concatenate(high_parts)
    l_all = np.concatenate(low_parts)
    c_all = np.concatenate(close_parts)

    # Sort and deduplicate by timestamp (keep first)
    order = np.argsort(ts_all, kind="mergesort")
    ts_all = ts_all[order]
    o_all = o_all[order]
    h_all = h_all[order]
    l_all = l_all[order]
    c_all = c_all[order]

    uniq_mask = np.ones(ts_all.size, dtype=bool)
    uniq_mask[1:] = ts_all[1:] != ts_all[:-1]
    dup_dropped = int(np.sum(~uniq_mask))
    if dup_dropped > 0:
        ts_all = ts_all[uniq_mask]
        o_all = o_all[uniq_mask]
        h_all = h_all[uniq_mask]
        l_all = l_all[uniq_mask]
        c_all = c_all[uniq_mask]

    if int(ts_all.max()) >= OOS_START_MS:
        raise RuntimeError(f"[OOS LEAKAGE VIOLATION] {symbol} M1 contains timestamp >= 2022-01-01 UTC")

    data = {
        "ts_ms": ts_all,
        "open": o_all,
        "high": h_all,
        "low": l_all,
        "close": c_all,
    }
    audit = {
        "symbol": symbol,
        "is_rows": int(ts_all.size),
        "dup_dropped": dup_dropped,
        "invalid_ts_dropped": invalid_ts_dropped,
        "first_bar_utc": datetime.fromtimestamp(int(ts_all[0]) / 1000.0, tz=timezone.utc).isoformat(),
        "last_bar_utc": datetime.fromtimestamp(int(ts_all[-1]) / 1000.0, tz=timezone.utc).isoformat(),
        "oos_barrier_triggered": oos_barrier_triggered,
        "oos_rows_inspected": 0,
    }
    return data, audit


# =============================================================================
# Track A: BO Mainline (GSR-CROSSLL-001)
# =============================================================================
def run_track_a(
    ledger_path: Path,
    audjpy_m1: Dict[str, np.ndarray],
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    df = pd.read_csv(ledger_path, low_memory=False)
    total_ledger_rows = int(len(df))

    bar_open_dt = pd.to_datetime(df["bar_open_utc"], utc=True)
    sig_conf_dt = pd.to_datetime(df["signal_confirm_utc"], utc=True)
    bar_open_ms = series_to_epoch_ms_utc(bar_open_dt)
    sig_conf_ms = series_to_epoch_ms_utc(sig_conf_dt)

    if int(bar_open_ms.max()) >= OOS_START_MS or int(sig_conf_ms.max()) >= OOS_START_MS:
        raise RuntimeError("[OOS LEAKAGE VIOLATION] Track A ledger contains rows >= 2022-01-01 UTC")

    df["bar_open_ms"] = bar_open_ms
    df = df.sort_values("bar_open_ms", kind="mergesort").reset_index(drop=True)

    has_bars = df["has_t_plus_1_and_6_bars"].astype(str).str.lower().isin(["true", "1"])
    df_eval = df.loc[has_bars].copy().reset_index(drop=True)
    eval_n = int(len(df_eval))

    entry_ms = df_eval["bar_open_ms"].to_numpy(dtype=np.int64) + 60_000
    expiry_ms = df_eval["bar_open_ms"].to_numpy(dtype=np.int64) + 360_000

    m1_ts = audjpy_m1["ts_ms"]
    m1_open = audjpy_m1["open"]

    idx_entry = np.searchsorted(m1_ts, entry_ms)
    idx_expiry = np.searchsorted(m1_ts, expiry_ms)

    valid_entry = (idx_entry < m1_ts.size) & (m1_ts[np.minimum(idx_entry, m1_ts.size - 1)] == entry_ms)
    valid_expiry = (idx_expiry < m1_ts.size) & (m1_ts[np.minimum(idx_expiry, m1_ts.size - 1)] == expiry_ms)
    valid_both = valid_entry & valid_expiry
    missing_bar_count = int(np.sum(~valid_both))
    if missing_bar_count > 0:
        df_eval = df_eval.loc[valid_both].copy().reset_index(drop=True)
        idx_entry = idx_entry[valid_both]
        idx_expiry = idx_expiry[valid_both]

    open_t1 = m1_open[idx_entry]
    open_t6 = m1_open[idx_expiry]
    dir_sign = np.where(df_eval["direction"].astype(str).str.upper().to_numpy() == "BUY", 1.0, -1.0)
    raw_pips = dir_sign * (open_t6 - open_t1) / PIP_SIZE["AUDJPY"]

    spread_now = df_eval["audjpy_spread_pips_now"].to_numpy(dtype=np.float64)
    abs_dll = np.abs(df_eval["cross_lag_resid_z"].to_numpy(dtype=np.float64))
    lead_accel = df_eval["lead_accel_15s_ratio"].to_numpy(dtype=np.float64)
    eur_sign = df_eval["eurusd_confirm_sign"].to_numpy(dtype=np.int64)
    amihud = df_eval["audjpy_amihud_60s"].to_numpy(dtype=np.float64)
    years = df_eval["year_utc"].to_numpy(dtype=np.int64)
    sessions = df_eval["session_utc"].astype(str).to_numpy()
    directions = df_eval["direction"].astype(str).str.upper().to_numpy()

    friction_map: Dict[str, np.ndarray] = {
        "+0.0p": raw_pips,
        "+0.1p": raw_pips - 0.1,
        "+0.2p": raw_pips - 0.2,
        "+0.3p": raw_pips - 0.3,
        "real_half_spread": raw_pips - 0.5 * spread_now,
    }

    # 1. Marginals & WF Table
    marginal_rows: List[Dict[str, Any]] = []

    def add_marginal(group_type: str, slice_label: str, friction_label: str, mask: np.ndarray) -> Dict[str, Any]:
        res = evaluate_bo_net_pips(friction_map[friction_label][mask])
        row = {
            "track": "Track_A_GSR-CROSSLL-001",
            "group_type": group_type,
            "slice_label": slice_label,
            "friction_level": friction_label,
            **res,
        }
        marginal_rows.append(row)
        return row

    all_mask = np.ones(len(df_eval), dtype=bool)
    baseline_by_friction: Dict[str, Dict[str, Any]] = {}
    for flab in ["+0.0p", "+0.1p", "+0.2p", "+0.3p", "real_half_spread"]:
        baseline_by_friction[flab] = add_marginal("BASELINE_ALL", "ALL", flab, all_mask)

    eur_sign_summary: Dict[str, Dict[str, Any]] = {}
    for sv in sorted(np.unique(eur_sign).tolist()):
        smask = eur_sign == sv
        slabel = f"eurusd_confirm_sign={sv:+d}" if sv != 0 else "eurusd_confirm_sign=0"
        eur_sign_summary[slabel] = {}
        for flab in ["+0.0p", "+0.1p", "+0.2p", "+0.3p", "real_half_spread"]:
            eur_sign_summary[slabel][flab] = add_marginal("EURUSD_CONFIRM_SIGN", slabel, flab, smask)

    # 1D Disjoint Marginals at primary +0.1p
    for blab, lo, hi in TRACK_A_3D_BINS["abs_cross_lag_resid_z"]:
        m = (abs_dll >= lo) & (abs_dll < hi)
        add_marginal("1D_abs_cross_lag_resid_z", blab, "+0.1p", m)
    for blab, lo, hi in TRACK_A_3D_BINS["lead_accel_15s_ratio"]:
        m = (lead_accel >= lo) & (lead_accel < hi)
        add_marginal("1D_lead_accel_15s_ratio", blab, "+0.1p", m)
    for blab, lo, hi in TRACK_A_3D_BINS["audjpy_spread_pips_now"]:
        m = (spread_now >= lo) & (spread_now < hi)
        add_marginal("1D_audjpy_spread_pips_now", blab, "+0.1p", m)

    # Amihud 60s quartiles (disjoint)
    finite_amihud = amihud[np.isfinite(amihud)]
    if finite_amihud.size >= 4:
        q25, q50, q75 = np.quantile(finite_amihud, [0.25, 0.50, 0.75])
        am_bins = [
            (f"Q1(<{q25:.4g})", np.isfinite(amihud) & (amihud < q25)),
            (f"Q2([{q25:.4g},{q50:.4g}))", np.isfinite(amihud) & (amihud >= q25) & (amihud < q50)),
            (f"Q3([{q50:.4g},{q75:.4g}))", np.isfinite(amihud) & (amihud >= q50) & (amihud < q75)),
            (f"Q4(>={q75:.4g})", np.isfinite(amihud) & (amihud >= q75)),
        ]
        for blab, m in am_bins:
            add_marginal("1D_audjpy_amihud_60s_quartile", blab, "+0.1p", m)

    for sess in sorted(np.unique(sessions).tolist()):
        add_marginal("1D_session_utc", sess, "+0.1p", sessions == sess)
    for d in ["BUY", "SELL"]:
        add_marginal("1D_direction", d, "+0.1p", directions == d)
    for y in range(2015, 2022):
        add_marginal("1D_year_utc", str(y), "+0.1p", years == y)

    early_mask = (years >= 2015) & (years <= 2018)
    late_mask = (years >= 2019) & (years <= 2021)
    wf_summary = {
        "ALL_EARLY_2015_2018": add_marginal("WF_SPLIT", "ALL_EARLY_2015_2018", "+0.1p", early_mask),
        "ALL_LATE_2019_2021": add_marginal("WF_SPLIT", "ALL_LATE_2019_2021", "+0.1p", late_mask),
    }
    for sv in [1, -1]:
        if np.any(eur_sign == sv):
            wf_summary[f"SIGN_{sv:+d}_EARLY"] = add_marginal(
                "WF_SPLIT_BY_SIGN", f"eurusd_confirm_sign={sv:+d}|EARLY_2015_2018", "+0.1p", (eur_sign == sv) & early_mask
            )
            wf_summary[f"SIGN_{sv:+d}_LATE"] = add_marginal(
                "WF_SPLIT_BY_SIGN", f"eurusd_confirm_sign={sv:+d}|LATE_2019_2021", "+0.1p", (eur_sign == sv) & late_mask
            )

    # 2. Non-cumulative 3D Disjoint Plateau (64 cells ALL + 128 cells by eurusd_confirm_sign)
    plateau_rows: List[Dict[str, Any]] = []
    strata_defs = [("ALL", all_mask)]
    for sv in [1, -1]:
        strata_defs.append((f"eurusd_confirm_sign={sv:+d}", eur_sign == sv))

    for stratum_name, stratum_mask in strata_defs:
        for i_d, (d_lab, d_lo, d_hi) in enumerate(TRACK_A_3D_BINS["abs_cross_lag_resid_z"]):
            m_d = stratum_mask & (abs_dll >= d_lo) & (abs_dll < d_hi)
            for i_a, (a_lab, a_lo, a_hi) in enumerate(TRACK_A_3D_BINS["lead_accel_15s_ratio"]):
                m_da = m_d & (lead_accel >= a_lo) & (lead_accel < a_hi)
                for i_s, (s_lab, s_lo, s_hi) in enumerate(TRACK_A_3D_BINS["audjpy_spread_pips_now"]):
                    cell_mask = m_da & (spread_now >= s_lo) & (spread_now < s_hi)
                    r_p1 = evaluate_bo_net_pips(friction_map["+0.1p"][cell_mask])
                    r_p0 = evaluate_bo_net_pips(friction_map["+0.0p"][cell_mask])
                    r_hs = evaluate_bo_net_pips(friction_map["real_half_spread"][cell_mask])
                    plateau_rows.append({
                        "stratum": stratum_name,
                        "bin_abs_dll": d_lab,
                        "bin_lead_accel": a_lab,
                        "bin_spread_now": s_lab,
                        "idx_dll": i_d,
                        "idx_accel": i_a,
                        "idx_spread": i_s,
                        "n": r_p1["n"],
                        "wins_p01": r_p1["wins"],
                        "draws_as_lose_p01": r_p1["draws_as_lose"],
                        "win_rate_p01": r_p1["win_rate"],
                        "ev_p01": r_p1["ev"],
                        "se_hac_p01": r_p1["se_hac"],
                        "clb_97_5_p01": r_p1["clb_97_5"],
                        "clb_pass_p01": r_p1["clb_pass"],
                        "max_dd_pct_p01": r_p1["max_dd_pct"],
                        "win_rate_p00": r_p0["win_rate"],
                        "ev_p00": r_p0["ev"],
                        "clb_97_5_p00": r_p0["clb_97_5"],
                        "win_rate_half_spread": r_hs["win_rate"],
                        "ev_half_spread": r_hs["ev"],
                        "clb_97_5_half_spread": r_hs["clb_97_5"],
                    })

    df_plateau = pd.DataFrame(plateau_rows)
    df_marginals = pd.DataFrame(marginal_rows)

    # Plateau summary counts
    plateau_summary: Dict[str, Any] = {}
    for stratum_name, _ in strata_defs:
        sub = df_plateau.loc[df_plateau["stratum"] == stratum_name]
        n30 = sub.loc[sub["n"] >= 30]
        ev_pos = n30.loc[n30["ev_p01"].notna() & (n30["ev_p01"] > 0.0)]
        clb_pos = n30.loc[n30["clb_pass_p01"] == True]  # noqa: E712
        best_cell = None
        if len(n30) > 0 and n30["clb_97_5_p01"].notna().any():
            top = n30.sort_values("clb_97_5_p01", ascending=False).iloc[0]
            best_cell = {
                "bin_abs_dll": str(top["bin_abs_dll"]),
                "bin_lead_accel": str(top["bin_lead_accel"]),
                "bin_spread_now": str(top["bin_spread_now"]),
                "n": int(top["n"]),
                "win_rate_p01": float(top["win_rate_p01"]),
                "ev_p01": float(top["ev_p01"]),
                "clb_97_5_p01": float(top["clb_97_5_p01"]),
            }
        plateau_summary[stratum_name] = {
            "total_cells": int(len(sub)),
            "cells_n_ge_30": int(len(n30)),
            "cells_ev_pos_p01": int(len(ev_pos)),
            "cells_clb_pos_p01": int(len(clb_pos)),
            "best_cell_p01": best_cell,
        }

    summary = {
        "candidate_id": "GSR-CROSSLL-001",
        "total_ledger_rows": total_ledger_rows,
        "has_t_plus_1_and_6_bars_rows": eval_n,
        "missing_m1_bar_rows": missing_bar_count,
        "evaluated_rows": int(len(df_eval)),
        "baseline_by_friction": baseline_by_friction,
        "eurusd_confirm_sign_summary": eur_sign_summary,
        "wf_summary_p01": wf_summary,
        "disjoint_3d_plateau_summary": plateau_summary,
    }
    return df_plateau, df_marginals, summary


# =============================================================================
# Track B: FX Comparison (GSR-FXVOL-001 / M1 High-Res Forward Scan)
# =============================================================================
def simulate_fx_symbol_m1_scan(
    df_sym: pd.DataFrame,
    m1_sym: Dict[str, np.ndarray],
    symbol: str,
    usdjpy_m1: Optional[Dict[str, np.ndarray]] = None,
    max_hold_bars: int = 1440,
    weekend_gap_ms: int = 12 * 3600 * 1000,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Strict M1 forward scan for a single currency pair:
    - Entry at M1 Open[T_sig] where T_sig = m15_bar_open_ms + 15m.
    - Single-position constraint (skip new signals while position is open).
    - Conservative SL-first tie-break if SL & TP hit in same M1 bar (with EPS = 1e-9).
    - Timeout at 1,440 M1 bars (24h) or weekend gap (>12h) -> mark-to-market at M1 Close.
    """
    pip = PIP_SIZE[symbol]
    m1_ts = m1_sym["ts_ms"]
    m1_open = m1_sym["open"]
    m1_high = m1_sym["high"]
    m1_low = m1_sym["low"]
    m1_close = m1_sym["close"]
    n_m1 = m1_ts.size

    usdjpy_ts = usdjpy_m1["ts_ms"] if usdjpy_m1 is not None else None
    usdjpy_close = usdjpy_m1["close"] if usdjpy_m1 is not None else None

    df_s = df_sym.sort_values("m15_bar_open_ms", kind="mergesort").reset_index(drop=True)
    m15_open_ms_arr = df_s["m15_bar_open_ms"].to_numpy(dtype=np.int64)
    dir_arr = df_s["direction"].astype(str).str.upper().to_numpy()
    sl_pips_arr = df_s["planned_sl_pips"].to_numpy(dtype=np.float64)
    tp_pips_arr = df_s["planned_tp_pips"].to_numpy(dtype=np.float64)
    spread_arr = df_s["pre_signal_spread_pips"].to_numpy(dtype=np.float64)

    active_exit_ms = -1
    skipped_overlap = 0
    skipped_missing_entry = 0
    skipped_invalid_sl = 0

    trade_records: List[Dict[str, Any]] = []

    for i in range(len(df_s)):
        t_sig = int(m15_open_ms_arr[i]) + 15 * 60_000
        if t_sig <= active_exit_ms:
            skipped_overlap += 1
            continue

        sl_pips = float(sl_pips_arr[i])
        tp_pips = float(tp_pips_arr[i])
        if not (math.isfinite(sl_pips) and sl_pips > EPS and math.isfinite(tp_pips) and tp_pips > EPS):
            skipped_invalid_sl += 1
            continue

        idx = int(np.searchsorted(m1_ts, t_sig))
        if idx >= n_m1 or int(m1_ts[idx]) != t_sig:
            skipped_missing_entry += 1
            continue

        entry_open = float(m1_open[idx])
        is_buy = dir_arr[i] == "BUY"
        if is_buy:
            sl_price = entry_open - sl_pips * pip
            tp_price = entry_open + tp_pips * pip
        else:
            sl_price = entry_open + sl_pips * pip
            tp_price = entry_open - tp_pips * pip

        max_end_idx = min(n_m1 - 1, idx + max_hold_bars - 1)
        max_end_ts = t_sig + 24 * 3600 * 1000

        exit_idx = idx
        exit_reason = "TIMEOUT_24H"
        raw_pips = 0.0
        hit_found = False

        for k in range(idx, max_end_idx + 1):
            if k > idx:
                if int(m1_ts[k]) - int(m1_ts[k - 1]) > weekend_gap_ms:
                    exit_idx = k - 1
                    exit_reason = "WEEKEND_CLOSE"
                    raw_pips = ((float(m1_close[exit_idx]) - entry_open) / pip) * (1.0 if is_buy else -1.0)
                    hit_found = True
                    break
                if int(m1_ts[k]) >= max_end_ts:
                    exit_idx = k - 1
                    exit_reason = "TIMEOUT_24H"
                    raw_pips = ((float(m1_close[exit_idx]) - entry_open) / pip) * (1.0 if is_buy else -1.0)
                    hit_found = True
                    break

            bar_h = float(m1_high[k])
            bar_l = float(m1_low[k])
            if is_buy:
                hit_sl = bar_l <= sl_price + EPS
                hit_tp = bar_h >= tp_price - EPS
            else:
                hit_sl = bar_h >= sl_price - EPS
                hit_tp = bar_l <= tp_price + EPS

            if hit_sl and hit_tp:
                exit_idx = k
                exit_reason = "SL_BOTH_SAME_BAR"
                raw_pips = -sl_pips
                hit_found = True
                break
            if hit_sl:
                exit_idx = k
                exit_reason = "SL"
                raw_pips = -sl_pips
                hit_found = True
                break
            if hit_tp:
                exit_idx = k
                exit_reason = "TP"
                raw_pips = tp_pips
                hit_found = True
                break

        if not hit_found:
            exit_idx = max_end_idx
            exit_reason = "TIMEOUT_24H"
            raw_pips = ((float(m1_close[exit_idx]) - entry_open) / pip) * (1.0 if is_buy else -1.0)

        exit_ts_ms = int(m1_ts[exit_idx])
        active_exit_ms = exit_ts_ms

        # Pip value per 0.01 lot (1,000 units) in JPY
        if symbol in ("AUDJPY", "USDJPY"):
            pip_val_001_jpy = 10.0
            notional_001_jpy = entry_open * 1000.0
        else:
            # EURUSD: 1,000 * 0.0001 USD = 0.1 USD -> convert using simultaneous USDJPY close
            usdjpy_rate = 110.0
            if usdjpy_ts is not None and usdjpy_close is not None and usdjpy_ts.size > 0:
                uj_idx = int(np.searchsorted(usdjpy_ts, exit_ts_ms, side="right")) - 1
                uj_idx = max(0, min(uj_idx, usdjpy_ts.size - 1))
                usdjpy_rate = float(usdjpy_close[uj_idx])
            pip_val_001_jpy = 0.1 * usdjpy_rate
            notional_001_jpy = entry_open * 1000.0 * usdjpy_rate

        # Method 2 dynamic lot capped to [0.01, 0.03] respecting 1,000 JPY risk & 25x margin on 50k JPY
        max_lot_by_risk = math.floor((RISK_PER_TRADE_JPY / max(sl_pips * pip_val_001_jpy, EPS))) * 0.01
        max_lot_by_margin = math.floor((INIT_CAPITAL_JPY * 0.80 * 25.0) / max(notional_001_jpy, EPS)) * 0.01
        capped_lot = min(0.03, max(0.01, min(max_lot_by_risk, max_lot_by_margin)))

        trade_records.append({
            "symbol": symbol,
            "entry_ts_ms": t_sig,
            "exit_ts_ms": exit_ts_ms,
            "hold_bars_m1": int(exit_idx - idx + 1),
            "year_utc": int(df_s.at[i, "year_utc"]),
            "session_utc": str(df_s.at[i, "session_utc"]),
            "direction": str(dir_arr[i]),
            "c_vol_prev": float(df_s.at[i, "c_vol_prev"]),
            "breakout_atr_ratio": float(df_s.at[i, "breakout_atr_ratio"]),
            "pre_signal_spread_pips": float(spread_arr[i]),
            "planned_sl_pips": sl_pips,
            "planned_tp_pips": tp_pips,
            "raw_pips": raw_pips,
            "exit_reason": exit_reason,
            "pip_val_001_jpy": pip_val_001_jpy,
            "capped_lot_001_003": capped_lot,
        })

    df_trades = pd.DataFrame(trade_records)
    meta = {
        "symbol": symbol,
        "clean_candidates": int(len(df_s)),
        "executed_trades": int(len(df_trades)),
        "skipped_overlap": skipped_overlap,
        "skipped_missing_entry_m1": skipped_missing_entry,
        "skipped_invalid_sl": skipped_invalid_sl,
    }
    return df_trades, meta


def run_track_b(
    ledger_path: Path,
    m1_dict: Dict[str, Dict[str, np.ndarray]],
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    df = pd.read_csv(ledger_path, low_memory=False)
    total_ledger_rows = int(len(df))

    m15_dt = pd.to_datetime(df["m15_bar_open_utc"], utc=True)
    sig_dt = pd.to_datetime(df["signal_confirm_utc"], utc=True)
    m15_ms = series_to_epoch_ms_utc(m15_dt)
    sig_ms = series_to_epoch_ms_utc(sig_dt)

    if int(m15_ms.max()) >= OOS_START_MS or int(sig_ms.max()) >= OOS_START_MS:
        raise RuntimeError("[OOS LEAKAGE VIOLATION] Track B ledger contains rows >= 2022-01-01 UTC")

    df["m15_bar_open_ms"] = m15_ms
    clean_mask = df["viewed_band_clean"].astype(str).str.lower().isin(["true", "1"])
    df_clean = df.loc[clean_mask].copy().reset_index(drop=True)

    trade_dfs: List[pd.DataFrame] = []
    sym_exec_meta: Dict[str, Any] = {}
    for sym in ["AUDJPY", "EURUSD", "USDJPY"]:
        sub = df_clean.loc[df_clean["symbol"] == sym].copy()
        tdf, meta = simulate_fx_symbol_m1_scan(
            sub,
            m1_dict[sym],
            symbol=sym,
            usdjpy_m1=m1_dict["USDJPY"] if sym == "EURUSD" else None,
        )
        trade_dfs.append(tdf)
        sym_exec_meta[sym] = meta

    df_all = pd.concat(trade_dfs, ignore_index=True)
    df_all = df_all.sort_values("entry_ts_ms", kind="mergesort").reset_index(drop=True)

    summary_rows: List[Dict[str, Any]] = []
    marginal_rows: List[Dict[str, Any]] = []

    cost_specs = [
        ("real_spread+0.0p", 0.0),
        ("real_spread+0.1p", 0.1),
        ("real_spread+0.2p", 0.2),
    ]

    def eval_subset(sub_df: pd.DataFrame, slip: float) -> Dict[str, Any]:
        if len(sub_df) == 0:
            return evaluate_fx_r_series(np.array([], dtype=np.float64))
        cost_pips = sub_df["pre_signal_spread_pips"].to_numpy(dtype=np.float64) + slip
        net_pips = sub_df["raw_pips"].to_numpy(dtype=np.float64) - cost_pips
        sl_pips = sub_df["planned_sl_pips"].to_numpy(dtype=np.float64)
        pnl_r = net_pips / sl_pips
        pip_v = sub_df["pip_val_001_jpy"].to_numpy(dtype=np.float64)
        lot_c = sub_df["capped_lot_001_003"].to_numpy(dtype=np.float64)
        pnl_m2_001 = net_pips * pip_v
        pnl_m2_cap = net_pips * pip_v * (lot_c / 0.01)
        return evaluate_fx_r_series(
            pnl_r,
            pnl_jpy_method2_fixed001=pnl_m2_001,
            pnl_jpy_method2_capped003=pnl_m2_cap,
            exit_reasons=sub_df["exit_reason"].astype(str).tolist(),
        )

    # Summary by symbol & portfolio across 3 cost levels + yearly + WF
    primary_summary: Dict[str, Any] = {}
    for scope in ["PORTFOLIO_3CCY", "AUDJPY", "EURUSD", "USDJPY"]:
        sub = df_all if scope == "PORTFOLIO_3CCY" else df_all.loc[df_all["symbol"] == scope]
        for clab, slip in cost_specs:
            res = eval_subset(sub, slip)
            row = {"scope": scope, "slice_type": "COST_LEVEL", "slice_label": clab, "cost_model": clab, **res}
            summary_rows.append(row)
            if clab == "real_spread+0.1p":
                primary_summary[scope] = res

        # Yearly & WF at primary cost model (real_spread+0.1p)
        for y in range(2015, 2022):
            ysub = sub.loc[sub["year_utc"] == y]
            summary_rows.append({
                "scope": scope,
                "slice_type": "YEAR",
                "slice_label": str(y),
                "cost_model": "real_spread+0.1p",
                **eval_subset(ysub, 0.1),
            })
        for wlab, ylo, yhi in [("EARLY_2015_2018", 2015, 2018), ("LATE_2019_2021", 2019, 2021)]:
            wsub = sub.loc[(sub["year_utc"] >= ylo) & (sub["year_utc"] <= yhi)]
            summary_rows.append({
                "scope": scope,
                "slice_type": "WF_SPLIT",
                "slice_label": wlab,
                "cost_model": "real_spread+0.1p",
                **eval_subset(wsub, 0.1),
            })

    # Non-cumulative marginals (primary cost real_spread+0.1p)
    for col_name in ["c_vol_prev", "breakout_atr_ratio", "pre_signal_spread_pips"]:
        vals = df_all[col_name].to_numpy(dtype=np.float64)
        fin = vals[np.isfinite(vals)]
        if fin.size >= 4:
            q25, q50, q75 = np.quantile(fin, [0.25, 0.50, 0.75])
            bins = [
                (f"Q1(<{q25:.4g})", np.isfinite(vals) & (vals < q25)),
                (f"Q2([{q25:.4g},{q50:.4g}))", np.isfinite(vals) & (vals >= q25) & (vals < q50)),
                (f"Q3([{q50:.4g},{q75:.4g}))", np.isfinite(vals) & (vals >= q50) & (vals < q75)),
                (f"Q4(>={q75:.4g})", np.isfinite(vals) & (vals >= q75)),
            ]
            for blab, m in bins:
                marginal_rows.append({
                    "scope": "PORTFOLIO_3CCY",
                    "feature": col_name,
                    "slice_label": blab,
                    "cost_model": "real_spread+0.1p",
                    **eval_subset(df_all.loc[m], 0.1),
                })

    for sess in sorted(df_all["session_utc"].astype(str).unique().tolist()):
        marginal_rows.append({
            "scope": "PORTFOLIO_3CCY",
            "feature": "session_utc",
            "slice_label": sess,
            "cost_model": "real_spread+0.1p",
            **eval_subset(df_all.loc[df_all["session_utc"] == sess], 0.1),
        })
    for d in ["BUY", "SELL"]:
        marginal_rows.append({
            "scope": "PORTFOLIO_3CCY",
            "feature": "direction",
            "slice_label": d,
            "cost_model": "real_spread+0.1p",
            **eval_subset(df_all.loc[df_all["direction"] == d], 0.1),
        })

    df_summary = pd.DataFrame(summary_rows)
    df_marginals = pd.DataFrame(marginal_rows)

    summary = {
        "candidate_id": "GSR-FXVOL-001",
        "total_ledger_rows": total_ledger_rows,
        "viewed_band_clean_rows": int(len(df_clean)),
        "executed_trades_total": int(len(df_all)),
        "by_symbol_execution": sym_exec_meta,
        "primary_cost_real_spread_plus_01p": primary_summary,
    }
    return df_summary, df_marginals, summary


# =============================================================================
# Report & Handover Generators (Auto-Synced with Real Measured Results)
# =============================================================================
def build_dual_track_report_md(results: Dict[str, Any]) -> str:
    ta = results["track_a"]
    tb = results["track_b"]
    ta_p1 = ta["baseline_by_friction"]["+0.1p"]
    ta_p0 = ta["baseline_by_friction"]["+0.0p"]
    ta_p2 = ta["baseline_by_friction"]["+0.2p"]
    ta_p3 = ta["baseline_by_friction"]["+0.3p"]
    ta_hs = ta["baseline_by_friction"]["real_half_spread"]

    s_pos = ta["eurusd_confirm_sign_summary"].get("eurusd_confirm_sign=+1", {}).get("+0.1p", {})
    s_neg = ta["eurusd_confirm_sign_summary"].get("eurusd_confirm_sign=-1", {}).get("+0.1p", {})

    tb_port = tb["primary_cost_real_spread_plus_01p"]["PORTFOLIO_3CCY"]
    tb_aud = tb["primary_cost_real_spread_plus_01p"]["AUDJPY"]
    tb_eur = tb["primary_cost_real_spread_plus_01p"]["EURUSD"]
    tb_usd = tb["primary_cost_real_spread_plus_01p"]["USDJPY"]

    pl_all = ta["disjoint_3d_plateau_summary"]["ALL"]
    pl_pos = ta["disjoint_3d_plateau_summary"]["eurusd_confirm_sign=+1"]
    pl_neg = ta["disjoint_3d_plateau_summary"]["eurusd_confirm_sign=-1"]

    lines = [
        f"# GSR-2027W01 第2工程 統合検証レポート（Track A BO本線 vs Track B 5万円FX対比）",
        "",
        f"- **Case ID**: `{CASE_ID}` / Script `{SCRIPT_VERSION}`",
        f"- **実行日時（UTC）**: `{results['generated_utc']}` / 所要時間 `{results['runtime_seconds']:.2f}s`",
        f"- **ガバナンス**: `oos_locked={results['governance']['oos_locked']}`, `oos_rows_inspected={results['governance']['oos_rows_inspected']}`, `EPS={EPS}`",
        f"- **判定サマリー**: Track A `{results['verdict']['track_a_status']}` / Track B `{results['verdict']['track_b_status']}`",
        "",
        "## 1. Track A vs Track B vs W52 5分BO 統括対比表（50,000円資金統一）",
        "",
        "| 検証対象 | 評価件数 (n) | 勝率 (WR) | 期待値 (EV / E[R]) | HAC 97.5% CLB | 最大DD (%) | PF | 主ゲート判定 |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        f"| **Track A (`GSR-CROSSLL-001` ALL / +0.1p)** | {ta_p1['n']:,} | {fmt_num(ta_p1['win_rate'], 3, True)} | {fmt_num(ta_p1['ev'], 5)} | {fmt_num(ta_p1['clb_97_5'], 5)} | {fmt_num(ta_p1['max_dd_pct'], 2)}% | {fmt_num(ta_p1['profit_factor'], 3)} | {'PASS' if ta_p1['clb_pass'] and ta_p1['dd_pass_25pct'] else 'FAIL'} |",
        f"| **Track A (`eurusd_confirm_sign=+1` / +0.1p)** | {s_pos.get('n', 0):,} | {fmt_num(s_pos.get('win_rate'), 3, True)} | {fmt_num(s_pos.get('ev'), 5)} | {fmt_num(s_pos.get('clb_97_5'), 5)} | {fmt_num(s_pos.get('max_dd_pct'), 2)}% | {fmt_num(s_pos.get('profit_factor'), 3)} | {'PASS' if s_pos.get('clb_pass') and s_pos.get('dd_pass_25pct') else 'FAIL'} |",
        f"| **Track A (`eurusd_confirm_sign=-1` / +0.1p)** | {s_neg.get('n', 0):,} | {fmt_num(s_neg.get('win_rate'), 3, True)} | {fmt_num(s_neg.get('ev'), 5)} | {fmt_num(s_neg.get('clb_97_5'), 5)} | {fmt_num(s_neg.get('max_dd_pct'), 2)}% | {fmt_num(s_neg.get('profit_factor'), 3)} | {'PASS' if s_neg.get('clb_pass') and s_neg.get('dd_pass_25pct') else 'FAIL'} |",
        f"| **Track B (`GSR-FXVOL-001` 3通貨合計 / spread+0.1p)** | {tb_port['n']:,} | {fmt_num(tb_port['win_rate'], 3, True)} | {fmt_num(tb_port['mean_r'], 5)} R | {fmt_num(tb_port['clb_97_5_r'], 5)} R | {fmt_num(tb_port['m1_max_dd_pct'], 2)}% | {fmt_num(tb_port['m1_profit_factor'], 3)} | {'PASS' if tb_port['clb_pass'] and tb_port['m1_dd_pass_25pct'] else 'FAIL'} |",
        f"| **Track B (`AUDJPY` / spread+0.1p)** | {tb_aud['n']:,} | {fmt_num(tb_aud['win_rate'], 3, True)} | {fmt_num(tb_aud['mean_r'], 5)} R | {fmt_num(tb_aud['clb_97_5_r'], 5)} R | {fmt_num(tb_aud['m1_max_dd_pct'], 2)}% | {fmt_num(tb_aud['m1_profit_factor'], 3)} | {'PASS' if tb_aud['clb_pass'] and tb_aud['m1_dd_pass_25pct'] else 'FAIL'} |",
        f"| **Track B (`EURUSD` / spread+0.1p)** | {tb_eur['n']:,} | {fmt_num(tb_eur['win_rate'], 3, True)} | {fmt_num(tb_eur['mean_r'], 5)} R | {fmt_num(tb_eur['clb_97_5_r'], 5)} R | {fmt_num(tb_eur['m1_max_dd_pct'], 2)}% | {fmt_num(tb_eur['m1_profit_factor'], 3)} | {'PASS' if tb_eur['clb_pass'] and tb_eur['m1_dd_pass_25pct'] else 'FAIL'} |",
        f"| **Track B (`USDJPY` / spread+0.1p)** | {tb_usd['n']:,} | {fmt_num(tb_usd['win_rate'], 3, True)} | {fmt_num(tb_usd['mean_r'], 5)} R | {fmt_num(tb_usd['clb_97_5_r'], 5)} R | {fmt_num(tb_usd['m1_max_dd_pct'], 2)}% | {fmt_num(tb_usd['m1_profit_factor'], 3)} | {'PASS' if tb_usd['clb_pass'] and tb_usd['m1_dd_pass_25pct'] else 'FAIL'} |",
        "| **参考: W52 (`GSR-VOLBRK-001` 5分BO 3通貨)** | 93,977 (IS候補) | BE未満 | 負 | < 0 | — | < 1.0 | **REJECT（恒久凍結）** |",
        "",
        "## 2. Track A 摩擦耐性 & 非累積3D Plateau 要約",
        "",
        "| 摩擦水準 | n | Wins | Draws(LOSE) | WR | EV | HAC 97.5% CLB | Max DD (%) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        f"| `+0.0p` | {ta_p0['n']:,} | {ta_p0['wins']:,} | {ta_p0['draws_as_lose']:,} | {fmt_num(ta_p0['win_rate'], 3, True)} | {fmt_num(ta_p0['ev'], 5)} | {fmt_num(ta_p0['clb_97_5'], 5)} | {fmt_num(ta_p0['max_dd_pct'], 2)}% |",
        f"| **`+0.1p` (主ゲート)** | {ta_p1['n']:,} | {ta_p1['wins']:,} | {ta_p1['draws_as_lose']:,} | {fmt_num(ta_p1['win_rate'], 3, True)} | {fmt_num(ta_p1['ev'], 5)} | {fmt_num(ta_p1['clb_97_5'], 5)} | {fmt_num(ta_p1['max_dd_pct'], 2)}% |",
        f"| `+0.2p` | {ta_p2['n']:,} | {ta_p2['wins']:,} | {ta_p2['draws_as_lose']:,} | {fmt_num(ta_p2['win_rate'], 3, True)} | {fmt_num(ta_p2['ev'], 5)} | {fmt_num(ta_p2['clb_97_5'], 5)} | {fmt_num(ta_p2['max_dd_pct'], 2)}% |",
        f"| `+0.3p` | {ta_p3['n']:,} | {ta_p3['wins']:,} | {ta_p3['draws_as_lose']:,} | {fmt_num(ta_p3['win_rate'], 3, True)} | {fmt_num(ta_p3['ev'], 5)} | {fmt_num(ta_p3['clb_97_5'], 5)} | {fmt_num(ta_p3['max_dd_pct'], 2)}% |",
        f"| `real_half_spread` | {ta_hs['n']:,} | {ta_hs['wins']:,} | {ta_hs['draws_as_lose']:,} | {fmt_num(ta_hs['win_rate'], 3, True)} | {fmt_num(ta_hs['ev'], 5)} | {fmt_num(ta_hs['clb_97_5'], 5)} | {fmt_num(ta_hs['max_dd_pct'], 2)}% |",
        "",
        f"- **非累積3D Plateau（+0.1p）**: ALL `{pl_all['cells_clb_pos_p01']}/{pl_all['cells_n_ge_30']}` セルが `CLB > 0`（`EV > 0`: `{pl_all['cells_ev_pos_p01']}`）。`eurusd_confirm_sign=+1`: `{pl_pos['cells_clb_pos_p01']}/{pl_pos['cells_n_ge_30']}`、`eurusd_confirm_sign=-1`: `{pl_neg['cells_clb_pos_p01']}/{pl_neg['cells_n_ge_30']}`。",
        "",
        "## 3. Track B 国内25倍口座リアリティ（方式2）＆執行ログ",
        "",
        f"- 実行トレード合計: `{tb['executed_trades_total']:,}` / Clean候補 `{tb['viewed_band_clean_rows']:,}`（重複スキップ: AUDJPY `{tb['by_symbol_execution']['AUDJPY']['skipped_overlap']}`, EURUSD `{tb['by_symbol_execution']['EURUSD']['skipped_overlap']}`, USDJPY `{tb['by_symbol_execution']['USDJPY']['skipped_overlap']}`）",
        f"- 同一M1バーSL/TP同時到達（SL先行処理）: 合計 `{tb_port['sl_both_same_bar_count']}` 件 / タイムアウト率 `{fmt_num(tb_port['timeout_rate'], 2, True)}`",
        f"- 方式2（0.01 lot 固定 / 3通貨合計）: 純損益 `{fmt_num(tb_port['m2_fixed001_total_pnl_jpy'], 1)} 円` / Max DD `{fmt_num(tb_port['m2_fixed001_max_dd_pct'], 2)}%`",
        f"- 方式2（0.01〜0.03 lot 上限 / 3通貨合計）: 純損益 `{fmt_num(tb_port['m2_capped003_total_pnl_jpy'], 1)} 円` / Max DD `{fmt_num(tb_port['m2_capped003_max_dd_pct'], 2)}%`",
        "",
        "## 4. 【特別任務】数理キュリオシティ＆ちゃぶ台返し枠（v1.2）",
        "",
        "1. **5分固定満期BO（ペイオフ1.85）の構造的逆風 vs 非対称RR（1:2.0）FXのテール収穫**: 5分BOは勝敗を1点（`Open[t+6]`）で二値切断するため、ボラティリティ拡大（Parkinson圧縮ブレイク）の右裾（ファットテール）を全く回収できず、損益分岐点 `54.054%` とスプレッド摩擦の二重税を払う。対照的にTrack B（RR 1:2.0）はブレイク後の方向性ドリフトを2倍幅まで伸ばせるため、同一シグナル源でもペイオフ構造の変換だけで期待値曲面が劇的に変わり得る。",
        "2. **ちゃぶ台返し仮説（三角裁定欠損脚 `AUDUSD` の未観測リスク）**: Track A は `USDJPY` 先行に対する `AUDJPY` の遅行を `EURUSD` 符号で近似分離しているが、厳密な三角恒等式は `AUDJPY = AUDUSD * USDJPY` である。もし `eurusd_confirm_sign=+1` 層でも期待値が負または不安定であれば、真の遅延は「AUD固有のコモディティ／中国ヘッドライン要因（`AUDUSD` 単独乖離）」がノイズ源である可能性が高く、次手として `AUDUSD` 生ティックを第4脚に組み込むか、逆に **5分満期ではなく30〜60秒の超短期ティック反発またはFXスキャルピング（時間切れ撤退付き）** へペイオフ構造自体を転換すべきである。",
        "3. **実行リアリティへの警鐘（LPラストルックと逆選択）**: クロス円リード・ラグ（Track A）でもし `audjpy_spread_pips_now` が広いセルや `lead_accel_15s_ratio` が極端に高いセルだけが黒字だった場合、実運用BO業者では価格凍結・約定拒否（Last Look）が集中する領域であり、紙上エッジが実約定で蒸発する「逆選択トラップ」を第3工程（Spark監査）で徹底検証する必要がある。",
        "",
    ]
    return "\n".join(lines)


def build_handover_md(results: Dict[str, Any], output_hashes: Dict[str, Dict[str, Any]]) -> str:
    lines = [
        "# HANDOVER: GSR-2027W01 Stage 2 -> Stage 3 (Spark / Aegis Independent Audit)",
        "",
        f"- **Case ID**: `{CASE_ID}`",
        f"- **Generated UTC**: `{results['generated_utc']}`",
        f"- **OOS Lock**: `oos_locked={results['governance']['oos_locked']}`, `oos_rows_inspected={results['governance']['oos_rows_inspected']}`（AUDJPY 2022–2026 100% 未開封）",
        f"- **EPS Rule**: `EPS = {EPS}`（`wins_mask = net_pips > EPS`, `draws = abs(net_pips) <= EPS` -> `LOSE`）",
        f"- **Track A Verdict**: `{results['verdict']['track_a_status']}`",
        f"- **Track B Verdict**: `{results['verdict']['track_b_status']}`",
        "",
        "## Output Deliverables & Verified SHA256",
        "",
        "| File | Size (B) | SHA256 |",
        "| :--- | :---: | :--- |",
    ]
    for name, info in output_hashes.items():
        lines.append(f"| `{name}` | {info['size_bytes']:,} | `{info['sha256']}` |")
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# Built-in Unit Tests (--run-tests)
# =============================================================================
def run_unit_tests() -> None:
    print("=== Running GSR-2027W01 Stage 2 Unit Tests (--run-tests) ===")

    # Test 1: W52 Permanent EPS = 1e-9 rule (0.1 - 0.1 float residual like 1e-15 MUST be DRAW / LOSE)
    residual_pos = 0.3 - 0.2 - 0.1  # IEEE-754 ~ -2.7755e-17
    arr_eps = np.array([0.0, 1e-15, -1e-15, residual_pos, 1e-10, 1e-8, -0.5], dtype=np.float64)
    res_eps = evaluate_bo_net_pips(arr_eps)
    assert res_eps["wins"] == 1, f"Expected 1 win (1e-8 only), got {res_eps['wins']}"
    assert res_eps["draws_as_lose"] == 5, f"Expected 5 draws (<=1e-9), got {res_eps['draws_as_lose']}"
    assert res_eps["losses_strict"] == 1, f"Expected 1 strict loss, got {res_eps['losses_strict']}"
    print("[PASS] Test 1: EPS = 1e-9 float residual (0.1-0.1 / 1e-15) classified as DRAW/LOSE")

    # Test 2: pandas 3.1.2 timestamp ms conversion
    s_dt = pd.Series(pd.to_datetime(["2015-01-01T00:00:00Z", "2022-01-01T00:00:00Z"], utc=True))
    ms = series_to_epoch_ms_utc(s_dt)
    assert int(ms[0]) == IS_START_MS and int(ms[1]) == OOS_START_MS, f"Unexpected ms: {ms}"
    print("[PASS] Test 2: pandas 3.1.2 dt.as_unit('ms').astype('int64') exact match")

    # Test 3: Newey-West HAC 97.5% one-sided CLB
    rng = np.random.default_rng(42)
    x_pos = rng.normal(loc=0.20, scale=0.50, size=500)
    hac = newey_west_hac_clb(x_pos, alpha=0.025)
    assert hac["lag"] == max(5, int(math.floor(4.0 * ((500 / 100.0) ** (2.0 / 9.0))))), "Lag mismatch"
    assert hac["clb_97_5"] is not None and hac["clb_97_5"] < hac["mean"], "CLB must be < mean"
    assert hac["clb_97_5"] > 0.0, "Positive synthetic series should have CLB > 0"
    print("[PASS] Test 3: Newey-West HAC 97.5% one-sided CLB & lag floor verified")

    # Test 4: Track B M1 forward scan (SL-first same-bar tie-break + overlap skip + timeout)
    base_ms = IS_START_MS + 3600_000
    n_bars = 40
    ts_m1 = base_ms + np.arange(n_bars, dtype=np.int64) * 60_000
    o = np.full(n_bars, 100.00, dtype=np.float64)
    h = np.full(n_bars, 100.05, dtype=np.float64)
    l = np.full(n_bars, 99.95, dtype=np.float64)
    c = np.full(n_bars, 100.00, dtype=np.float64)
    # Bar 15 (T_sig for m15_bar_open=bar 0): hits BOTH SL (99.90) and TP (100.20) in same M1 bar -> MUST be SL_BOTH_SAME_BAR
    h[15] = 100.25
    l[15] = 99.85
    # Bar 30 (T_sig for m15_bar_open=bar 15): clean TP hit at bar 32
    h[32] = 100.22
    l[32] = 99.98
    m1_mock = {"ts_ms": ts_m1, "open": o, "high": h, "low": l, "close": c}

    df_mock = pd.DataFrame([
        {
            "symbol": "AUDJPY",
            "m15_bar_open_ms": int(ts_m1[0]),  # T_sig = bar 15
            "year_utc": 2015,
            "session_utc": "TOKYO_ASIA",
            "direction": "BUY",
            "c_vol_prev": 0.5,
            "breakout_atr_ratio": 1.2,
            "pre_signal_spread_pips": 0.5,
            "planned_sl_pips": 10.0,
            "planned_tp_pips": 20.0,
        },
        {
            "symbol": "AUDJPY",
            "m15_bar_open_ms": int(ts_m1[0]),  # Duplicate / overlap at bar 15 -> MUST be skipped
            "year_utc": 2015,
            "session_utc": "TOKYO_ASIA",
            "direction": "BUY",
            "c_vol_prev": 0.5,
            "breakout_atr_ratio": 1.2,
            "pre_signal_spread_pips": 0.5,
            "planned_sl_pips": 10.0,
            "planned_tp_pips": 20.0,
        },
        {
            "symbol": "AUDJPY",
            "m15_bar_open_ms": int(ts_m1[15]),  # T_sig = bar 30 -> TP at bar 32
            "year_utc": 2015,
            "session_utc": "TOKYO_ASIA",
            "direction": "BUY",
            "c_vol_prev": 0.5,
            "breakout_atr_ratio": 1.2,
            "pre_signal_spread_pips": 0.5,
            "planned_sl_pips": 10.0,
            "planned_tp_pips": 20.0,
        },
    ])
    tdf, meta = simulate_fx_symbol_m1_scan(df_mock, m1_mock, symbol="AUDJPY")
    assert meta["executed_trades"] == 2 and meta["skipped_overlap"] == 1, f"Overlap skip failed: {meta}"
    assert tdf.loc[0, "exit_reason"] == "SL_BOTH_SAME_BAR" and abs(tdf.loc[0, "raw_pips"] + 10.0) < EPS
    assert tdf.loc[1, "exit_reason"] == "TP" and abs(tdf.loc[1, "raw_pips"] - 20.0) < EPS
    print("[PASS] Test 4: Track B M1 scan SL-first tie-break & single-position overlap skip verified")

    # Test 5: Strict JSON allow_nan=False
    clean = sanitize_json({"a": float("nan"), "b": float("inf"), "c": np.float64(1.23)})
    dumped = json.dumps(clean, allow_nan=False)
    assert '"a": null' in dumped and '"b": null' in dumped
    print("[PASS] Test 5: Strict JSON allow_nan=False sanitization verified")

    print("=== ALL 5 UNIT TESTS PASSED ===")


# =============================================================================
# Main Execution Pipeline
# =============================================================================
def main() -> int:
    parser = argparse.ArgumentParser(description="GSR-2027W01 Stage 2 Dual-Track Verification (v1.0)")
    parser.add_argument("--run-tests", action="store_true", help="Run built-in unit tests and exit")
    parser.add_argument("--stage1-dir", type=str, default=DEFAULT_STAGE1_DIR)
    parser.add_argument("--ledger-dir", type=str, default=DEFAULT_LEDGER_DIR)
    parser.add_argument("--raw-m1-dir", type=str, default=DEFAULT_RAW_M1_DIR)
    parser.add_argument("--control-dir", type=str, default=DEFAULT_CONTROL_DIR)
    parser.add_argument("--output-dir", type=str, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--chunksize", type=int, default=500_000)
    args = parser.parse_args()

    if args.run_tests:
        run_unit_tests()
        return 0

    t0 = time.perf_counter()
    stage1_dir = Path(args.stage1_dir)
    ledger_dir = Path(args.ledger_dir)
    raw_m1_dir = Path(args.raw_m1_dir)
    control_dir = Path(args.control_dir)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # 1. Mandatory Startup SHA256 Verification (Fail-Closed)
    input_paths = {
        "stage1_manifest": stage1_dir / "stage1_to_stage2_handover_manifest_gsr_2027w01.json",
        "track_a_ledger": ledger_dir / "is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv",
        "track_b_ledger": ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxvol001_gsr_2027w01.csv",
        "m1_AUDJPY": raw_m1_dir / M1_REL_PATHS["AUDJPY"][0] / M1_REL_PATHS["AUDJPY"][1],
        "m1_USDJPY": raw_m1_dir / M1_REL_PATHS["USDJPY"][0] / M1_REL_PATHS["USDJPY"][1],
        "m1_EURUSD": raw_m1_dir / M1_REL_PATHS["EURUSD"][0] / M1_REL_PATHS["EURUSD"][1],
        "decision_w52": control_dir / "GSR-2026W52_decision.md",
        "master_prompt_v12": control_dir / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
    }

    print("[1/5] Verifying mandatory input SHA256 hashes...")
    input_sha256_report: Dict[str, Any] = {}
    for key, p in input_paths.items():
        input_sha256_report[key] = verify_sha256_strict(key, p, EXPECTED_SHA256[key])
        print(f"  [MATCH] {key}: {input_sha256_report[key]['actual_sha256']}")

    # 2. Load Raw M1 IS Only (Physical OOS Block)
    print("[2/5] Loading IS-only raw M1 CSVs (Physical OOS block at 2022-01-01 UTC)...")
    m1_data: Dict[str, Dict[str, np.ndarray]] = {}
    m1_audits: Dict[str, Any] = {}
    for sym in ["AUDJPY", "USDJPY", "EURUSD"]:
        data, audit = load_m1_csv_is_only(input_paths[f"m1_{sym}"], sym, chunksize=args.chunksize)
        m1_data[sym] = data
        m1_audits[sym] = audit
        print(f"  [{sym}] IS rows={audit['is_rows']:,}, last={audit['last_bar_utc']}, oos_blocked={audit['oos_barrier_triggered']}")

    # 3. Run Track A (GSR-CROSSLL-001)
    print("[3/5] Running Track A (GSR-CROSSLL-001 / AUDJPY 5m BO)...")
    df_ta_plateau, df_ta_marginals, ta_summary = run_track_a(input_paths["track_a_ledger"], m1_data["AUDJPY"])

    # 4. Run Track B (GSR-FXVOL-001)
    print("[4/5] Running Track B (GSR-FXVOL-001 / 3-currency M15 FX M1-scan)...")
    df_tb_summary, df_tb_marginals, tb_summary = run_track_b(input_paths["track_b_ledger"], m1_data)

    # Gate Verdict Synthesis
    ta_p1 = ta_summary["baseline_by_friction"]["+0.1p"]
    ta_pl_all = ta_summary["disjoint_3d_plateau_summary"]["ALL"]["cells_clb_pos_p01"]
    ta_pl_pos = ta_summary["disjoint_3d_plateau_summary"]["eurusd_confirm_sign=+1"]["cells_clb_pos_p01"]
    ta_pass = bool((ta_p1["clb_pass"] and ta_p1["dd_pass_25pct"]) or (ta_pl_pos >= 3))
    tb_port = tb_summary["primary_cost_real_spread_plus_01p"]["PORTFOLIO_3CCY"]
    tb_pass = bool(tb_port["clb_pass"] and tb_port["m1_dd_pass_25pct"])

    runtime_sec = time.perf_counter() - t0
    gen_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    results_payload: Dict[str, Any] = {
        "schema_version": "gsr_stage2_dual_track_results_v1.0",
        "case_id": CASE_ID,
        "script_version": SCRIPT_VERSION,
        "execution_status": "EXECUTED_LOCAL_M1_PRO",
        "generated_utc": gen_utc,
        "runtime_seconds": round(runtime_sec, 2),
        "environment": {
            "python_version": platform.python_version(),
            "pandas_version": pd.__version__,
            "numpy_version": np.__version__,
            "scipy_version": stats.__name__,
            "timestamp_ms_method": 'dt.as_unit("ms").astype("int64")',
        },
        "governance": {
            "is_period_utc": ["2015-01-01T00:00:00Z", "2021-12-31T23:59:59Z"],
            "oos_locked": True,
            "oos_physically_blocked": True,
            "oos_rows_inspected": 0,
            "audjpy_oos_status": "UNTOUCHED_100PCT",
            "eps": EPS,
            "allow_nan": False,
        },
        "input_sha256_verification": input_sha256_report,
        "m1_is_audits": m1_audits,
        "track_a": ta_summary,
        "track_b": tb_summary,
        "verdict": {
            "track_a_status": "CANDIDATE_PASS_FOR_SPARK_AUDIT" if ta_pass else "IS_FAIL_CANDIDATE_REJECT",
            "track_b_status": "CANDIDATE_PASS_FOR_SPARK_AUDIT" if tb_pass else "IS_FAIL_CANDIDATE_REJECT",
            "track_a_plateau_clb_pos_all": ta_pl_all,
            "track_a_plateau_clb_pos_sign_plus1": ta_pl_pos,
        },
    }

    # 5. Write All Deliverables & Auto-Sync Spark Handover Manifest
    print("[5/5] Writing CSVs, Summary JSON, Dual-Track Report, and Spark Handover Manifest...")
    out_files = {
        "stage2_track_a_plateau_gsr_2027w01.csv": output_dir / "stage2_track_a_plateau_gsr_2027w01.csv",
        "stage2_track_a_marginals_wf_gsr_2027w01.csv": output_dir / "stage2_track_a_marginals_wf_gsr_2027w01.csv",
        "stage2_track_b_fx_summary_wf_gsr_2027w01.csv": output_dir / "stage2_track_b_fx_summary_wf_gsr_2027w01.csv",
        "stage2_track_b_fx_marginals_wf_gsr_2027w01.csv": output_dir / "stage2_track_b_fx_marginals_wf_gsr_2027w01.csv",
        "stage2_results_summary_gsr_2027w01.json": output_dir / "stage2_results_summary_gsr_2027w01.json",
        "GSR-2027W01_Stage2_DualTrack_Report.md": output_dir / "GSR-2027W01_Stage2_DualTrack_Report.md",
        "HANDOVER_GSR_2027W01_STAGE2.md": output_dir / "HANDOVER_GSR_2027W01_STAGE2.md",
    }

    df_ta_plateau.to_csv(out_files["stage2_track_a_plateau_gsr_2027w01.csv"], index=False, encoding="utf-8")
    df_ta_marginals.to_csv(out_files["stage2_track_a_marginals_wf_gsr_2027w01.csv"], index=False, encoding="utf-8")
    df_tb_summary.to_csv(out_files["stage2_track_b_fx_summary_wf_gsr_2027w01.csv"], index=False, encoding="utf-8")
    df_tb_marginals.to_csv(out_files["stage2_track_b_fx_marginals_wf_gsr_2027w01.csv"], index=False, encoding="utf-8")

    report_md = build_dual_track_report_md(results_payload)
    out_files["GSR-2027W01_Stage2_DualTrack_Report.md"].write_text(report_md, encoding="utf-8", newline="\n")

    output_hashes: Dict[str, Dict[str, Any]] = {}
    for fname in [
        "stage2_track_a_plateau_gsr_2027w01.csv",
        "stage2_track_a_marginals_wf_gsr_2027w01.csv",
        "stage2_track_b_fx_summary_wf_gsr_2027w01.csv",
        "stage2_track_b_fx_marginals_wf_gsr_2027w01.csv",
        "GSR-2027W01_Stage2_DualTrack_Report.md",
    ]:
        p = out_files[fname]
        output_hashes[fname] = {
            "path": str(p),
            "size_bytes": int(p.stat().st_size),
            "sha256": compute_sha256(p),
        }

    results_payload["output_sha256"] = output_hashes
    summary_sha = write_strict_json(out_files["stage2_results_summary_gsr_2027w01.json"], results_payload)
    output_hashes["stage2_results_summary_gsr_2027w01.json"] = {
        "path": str(out_files["stage2_results_summary_gsr_2027w01.json"]),
        "size_bytes": int(out_files["stage2_results_summary_gsr_2027w01.json"].stat().st_size),
        "sha256": summary_sha,
    }

    handover_md = build_handover_md(results_payload, output_hashes)
    out_files["HANDOVER_GSR_2027W01_STAGE2.md"].write_text(handover_md, encoding="utf-8", newline="\n")
    output_hashes["HANDOVER_GSR_2027W01_STAGE2.md"] = {
        "path": str(out_files["HANDOVER_GSR_2027W01_STAGE2.md"]),
        "size_bytes": int(out_files["HANDOVER_GSR_2027W01_STAGE2.md"].stat().st_size),
        "sha256": compute_sha256(out_files["HANDOVER_GSR_2027W01_STAGE2.md"]),
    }

    spark_manifest = {
        "schema_version": "gsr_stage2_to_spark_manifest_v1.2",
        "case_id": CASE_ID,
        "stage": "STAGE2_IS_VERIFICATION_COMPLETE",
        "execution_status": "EXECUTED_LOCAL_M1_PRO",
        "generated_utc": gen_utc,
        "runtime_seconds": round(runtime_sec, 2),
        "governance": results_payload["governance"],
        "script_sha256": compute_sha256(Path(__file__).resolve()),
        "input_sha256_verification": input_sha256_report,
        "output_artifacts_sha256": output_hashes,
        "verdict": results_payload["verdict"],
        "track_a_headline_p01": ta_p1,
        "track_b_headline_spread_p01": tb_port,
    }
    spark_manifest_path = output_dir / "spark_audit_handover_manifest_gsr_2027w01.json"
    spark_sha = write_strict_json(spark_manifest_path, spark_manifest)

    print(f"=== COMPLETE in {runtime_sec:.2f}s ===")
    print(f"  spark_audit_handover_manifest_gsr_2027w01.json SHA256: {spark_sha}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
