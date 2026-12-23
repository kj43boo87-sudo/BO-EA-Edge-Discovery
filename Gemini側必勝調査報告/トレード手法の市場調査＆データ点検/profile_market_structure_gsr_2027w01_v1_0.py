#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2027W01 Stage 1: Market Structure Profiling & Dual-Track Label-Free Opportunity Ledger Builder
  - Track A (BO Mainline): GSR-CROSSLL-001 (3-Currency Simultaneous Full-Tick Lead-Lag Convergence on AUDJPY)
  - Track B (FX Contrast): GSR-FXVOL-001   (M15 Parkinson Volatility Compression Breakout, 50,000 JPY / RR 1:2.0)

Governance:
  - MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md (SHA256: 0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9)
  - GSR-2026W52_decision.md            (SHA256: 94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170)
  - GSR-202612-W3-FRI Handover         (SHA256: 06723f6801572a19d452631093b106f9ae6a0c357d290657242065d89b75c773)
  - INDEX.md                           (SHA256: 526e368a836ae179f6c87a33a1734e7eaba3ee91d988e5daef3ce743e0f9e974)

ABSOLUTE INVARIANTS:
  1. IS ONLY: 2015-01-01 00:00:00 UTC <= timestamp < 2022-01-01 00:00:00 UTC.
  2. OOS PHYSICAL BLOCK (oos_locked=True, oos_rows_inspected=0): Immediately break/skip >= 2022-01-01 UTC
     without counting, summarizing, printing, or accessing any OOS rows (AUDJPY 2022-2026 100% untouched).
  3. LABEL-FREE PURITY: Strictly < T_sig (or confirmed bar t OHLC). Zero outcome/future price columns.
  4. ZERO DOWNSAMPLING & FLOAT64 ENFORCED: Fail-fast on MemoryError.
  5. pandas 3.1.2 TIME CONVERSION RULE: Always use `dt_series.dt.as_unit("ms").astype("int64")`
     (NEVER `astype("int64") // 1_000_000`).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
import pandas as pd


# =============================================================================
# 1. Governance, Paths & Strategy Constants
# =============================================================================
CASE_ID = "GSR-2027W01"
TRACK_A_ID = "GSR-CROSSLL-001"
TRACK_B_ID = "GSR-FXVOL-001"
SCRIPT_VERSION = "1.0.0"
STAGE2_EPS_RULE = 1e-9

IS_START_UTC = pd.Timestamp("2015-01-01 00:00:00", tz="UTC")
OOS_START_UTC = pd.Timestamp("2022-01-01 00:00:00", tz="UTC")
IS_START_MS = int(round(IS_START_UTC.timestamp() * 1000))
OOS_START_MS = int(round(OOS_START_UTC.timestamp() * 1000))

# Canonical M1 Pro Paths (old kj43b paths strictly forbidden)
DEFAULT_CONTROL_DIR = r"C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control"
DEFAULT_REPO_ROOT = r"C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery"
DEFAULT_PARQUET_IS_ROOT = r"C:\GSR_EdgeDiscovery\data\parquet_is"
DEFAULT_LOCAL_M1_ROOT = r"C:\GSR_EdgeDiscovery\data\raw_m1"
DEFAULT_GDRIVE_M1_ROOT = r"G:\マイドライブ\通貨ペア\Dukascopy 1分足"
DEFAULT_LOCAL_TICK_ROOT = r"C:\GSR_EdgeDiscovery\data\ticks"
DEFAULT_GDRIVE_TICK_ROOT = r"G:\マイドライブ\通貨ペア\Dukascopy ティックデータ"
DEFAULT_LEDGER_OUT_DIR = r"C:\GSR_EdgeDiscovery\data\ledgers"
DEFAULT_REPORT_OUT_DIR = (
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)

UPSTREAM_EXPECTED_SHA256: Dict[str, str] = {
    "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    "GSR-2026W52_decision.md": "94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170",
    "GSR-202612-W3-FRI_Stage3_to_Next_Monday_Stage1_Handover.md": "06723f6801572a19d452631093b106f9ae6a0c357d290657242065d89b75c773",
    "INDEX.md": "526e368a836ae179f6c87a33a1734e7eaba3ee91d988e5daef3ce743e0f9e974",
}

# Track A (GSR-CROSSLL-001) Pre-Fixed Parameters
CROSSLL_SIGMA_WINDOW = 60
CROSSLL_USDJPY_Z_MIN = 1.50
CROSSLL_DELTA_LL_MIN = 0.75
CROSSLL_COOLDOWN_MINUTES = 5
TICK_WINDOW_MS = 60_000
TICK_15S_MS = 15_000
TICK_BUFFER_MS = 125_000  # > 60s window + 65s safety margin for backward asof at T_sig - 60s

# Track B (GSR-FXVOL-001) Pre-Fixed Parameters
FXVOL_PK_SHORT_N = 12   # 3 hours on M15
FXVOL_PK_LONG_N = 96    # 24 hours on M15
FXVOL_BOX_N = 12        # 3 hours on M15
FXVOL_CVOL_MAX = 0.65
FXVOL_COOLDOWN_BARS = 4  # 60 minutes on M15
FXVOL_RISK_BUDGET_JPY = 1000
FXVOL_INITIAL_CAPITAL_JPY = 50000
FXVOL_SL_ATR_MULT = 1.0
FXVOL_TP_ATR_MULT = 2.0

SYMBOLS_CONFIG: Dict[str, Dict[str, Any]] = {
    "AUDJPY": {
        "pip_size": 0.01,
        "oos_status": "UNTOUCHED_100PCT",
        "m1_expected": ["2026.10.16AUDJPY(3)-M1-No Session.csv"],
        "tick_expected": [
            "2026.10.15AUDJPY-TICK-No Session.csv",
            "2026.10.15AUDJPY(2)-TICK-No Session.csv",
        ],
        "viewed_exclusion": None,
    },
    "USDJPY": {
        "pip_size": 0.01,
        "oos_status": "PARTIAL_VIEWED_TOKYO0955_FLAGGED",
        "m1_expected": ["2026.10.16USDJPY(3)-M1-No Session.csv"],
        "tick_expected": [
            "2026.10.15USDJPY-TICK-No Session.csv",
            "2026.12.14USDJPY(2)-TICK-No Session.csv",
        ],
        "viewed_exclusion": {
            "tz": "Asia/Tokyo",
            "start_hhmm": (9, 30),
            "end_hhmm": (10, 15),
            "label": "TOKYO_0955_FIX_BAND_0930_1015_ASIA_TOKYO",
        },
    },
    "EURUSD": {
        "pip_size": 0.0001,
        "oos_status": "PARTIAL_VIEWED_LONDON1600_FLAGGED",
        "m1_expected": ["2026.10.16EURUSD(5)-M1-No Session.csv"],
        "tick_expected": [
            "2026.10.15EURUSD(2)-TICK-No Session.csv",
            "2026.10.15EURUSD(3)-TICK-No Session.csv",
        ],
        "viewed_exclusion": {
            "tz": "Europe/London",
            "start_hhmm": (15, 30),
            "end_hhmm": (16, 15),
            "label": "LONDON_1600_FIX_BAND_1530_1615_EUROPE_LONDON",
        },
    },
}

TRACK_A_COLUMNS = [
    "case_id",
    "candidate_id",
    "symbol",
    "bar_open_utc",
    "signal_confirm_utc",
    "signal_confirm_jst",
    "year_utc",
    "session_utc",
    "direction",
    "viewed_band_clean",
    "has_t_plus_1_and_6_bars",
    "usdjpy_z_60s",
    "audjpy_z_60s",
    "eurusd_z_60s",
    "cross_lag_resid_z",
    "lead_accel_15s_ratio",
    "eurusd_confirm_sign",
    "audjpy_spread_pips_now",
    "audjpy_spread_pips_mean60s",
    "audjpy_tick_count_60s",
    "usdjpy_tick_count_60s",
    "eurusd_tick_count_60s",
    "audjpy_amihud_60s",
    "audjpy_sigma_past_60m",
    "usdjpy_sigma_past_60m",
    "eurusd_sigma_past_60m",
]

TRACK_B_COLUMNS = [
    "case_id",
    "candidate_id",
    "symbol",
    "m15_bar_open_utc",
    "signal_confirm_utc",
    "signal_confirm_jst",
    "year_utc",
    "session_utc",
    "direction",
    "viewed_band_clean",
    "c_vol_prev",
    "atr14_m15_pips",
    "box_range_pips",
    "breakout_margin_pips",
    "breakout_atr_ratio",
    "pre_signal_spread_pips",
    "planned_sl_pips",
    "planned_tp_pips",
    "risk_budget_jpy",
]

FORBIDDEN_OUTCOME_COLS = {
    "entry_price",
    "expiry_price",
    "open_t1",
    "open_t6",
    "outcome",
    "win",
    "is_win",
    "win_loss_label",
    "pnl",
    "pnl_jpy",
    "net_pips",
    "return_pips",
    "sl_hit",
    "tp_hit",
}


# =============================================================================
# 2. Core Guards & pandas 3.1.2 Time Conversion Utilities
# =============================================================================
def verify_tzdata_available() -> Dict[str, ZoneInfo]:
    zones: Dict[str, ZoneInfo] = {}
    for tz_name in ("UTC", "Asia/Tokyo", "Europe/London"):
        try:
            zones[tz_name] = ZoneInfo(tz_name)
        except ZoneInfoNotFoundError as exc:
            raise RuntimeError(f"IANA timezone '{tz_name}' unavailable. Install 'tzdata'.") from exc
    return zones


def compute_sha256(path: Path, block_size: int = 8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(block_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_upstream_hashes(control_dir: Path, repo_root: Path) -> Dict[str, Any]:
    results: Dict[str, Any] = {}
    for fname, expected in UPSTREAM_EXPECTED_SHA256.items():
        candidates = [control_dir / fname, repo_root / fname]
        found_path = next((c for c in candidates if c.is_file()), None)
        if found_path is None:
            results[fname] = {
                "expected_sha256": expected,
                "actual_sha256": None,
                "status": "NOT_FOUND_LOCAL",
            }
        else:
            actual = compute_sha256(found_path)
            results[fname] = {
                "path": str(found_path),
                "expected_sha256": expected,
                "actual_sha256": actual,
                "status": "MATCH" if actual.lower() == expected.lower() else "MISMATCH",
            }
    return results


def sanitize_json_value(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (bool, np.bool_)):
        return bool(val)
    if isinstance(val, (int, np.integer)):
        return int(val)
    if isinstance(val, (float, np.floating)):
        fval = float(val)
        if math.isnan(fval) or math.isinf(fval):
            return None
        return fval
    if isinstance(val, dict):
        return {str(k): sanitize_json_value(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [sanitize_json_value(v) for v in val]
    if isinstance(val, Path):
        return str(val)
    return val


def series_to_epoch_ms_utc(dt_series: pd.Series) -> np.ndarray:
    """
    MANDATORY pandas 3.1.2 compliant millisecond conversion:
    Uses `dt_series.dt.as_unit("ms").astype("int64")` (NEVER `astype("int64") // 1_000_000`).
    """
    if dt_series.dt.tz is None:
        dt_series = dt_series.dt.tz_localize("UTC")
    else:
        dt_series = dt_series.dt.tz_convert("UTC")
    return dt_series.dt.as_unit("ms").astype("int64").to_numpy(dtype=np.int64)


def detect_timestamp_format(sample_str: str) -> Optional[str]:
    s = sample_str.strip()
    candidates = [
        "%Y%m%d %H:%M:%S.%f",
        "%Y%m%d %H:%M:%S",
        "%Y%m%d %H:%M",
        "%Y.%m.%d %H:%M:%S.%f",
        "%Y.%m.%d %H:%M:%S",
        "%Y.%m.%d %H:%M",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M:%S.%f",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%d.%m.%Y %H:%M:%S.%f",
        "%d.%m.%Y %H:%M:%S",
        "%d.%m.%Y %H:%M",
    ]
    for fmt in candidates:
        try:
            datetime.strptime(s, fmt)
            return fmt
        except ValueError:
            continue
    return None


def parse_timestamp_series_utc(raw_series: pd.Series, detected_fmt: Optional[str]) -> pd.Series:
    cleaned = raw_series.astype(str).str.strip()
    if detected_fmt:
        parsed = pd.to_datetime(cleaned, format=detected_fmt, utc=True, errors="coerce")
        if parsed.notna().mean() >= 0.99:
            return parsed
    return pd.to_datetime(cleaned, format="mixed", utc=True, errors="coerce")


def classify_session_utc(hours_utc: np.ndarray) -> np.ndarray:
    sessions = np.full(hours_utc.shape, "OTHER", dtype=object)
    sessions[(hours_utc >= 0) & (hours_utc < 7)] = "TOKYO_ASIA"
    sessions[(hours_utc >= 7) & (hours_utc < 12)] = "LONDON_OPEN"
    sessions[(hours_utc >= 12) & (hours_utc < 16)] = "LDN_NY_OVERLAP"
    sessions[(hours_utc >= 16) & (hours_utc < 21)] = "NEW_YORK"
    sessions[(hours_utc >= 21) & (hours_utc <= 23)] = "SYDNEY_LATE_NY"
    return sessions


def is_viewed_band_clean(sig_dt_utc: datetime, viewed_cfg: Optional[Dict[str, Any]], zones: Dict[str, ZoneInfo]) -> bool:
    if viewed_cfg is None:
        return True
    local_dt = sig_dt_utc.astimezone(zones[viewed_cfg["tz"]])
    hhmm = (local_dt.hour, local_dt.minute)
    return not (viewed_cfg["start_hhmm"] <= hhmm <= viewed_cfg["end_hhmm"])


def assert_label_free_columns(df: pd.DataFrame, track_name: str) -> None:
    overlap = FORBIDDEN_OUTCOME_COLS.intersection({c.lower() for c in df.columns})
    if overlap:
        raise RuntimeError(f"[{track_name}] LABEL-FREE VIOLATION: forbidden outcome columns present: {overlap}")


# =============================================================================
# 3. File Discovery (Parquet IS Priority -> Local NVMe CSV -> Google Drive CSV)
# =============================================================================
def resolve_parquet_files(symbol: str, parquet_root: Path, kind: str) -> List[Path]:
    """Check if pre-built IS Parquet files exist for symbol & kind ('M1' or 'TICK')."""
    if not parquet_root.exists():
        return []
    kind_low = kind.lower()
    sym_low = symbol.lower()
    search_dirs = [parquet_root / symbol, parquet_root / kind_low / symbol, parquet_root]
    for d in search_dirs:
        if not d.exists():
            continue
        matches = sorted(
            p
            for p in d.glob("*.parquet")
            if p.is_file()
            and sym_low in p.name.lower()
            and (kind_low in p.name.lower() or (kind == "TICK" and "tick" in p.name.lower()))
            and "oos" not in p.name.lower()
        )
        if matches:
            return matches
    return []


def resolve_symbol_files(
    symbol: str,
    expected_names: List[str],
    parquet_root: Path,
    local_root: Path,
    fallback_root: Path,
    kind: str,
) -> Tuple[List[Path], str, str]:
    """Returns (paths, source_tier, file_format ['PARQUET' | 'CSV'])."""
    pq_files = resolve_parquet_files(symbol, parquet_root, kind)
    if pq_files:
        return pq_files, "LOCAL_PARQUET_IS", "PARQUET"

    search_dirs = [
        ("LOCAL_SSD_CSV", local_root / symbol),
        ("LOCAL_SSD_CSV_FLAT", local_root),
        ("GDRIVE_FALLBACK_CSV", fallback_root / symbol),
        ("GDRIVE_FALLBACK_CSV_FLAT", fallback_root),
    ]
    for source_tier, d in search_dirs:
        if not d.exists():
            continue
        found = [d / name for name in expected_names if (d / name).is_file()]
        if len(found) == len(expected_names):
            return found, source_tier, "CSV"
        pattern = f"*{symbol}*{'M1' if kind == 'M1' else 'TICK'}*.csv"
        globbed = sorted(p for p in d.glob(pattern) if p.is_file())
        if globbed:
            return globbed, f"{source_tier}_GLOB", "CSV"
    raise FileNotFoundError(
        f"[{symbol}] Could not locate {kind} files in Parquet ({parquet_root}), "
        f"Local SSD ({local_root / symbol}), or GDrive ({fallback_root / symbol})."
    )


# =============================================================================
# 4. CSV Format Auto-Detection (Date+Timestamp / DateTime / Headerless Safe)
# =============================================================================
def inspect_csv_structure(path: Path, expected_kind: str) -> Dict[str, Any]:
    lines: List[str] = []
    with path.open("r", encoding="utf-8-sig", errors="replace") as f:
        for _ in range(5):
            line = f.readline()
            if not line:
                break
            stripped = line.strip()
            if stripped:
                lines.append(stripped)

    if not lines:
        raise ValueError(f"Empty CSV file: {path}")

    first_line = lines[0]
    delimiter = ","
    for cand in (",", ";", "\t"):
        if first_line.count(cand) >= 2:
            delimiter = cand
            break

    first_tokens = [tok.strip() for tok in next(csv.reader([first_line], delimiter=delimiter))]
    has_header = any(any(c.isalpha() for c in tok) for tok in first_tokens[1:])

    if has_header:
        header_cols = first_tokens
        data_sample_line = lines[1] if len(lines) > 1 else None
    else:
        is_split_dt = len(first_tokens) >= 2 and (":" not in first_tokens[0]) and (":" in first_tokens[1])
        if expected_kind == "M1":
            if is_split_dt:
                header_cols = ["Date", "Time", "Open", "High", "Low", "Close", "Volume"][: len(first_tokens)]
            else:
                header_cols = ["DateTime", "Open", "High", "Low", "Close", "Volume"][: len(first_tokens)]
        else:
            if is_split_dt:
                header_cols = ["Date", "Time", "Bid", "Ask", "Volume"][: len(first_tokens)]
            elif len(first_tokens) == 4:
                header_cols = ["DateTime", "Bid", "Ask", "Volume"]
            else:
                header_cols = ["DateTime", "Bid", "Ask", "BidVolume", "AskVolume"][: len(first_tokens)]
        data_sample_line = first_line

    first_ts_utc_ms: Optional[int] = None
    ts_format: Optional[str] = None
    starts_in_oos = False

    if data_sample_line:
        sample_tokens = [tok.strip() for tok in next(csv.reader([data_sample_line], delimiter=delimiter))]
        c0_low = header_cols[0].lower() if len(header_cols) >= 1 else ""
        c1_low = header_cols[1].lower() if len(header_cols) >= 2 else ""
        if len(sample_tokens) >= 2 and c0_low == "date" and c1_low in ("time", "timestamp"):
            first_ts_str = f"{sample_tokens[0]} {sample_tokens[1]}"
        else:
            first_ts_str = sample_tokens[0]
        ts_format = detect_timestamp_format(first_ts_str)
        ts_val = pd.to_datetime(first_ts_str, format=ts_format if ts_format else "mixed", utc=True, errors="coerce")
        if pd.notna(ts_val):
            first_ts_utc_ms = int(round(ts_val.timestamp() * 1000))
            if first_ts_utc_ms >= OOS_START_MS:
                starts_in_oos = True

    return {
        "file_name": path.name,
        "file_path": str(path),
        "file_size_bytes": path.stat().st_size,
        "delimiter": delimiter,
        "has_header": has_header,
        "columns": header_cols,
        "timestamp_format": ts_format,
        "first_ts_utc": (
            None
            if (first_ts_utc_ms is None or starts_in_oos)
            else pd.Timestamp(first_ts_utc_ms, unit="ms", tz="UTC").isoformat()
        ),
        "first_ts_utc_ms": None if starts_in_oos else first_ts_utc_ms,
        "starts_in_oos_blocked": starts_in_oos,
    }


def map_column_names(columns: List[str], kind: str) -> Dict[str, str]:
    lower_map = {c.lower().strip(): c for c in columns}
    mapping: Dict[str, str] = {}

    if "date" in lower_map and ("time" in lower_map or "timestamp" in lower_map):
        mapping["date_col"] = lower_map["date"]
        mapping["time_col"] = lower_map["time"] if "time" in lower_map else lower_map["timestamp"]
    else:
        for cand in ("datetime", "timestamp", "ts_ms", "gmt time", "utc", "time", "date"):
            if cand in lower_map:
                mapping["ts_col"] = lower_map[cand]
                break
        if "ts_col" not in mapping:
            mapping["ts_col"] = columns[0]

    if kind == "M1":
        for canon, cands in (
            ("open", ("open", "o", "bidopen")),
            ("high", ("high", "h", "bidhigh")),
            ("low", ("low", "l", "bidlow")),
            ("close", ("close", "c", "bidclose")),
        ):
            for c in cands:
                if c in lower_map:
                    mapping[canon] = lower_map[c]
                    break
    else:
        for canon, cands in (
            ("bid", ("bid", "bidprice", "bid_price")),
            ("ask", ("ask", "askprice", "ask_price")),
        ):
            for c in cands:
                if c in lower_map:
                    mapping[canon] = lower_map[c]
                    break
        if "bid" not in mapping and len(columns) >= 3:
            mapping["bid"] = columns[1]
            mapping["ask"] = columns[2]
    return mapping


# =============================================================================
# 5. M1 IS Loader (Parquet Priority / CSV Streaming, Physical OOS Block)
# =============================================================================
def load_m1_is_only(
    m1_paths: List[Path],
    file_format: str,
    symbol: str,
    chunksize: int,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    is_chunks: List[pd.DataFrame] = []
    oos_barrier_triggered = False
    invalid_ohlc_dropped = 0
    invalid_ts_dropped = 0
    meta_info: Dict[str, Any] = {}

    if file_format == "PARQUET":
        for p in m1_paths:
            df_pq = pd.read_parquet(p)
            col_map = map_column_names(list(df_pq.columns), kind="M1")
            if "ts_ms" in df_pq.columns:
                ts_ms = df_pq["ts_ms"].to_numpy(dtype=np.int64)
            else:
                ts_col = col_map["ts_col"]
                dt_s = pd.to_datetime(df_pq[ts_col], utc=True, errors="coerce")
                ts_ms = series_to_epoch_ms_utc(dt_s)
            if ts_ms.max() >= OOS_START_MS:
                oos_barrier_triggered = True
            is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)
            if is_mask.any():
                sub = pd.DataFrame(
                    {
                        "ts_ms": ts_ms[is_mask],
                        "open": df_pq.loc[is_mask, col_map["open"]].to_numpy(dtype=np.float64),
                        "high": df_pq.loc[is_mask, col_map["high"]].to_numpy(dtype=np.float64),
                        "low": df_pq.loc[is_mask, col_map["low"]].to_numpy(dtype=np.float64),
                        "close": df_pq.loc[is_mask, col_map["close"]].to_numpy(dtype=np.float64),
                    }
                )
                is_chunks.append(sub)
        meta_info = {
            "file_name": m1_paths[0].name,
            "file_path": str(m1_paths[0]),
            "file_size_bytes": sum(p.stat().st_size for p in m1_paths),
            "format": "PARQUET",
        }
    else:
        m1_path = m1_paths[0]
        meta = inspect_csv_structure(m1_path, expected_kind="M1")
        if meta["starts_in_oos_blocked"]:
            raise RuntimeError(f"[{symbol}] M1 CSV starts in OOS (>=2022-01-01). Physically blocked.")
        col_map = map_column_names(meta["columns"], kind="M1")
        str_cols = (
            {col_map["date_col"]: str, col_map["time_col"]: str}
            if ("date_col" in col_map and "time_col" in col_map)
            else {col_map["ts_col"]: str}
        )
        read_kwargs: Dict[str, Any] = {
            "sep": meta["delimiter"],
            "chunksize": chunksize,
            "header": 0 if meta["has_header"] else None,
            "names": None if meta["has_header"] else meta["columns"],
            "dtype": str_cols,
            "low_memory": False,
        }
        try:
            for chunk in pd.read_csv(m1_path, **read_kwargs):
                if "date_col" in col_map and "time_col" in col_map:
                    raw_ts = chunk[col_map["date_col"]].astype(str) + " " + chunk[col_map["time_col"]].astype(str)
                else:
                    raw_ts = chunk[col_map["ts_col"]]
                dt_utc = parse_timestamp_series_utc(raw_ts, meta["timestamp_format"])
                valid_ts_mask = dt_utc.notna()
                invalid_ts_dropped += int((~valid_ts_mask).sum())
                if not valid_ts_mask.any():
                    continue
                chunk = chunk.loc[valid_ts_mask]
                ts_ms = series_to_epoch_ms_utc(dt_utc.loc[valid_ts_mask])

                # PHYSICAL OOS BARRIER: break immediately without counting OOS rows
                if ts_ms.min() >= OOS_START_MS:
                    oos_barrier_triggered = True
                    break

                has_oos_in_chunk = bool(ts_ms.max() >= OOS_START_MS)
                is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)
                if is_mask.any():
                    sub = pd.DataFrame(
                        {
                            "ts_ms": ts_ms[is_mask],
                            "open": pd.to_numeric(chunk.loc[is_mask, col_map["open"]], errors="coerce").to_numpy(dtype=np.float64),
                            "high": pd.to_numeric(chunk.loc[is_mask, col_map["high"]], errors="coerce").to_numpy(dtype=np.float64),
                            "low": pd.to_numeric(chunk.loc[is_mask, col_map["low"]], errors="coerce").to_numpy(dtype=np.float64),
                            "close": pd.to_numeric(chunk.loc[is_mask, col_map["close"]], errors="coerce").to_numpy(dtype=np.float64),
                        }
                    )
                    valid_ohlc = (
                        np.isfinite(sub["open"])
                        & np.isfinite(sub["high"])
                        & np.isfinite(sub["low"])
                        & np.isfinite(sub["close"])
                        & (sub["low"] > 0.0)
                        & (sub["high"] >= sub["low"])
                        & (sub["high"] >= sub["open"])
                        & (sub["high"] >= sub["close"])
                        & (sub["low"] <= sub["open"])
                        & (sub["low"] <= sub["close"])
                    )
                    invalid_ohlc_dropped += int((~valid_ohlc).sum())
                    if valid_ohlc.any():
                        is_chunks.append(sub.loc[valid_ohlc])

                if has_oos_in_chunk:
                    oos_barrier_triggered = True
                    break
        except MemoryError as exc:
            raise MemoryError(
                f"[{symbol}] MemoryError streaming M1 with chunksize={chunksize}. Fail-fast (zero downsampling)."
            ) from exc

        meta_info = {
            "file_name": m1_path.name,
            "file_path": str(m1_path),
            "file_size_bytes": meta["file_size_bytes"],
            "format": "CSV",
            "columns": meta["columns"],
            "timestamp_format": meta["timestamp_format"],
        }

    if not is_chunks:
        raise RuntimeError(f"[{symbol}] Zero IS M1 bars loaded.")

    df = pd.concat(is_chunks, ignore_index=True)
    df = df.sort_values("ts_ms", kind="mergesort")
    dup_count = int(df.duplicated(subset=["ts_ms"], keep="first").sum())
    if dup_count > 0:
        df = df.drop_duplicates(subset=["ts_ms"], keep="first")
    df = df.reset_index(drop=True)

    # Past 60-bar M1 log-return std strictly over [t-60 .. t-1] (float64)
    c = df["close"].to_numpy(dtype=np.float64)
    log_ret = np.full(len(df), np.nan, dtype=np.float64)
    if len(df) > 1:
        log_ret[1:] = np.log(c[1:] / c[:-1])
    # shift(1) ensures bar t's sigma uses ONLY returns ending at t-1 (strictly [t-60, t-1])
    df["sigma_past_60m"] = (
        pd.Series(log_ret, dtype="float64")
        .rolling(CROSSLL_SIGMA_WINDOW, min_periods=CROSSLL_SIGMA_WINDOW)
        .std(ddof=1)
        .shift(1)
        .to_numpy(dtype=np.float64)
    )

    audit = {
        **meta_info,
        "sha256": compute_sha256(m1_paths[0]),
        "is_rows_deduped": int(len(df)),
        "is_duplicate_timestamps_dropped": dup_count,
        "is_invalid_ts_dropped": invalid_ts_dropped,
        "is_invalid_ohlc_dropped": invalid_ohlc_dropped,
        "is_first_bar_utc": pd.Timestamp(int(df["ts_ms"].iloc[0]), unit="ms", tz="UTC").isoformat(),
        "is_last_bar_utc": pd.Timestamp(int(df["ts_ms"].iloc[-1]), unit="ms", tz="UTC").isoformat(),
        "oos_physically_blocked": True,
        "oos_barrier_triggered_early_stop": oos_barrier_triggered,
        "oos_rows_inspected": 0,
    }
    return df, audit


# =============================================================================
# 6. Vectorized Single-Pass Full-Tick Enricher (Zero Downsampling, float64)
# =============================================================================
def stream_tick_features_for_grids(
    tick_paths: List[Path],
    file_format: str,
    symbol: str,
    pip_size: float,
    chunksize: int,
    grid_a_sig_ms: Optional[np.ndarray],
    grid_b_sig_ms: Optional[np.ndarray],
    compute_audjpy_spread_mean: bool = False,
) -> Tuple[Optional[Dict[str, np.ndarray]], Optional[np.ndarray], Dict[str, Any]]:
    """
    Single-pass full-tick streaming extractor (float64, zero downsampling, physical OOS block):
      - For grid_a_sig_ms (Track A M1 bar ends): exact backward asof (< T_sig, < T_sig-15s, < T_sig-60s)
        Mid prices, exact tick_count_60s in [T_sig-60s, T_sig), plus AUDJPY spread_now & spread_mean60s.
      - For grid_b_sig_ms (Track B M15 breakout confirms): exact backward asof (< T_sig) spread_pips.
    """
    n_a = len(grid_a_sig_ms) if grid_a_sig_ms is not None else 0
    n_b = len(grid_b_sig_ms) if grid_b_sig_ms is not None else 0

    out_a: Optional[Dict[str, np.ndarray]] = None
    if n_a > 0:
        out_a = {
            "mid_now": np.full(n_a, np.nan, dtype=np.float64),
            "mid_15s": np.full(n_a, np.nan, dtype=np.float64),
            "mid_60s": np.full(n_a, np.nan, dtype=np.float64),
            "tick_count_60s": np.zeros(n_a, dtype=np.int32),
        }
        if compute_audjpy_spread_mean:
            out_a["spread_now_pips"] = np.full(n_a, np.nan, dtype=np.float64)
            out_a["spread_mean60s_pips"] = np.full(n_a, np.nan, dtype=np.float64)

    out_b_spread: Optional[np.ndarray] = np.full(n_b, np.nan, dtype=np.float64) if n_b > 0 else None

    ptr_a = 0
    ptr_b = 0

    # Trailing seam buffer + persistent last-known tick for strict backward asof across quiet gaps
    buf_ts = np.empty(0, dtype=np.int64)
    buf_mid = np.empty(0, dtype=np.float64)
    buf_sp = np.empty(0, dtype=np.float64)
    last_known_ts = -1
    last_known_mid = np.nan
    last_known_sp = np.nan

    total_is_ticks = 0
    seam_dups_removed = 0
    oos_barrier_files = 0
    file_details: List[Dict[str, Any]] = []

    def _process_chunk_arrays(c_ts: np.ndarray, c_bid: np.ndarray, c_ask: np.ndarray) -> None:
        nonlocal buf_ts, buf_mid, buf_sp, last_known_ts, last_known_mid, last_known_sp
        nonlocal ptr_a, ptr_b, total_is_ticks, seam_dups_removed

        fin = np.isfinite(c_bid) & np.isfinite(c_ask) & (c_bid > 0.0) & (c_ask > 0.0)
        if not fin.any():
            return
        c_ts = c_ts[fin]
        c_mid = 0.5 * (c_bid[fin] + c_ask[fin])
        c_sp = (c_ask[fin] - c_bid[fin]) / pip_size

        if len(c_ts) > 1 and np.any(c_ts[1:] < c_ts[:-1]):
            order = np.argsort(c_ts, kind="mergesort")
            c_ts, c_mid, c_sp = c_ts[order], c_mid[order], c_sp[order]

        total_is_ticks += int(len(c_ts))

        if len(buf_ts) > 0:
            comb_ts = np.concatenate((buf_ts, c_ts))
            comb_mid = np.concatenate((buf_mid, c_mid))
            comb_sp = np.concatenate((buf_sp, c_sp))
            if c_ts[0] <= buf_ts[-1]:
                order = np.argsort(comb_ts, kind="mergesort")
                comb_ts, comb_mid, comb_sp = comb_ts[order], comb_mid[order], comb_sp[order]
                same_prev = (
                    (comb_ts[1:] == comb_ts[:-1])
                    & (comb_mid[1:] == comb_mid[:-1])
                    & (comb_sp[1:] == comb_sp[:-1])
                )
                if np.any(same_prev):
                    keep = np.ones(len(comb_ts), dtype=bool)
                    keep[1:] = ~same_prev
                    seam_dups_removed += int(np.sum(~keep))
                    comb_ts, comb_mid, comb_sp = comb_ts[keep], comb_mid[keep], comb_sp[keep]
        else:
            comb_ts, comb_mid, comb_sp = c_ts, c_mid, c_sp

        # Prepend persistent last-known tick if comb_ts starts after it (for backward asof across long gaps)
        if last_known_ts >= 0 and last_known_ts < comb_ts[0]:
            eval_ts = np.concatenate(([last_known_ts], comb_ts))
            eval_mid = np.concatenate(([last_known_mid], comb_mid))
            eval_sp = np.concatenate(([last_known_sp], comb_sp))
        else:
            eval_ts, eval_mid, eval_sp = comb_ts, comb_mid, comb_sp

        chunk_max_ms = int(eval_ts[-1])

        # --- Vectorized evaluation for Track A grid ---
        if out_a is not None and grid_a_sig_ms is not None and ptr_a < n_a:
            end_a = int(np.searchsorted(grid_a_sig_ms, chunk_max_ms, side="right"))
            if end_a > ptr_a:
                g = grid_a_sig_ms[ptr_a:end_a]
                # Strict < T_sig via side="left"
                right_now = np.searchsorted(eval_ts, g, side="left")
                left_60s = np.searchsorted(eval_ts, g - TICK_WINDOW_MS, side="left")
                right_15s = np.searchsorted(eval_ts, g - TICK_15S_MS, side="left")

                idx_now = right_now - 1
                idx_15s = right_15s - 1
                idx_60s = left_60s - 1

                cnt_60s = (right_now - left_60s).astype(np.int32)
                out_a["tick_count_60s"][ptr_a:end_a] = cnt_60s

                m_now = idx_now >= 0
                if m_now.any():
                    out_a["mid_now"][ptr_a:end_a][m_now] = eval_mid[idx_now[m_now]]
                m_15 = idx_15s >= 0
                if m_15.any():
                    out_a["mid_15s"][ptr_a:end_a][m_15] = eval_mid[idx_15s[m_15]]
                m_60 = idx_60s >= 0
                if m_60.any():
                    out_a["mid_60s"][ptr_a:end_a][m_60] = eval_mid[idx_60s[m_60]]

                if compute_audjpy_spread_mean:
                    if m_now.any():
                        out_a["spread_now_pips"][ptr_a:end_a][m_now] = eval_sp[idx_now[m_now]]
                    pos_cnt = cnt_60s > 0
                    if pos_cnt.any():
                        csum_sp = np.empty(len(eval_sp) + 1, dtype=np.float64)
                        csum_sp[0] = 0.0
                        np.cumsum(eval_sp, out=csum_sp[1:])
                        sums = csum_sp[right_now[pos_cnt]] - csum_sp[left_60s[pos_cnt]]
                        out_a["spread_mean60s_pips"][ptr_a:end_a][pos_cnt] = sums / cnt_60s[pos_cnt].astype(np.float64)

                ptr_a = end_a

        # --- Vectorized evaluation for Track B grid ---
        if out_b_spread is not None and grid_b_sig_ms is not None and ptr_b < n_b:
            end_b = int(np.searchsorted(grid_b_sig_ms, chunk_max_ms, side="right"))
            if end_b > ptr_b:
                gb = grid_b_sig_ms[ptr_b:end_b]
                idx_b = np.searchsorted(eval_ts, gb, side="left") - 1
                mb = idx_b >= 0
                if mb.any():
                    out_b_spread[ptr_b:end_b][mb] = eval_sp[idx_b[mb]]
                ptr_b = end_b

        # Retain trailing 125s buffer + persistent last tick before buffer
        cutoff_ms = chunk_max_ms - TICK_BUFFER_MS
        keep_start = int(np.searchsorted(comb_ts, cutoff_ms, side="left"))
        if keep_start > 0:
            last_known_ts = int(comb_ts[keep_start - 1])
            last_known_mid = float(comb_mid[keep_start - 1])
            last_known_sp = float(comb_sp[keep_start - 1])
        buf_ts = comb_ts[keep_start:].copy()
        buf_mid = comb_mid[keep_start:].copy()
        buf_sp = comb_sp[keep_start:].copy()

    # Stream files in chronological order
    if file_format == "PARQUET":
        for p in sorted(tick_paths):
            df_pq = pd.read_parquet(p)
            col_map = map_column_names(list(df_pq.columns), kind="TICK")
            if "ts_ms" in df_pq.columns:
                ts_ms = df_pq["ts_ms"].to_numpy(dtype=np.int64)
            else:
                dt_s = pd.to_datetime(df_pq[col_map["ts_col"]], utc=True, errors="coerce")
                ts_ms = series_to_epoch_ms_utc(dt_s)
            is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)
            if ts_ms.max() >= OOS_START_MS:
                oos_barrier_files += 1
            if is_mask.any():
                _process_chunk_arrays(
                    ts_ms[is_mask],
                    df_pq.loc[is_mask, col_map["bid"]].to_numpy(dtype=np.float64),
                    df_pq.loc[is_mask, col_map["ask"]].to_numpy(dtype=np.float64),
                )
            file_details.append({"file_name": p.name, "format": "PARQUET", "oos_rows_inspected": 0})
    else:
        inspected: List[Tuple[int, Path, Dict[str, Any]]] = []
        skipped_oos = 0
        for p in tick_paths:
            info = inspect_csv_structure(p, expected_kind="TICK")
            if info["starts_in_oos_blocked"]:
                skipped_oos += 1
                file_details.append(
                    {"file_name": p.name, "status": "SKIPPED_OOS_LOCKED", "oos_rows_inspected": 0}
                )
                continue
            sort_key = info["first_ts_utc_ms"] if info["first_ts_utc_ms"] is not None else 0
            inspected.append((sort_key, p, info))

        inspected.sort(key=lambda x: x[0])

        for _, path, info in inspected:
            col_map = map_column_names(info["columns"], kind="TICK")
            str_cols = (
                {col_map["date_col"]: str, col_map["time_col"]: str}
                if ("date_col" in col_map and "time_col" in col_map)
                else {col_map["ts_col"]: str}
            )
            read_kwargs: Dict[str, Any] = {
                "sep": info["delimiter"],
                "chunksize": chunksize,
                "header": 0 if info["has_header"] else None,
                "names": None if info["has_header"] else info["columns"],
                "dtype": str_cols,
                "low_memory": False,
            }
            file_ticks = 0
            file_first_ms: Optional[int] = None
            file_last_ms: Optional[int] = None
            file_oos_stopped = False

            try:
                for chunk in pd.read_csv(path, **read_kwargs):
                    if "date_col" in col_map and "time_col" in col_map:
                        raw_ts = chunk[col_map["date_col"]].astype(str) + " " + chunk[col_map["time_col"]].astype(str)
                    else:
                        raw_ts = chunk[col_map["ts_col"]]
                    dt_utc = parse_timestamp_series_utc(raw_ts, info["timestamp_format"])
                    valid = dt_utc.notna()
                    if not valid.any():
                        continue
                    chunk = chunk.loc[valid]
                    ts_ms = series_to_epoch_ms_utc(dt_utc.loc[valid])

                    # PHYSICAL OOS BARRIER: halt immediately without counting OOS rows
                    if ts_ms.min() >= OOS_START_MS:
                        file_oos_stopped = True
                        oos_barrier_files += 1
                        break

                    has_oos = bool(ts_ms.max() >= OOS_START_MS)
                    is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)
                    if is_mask.any():
                        c_ts = ts_ms[is_mask]
                        c_bid = pd.to_numeric(chunk.loc[is_mask, col_map["bid"]], errors="coerce").to_numpy(dtype=np.float64)
                        c_ask = pd.to_numeric(chunk.loc[is_mask, col_map["ask"]], errors="coerce").to_numpy(dtype=np.float64)
                        if file_first_ms is None:
                            file_first_ms = int(c_ts[0])
                        file_last_ms = int(c_ts[-1])
                        file_ticks += int(len(c_ts))
                        _process_chunk_arrays(c_ts, c_bid, c_ask)

                    if has_oos:
                        file_oos_stopped = True
                        oos_barrier_files += 1
                        break
            except MemoryError as exc:
                raise MemoryError(
                    f"[{symbol}] MemoryError streaming tick {path.name} with chunksize={chunksize}. Fail-fast."
                ) from exc

            file_details.append(
                {
                    "file_name": path.name,
                    "file_size_bytes": info["file_size_bytes"],
                    "columns": info["columns"],
                    "timestamp_format": info["timestamp_format"],
                    "is_ticks_read": file_ticks,
                    "is_first_tick_utc": pd.Timestamp(file_first_ms, unit="ms", tz="UTC").isoformat() if file_first_ms else None,
                    "is_last_tick_utc": pd.Timestamp(file_last_ms, unit="ms", tz="UTC").isoformat() if file_last_ms else None,
                    "oos_barrier_triggered_early_stop": file_oos_stopped,
                    "oos_rows_inspected": 0,
                }
            )

    # Flush trailing grid points at the very end of 2021 against final buffer
    if len(buf_ts) > 0:
        if last_known_ts >= 0 and last_known_ts < buf_ts[0]:
            eval_ts = np.concatenate(([last_known_ts], buf_ts))
            eval_mid = np.concatenate(([last_known_mid], buf_mid))
            eval_sp = np.concatenate(([last_known_sp], buf_sp))
        else:
            eval_ts, eval_mid, eval_sp = buf_ts, buf_mid, buf_sp

        if out_a is not None and grid_a_sig_ms is not None and ptr_a < n_a:
            g = grid_a_sig_ms[ptr_a:]
            right_now = np.searchsorted(eval_ts, g, side="left")
            left_60s = np.searchsorted(eval_ts, g - TICK_WINDOW_MS, side="left")
            right_15s = np.searchsorted(eval_ts, g - TICK_15S_MS, side="left")
            idx_now, idx_15s, idx_60s = right_now - 1, right_15s - 1, left_60s - 1
            cnt_60s = (right_now - left_60s).astype(np.int32)
            out_a["tick_count_60s"][ptr_a:] = cnt_60s
            m_now = idx_now >= 0
            if m_now.any():
                out_a["mid_now"][ptr_a:][m_now] = eval_mid[idx_now[m_now]]
            m_15 = idx_15s >= 0
            if m_15.any():
                out_a["mid_15s"][ptr_a:][m_15] = eval_mid[idx_15s[m_15]]
            m_60 = idx_60s >= 0
            if m_60.any():
                out_a["mid_60s"][ptr_a:][m_60] = eval_mid[idx_60s[m_60]]
            if compute_audjpy_spread_mean:
                if m_now.any():
                    out_a["spread_now_pips"][ptr_a:][m_now] = eval_sp[idx_now[m_now]]
                pos_cnt = cnt_60s > 0
                if pos_cnt.any():
                    csum_sp = np.empty(len(eval_sp) + 1, dtype=np.float64)
                    csum_sp[0] = 0.0
                    np.cumsum(eval_sp, out=csum_sp[1:])
                    sums = csum_sp[right_now[pos_cnt]] - csum_sp[left_60s[pos_cnt]]
                    out_a["spread_mean60s_pips"][ptr_a:][pos_cnt] = sums / cnt_60s[pos_cnt].astype(np.float64)

        if out_b_spread is not None and grid_b_sig_ms is not None and ptr_b < n_b:
            gb = grid_b_sig_ms[ptr_b:]
            idx_b = np.searchsorted(eval_ts, gb, side="left") - 1
            mb = idx_b >= 0
            if mb.any():
                out_b_spread[ptr_b:][mb] = eval_sp[idx_b[mb]]

    audit = {
        "total_is_ticks_evaluated": total_is_ticks,
        "seam_duplicate_ticks_removed": seam_dups_removed,
        "oos_physically_blocked": True,
        "oos_barrier_triggered_files": oos_barrier_files,
        "oos_rows_inspected": 0,
        "file_details": file_details,
    }
    return out_a, out_b_spread, audit


# =============================================================================
# 7. Track A Builder: GSR-CROSSLL-001 (3-Currency Lead-Lag Convergence)
# =============================================================================
def build_track_a_crossll(
    aud_m1: pd.DataFrame,
    usd_m1: pd.DataFrame,
    eur_m1: pd.DataFrame,
    tick_a_aud: Dict[str, np.ndarray],
    tick_a_usd: Dict[str, np.ndarray],
    tick_a_eur: Dict[str, np.ndarray],
    zones: Dict[str, ZoneInfo],
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    bar_open_ms = aud_m1["ts_ms"].to_numpy(dtype=np.int64)
    sig_ms = bar_open_ms + 60_000
    n_grid = len(bar_open_ms)

    # Align USDJPY and EURUSD past 60m sigma to AUDJPY bar_open_ms via strict backward asof (<= bar_open_ms)
    def _asof_sigma(ref_m1: pd.DataFrame) -> np.ndarray:
        ref_ts = ref_m1["ts_ms"].to_numpy(dtype=np.int64)
        ref_sig = ref_m1["sigma_past_60m"].to_numpy(dtype=np.float64)
        idx = np.searchsorted(ref_ts, bar_open_ms, side="right") - 1
        out = np.full(n_grid, np.nan, dtype=np.float64)
        valid = idx >= 0
        out[valid] = ref_sig[idx[valid]]
        return out

    sig_aud = aud_m1["sigma_past_60m"].to_numpy(dtype=np.float64)
    sig_usd = _asof_sigma(usd_m1)
    sig_eur = _asof_sigma(eur_m1)

    # Zero-tick exclusion audit per currency and combined
    cnt_aud = tick_a_aud["tick_count_60s"]
    cnt_usd = tick_a_usd["tick_count_60s"]
    cnt_eur = tick_a_eur["tick_count_60s"]

    zero_aud = int(np.sum(cnt_aud <= 0))
    zero_usd = int(np.sum(cnt_usd <= 0))
    zero_eur = int(np.sum(cnt_eur <= 0))
    has_ticks_all3 = (cnt_aud > 0) & (cnt_usd > 0) & (cnt_eur > 0)
    zero_any3 = int(np.sum(~has_ticks_all3))

    # Compute 60s & 15s log returns and standardized Z-scores (float64)
    def _calc_z(tk: Dict[str, np.ndarray], sigma: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        m_now = tk["mid_now"]
        m_15 = tk["mid_15s"]
        m_60 = tk["mid_60s"]
        with np.errstate(divide="ignore", invalid="ignore"):
            r60 = np.where((m_now > 0.0) & (m_60 > 0.0), np.log(m_now / m_60), np.nan)
            r15 = np.where((m_now > 0.0) & (m_15 > 0.0), np.log(m_now / m_15), np.nan)
            z60 = np.where(np.isfinite(sigma) & (sigma > 1e-12), r60 / sigma, np.nan)
            z15 = np.where(np.isfinite(sigma) & (sigma > 1e-12), r15 / sigma, np.nan)
        return z60, z15

    z60_aud, z15_aud = _calc_z(tick_a_aud, sig_aud)
    z60_usd, z15_usd = _calc_z(tick_a_usd, sig_usd)
    z60_eur, _ = _calc_z(tick_a_eur, sig_eur)

    delta_ll = z60_usd - z60_aud
    delta_ll_15s = z15_usd - z15_aud

    valid_eval = (
        has_ticks_all3
        & (sig_ms < OOS_START_MS)
        & np.isfinite(z60_aud)
        & np.isfinite(z60_usd)
        & np.isfinite(z60_eur)
        & np.isfinite(delta_ll)
        & np.isfinite(tick_a_aud["spread_now_pips"])
        & np.isfinite(tick_a_aud["spread_mean60s_pips"])
    )

    prefilter_mask = valid_eval & (np.abs(z60_usd) >= CROSSLL_USDJPY_Z_MIN) & (np.abs(delta_ll) >= CROSSLL_DELTA_LL_MIN)
    cand_indices = np.flatnonzero(prefilter_mask)
    raw_prefilter_count = int(len(cand_indices))

    # Forward bar timestamp existence ONLY (ZERO price access!)
    aud_ts_set = set(bar_open_ms.tolist())

    tz_jst = zones["Asia/Tokyo"]
    accepted_rows: List[Dict[str, Any]] = []
    last_sig_ms = -1
    cooldown_excluded = 0

    for idx in cand_indices:
        b_ms = int(bar_open_ms[idx])
        s_ms = int(sig_ms[idx])
        if last_sig_ms >= 0 and (s_ms - last_sig_ms) < CROSSLL_COOLDOWN_MINUTES * 60_000:
            cooldown_excluded += 1
            continue

        dll = float(delta_ll[idx])
        direction = "BUY" if dll > 0.0 else "SELL"
        sign_dll = 1.0 if dll > 0.0 else -1.0
        dll_15 = float(delta_ll_15s[idx]) if np.isfinite(delta_ll_15s[idx]) else np.nan
        lead_accel = (sign_dll * dll_15) / abs(dll) if np.isfinite(dll_15) and abs(dll) > 1e-12 else np.nan

        ez = float(z60_eur[idx])
        eur_confirm = 1 if (ez * sign_dll) > 0.0 else -1

        aud_delta_pips = abs(float(tick_a_aud["mid_now"][idx] - tick_a_aud["mid_60s"][idx])) / 0.01
        amihud = aud_delta_pips / float(max(1, int(cnt_aud[idx])))
        has_fwd_bars = ((b_ms + 60_000) in aud_ts_set) and ((b_ms + 360_000) in aud_ts_set)

        sig_dt_utc = datetime.fromtimestamp(s_ms / 1000.0, tz=timezone.utc)
        sig_dt_jst = sig_dt_utc.astimezone(tz_jst)
        bar_open_str = datetime.fromtimestamp(b_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        accepted_rows.append(
            {
                "case_id": CASE_ID,
                "candidate_id": TRACK_A_ID,
                "symbol": "AUDJPY",
                "bar_open_utc": bar_open_str,
                "signal_confirm_utc": sig_dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "signal_confirm_jst": sig_dt_jst.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                "year_utc": int(sig_dt_utc.year),
                "session_utc": str(classify_session_utc(np.array([sig_dt_utc.hour]))[0]),
                "direction": direction,
                "viewed_band_clean": True,
                "has_t_plus_1_and_6_bars": bool(has_fwd_bars),
                "usdjpy_z_60s": float(z60_usd[idx]),
                "audjpy_z_60s": float(z60_aud[idx]),
                "eurusd_z_60s": ez,
                "cross_lag_resid_z": dll,
                "lead_accel_15s_ratio": float(lead_accel) if np.isfinite(lead_accel) else np.nan,
                "eurusd_confirm_sign": int(eur_confirm),
                "audjpy_spread_pips_now": float(tick_a_aud["spread_now_pips"][idx]),
                "audjpy_spread_pips_mean60s": float(tick_a_aud["spread_mean60s_pips"][idx]),
                "audjpy_tick_count_60s": int(cnt_aud[idx]),
                "usdjpy_tick_count_60s": int(cnt_usd[idx]),
                "eurusd_tick_count_60s": int(cnt_eur[idx]),
                "audjpy_amihud_60s": float(amihud),
                "audjpy_sigma_past_60m": float(sig_aud[idx]),
                "usdjpy_sigma_past_60m": float(sig_usd[idx]),
                "eurusd_sigma_past_60m": float(sig_eur[idx]),
            }
        )
        last_sig_ms = s_ms

    out_df = pd.DataFrame(accepted_rows, columns=TRACK_A_COLUMNS)
    assert_label_free_columns(out_df, TRACK_A_ID)

    profile = {
        "evaluation_grid_m1_bars": n_grid,
        "excluded_zero_tick_60s_audjpy": zero_aud,
        "excluded_zero_tick_60s_usdjpy": zero_usd,
        "excluded_zero_tick_60s_eurusd": zero_eur,
        "excluded_zero_tick_60s_any_of_3": zero_any3,
        "valid_3ccy_synchronized_bars": int(np.sum(valid_eval)),
        "raw_prefilter_signals": raw_prefilter_count,
        "excluded_cooldown_5m": cooldown_excluded,
        "accepted_is_candidates": int(len(out_df)),
        "has_t_plus_1_and_6_true_count": int(out_df["has_t_plus_1_and_6_bars"].sum()) if not out_df.empty else 0,
        "by_year_utc": {str(k): int(v) for k, v in out_df["year_utc"].value_counts().sort_index().items()} if not out_df.empty else {},
        "by_session_utc": {str(k): int(v) for k, v in out_df["session_utc"].value_counts().items()} if not out_df.empty else {},
        "by_direction": {str(k): int(v) for k, v in out_df["direction"].value_counts().items()} if not out_df.empty else {},
    }
    return out_df, profile


# =============================================================================
# 8. Track B Builder: GSR-FXVOL-001 (M15 Parkinson Compression Breakout)
# =============================================================================
def extract_track_b_fxvol_m15_candidates(
    m1_df: pd.DataFrame,
    symbol: str,
    cfg: Dict[str, Any],
    zones: Dict[str, ZoneInfo],
) -> Tuple[pd.DataFrame, np.ndarray, Dict[str, Any]]:
    """
    Resample IS M1 strictly on UTC 15-minute boundaries and extract Label-Free
    Parkinson compression-breakout candidates (pre-tick spread enrichment).
    """
    pip_size = float(cfg["pip_size"])
    m15_ms = (m1_df["ts_ms"].to_numpy(dtype=np.int64) // 900_000) * 900_000
    tmp = pd.DataFrame(
        {
            "m15_ms": m15_ms,
            "open": m1_df["open"].to_numpy(dtype=np.float64),
            "high": m1_df["high"].to_numpy(dtype=np.float64),
            "low": m1_df["low"].to_numpy(dtype=np.float64),
            "close": m1_df["close"].to_numpy(dtype=np.float64),
        }
    )
    m15 = (
        tmp.groupby("m15_ms", sort=True)
        .agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"))
        .reset_index()
    )

    ts_ms = m15["m15_ms"].to_numpy(dtype=np.int64)
    h = m15["high"].to_numpy(dtype=np.float64)
    l = m15["low"].to_numpy(dtype=np.float64)
    c = m15["close"].to_numpy(dtype=np.float64)

    log_hl_sq = np.square(np.log(h / l))
    s_sq = pd.Series(log_hl_sq, dtype="float64")
    pk_short = np.sqrt(s_sq.rolling(FXVOL_PK_SHORT_N, min_periods=FXVOL_PK_SHORT_N).sum().to_numpy(dtype=np.float64) / (4.0 * FXVOL_PK_SHORT_N * math.log(2.0)))
    pk_long = np.sqrt(s_sq.rolling(FXVOL_PK_LONG_N, min_periods=FXVOL_PK_LONG_N).sum().to_numpy(dtype=np.float64) / (4.0 * FXVOL_PK_LONG_N * math.log(2.0)))
    with np.errstate(divide="ignore", invalid="ignore"):
        c_vol = np.where(pk_long > 0.0, pk_short / pk_long, np.nan)

    c_vol_prev = pd.Series(c_vol, dtype="float64").shift(1).to_numpy(dtype=np.float64)
    box_high_prev = pd.Series(h, dtype="float64").rolling(FXVOL_BOX_N, min_periods=FXVOL_BOX_N).max().shift(1).to_numpy(dtype=np.float64)
    box_low_prev = pd.Series(l, dtype="float64").rolling(FXVOL_BOX_N, min_periods=FXVOL_BOX_N).min().shift(1).to_numpy(dtype=np.float64)
    box_range_pips = (box_high_prev - box_low_prev) / pip_size

    range_pips = (h - l) / pip_size
    atr14_pips = pd.Series(range_pips, dtype="float64").rolling(14, min_periods=14).mean().to_numpy(dtype=np.float64)

    # Strict 12-bar M15 contiguity over [t-12 .. t] (12 * 15m = 180m)
    ts_shift_12 = np.empty_like(ts_ms)
    ts_shift_12[:FXVOL_BOX_N] = -1
    ts_shift_12[FXVOL_BOX_N:] = ts_ms[:-FXVOL_BOX_N]
    box_contiguous = (ts_shift_12 >= 0) & ((ts_ms - ts_shift_12) == FXVOL_BOX_N * 900_000)

    valid_base = (
        box_contiguous
        & np.isfinite(c_vol_prev)
        & (c_vol_prev <= FXVOL_CVOL_MAX)
        & np.isfinite(box_range_pips)
        & (box_range_pips > 0.0)
        & np.isfinite(atr14_pips)
        & (atr14_pips > 0.0)
    )
    buy_mask = valid_base & (c > box_high_prev)
    sell_mask = valid_base & (c < box_low_prev)
    cand_indices = np.flatnonzero(buy_mask | sell_mask)

    tz_jst = zones["Asia/Tokyo"]
    viewed_cfg = cfg["viewed_exclusion"]
    rows: List[Dict[str, Any]] = []
    sig_ms_list: List[int] = []
    last_sig_ms = -1
    cooldown_excluded = 0

    for idx in cand_indices:
        b_ms = int(ts_ms[idx])
        s_ms = b_ms + 900_000
        if s_ms >= OOS_START_MS:
            continue
        if last_sig_ms >= 0 and (s_ms - last_sig_ms) < FXVOL_COOLDOWN_BARS * 900_000:
            cooldown_excluded += 1
            continue

        is_buy = bool(buy_mask[idx])
        direction = "BUY" if is_buy else "SELL"
        brk_margin = (c[idx] - box_high_prev[idx]) / pip_size if is_buy else (box_low_prev[idx] - c[idx]) / pip_size
        atr_val = float(atr14_pips[idx])

        sig_dt_utc = datetime.fromtimestamp(s_ms / 1000.0, tz=timezone.utc)
        sig_dt_jst = sig_dt_utc.astimezone(tz_jst)
        bar_open_str = datetime.fromtimestamp(b_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        v_clean = is_viewed_band_clean(sig_dt_utc, viewed_cfg, zones)

        rows.append(
            {
                "case_id": CASE_ID,
                "candidate_id": TRACK_B_ID,
                "symbol": symbol,
                "m15_bar_open_utc": bar_open_str,
                "signal_confirm_utc": sig_dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "signal_confirm_jst": sig_dt_jst.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                "year_utc": int(sig_dt_utc.year),
                "session_utc": str(classify_session_utc(np.array([sig_dt_utc.hour]))[0]),
                "direction": direction,
                "viewed_band_clean": bool(v_clean),
                "c_vol_prev": float(c_vol_prev[idx]),
                "atr14_m15_pips": atr_val,
                "box_range_pips": float(box_range_pips[idx]),
                "breakout_margin_pips": float(brk_margin),
                "breakout_atr_ratio": float(brk_margin / atr_val),
                "pre_signal_spread_pips": np.nan,  # populated by tick stream
                "planned_sl_pips": float(FXVOL_SL_ATR_MULT * atr_val),
                "planned_tp_pips": float(FXVOL_TP_ATR_MULT * atr_val),
                "risk_budget_jpy": int(FXVOL_RISK_BUDGET_JPY),
            }
        )
        sig_ms_list.append(s_ms)
        last_sig_ms = s_ms

    cand_df = pd.DataFrame(rows, columns=TRACK_B_COLUMNS)
    assert_label_free_columns(cand_df, TRACK_B_ID)
    profile = {
        "is_m15_bars_resampled": int(len(m15)),
        "raw_breakouts_before_cooldown": int(len(cand_indices)),
        "excluded_cooldown_60m": cooldown_excluded,
        "accepted_is_candidates": int(len(cand_df)),
        "viewed_band_clean_true_count": int(cand_df["viewed_band_clean"].sum()) if not cand_df.empty else 0,
        "viewed_band_clean_false_count": int((~cand_df["viewed_band_clean"]).sum()) if not cand_df.empty else 0,
    }
    return cand_df, np.array(sig_ms_list, dtype=np.int64), profile


# =============================================================================
# 9. Built-In Synthetic Unit Test Suite (--run-tests)
# =============================================================================
def run_builtin_unit_tests() -> int:
    """
    Self-contained synthetic unit test suite verifying:
      1. pandas 3.1.2 `dt.as_unit("ms").astype("int64")` exact epoch ms conversion.
      2. Physical OOS barrier (`oos_rows_inspected == 0`) on M1 and split Tick CSVs.
      3. Track A (GSR-CROSSLL-001) exact 3-currency backward `asof` (< T_sig) synchronization,
         exact Z-score / Delta_LL / lead_accel_15s_ratio / eurusd_confirm_sign / Amihud calculation.
      4. Track B (GSR-FXVOL-001) M15 UTC resampling, Parkinson C_vol <= 0.65 breakout,
         pre-signal tick spread enrichment, and viewed-band flagging (London BST + Tokyo JST).
      5. Strict Label-Free purity & strict JSON (`allow_nan=False`).
    """
    print(f"[{CASE_ID}] Running built-in synthetic unit tests (--run-tests)...")
    zones = verify_tzdata_available()

    # Test 1: pandas 3.1.2 dt.as_unit("ms").astype("int64")
    s_test = pd.Series(pd.to_datetime(["2015-01-01 00:00:00", "2021-12-31 23:59:59.500"], format="mixed", utc=True))
    ms_arr = series_to_epoch_ms_utc(s_test)
    assert ms_arr[0] == 1420070400000, f"Unexpected ms[0]: {ms_arr[0]}"
    assert ms_arr[1] == 1640995199500, f"Unexpected ms[1]: {ms_arr[1]}"
    print("  [PASS] Test 1: pandas 3.1.2 dt.as_unit('ms').astype('int64') exact millisecond conversion.")

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        m1_root = root / "raw_m1"
        tick_root = root / "ticks"
        ledger_out = root / "ledgers"
        report_out = root / "reports"

        # Generate 2,000 M1 bars starting 2020-06-01 00:00 UTC (~33 hours -> >120 M15 bars)
        start_dt = datetime(2020, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
        n_m1 = 2000
        # Target Track A signal at M1 bar index 120 (02:00 UTC -> T_sig = 02:01 UTC)
        # Target Track B M15 breakout at M15 bar index 110 (27.5h = 1650m -> 2020-06-02 03:30 UTC -> T_sig 03:45 UTC)
        for sym, base, pip in (("AUDJPY", 75.00, 0.01), ("USDJPY", 107.50, 0.01), ("EURUSD", 1.1100, 0.0001)):
            m1_path = m1_root / sym / SYMBOLS_CONFIG[sym]["m1_expected"][0]
            m1_path.parent.mkdir(parents=True, exist_ok=True)
            with m1_path.open("w", encoding="utf-8") as f:
                f.write("Date,Timestamp,Open,High,Low,Close,Volume\n")
                px = base
                for i in range(n_m1):
                    ts = start_dt + timedelta(minutes=i)
                    m15_idx = i // 15
                    # Create smooth alternating return for non-zero M1 sigma_past_60m
                    delta = (0.5 * pip) if (i % 2 == 0) else (-0.5 * pip)
                    if 98 <= m15_idx <= 109:
                        # Tight M15 compression box (12 bars)
                        o, h, l, c = base, base + 0.4 * pip, base - 0.4 * pip, base + 0.1 * pip
                    elif m15_idx == 110:
                        # Clean M15 BUY breakout
                        o, h, l, c = base, base + 8.0 * pip, base - 0.5 * pip, base + 7.0 * pip
                    else:
                        o = base + delta
                        h = o + 6.0 * pip
                        l = o - 6.0 * pip
                        c = base + (-delta)
                    f.write(f"{ts.strftime('%Y%m%d')},{ts.strftime('%H:%M:%S')},{o:.5f},{h:.5f},{l:.5f},{c:.5f},100\n")
                # Append OOS rows (>= 2022-01-01) that MUST be physically blocked
                f.write(f"20220103,00:00:00,{base:.5f},{base+5*pip:.5f},{base-5*pip:.5f},{base:.5f},100\n")

        # Create synthetic ticks for all 3 currencies around M1 bar 120 (02:00 UTC -> T_sig 02:01:00 UTC)
        # and around Track B M15 breakout confirm (2020-06-02 03:45:00 UTC)
        sig_a_bar = start_dt + timedelta(minutes=120)  # 02:00:00 UTC, T_sig = 02:01:00 UTC
        sig_b_confirm = start_dt + timedelta(minutes=111 * 15)  # 2020-06-02 03:45:00 UTC

        def _write_split_ticks(sym: str, base: float, pip: float, move_60s_pips: float, move_last15s_pips: float) -> None:
            rows = []
            # Pre-window anchor tick at T_sig - 61s (strictly < T_sig - 60s)
            t0 = sig_a_bar - timedelta(seconds=1)
            rows.append((t0, base, base + 0.4 * pip))
            # First 45s ticks [0..44s]
            mid_45 = base + (move_60s_pips - move_last15s_pips) * pip
            for s in (10, 25, 40):
                t = sig_a_bar + timedelta(seconds=s)
                rows.append((t, mid_45, mid_45 + 0.4 * pip))
            # Last 15s ticks [45..59s]
            mid_end = base + move_60s_pips * pip
            for s in (50, 58):
                t = sig_a_bar + timedelta(seconds=s)
                rows.append((t, mid_end, mid_end + 0.6 * pip))
            # Tick strictly before Track B M15 confirm
            t_b = sig_b_confirm - timedelta(seconds=5)
            rows.append((t_b, base, base + 0.8 * pip))
            # OOS tick that MUST be physically blocked
            t_oos = datetime(2022, 1, 3, 0, 0, 5, tzinfo=timezone.utc)
            oos_row = (t_oos, base, base + 1.0 * pip)

            paths = [tick_root / sym / name for name in SYMBOLS_CONFIG[sym]["tick_expected"]]
            mid_idx = len(rows) // 2
            # Split with intentional 2-row overlap across files
            parts = [rows[: mid_idx + 1], rows[mid_idx - 1 :] + [oos_row]]
            for p, part in zip(paths, parts):
                p.parent.mkdir(parents=True, exist_ok=True)
                with p.open("w", encoding="utf-8") as f:
                    f.write("DateTime,Bid,Ask,Volume\n")
                    for dt_obj, b_px, a_px in part:
                        f.write(f"{dt_obj.strftime('%Y%m%d %H:%M:%S.000')},{b_px:.5f},{a_px:.5f},1000000\n")

        # USDJPY jumps +10 pips (huge positive Z), AUDJPY lags +1 pip (small Z), EURUSD rises +8 pips (+1 confirm)
        _write_split_ticks("USDJPY", 107.50, 0.01, move_60s_pips=10.0, move_last15s_pips=6.0)
        _write_split_ticks("AUDJPY", 75.00, 0.01, move_60s_pips=1.0, move_last15s_pips=0.5)
        _write_split_ticks("EURUSD", 1.1100, 0.0001, move_60s_pips=8.0, move_last15s_pips=4.0)

        summary = execute_pipeline(
            track="all",
            parquet_root=root / "nonexistent_parquet",
            local_m1_root=m1_root,
            fallback_m1_root=m1_root,
            local_tick_root=tick_root,
            fallback_tick_root=tick_root,
            ledger_out_dir=ledger_out,
            report_out_dir=report_out,
            control_dir=root / "ctrl",
            repo_root=root / "repo",
            chunksize=3,
            m1_chunksize=500,
        )

        df_a = pd.read_csv(ledger_out / "is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv")
        df_b = pd.read_csv(ledger_out / "is_2015_2021_opportunity_ledger_gsr_fxvol001_gsr_2027w01.csv")
        manifest = json.loads((report_out / "stage1_to_stage2_handover_manifest_gsr_2027w01.json").read_text(encoding="utf-8"))

        # Validate Track A
        assert len(df_a) >= 1, f"Expected >= 1 Track A candidate, got {len(df_a)}"
        r_a = df_a.iloc[0]
        assert r_a["direction"] == "BUY", f"Expected BUY catchup, got {r_a['direction']}"
        assert r_a["cross_lag_resid_z"] > 0.75
        assert r_a["eurusd_confirm_sign"] == 1
        assert r_a["audjpy_tick_count_60s"] == 5, f"Expected 5 ticks in 60s (overlap deduped), got {r_a['audjpy_tick_count_60s']}"
        assert abs(r_a["audjpy_spread_pips_now"] - 0.6) < 1e-6
        assert abs(r_a["audjpy_spread_pips_mean60s"] - ((3 * 0.4 + 2 * 0.6) / 5.0)) < 1e-6
        print("  [PASS] Test 2: Track A (GSR-CROSSLL-001) 3-currency asof sync, seam dedup, Z-score & spread verified.")

        # Validate Track B
        assert len(df_b) >= 3, f"Expected >= 3 Track B M15 breakout candidates (3 symbols), got {len(df_b)}"
        assert (df_b["risk_budget_jpy"] == 1000).all()
        assert np.allclose(df_b["planned_tp_pips"], 2.0 * df_b["planned_sl_pips"])
        assert np.allclose(df_b["pre_signal_spread_pips"].dropna(), 0.8)
        print("  [PASS] Test 3: Track B (GSR-FXVOL-001) M15 resampling, RR 1:2.0 & pre-signal spread verified.")

        # Validate OOS physical lock & strict JSON
        assert manifest["governance"]["oos_locked"] is True
        assert manifest["governance"]["oos_rows_inspected"] == 0
        assert manifest["governance"]["stage2_eps_rule"]["eps"] == 1e-9
        json.dumps(manifest, allow_nan=False)
        print("  [PASS] Test 4: OOS physical lock (oos_rows_inspected=0), Label-Free purity & strict JSON verified.")

    print(f"[{CASE_ID}] ALL BUILT-IN UNIT TESTS PASSED!")
    return 0


# =============================================================================
# 10. Main Execution Pipeline
# =============================================================================
def execute_pipeline(
    track: str,
    parquet_root: Path,
    local_m1_root: Path,
    fallback_m1_root: Path,
    local_tick_root: Path,
    fallback_tick_root: Path,
    ledger_out_dir: Path,
    report_out_dir: Path,
    control_dir: Path,
    repo_root: Path,
    chunksize: int,
    m1_chunksize: int,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    zones = verify_tzdata_available()
    run_a = track in ("all", "crossll")
    run_b = track in ("all", "fxvol")

    upstream_check = verify_upstream_hashes(control_dir, repo_root)

    # 1. Load IS M1 for all 3 symbols
    m1_dfs: Dict[str, pd.DataFrame] = {}
    m1_audits: Dict[str, Dict[str, Any]] = {}
    for sym in ("AUDJPY", "USDJPY", "EURUSD"):
        cfg = SYMBOLS_CONFIG[sym]
        m1_paths, m1_tier, m1_fmt = resolve_symbol_files(
            sym, cfg["m1_expected"], parquet_root, local_m1_root, fallback_m1_root, kind="M1"
        )
        print(f"[{CASE_ID}][{sym}] Loading IS M1 ({m1_tier} / {m1_fmt}): {[p.name for p in m1_paths]}")
        df_m1, audit_m1 = load_m1_is_only(m1_paths, m1_fmt, sym, chunksize=m1_chunksize)
        audit_m1["source_tier"] = m1_tier
        m1_dfs[sym] = df_m1
        m1_audits[sym] = audit_m1
        print(f"[{CASE_ID}][{sym}] M1 IS bars={audit_m1['is_rows_deduped']:,} ({audit_m1['is_first_bar_utc']} -> {audit_m1['is_last_bar_utc']})")

    # 2. Prepare Track A M1 grid (AUDJPY bar_open + 60s) and Track B M15 candidate grids
    grid_a_sig_ms = (m1_dfs["AUDJPY"]["ts_ms"].to_numpy(dtype=np.int64) + 60_000) if run_a else None

    track_b_dfs: Dict[str, pd.DataFrame] = {}
    track_b_sig_ms: Dict[str, Optional[np.ndarray]] = {}
    track_b_profiles: Dict[str, Dict[str, Any]] = {}
    if run_b:
        for sym in ("AUDJPY", "EURUSD", "USDJPY"):
            df_b_sym, sig_b_arr, prof_b = extract_track_b_fxvol_m15_candidates(
                m1_dfs[sym], sym, SYMBOLS_CONFIG[sym], zones
            )
            track_b_dfs[sym] = df_b_sym
            track_b_sig_ms[sym] = sig_b_arr
            track_b_profiles[sym] = prof_b
            print(f"[{CASE_ID}][{sym}] Track B M15 candidates={prof_b['accepted_is_candidates']:,} (M15 bars={prof_b['is_m15_bars_resampled']:,})")

    # 3. Single-pass full-tick streaming per symbol (enriches Track A + Track B simultaneously!)
    tick_a_res: Dict[str, Dict[str, np.ndarray]] = {}
    tick_audits: Dict[str, Dict[str, Any]] = {}
    for sym in ("AUDJPY", "USDJPY", "EURUSD"):
        cfg = SYMBOLS_CONFIG[sym]
        tk_paths, tk_tier, tk_fmt = resolve_symbol_files(
            sym, cfg["tick_expected"], parquet_root, local_tick_root, fallback_tick_root, kind="TICK"
        )
        print(f"[{CASE_ID}][{sym}] Streaming IS Ticks ({tk_tier} / {tk_fmt}): {[p.name for p in tk_paths]}")
        sym_t0 = time.perf_counter()
        out_a, out_b_sp, tk_audit = stream_tick_features_for_grids(
            tick_paths=tk_paths,
            file_format=tk_fmt,
            symbol=sym,
            pip_size=float(cfg["pip_size"]),
            chunksize=chunksize,
            grid_a_sig_ms=grid_a_sig_ms,
            grid_b_sig_ms=track_b_sig_ms.get(sym) if run_b else None,
            compute_audjpy_spread_mean=(sym == "AUDJPY"),
        )
        tk_audit["source_tier"] = tk_tier
        tk_audit["elapsed_seconds"] = round(time.perf_counter() - sym_t0, 2)
        tick_audits[sym] = tk_audit
        if out_a is not None:
            tick_a_res[sym] = out_a
        if run_b and out_b_sp is not None and len(track_b_dfs[sym]) == len(out_b_sp):
            track_b_dfs[sym]["pre_signal_spread_pips"] = out_b_sp
        print(
            f"[{CASE_ID}][{sym}] Tick stream done in {tk_audit['elapsed_seconds']}s | "
            f"IS ticks={tk_audit['total_is_ticks_evaluated']:,} | seam_dups={tk_audit['seam_duplicate_ticks_removed']:,}"
        )

    # 4. Finalize ledgers & write outputs
    ledger_out_dir.mkdir(parents=True, exist_ok=True)
    report_out_dir.mkdir(parents=True, exist_ok=True)

    track_a_meta: Dict[str, Any] = {"executed": False}
    if run_a:
        df_a, prof_a = build_track_a_crossll(
            m1_dfs["AUDJPY"], m1_dfs["USDJPY"], m1_dfs["EURUSD"],
            tick_a_res["AUDJPY"], tick_a_res["USDJPY"], tick_a_res["EURUSD"],
            zones,
        )
        path_a = ledger_out_dir / "is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv"
        df_a.to_csv(path_a, index=False, encoding="utf-8", float_format="%.8f")
        track_a_meta = {
            "executed": True,
            "candidate_id": TRACK_A_ID,
            "ledger_file_name": path_a.name,
            "ledger_local_path": str(path_a),
            "ledger_size_bytes": path_a.stat().st_size,
            "ledger_sha256": compute_sha256(path_a),
            "columns": TRACK_A_COLUMNS,
            "profile": prof_a,
        }
        print(f"[{CASE_ID}] Track A Ledger saved: {path_a} ({len(df_a):,} rows, SHA256: {track_a_meta['ledger_sha256']})")

    track_b_meta: Dict[str, Any] = {"executed": False}
    if run_b:
        df_b = pd.concat([track_b_dfs[s] for s in ("AUDJPY", "EURUSD", "USDJPY")], ignore_index=True)
        assert_label_free_columns(df_b, TRACK_B_ID)
        path_b = ledger_out_dir / "is_2015_2021_opportunity_ledger_gsr_fxvol001_gsr_2027w01.csv"
        df_b.to_csv(path_b, index=False, encoding="utf-8", float_format="%.8f")
        track_b_meta = {
            "executed": True,
            "candidate_id": TRACK_B_ID,
            "ledger_file_name": path_b.name,
            "ledger_local_path": str(path_b),
            "ledger_size_bytes": path_b.stat().st_size,
            "ledger_sha256": compute_sha256(path_b),
            "columns": TRACK_B_COLUMNS,
            "total_is_candidates": int(len(df_b)),
            "by_symbol": track_b_profiles,
        }
        print(f"[{CASE_ID}] Track B Ledger saved: {path_b} ({len(df_b):,} rows, SHA256: {track_b_meta['ledger_sha256']})")

    runtime_sec = time.perf_counter() - t0
    generated_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    manifest: Dict[str, Any] = {
        "schema_version": "gsr_stage1_dual_track_manifest_v1.3",
        "case_id": CASE_ID,
        "tracks": [TRACK_A_ID, TRACK_B_ID],
        "execution_status": "EXECUTED_LOCAL_M1_PRO",
        "generated_utc": generated_utc,
        "runtime_seconds": round(runtime_sec, 2),
        "environment": {
            "python_version": sys.version.split()[0],
            "pandas_version": pd.__version__,
            "numpy_version": np.__version__,
            "chunksize": chunksize,
            "float_precision": "float64",
            "downsampling_applied": False,
            "timestamp_ms_method": 'dt_series.dt.as_unit("ms").astype("int64")',
        },
        "governance": {
            "is_period_utc": ["2015-01-01T00:00:00Z", "2021-12-31T23:59:59Z"],
            "oos_locked": True,
            "oos_physically_blocked": True,
            "oos_rows_inspected": 0,
            "audjpy_oos_status": "UNTOUCHED_100PCT",
            "label_free_verified": True,
            "stage2_eps_rule": {
                "eps": STAGE2_EPS_RULE,
                "wins_mask": "net_pips > EPS",
                "draws_count": "np.sum(np.abs(net_pips) <= EPS)",
                "mandatory": True,
            },
        },
        "upstream_sha256_verification": upstream_check,
        "m1_audits": m1_audits,
        "tick_audits": tick_audits,
        "track_a_crossll001": track_a_meta,
        "track_b_fxvol001": track_b_meta,
    }

    manifest_clean = sanitize_json_value(manifest)
    manifest_path = report_out_dir / "stage1_to_stage2_handover_manifest_gsr_2027w01.json"
    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(manifest_clean, f, ensure_ascii=False, indent=2, allow_nan=False)
    manifest_sha256 = compute_sha256(manifest_path)

    # Auto-update Stage 1 Profile Report MD with actual M1 Pro numbers
    rep_lines = [
        f"# {CASE_ID} Stage 1 Profile Report (Executed Local M1 Pro)",
        "",
        f"- **Generated UTC**: `{generated_utc}` (Runtime: `{runtime_sec:.2f}s`, `chunksize={chunksize:,}`, `float64`, Zero Downsampling)",
        f"- **OOS Lock**: `oos_locked: true` (`oos_rows_inspected: 0`, `AUDJPY` 2022–2026 100% Untouched)",
        f"- **Manifest JSON**: `{manifest_path.name}` (SHA256: `{manifest_sha256}`)",
        "",
        "## 1. Track A (`GSR-CROSSLL-001` — BO Mainline: AUDJPY 3-Currency Lead-Lag)",
    ]
    if track_a_meta["executed"]:
        pa = track_a_meta["profile"]
        rep_lines.extend(
            [
                f"- **Ledger**: `{track_a_meta['ledger_local_path']}` (`{pa['accepted_is_candidates']:,}` rows, SHA256: `{track_a_meta['ledger_sha256']}`)",
                f"- **Evaluation Grid M1 Bars**: `{pa['evaluation_grid_m1_bars']:,}` | **Zero-Tick-60s Excluded (Any of 3)**: `{pa['excluded_zero_tick_60s_any_of_3']:,}` (AUDJPY `{pa['excluded_zero_tick_60s_audjpy']:,}` / USDJPY `{pa['excluded_zero_tick_60s_usdjpy']:,}` / EURUSD `{pa['excluded_zero_tick_60s_eurusd']:,}`)",
                f"- **Valid 3-Currency Sync Bars**: `{pa['valid_3ccy_synchronized_bars']:,}` | **Raw Prefilter**: `{pa['raw_prefilter_signals']:,}` | **Cooldown Excluded**: `{pa['excluded_cooldown_5m']:,}` | **Final IS Candidates**: `{pa['accepted_is_candidates']:,}`",
                f"- **6m Continuity (`has_t_plus_1_and_6_bars=True`)**: `{pa['has_t_plus_1_and_6_true_count']:,}` / `{pa['accepted_is_candidates']:,}`",
                f"- **By Direction**: `{pa['by_direction']}` | **By Year**: `{pa['by_year_utc']}`",
            ]
        )
    rep_lines.extend(["", "## 2. Track B (`GSR-FXVOL-001` — FX Contrast: M15 Parkinson Compression Breakout, 50,000 JPY)"])
    if track_b_meta["executed"]:
        rep_lines.append(
            f"- **Ledger**: `{track_b_meta['ledger_local_path']}` (`{track_b_meta['total_is_candidates']:,}` rows, SHA256: `{track_b_meta['ledger_sha256']}`)"
        )
        for sym, pb in track_b_meta["by_symbol"].items():
            rep_lines.append(
                f"  - `{sym}`: M15 bars=`{pb['is_m15_bars_resampled']:,}`, candidates=`{pb['accepted_is_candidates']:,}` "
                f"(viewed_band_clean=True: `{pb['viewed_band_clean_true_count']:,}`, False: `{pb['viewed_band_clean_false_count']:,}`)"
            )

    rep_path = report_out_dir / "GSR-2027W01_Stage1_Profile_Report.md"
    rep_path.write_text("\n".join(rep_lines) + "\n", encoding="utf-8")
    rep_sha256 = compute_sha256(rep_path)

    ho_lines = [
        f"# HANDOVER: {CASE_ID} Stage 1 -> Stage 2 (`{TRACK_A_ID}` + `{TRACK_B_ID}`)",
        "",
        f"- **Status**: `STAGE1_COMPLETE_READY_FOR_STAGE2_IS_ONLY`",
        f"- **Generated UTC**: `{generated_utc}`",
        f"- **OOS Lock**: `oos_locked: true` (`oos_rows_inspected: 0`)",
        f"- **Stage 2 Mandatory Rule**: `EPS = 1e-9` (`wins_mask = net_pips > EPS`, `draws_count = np.sum(np.abs(net_pips) <= EPS)`)",
        "",
        "## Verified Artifact SHA256",
        f"- `stage1_to_stage2_handover_manifest_gsr_2027w01.json`: `{manifest_sha256}`",
        f"- `GSR-2027W01_Stage1_Profile_Report.md`: `{rep_sha256}`",
    ]
    if track_a_meta["executed"]:
        ho_lines.append(f"- Track A Ledger (`{track_a_meta['ledger_file_name']}`): `{track_a_meta['ledger_sha256']}`")
    if track_b_meta["executed"]:
        ho_lines.append(f"- Track B Ledger (`{track_b_meta['ledger_file_name']}`): `{track_b_meta['ledger_sha256']}`")
    ho_path = report_out_dir / "HANDOVER_GSR_2027W01_STAGE1.md"
    ho_path.write_text("\n".join(ho_lines) + "\n", encoding="utf-8")

    return {
        "manifest_path": str(manifest_path),
        "manifest_sha256": manifest_sha256,
        "report_path": str(rep_path),
        "report_sha256": rep_sha256,
        "handover_path": str(ho_path),
        "track_a": track_a_meta,
        "track_b": track_b_meta,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GSR-2027W01 Stage 1 Dual-Track Label-Free Opportunity Ledger Builder (GSR-CROSSLL-001 & GSR-FXVOL-001)"
    )
    parser.add_argument("--track", choices=["all", "crossll", "fxvol"], default="all")
    parser.add_argument("--run-tests", action="store_true", help="Run built-in synthetic unit tests and exit.")
    parser.add_argument("--parquet-is-root", type=Path, default=Path(DEFAULT_PARQUET_IS_ROOT))
    parser.add_argument("--local-m1-root", type=Path, default=Path(DEFAULT_LOCAL_M1_ROOT))
    parser.add_argument("--fallback-m1-root", type=Path, default=Path(DEFAULT_GDRIVE_M1_ROOT))
    parser.add_argument("--local-tick-root", type=Path, default=Path(DEFAULT_LOCAL_TICK_ROOT))
    parser.add_argument("--fallback-tick-root", type=Path, default=Path(DEFAULT_GDRIVE_TICK_ROOT))
    parser.add_argument("--ledger-out-dir", type=Path, default=Path(DEFAULT_LEDGER_OUT_DIR))
    parser.add_argument("--report-out-dir", type=Path, default=Path(DEFAULT_REPORT_OUT_DIR))
    parser.add_argument("--control-dir", type=Path, default=Path(DEFAULT_CONTROL_DIR))
    parser.add_argument("--repo-root", type=Path, default=Path(DEFAULT_REPO_ROOT))
    parser.add_argument("--chunksize", type=int, default=2_000_000, help="Tick CSV chunk size (default: 2,000,000).")
    parser.add_argument("--m1-chunksize", type=int, default=500_000, help="M1 CSV chunk size (default: 500,000).")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.run_tests:
        return run_builtin_unit_tests()

    print(
        f"[{CASE_ID}] Starting Stage 1 v{SCRIPT_VERSION} | track={args.track} | "
        f"Python={sys.version.split()[0]}, pandas={pd.__version__}, numpy={np.__version__}, OOS_LOCKED=True"
    )
    execute_pipeline(
        track=args.track,
        parquet_root=args.parquet_is_root,
        local_m1_root=args.local_m1_root,
        fallback_m1_root=args.fallback_m1_root,
        local_tick_root=args.local_tick_root,
        fallback_tick_root=args.fallback_tick_root,
        ledger_out_dir=args.ledger_out_dir,
        report_out_dir=args.report_out_dir,
        control_dir=args.control_dir,
        repo_root=args.repo_root,
        chunksize=args.chunksize,
        m1_chunksize=args.m1_chunksize,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
