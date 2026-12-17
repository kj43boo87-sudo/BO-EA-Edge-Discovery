#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2026W52 Stage 1: Market Structure Profiling, Tick Format Audit & Label-Free Opportunity Ledger Builder
Candidate: GSR-VOLBRK-001 (Non-Fixed-Time Parkinson Volatility Compression -> Breakout + 60s Pre-Signal Tick Enrichment)
Governance: MASTER_DIRECTOR_ROLE_PROMPT_v1.2 / v1.3 Physical IS/OOS Separation Compliance
Environment Target: Python 3.12.10, pandas 3.1.2, numpy 2.5.5, scipy 1.18.1, tzdata 2026.6 (Windows M1 Pro)

ABSOLUTE INVARIANTS:
1. IS ONLY: 2015-01-01 00:00:00 UTC <= timestamp < 2022-01-01 00:00:00 UTC.
2. OOS PHYSICAL BLOCK (oos_locked=True): Physically halt/skip >= 2022-01-01 UTC without counting,
   summarizing, printing, or inspecting any OOS rows.
3. LABEL-FREE PURITY: Strictly <= signal confirmation instant T_sig = bar_open_utc + 60s.
   Zero access to Open[t+1], Open[t+6], or any future price/outcome.
4. ZERO DOWNSAMPLING & FLOAT64 ENFORCED: Evaluate every IS tick in [T_sig - 60s, T_sig) in float64.
   Fail fast on MemoryError (never auto-downsample).
5. VIEWED_EVAL EXCLUSION:
   - USDJPY: Exclude Tokyo 09:30:00 - 10:15:00 Asia/Tokyo (covers 09:55 JST fixing band).
   - EURUSD: Exclude London 15:30:00 - 16:15:00 Europe/London via ZoneInfo (covers 16:00 London GMT/BST).
   - AUDJPY: 100% untouched OOS (no viewed-band exclusion required).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
import pandas as pd


# =============================================================================
# 1. Governance & Strategy Constants (Pre-Fixed, Label-Free)
# =============================================================================
CASE_ID = "GSR-2026W52"
CANDIDATE_ID = "GSR-VOLBRK-001"
PARENT_CASE_ID = "root"
SCRIPT_VERSION = "1.0.2"

IS_START_UTC = pd.Timestamp("2015-01-01 00:00:00", tz="UTC")
OOS_START_UTC = pd.Timestamp("2022-01-01 00:00:00", tz="UTC")
IS_START_MS = int(round(IS_START_UTC.timestamp() * 1000))
OOS_START_MS = int(round(OOS_START_UTC.timestamp() * 1000))

# Pre-fixed Parkinson Volatility Compression & Breakout Parameters
PARKINSON_SHORT_N = 15
PARKINSON_LONG_N = 120
BOX_LOOKBACK_N = 15
CVOL_PREFILTER_MAX = 0.65
COOLDOWN_MINUTES = 5
TICK_WINDOW_MS = 60_000
TICK_LAST_ACCEL_MS = 15_000
TICK_BUFFER_MS = 65_000  # 60s window + 5s safety margin across chunk/file boundaries

SYMBOLS_CONFIG: Dict[str, Dict[str, Any]] = {
    "AUDJPY": {
        "pip_size": 0.01,
        "priority_rank": 1,
        "oos_status": "UNTOUCHED_100PCT",
        "m1_expected": ["2026.10.16AUDJPY(3)-M1-No Session.csv"],
        "tick_expected": [
            "2026.10.15AUDJPY-TICK-No Session.csv",
            "2026.10.15AUDJPY(2)-TICK-No Session.csv",
        ],
        "viewed_exclusion": None,
    },
    "EURUSD": {
        "pip_size": 0.0001,
        "priority_rank": 2,
        "oos_status": "PARTIAL_VIEWED_LONDON1600_EXCLUDED",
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
    "USDJPY": {
        "pip_size": 0.01,
        "priority_rank": 3,
        "oos_status": "PARTIAL_VIEWED_TOKYO0955_EXCLUDED",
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
}

DEFAULT_LOCAL_M1_ROOT = r"C:\GSR_EdgeDiscovery\data\raw_m1"
DEFAULT_GDRIVE_M1_ROOT = r"G:\マイドライブ\通貨ペア\Dukascopy 1分足"
DEFAULT_LOCAL_TICK_ROOT = r"C:\GSR_EdgeDiscovery\data\ticks"
DEFAULT_GDRIVE_TICK_ROOT = r"G:\マイドライブ\通貨ペア\Dukascopy ティックデータ"
DEFAULT_LEDGER_OUT_DIR = r"C:\GSR_EdgeDiscovery\data\ledgers"
DEFAULT_REPORT_OUT_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"

# 3-Layer Opportunity Ledger Schema (Layer 3 Stage-2 outcomes strictly omitted)
LEDGER_LAYER1_META_COLS = [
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
]

LEDGER_LAYER2_EA_INPUT_COLS = [
    "c_vol_prev",
    "c_vol_t",
    "parkinson_15_pips_prev",
    "parkinson_120_pips_prev",
    "box_range_pips",
    "breakout_margin_pips",
    "breakout_body_ratio",
    "bar_t_range_pips",
    "atr14_pips",
    "breakout_to_atr_ratio",
    "tick_count_60s",
    "tick_count_first_45s",
    "tick_count_last_15s",
    "tick_spread_median_60s",
    "tick_spread_max_60s",
    "tick_spread_mean_60s",
    "tick_accel_ratio_15s",
    "tick_data_complete_flag",
]

LEDGER_ALL_COLS = LEDGER_LAYER1_META_COLS + LEDGER_LAYER2_EA_INPUT_COLS


# =============================================================================
# 2. Utility & Integrity Guards
# =============================================================================
def verify_tzdata_available() -> Dict[str, ZoneInfo]:
    """Ensure tzdata / IANA timezone database is operational (critical on Windows)."""
    zones: Dict[str, ZoneInfo] = {}
    for tz_name in ("UTC", "Asia/Tokyo", "Europe/London"):
        try:
            zones[tz_name] = ZoneInfo(tz_name)
        except ZoneInfoNotFoundError as exc:
            raise RuntimeError(
                f"IANA timezone '{tz_name}' unavailable. Install 'tzdata' in the active venv."
            ) from exc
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


def sanitize_json_value(val: Any) -> Any:
    """Convert numpy/pandas scalars and NaN/Inf into strict JSON-safe primitives (null for NaN/Inf)."""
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
        return round(fval, 8)
    if isinstance(val, dict):
        return {str(k): sanitize_json_value(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [sanitize_json_value(v) for v in val]
    if isinstance(val, Path):
        return str(val)
    return val


def series_to_epoch_ms_utc(dt_series: pd.Series) -> np.ndarray:
    """
    Convert a UTC-aware pandas datetime Series to int64 epoch milliseconds.
    100% safe across pandas 2.x (ns default) and pandas 3.1.2 (us/ms/ns resolutions).
    """
    if dt_series.dt.tz is None:
        dt_series = dt_series.dt.tz_localize("UTC")
    else:
        dt_series = dt_series.dt.tz_convert("UTC")
    # Convert to naive UTC numpy datetime64[ms] -> int64 ms
    arr_ms = dt_series.dt.tz_localize(None).to_numpy(dtype="datetime64[ms]")
    return arr_ms.astype(np.int64)


def parse_timestamp_series_utc(raw_series: pd.Series, detected_fmt: Optional[str]) -> pd.Series:
    """Parse Dukascopy timestamp strings to UTC-aware pandas datetime without deprecated kwargs."""
    cleaned = raw_series.astype(str).str.strip()
    if detected_fmt:
        parsed = pd.to_datetime(cleaned, format=detected_fmt, utc=True, errors="coerce")
        if parsed.notna().mean() >= 0.99:
            return parsed
    return pd.to_datetime(cleaned, format="mixed", utc=True, errors="coerce")


def detect_timestamp_format(sample_str: str) -> Optional[str]:
    """Detect exact strptime format for fast vectorized parsing."""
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


def classify_session_utc(hours_utc: np.ndarray) -> np.ndarray:
    """Deterministic UTC session classification for Stage 1 profiling."""
    sessions = np.full(hours_utc.shape, "OTHER", dtype=object)
    sessions[(hours_utc >= 0) & (hours_utc < 7)] = "TOKYO_ASIA"
    sessions[(hours_utc >= 7) & (hours_utc < 12)] = "LONDON_OPEN"
    sessions[(hours_utc >= 12) & (hours_utc < 16)] = "LDN_NY_OVERLAP"
    sessions[(hours_utc >= 16) & (hours_utc < 21)] = "NEW_YORK"
    sessions[(hours_utc >= 21) & (hours_utc <= 23)] = "SYDNEY_LATE_NY"
    return sessions


# =============================================================================
# 3. File Discovery (Local NVMe Priority -> Google Drive Fallback)
# =============================================================================
def resolve_symbol_files(
    symbol: str,
    expected_names: List[str],
    local_root: Path,
    fallback_root: Path,
    kind: str,
) -> Tuple[List[Path], str]:
    """Resolve M1 or Tick files prioritizing local SSD over Google Drive."""
    search_dirs = [
        ("LOCAL_SSD", local_root / symbol),
        ("LOCAL_SSD_FLAT", local_root),
        ("GDRIVE_FALLBACK", fallback_root / symbol),
        ("GDRIVE_FALLBACK_FLAT", fallback_root),
    ]
    for source_tier, d in search_dirs:
        if not d.exists():
            continue
        found = [d / name for name in expected_names if (d / name).is_file()]
        if len(found) == len(expected_names):
            return found, source_tier
        # Fallback glob if user renamed or added files
        pattern = f"*{symbol}*{'M1' if kind == 'M1' else 'TICK'}*.csv"
        globbed = sorted(p for p in d.glob(pattern) if p.is_file())
        if globbed:
            return globbed, f"{source_tier}_GLOB"
    raise FileNotFoundError(
        f"[{symbol}] Could not locate {kind} CSV files. Checked: "
        f"{local_root / symbol} and {fallback_root / symbol} (expected: {expected_names})"
    )


# =============================================================================
# 4. CSV Format Inspector (Headerless-Safe & OOS-Safe)
# =============================================================================
def inspect_csv_structure(path: Path, expected_kind: str) -> Dict[str, Any]:
    """
    Peek only the first 5 lines of a CSV to auto-detect delimiter, header, columns,
    timestamp format, and initial timestamp. Never reads beyond line 5.
    """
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
        raise ValueError(f"CSV file is empty: {path}")

    first_line = lines[0]
    delimiter = ","
    for cand in (",", ";", "\t"):
        if first_line.count(cand) >= 2:
            delimiter = cand
            break

    first_tokens = [tok.strip() for tok in next(csv.reader([first_line], delimiter=delimiter))]
    # Check if line 0 is a header (contains alphabetic characters in numeric columns)
    has_header = any(any(c.isalpha() for c in tok) for tok in first_tokens[1:])

    if has_header:
        header_cols = first_tokens
        data_sample_line = lines[1] if len(lines) > 1 else None
    else:
        is_split_dt = len(first_tokens) >= 2 and (":" not in first_tokens[0]) and (":" in first_tokens[1])
        if expected_kind == "M1":
            if is_split_dt:
                header_cols = ["Date", "Time", "Open", "High", "Low", "Close", "Volume"][: len(first_tokens)]
            elif len(first_tokens) >= 6:
                header_cols = ["DateTime", "Open", "High", "Low", "Close", "Volume"][: len(first_tokens)]
            else:
                header_cols = ["DateTime", "Open", "High", "Low", "Close"][: len(first_tokens)]
        else:
            if is_split_dt:
                header_cols = ["Date", "Time", "Bid", "Ask", "Volume"][: len(first_tokens)]
            elif len(first_tokens) == 4:
                header_cols = ["DateTime", "Bid", "Ask", "Volume"]
            elif len(first_tokens) >= 5:
                header_cols = ["DateTime", "Bid", "Ask", "BidVolume", "AskVolume"][: len(first_tokens)]
            else:
                header_cols = ["DateTime", "Bid", "Ask"][: len(first_tokens)]
        data_sample_line = first_line

    first_ts_str: Optional[str] = None
    first_ts_utc_ms: Optional[int] = None
    ts_format: Optional[str] = None
    starts_in_oos = False

    if data_sample_line:
        sample_tokens = [tok.strip() for tok in next(csv.reader([data_sample_line], delimiter=delimiter))]
        # Handle Date + Time / Date + Timestamp split columns (e.g. Dukascopy Date,Timestamp,Open,...)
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
    """Map heterogeneous Dukascopy/MT4 CSV column names to canonical keys."""
    lower_map = {c.lower().strip(): c for c in columns}
    mapping: Dict[str, str] = {}

    if "date" in lower_map and ("time" in lower_map or "timestamp" in lower_map):
        mapping["date_col"] = lower_map["date"]
        mapping["time_col"] = lower_map["time"] if "time" in lower_map else lower_map["timestamp"]
    else:
        for cand in ("datetime", "timestamp", "gmt time", "utc", "time", "date"):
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
        for c in ("volume", "tick_volume", "vol"):
            if c in lower_map:
                mapping["volume"] = lower_map[c]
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
# 5. Stage 1A: M1 IS Loader & Pre-Fixed Compression-Breakout Candidate Extractor
# =============================================================================
def load_m1_is_only(
    m1_path: Path,
    symbol: str,
    chunksize: int,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Stream M1 CSV strictly within IS [2015-01-01, 2022-01-01) UTC.
    Physically halts on encountering >= 2022-01-01 UTC without counting or inspecting OOS rows.
    """
    meta = inspect_csv_structure(m1_path, expected_kind="M1")
    if meta["starts_in_oos_blocked"]:
        raise RuntimeError(f"[{symbol}] M1 file starts in OOS (>=2022-01-01). Blocked.")

    col_map = map_column_names(meta["columns"], kind="M1")
    print(
        f"[{CASE_ID}][{symbol}] M1 format detected: cols={meta['columns']}, "
        f"ts_fmt={meta['timestamp_format']}, first_is_ts={meta['first_ts_utc']}"
    )
    str_cols = {}
    if "date_col" in col_map and "time_col" in col_map:
        str_cols = {col_map["date_col"]: str, col_map["time_col"]: str}
    elif "ts_col" in col_map:
        str_cols = {col_map["ts_col"]: str}
    read_kwargs: Dict[str, Any] = {
        "sep": meta["delimiter"],
        "chunksize": chunksize,
        "header": 0 if meta["has_header"] else None,
        "names": None if meta["has_header"] else meta["columns"],
        "dtype": str_cols,
        "low_memory": False,
    }

    is_chunks: List[pd.DataFrame] = []
    oos_barrier_triggered = False
    invalid_ohlc_dropped = 0
    invalid_ts_dropped = 0

    try:
        reader = pd.read_csv(m1_path, **read_kwargs)
        for chunk in reader:
            if "date_col" in col_map and "time_col" in col_map:
                raw_ts = chunk[col_map["date_col"]].astype(str) + " " + chunk[col_map["time_col"]].astype(str)
            else:
                raw_ts = chunk[col_map["ts_col"]]

            dt_utc = parse_timestamp_series_utc(raw_ts, meta["timestamp_format"])
            valid_ts_mask = dt_utc.notna()
            invalid_ts_dropped += int((~valid_ts_mask).sum())
            if not valid_ts_mask.any():
                continue

            chunk = chunk.loc[valid_ts_mask].copy()
            dt_utc = dt_utc.loc[valid_ts_mask]
            ts_ms = series_to_epoch_ms_utc(dt_utc)

            # PHYSICAL OOS BARRIER: halt immediately if entire chunk is >= 2022-01-01 UTC
            if ts_ms.min() >= OOS_START_MS:
                oos_barrier_triggered = True
                break

            has_oos_in_chunk = bool(ts_ms.max() >= OOS_START_MS)
            # Filter strictly IS without counting OOS rows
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
            f"[{symbol}] MemoryError while streaming M1 CSV with chunksize={chunksize}. "
            "Fail-fast triggered (zero downsampling). Re-run with a smaller --chunksize."
        ) from exc

    if not is_chunks:
        raise RuntimeError(f"[{symbol}] Zero IS M1 bars loaded from {m1_path}")

    df = pd.concat(is_chunks, ignore_index=True)
    raw_is_rows = int(len(df))
    df = df.sort_values("ts_ms", kind="mergesort")
    dup_count = int(df.duplicated(subset=["ts_ms"], keep="first").sum())
    if dup_count > 0:
        df = df.drop_duplicates(subset=["ts_ms"], keep="first")
    df = df.reset_index(drop=True)

    # Gap audit (within IS)
    diffs_min = np.diff(df["ts_ms"].to_numpy(dtype=np.int64)) // 60_000
    gaps_gt_1m = int(np.sum(diffs_min > 1))
    gaps_gt_60m = int(np.sum(diffs_min > 60))
    max_gap_min = int(np.max(diffs_min)) if len(diffs_min) > 0 else 0

    audit = {
        "file_name": m1_path.name,
        "file_path": str(m1_path),
        "file_size_bytes": meta["file_size_bytes"],
        "delimiter": meta["delimiter"],
        "has_header": meta["has_header"],
        "columns": meta["columns"],
        "timestamp_format": meta["timestamp_format"],
        "is_rows_loaded_raw": raw_is_rows,
        "is_rows_deduped": int(len(df)),
        "is_duplicate_timestamps_dropped": dup_count,
        "is_invalid_ts_dropped": invalid_ts_dropped,
        "is_invalid_ohlc_dropped": invalid_ohlc_dropped,
        "is_first_bar_utc": pd.Timestamp(int(df["ts_ms"].iloc[0]), unit="ms", tz="UTC").isoformat(),
        "is_last_bar_utc": pd.Timestamp(int(df["ts_ms"].iloc[-1]), unit="ms", tz="UTC").isoformat(),
        "is_gaps_gt_1m_count": gaps_gt_1m,
        "is_gaps_gt_60m_count": gaps_gt_60m,
        "is_max_gap_minutes": max_gap_min,
        "oos_physically_blocked": True,
        "oos_barrier_triggered_early_stop": oos_barrier_triggered,
        "oos_rows_inspected": 0,
    }
    return df, audit


def extract_volbrk_candidates_m1(
    df: pd.DataFrame,
    symbol: str,
    cfg: Dict[str, Any],
    zones: Dict[str, ZoneInfo],
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Compute Parkinson volatility compression ratio C_vol(t) and extract pre-fixed
    compression -> range breakout candidates strictly using bars <= t.
    """
    pip_size = float(cfg["pip_size"])
    ts_ms = df["ts_ms"].to_numpy(dtype=np.int64)
    o = df["open"].to_numpy(dtype=np.float64)
    h = df["high"].to_numpy(dtype=np.float64)
    l = df["low"].to_numpy(dtype=np.float64)
    c = df["close"].to_numpy(dtype=np.float64)
    n = len(df)

    # 1. Parkinson volatility (float64)
    log_hl_sq = np.square(np.log(h / l))
    denom_short = 4.0 * PARKINSON_SHORT_N * math.log(2.0)
    denom_long = 4.0 * PARKINSON_LONG_N * math.log(2.0)

    s_log_hl_sq = pd.Series(log_hl_sq, dtype="float64")
    park_short = np.sqrt(
        s_log_hl_sq.rolling(PARKINSON_SHORT_N, min_periods=PARKINSON_SHORT_N).sum().to_numpy(dtype=np.float64)
        / denom_short
    )
    park_long = np.sqrt(
        s_log_hl_sq.rolling(PARKINSON_LONG_N, min_periods=PARKINSON_LONG_N).sum().to_numpy(dtype=np.float64)
        / denom_long
    )

    with np.errstate(divide="ignore", invalid="ignore"):
        c_vol = np.where(park_long > 0.0, park_short / park_long, np.nan)

    # 2. Prior compression box [t-15 .. t-1] and C_vol(t-1) (strictly before bar t)
    s_high = pd.Series(h, dtype="float64")
    s_low = pd.Series(l, dtype="float64")
    box_high_prev = s_high.rolling(BOX_LOOKBACK_N, min_periods=BOX_LOOKBACK_N).max().shift(1).to_numpy(dtype=np.float64)
    box_low_prev = s_low.rolling(BOX_LOOKBACK_N, min_periods=BOX_LOOKBACK_N).min().shift(1).to_numpy(dtype=np.float64)
    c_vol_prev = pd.Series(c_vol, dtype="float64").shift(1).to_numpy(dtype=np.float64)
    park_short_prev = pd.Series(park_short, dtype="float64").shift(1).to_numpy(dtype=np.float64)
    park_long_prev = pd.Series(park_long, dtype="float64").shift(1).to_numpy(dtype=np.float64)
    close_prev = pd.Series(c, dtype="float64").shift(1).to_numpy(dtype=np.float64)

    # ATR14 (14-bar mean range_pips over [t-13..t])
    range_pips = (h - l) / pip_size
    atr14_pips = pd.Series(range_pips, dtype="float64").rolling(14, min_periods=14).mean().to_numpy(dtype=np.float64)

    # Contiguity check over the 15-bar compression box + signal bar t (strictly 15 min span)
    ts_shift_15 = np.empty_like(ts_ms)
    ts_shift_15[:BOX_LOOKBACK_N] = -1
    ts_shift_15[BOX_LOOKBACK_N:] = ts_ms[:-BOX_LOOKBACK_N]
    box_contiguous = (ts_shift_15 >= 0) & ((ts_ms - ts_shift_15) == BOX_LOOKBACK_N * 60_000)

    # Forward bar timestamp existence ONLY (ZERO price access!)
    ts_set = set(ts_ms.tolist())

    # Full-IS C_vol distribution profiling (Label-Free)
    valid_cvol = c_vol[np.isfinite(c_vol)]
    cvol_quantiles = {}
    if len(valid_cvol) > 0:
        for q in (0.01, 0.05, 0.10, 0.20, 0.25, 0.50, 0.75, 0.90, 0.95):
            cvol_quantiles[f"p{int(q * 100):02d}"] = float(np.quantile(valid_cvol, q))

    # 3. Breakout trigger on bar t
    box_range_pips = (box_high_prev - box_low_prev) / pip_size
    valid_base = (
        box_contiguous
        & np.isfinite(c_vol_prev)
        & np.isfinite(c_vol)
        & (c_vol_prev <= CVOL_PREFILTER_MAX)
        & np.isfinite(box_range_pips)
        & (box_range_pips > 0.0)
        & np.isfinite(atr14_pips)
        & (atr14_pips > 0.0)
    )
    buy_mask = valid_base & (c > box_high_prev)
    sell_mask = valid_base & (c < box_low_prev)
    cand_indices = np.flatnonzero(buy_mask | sell_mask)

    raw_signal_count = int(len(cand_indices))

    # 4. Apply Viewed-Band Exclusion & 5-min Cooldown
    viewed_cfg = cfg["viewed_exclusion"]
    viewed_excluded_count = 0
    cooldown_excluded_count = 0
    missing_fwd_ts_count = 0
    accepted_rows: List[Dict[str, Any]] = []
    last_accepted_sig_ms = -1

    tz_jst = zones["Asia/Tokyo"]
    tz_viewed = zones[viewed_cfg["tz"]] if viewed_cfg else None

    for idx in cand_indices:
        bar_open_ms = int(ts_ms[idx])
        sig_confirm_ms = bar_open_ms + 60_000  # Signal confirmed at bar t close = bar t+1 open

        # Ensure signal confirmation itself does not cross OOS boundary
        if sig_confirm_ms >= OOS_START_MS:
            continue

        sig_dt_utc = datetime.fromtimestamp(sig_confirm_ms / 1000.0, tz=timezone.utc)

        # Clean Exclusion of Permanently Locked VIEWED_EVAL Band
        if viewed_cfg is not None and tz_viewed is not None:
            local_dt = sig_dt_utc.astimezone(tz_viewed)
            hhmm = (local_dt.hour, local_dt.minute)
            if viewed_cfg["start_hhmm"] <= hhmm <= viewed_cfg["end_hhmm"]:
                viewed_excluded_count += 1
                continue

        # Non-overlapping 5-minute BO cooldown
        if last_accepted_sig_ms >= 0 and (sig_confirm_ms - last_accepted_sig_ms) < COOLDOWN_MINUTES * 60_000:
            cooldown_excluded_count += 1
            continue

        # Check existence of entry bar (t+1) and expiry bar (t+6) timestamps ONLY (zero price read)
        has_fwd_bars = ((bar_open_ms + 60_000) in ts_set) and ((bar_open_ms + 360_000) in ts_set)
        if not has_fwd_bars:
            missing_fwd_ts_count += 1
            continue

        is_buy = bool(buy_mask[idx])
        direction = "BUY" if is_buy else "SELL"
        brk_margin = (c[idx] - box_high_prev[idx]) / pip_size if is_buy else (box_low_prev[idx] - c[idx]) / pip_size
        bar_rng = range_pips[idx]
        body_ratio = abs(c[idx] - o[idx]) / max(h[idx] - l[idx], 1e-12)
        park15_pips = (park_short_prev[idx] * close_prev[idx]) / pip_size
        park120_pips = (park_long_prev[idx] * close_prev[idx]) / pip_size

        sig_dt_jst = sig_dt_utc.astimezone(tz_jst)
        bar_open_utc_str = datetime.fromtimestamp(bar_open_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        accepted_rows.append(
            {
                "case_id": CASE_ID,
                "candidate_id": CANDIDATE_ID,
                "symbol": symbol,
                "bar_open_utc": bar_open_utc_str,
                "signal_confirm_utc": sig_dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "signal_confirm_jst": sig_dt_jst.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                "signal_confirm_ms": sig_confirm_ms,  # internal join key, dropped before CSV save
                "year_utc": int(sig_dt_utc.year),
                "session_utc": str(classify_session_utc(np.array([sig_dt_utc.hour]))[0]),
                "direction": direction,
                "viewed_band_clean": True,
                "has_t_plus_1_and_6_bars": True,
                "c_vol_prev": float(c_vol_prev[idx]),
                "c_vol_t": float(c_vol[idx]),
                "parkinson_15_pips_prev": float(park15_pips),
                "parkinson_120_pips_prev": float(park120_pips),
                "box_range_pips": float(box_range_pips[idx]),
                "breakout_margin_pips": float(brk_margin),
                "breakout_body_ratio": float(body_ratio),
                "bar_t_range_pips": float(bar_rng),
                "atr14_pips": float(atr14_pips[idx]),
                "breakout_to_atr_ratio": float(brk_margin / atr14_pips[idx]),
            }
        )
        last_accepted_sig_ms = sig_confirm_ms

    cand_df = pd.DataFrame(accepted_rows)
    if cand_df.empty:
        cand_df = pd.DataFrame(columns=LEDGER_LAYER1_META_COLS + ["signal_confirm_ms"] + LEDGER_LAYER2_EA_INPUT_COLS[:10])

    # Summary stats
    by_year = {str(k): int(v) for k, v in cand_df["year_utc"].value_counts().sort_index().items()} if not cand_df.empty else {}
    by_session = {str(k): int(v) for k, v in cand_df["session_utc"].value_counts().items()} if not cand_df.empty else {}
    by_direction = {str(k): int(v) for k, v in cand_df["direction"].value_counts().items()} if not cand_df.empty else {}

    m1_profile = {
        "cvol_full_is_valid_bars": int(len(valid_cvol)),
        "cvol_full_is_quantiles": cvol_quantiles,
        "prefilter_cvol_max": CVOL_PREFILTER_MAX,
        "raw_breakout_signals_before_filters": raw_signal_count,
        "excluded_viewed_band_count": viewed_excluded_count,
        "excluded_viewed_band_rule": viewed_cfg["label"] if viewed_cfg else "NONE_UNTOUCHED_OOS",
        "excluded_cooldown_5m_count": cooldown_excluded_count,
        "excluded_missing_fwd_timestamp_count": missing_fwd_ts_count,
        "accepted_is_candidates_count": int(len(cand_df)),
        "candidates_by_year_utc": by_year,
        "candidates_by_session_utc": by_session,
        "candidates_by_direction": by_direction,
    }
    return cand_df, m1_profile


# =============================================================================
# 6. Stage 1B: Seamless Multi-File Streaming 60-Second Tick Enricher
# =============================================================================
def _compute_tick_window_features(
    buf_ts: np.ndarray,
    buf_bid: np.ndarray,
    buf_ask: np.ndarray,
    sig_ms: int,
    pip_size: float,
) -> Dict[str, Any]:
    """Compute exact float64 60s pre-signal tick features over [sig_ms - 60000, sig_ms)."""
    win_start = sig_ms - TICK_WINDOW_MS
    accel_split = sig_ms - TICK_LAST_ACCEL_MS

    left = int(np.searchsorted(buf_ts, win_start, side="left"))
    right = int(np.searchsorted(buf_ts, sig_ms, side="left"))

    cnt = right - left
    if cnt <= 0:
        return {
            "tick_count_60s": 0,
            "tick_count_first_45s": 0,
            "tick_count_last_15s": 0,
            "tick_spread_median_60s": np.nan,
            "tick_spread_max_60s": np.nan,
            "tick_spread_mean_60s": np.nan,
            "tick_accel_ratio_15s": np.nan,
            "tick_data_complete_flag": 0,
        }

    w_ts = buf_ts[left:right]
    w_spread_pips = (buf_ask[left:right] - buf_bid[left:right]) / pip_size

    split_idx = int(np.searchsorted(w_ts, accel_split, side="left"))
    cnt_first_45 = split_idx
    cnt_last_15 = cnt - split_idx

    # Density ratio: (last_15s / 15s) / (first_45s / 45s) = 3.0 * cnt_last_15 / cnt_first_45
    if cnt_first_45 > 0:
        accel_ratio = (3.0 * float(cnt_last_15)) / float(cnt_first_45)
    else:
        accel_ratio = np.nan

    return {
        "tick_count_60s": int(cnt),
        "tick_count_first_45s": int(cnt_first_45),
        "tick_count_last_15s": int(cnt_last_15),
        "tick_spread_median_60s": float(np.median(w_spread_pips)),
        "tick_spread_max_60s": float(np.max(w_spread_pips)),
        "tick_spread_mean_60s": float(np.mean(w_spread_pips)),
        "tick_accel_ratio_15s": float(accel_ratio) if np.isfinite(accel_ratio) else np.nan,
        "tick_data_complete_flag": 1,
    }


def enrich_candidates_with_ticks_streaming(
    cand_df: pd.DataFrame,
    tick_paths: List[Path],
    symbol: str,
    pip_size: float,
    chunksize: int,
    compute_raw_hash: bool = False,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Inspect tick files, sort chronologically by IS start timestamp, stream without
    downsampling in float64 with seamless 65s trailing buffer across chunk AND file seams,
    and physically halt at >= 2022-01-01 UTC without reading or counting OOS ticks.
    """
    file_inspections: List[Dict[str, Any]] = []
    active_files: List[Tuple[int, Path, Dict[str, Any]]] = []

    for p in tick_paths:
        info = inspect_csv_structure(p, expected_kind="TICK")
        if compute_raw_hash:
            info["sha256"] = compute_sha256(p)
        else:
            info["sha256"] = None
        if info["starts_in_oos_blocked"]:
            info["processing_status"] = "SKIPPED_OOS_LOCKED"
            file_inspections.append(info)
            continue
        info["processing_status"] = "ACTIVE_IS_STREAM"
        file_inspections.append(info)
        sort_key = info["first_ts_utc_ms"] if info["first_ts_utc_ms"] is not None else 0
        active_files.append((sort_key, p, info))

    # Sort IS tick files chronologically so split files stream seamlessly
    active_files.sort(key=lambda x: x[0])

    n_cands = len(cand_df)
    sig_ms_arr = cand_df["signal_confirm_ms"].to_numpy(dtype=np.int64) if n_cands > 0 else np.empty(0, dtype=np.int64)
    results: List[Optional[Dict[str, Any]]] = [None] * n_cands
    cand_ptr = 0

    # Trailing seam buffer carried across both chunks AND split files
    buf_ts = np.empty(0, dtype=np.int64)
    buf_bid = np.empty(0, dtype=np.float64)
    buf_ask = np.empty(0, dtype=np.float64)

    total_is_ticks_read = 0
    seam_dups_removed = 0
    negative_spread_ticks = 0
    non_monotonic_chunks = 0
    oos_barrier_triggered_files = 0
    file_audit_details: List[Dict[str, Any]] = []

    for _, path, info in active_files:
        col_map = map_column_names(info["columns"], kind="TICK")
        str_cols = {}
        if "date_col" in col_map and "time_col" in col_map:
            str_cols = {col_map["date_col"]: str, col_map["time_col"]: str}
        elif "ts_col" in col_map:
            str_cols = {col_map["ts_col"]: str}
        read_kwargs: Dict[str, Any] = {
            "sep": info["delimiter"],
            "chunksize": chunksize,
            "header": 0 if info["has_header"] else None,
            "names": None if info["has_header"] else info["columns"],
            "dtype": str_cols,
            "low_memory": False,
        }
        file_is_ticks = 0
        file_first_is_ms: Optional[int] = None
        file_last_is_ms: Optional[int] = None
        file_oos_stopped = False

        try:
            reader = pd.read_csv(path, **read_kwargs)
            for chunk in reader:
                if "date_col" in col_map and "time_col" in col_map:
                    raw_ts = chunk[col_map["date_col"]].astype(str) + " " + chunk[col_map["time_col"]].astype(str)
                else:
                    raw_ts = chunk[col_map["ts_col"]]

                dt_utc = parse_timestamp_series_utc(raw_ts, info["timestamp_format"])
                valid_mask = dt_utc.notna()
                if not valid_mask.any():
                    continue

                chunk = chunk.loc[valid_mask]
                ts_ms = series_to_epoch_ms_utc(dt_utc.loc[valid_mask])

                # PHYSICAL OOS BARRIER: stop immediately if chunk starts >= 2022-01-01 UTC
                if ts_ms.min() >= OOS_START_MS:
                    file_oos_stopped = True
                    oos_barrier_triggered_files += 1
                    break

                has_oos_in_chunk = bool(ts_ms.max() >= OOS_START_MS)
                is_mask = (ts_ms >= IS_START_MS) & (ts_ms < OOS_START_MS)

                if is_mask.any():
                    c_ts = ts_ms[is_mask]
                    c_bid = pd.to_numeric(chunk.loc[is_mask, col_map["bid"]], errors="coerce").to_numpy(dtype=np.float64)
                    c_ask = pd.to_numeric(chunk.loc[is_mask, col_map["ask"]], errors="coerce").to_numpy(dtype=np.float64)

                    fin_mask = np.isfinite(c_bid) & np.isfinite(c_ask) & (c_bid > 0.0) & (c_ask > 0.0)
                    c_ts = c_ts[fin_mask]
                    c_bid = c_bid[fin_mask]
                    c_ask = c_ask[fin_mask]

                    if len(c_ts) > 0:
                        if np.any(c_ts[1:] < c_ts[:-1]):
                            non_monotonic_chunks += 1
                            order = np.argsort(c_ts, kind="mergesort")
                            c_ts = c_ts[order]
                            c_bid = c_bid[order]
                            c_ask = c_ask[order]

                        negative_spread_ticks += int(np.sum(c_ask < c_bid))
                        file_is_ticks += int(len(c_ts))
                        total_is_ticks_read += int(len(c_ts))
                        if file_first_is_ms is None:
                            file_first_is_ms = int(c_ts[0])
                        file_last_is_ms = int(c_ts[-1])

                        # Concatenate trailing seam buffer + new chunk
                        if len(buf_ts) > 0:
                            comb_ts = np.concatenate((buf_ts, c_ts))
                            comb_bid = np.concatenate((buf_bid, c_bid))
                            comb_ask = np.concatenate((buf_ask, c_ask))

                            # Handle file-seam overlap / non-monotonicity across split files
                            if c_ts[0] <= buf_ts[-1]:
                                order = np.argsort(comb_ts, kind="mergesort")
                                comb_ts = comb_ts[order]
                                comb_bid = comb_bid[order]
                                comb_ask = comb_ask[order]
                                # Deduplicate exact (ts_ms, bid, ask) across overlapping file seams
                                same_prev = (
                                    (comb_ts[1:] == comb_ts[:-1])
                                    & (comb_bid[1:] == comb_bid[:-1])
                                    & (comb_ask[1:] == comb_ask[:-1])
                                )
                                if np.any(same_prev):
                                    keep = np.ones(len(comb_ts), dtype=bool)
                                    keep[1:] = ~same_prev
                                    seam_dups_removed += int(np.sum(~keep))
                                    comb_ts = comb_ts[keep]
                                    comb_bid = comb_bid[keep]
                                    comb_ask = comb_ask[keep]
                        else:
                            comb_ts, comb_bid, comb_ask = c_ts, c_bid, c_ask

                        chunk_max_ms = int(comb_ts[-1])

                        # Enrich all candidates whose [sig_ms - 60s, sig_ms) window is now fully covered
                        while cand_ptr < n_cands and sig_ms_arr[cand_ptr] <= chunk_max_ms:
                            results[cand_ptr] = _compute_tick_window_features(
                                comb_ts, comb_bid, comb_ask, int(sig_ms_arr[cand_ptr]), pip_size
                            )
                            cand_ptr += 1

                        # Retain trailing 65s buffer for next chunk / next split file
                        cutoff_ms = chunk_max_ms - TICK_BUFFER_MS
                        keep_start = int(np.searchsorted(comb_ts, cutoff_ms, side="left"))
                        buf_ts = comb_ts[keep_start:].copy()
                        buf_bid = comb_bid[keep_start:].copy()
                        buf_ask = comb_ask[keep_start:].copy()

                if has_oos_in_chunk:
                    file_oos_stopped = True
                    oos_barrier_triggered_files += 1
                    break
        except MemoryError as exc:
            raise MemoryError(
                f"[{symbol}] MemoryError while streaming tick CSV {path.name} with chunksize={chunksize}. "
                "Fail-fast triggered (zero downsampling). Re-run with a smaller --chunksize."
            ) from exc

        file_audit_details.append(
            {
                "file_name": path.name,
                "file_size_bytes": info["file_size_bytes"],
                "sha256": info["sha256"],
                "delimiter": info["delimiter"],
                "has_header": info["has_header"],
                "columns": info["columns"],
                "timestamp_format": info["timestamp_format"],
                "is_ticks_read": file_is_ticks,
                "is_first_tick_utc": (
                    pd.Timestamp(file_first_is_ms, unit="ms", tz="UTC").isoformat()
                    if file_first_is_ms is not None
                    else None
                ),
                "is_last_tick_utc": (
                    pd.Timestamp(file_last_is_ms, unit="ms", tz="UTC").isoformat()
                    if file_last_is_ms is not None
                    else None
                ),
                "oos_barrier_triggered_early_stop": file_oos_stopped,
                "oos_rows_inspected": 0,
            }
        )

    # Flush any remaining candidates near the very end of 2021 against final trailing buffer
    while cand_ptr < n_cands:
        if len(buf_ts) > 0:
            results[cand_ptr] = _compute_tick_window_features(
                buf_ts, buf_bid, buf_ask, int(sig_ms_arr[cand_ptr]), pip_size
            )
        else:
            results[cand_ptr] = {
                "tick_count_60s": 0,
                "tick_count_first_45s": 0,
                "tick_count_last_15s": 0,
                "tick_spread_median_60s": np.nan,
                "tick_spread_max_60s": np.nan,
                "tick_spread_mean_60s": np.nan,
                "tick_accel_ratio_15s": np.nan,
                "tick_data_complete_flag": 0,
            }
        cand_ptr += 1

    # Merge tick features into candidate DataFrame
    if n_cands > 0:
        tick_feat_df = pd.DataFrame(results)
        enriched_df = pd.concat([cand_df.reset_index(drop=True), tick_feat_df.reset_index(drop=True)], axis=1)
    else:
        enriched_df = cand_df.copy()
        for col in LEDGER_LAYER2_EA_INPUT_COLS[10:]:
            enriched_df[col] = pd.Series(dtype="float64")

    # Summary stats of tick features
    complete_mask = enriched_df["tick_data_complete_flag"] == 1 if n_cands > 0 else pd.Series(dtype=bool)
    tick_summary = {
        "files_discovered": len(tick_paths),
        "files_active_is": len(active_files),
        "files_skipped_oos_locked": len(tick_paths) - len(active_files),
        "total_is_ticks_evaluated": total_is_ticks_read,
        "seam_duplicate_ticks_removed": seam_dups_removed,
        "negative_spread_ticks_detected": negative_spread_ticks,
        "non_monotonic_chunks_resorted": non_monotonic_chunks,
        "oos_physically_blocked": True,
        "oos_barrier_triggered_files": oos_barrier_triggered_files,
        "oos_rows_inspected": 0,
        "candidates_with_tick_coverage": int(complete_mask.sum()) if n_cands > 0 else 0,
        "candidates_missing_tick_coverage": int((~complete_mask).sum()) if n_cands > 0 else 0,
        "tick_spread_median_60s_p50": (
            float(enriched_df.loc[complete_mask, "tick_spread_median_60s"].median())
            if n_cands > 0 and complete_mask.any()
            else None
        ),
        "tick_spread_max_60s_p95": (
            float(enriched_df.loc[complete_mask, "tick_spread_max_60s"].quantile(0.95))
            if n_cands > 0 and complete_mask.any()
            else None
        ),
        "tick_count_60s_p50": (
            float(enriched_df.loc[complete_mask, "tick_count_60s"].median())
            if n_cands > 0 and complete_mask.any()
            else None
        ),
        "tick_accel_ratio_15s_p50": (
            float(enriched_df.loc[complete_mask, "tick_accel_ratio_15s"].dropna().median())
            if n_cands > 0 and enriched_df.loc[complete_mask, "tick_accel_ratio_15s"].notna().any()
            else None
        ),
        "file_details": file_audit_details,
        "all_discovered_inspections": file_inspections,
    }
    return enriched_df, tick_summary


# =============================================================================
# 7. Deliverable Writers (Ledger CSV, Manifest JSON, Report MD, Handover MD)
# =============================================================================
def write_outputs(
    combined_df: pd.DataFrame,
    symbol_reports: Dict[str, Any],
    ledger_out_dir: Path,
    report_out_dir: Path,
    runtime_sec: float,
    chunksize: int,
) -> Dict[str, Any]:
    ledger_out_dir.mkdir(parents=True, exist_ok=True)
    report_out_dir.mkdir(parents=True, exist_ok=True)

    # Enforce strict 3-layer Label-Free schema (drop internal join key)
    final_df = combined_df[LEDGER_ALL_COLS].copy()

    # Label-Free Self-Audit Guard
    forbidden_cols = {"entry_price", "expiry_price", "outcome", "win", "is_win", "pnl", "return_pips"}
    overlap = forbidden_cols.intersection(set(c.lower() for c in final_df.columns))
    if overlap:
        raise RuntimeError(f"LABEL-FREE VIOLATION DETECTED: forbidden columns present: {overlap}")

    ledger_path = ledger_out_dir / "is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv"
    final_df.to_csv(ledger_path, index=False, encoding="utf-8", float_format="%.8f")
    ledger_sha256 = compute_sha256(ledger_path)
    ledger_size = ledger_path.stat().st_size

    generated_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    manifest: Dict[str, Any] = {
        "schema_version": "gsr_stage1_manifest_v1.3",
        "case_id": CASE_ID,
        "candidate_id": CANDIDATE_ID,
        "parent_case_id": PARENT_CASE_ID,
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
        },
        "governance": {
            "is_period_utc": ["2015-01-01T00:00:00Z", "2021-12-31T23:59:59Z"],
            "oos_locked": True,
            "oos_physically_blocked": True,
            "oos_rows_inspected": 0,
            "label_free_verified": True,
            "trading_framework": "BO_STANDARD",
            "expiry_minutes": 5,
            "payoff_multiplier": 1.85,
            "breakeven_winrate_pct": 54.0541,
            "prefixed_parameters": {
                "parkinson_short_n": PARKINSON_SHORT_N,
                "parkinson_long_n": PARKINSON_LONG_N,
                "box_lookback_n": BOX_LOOKBACK_N,
                "c_vol_prefilter_max": CVOL_PREFILTER_MAX,
                "cooldown_minutes": COOLDOWN_MINUTES,
                "tick_window_seconds": 60,
                "tick_accel_last_seconds": 15,
            },
        },
        "ledger": {
            "file_name": ledger_path.name,
            "local_path": str(ledger_path),
            "file_size_bytes": ledger_size,
            "sha256": ledger_sha256,
            "total_is_candidates": int(len(final_df)),
            "layer1_meta_columns": LEDGER_LAYER1_META_COLS,
            "layer2_ea_input_columns": LEDGER_LAYER2_EA_INPUT_COLS,
            "layer3_stage2_outcome_columns": [],
        },
        "symbols": symbol_reports,
    }

    manifest_clean = sanitize_json_value(manifest)
    manifest_path = report_out_dir / "stage1_to_stage2_handover_manifest_gsr_2026w52.json"
    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(manifest_clean, f, ensure_ascii=False, indent=2, allow_nan=False)
    manifest_sha256 = compute_sha256(manifest_path)

    # Write Markdown Profile Report
    report_lines = [
        f"# {CASE_ID} Stage 1 Profile Report: `{CANDIDATE_ID}` (Executed Local M1 Pro)",
        "",
        f"- **Generated UTC**: `{generated_utc}`",
        f"- **Execution Status**: `EXECUTED_LOCAL_M1_PRO` (Runtime: `{runtime_sec:.2f}s`, `chunksize={chunksize}`, `float64`, Zero Downsampling)",
        f"- **IS Period**: `2015-01-01 00:00:00 UTC` ～ `2021-12-31 23:59:59 UTC` (`oos_locked: true`, `oos_rows_inspected: 0`)",
        f"- **Opportunity Ledger**: `{ledger_path}` (`{len(final_df):,}` rows, `{ledger_size:,}` bytes, SHA256: `{ledger_sha256}`)",
        f"- **Manifest JSON**: `{manifest_path.name}` (SHA256: `{manifest_sha256}`)",
        "",
        "## 1. Per-Symbol Summary (M1 Compression-Breakout + 60s Tick Enrichment)",
        "",
        "| Symbol | M1 IS Bars | Raw Breakouts | Viewed-Band Excluded | Final IS Candidates | Tick Coverage | Median Spread 60s (pips) | Median Tick Count 60s | Median Accel 15s |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sym, rep in symbol_reports.items():
        m1a = rep["m1_audit"]
        m1p = rep["m1_profile"]
        tka = rep["tick_audit"]
        sp = f"{tka['tick_spread_median_60s_p50']:.4f}" if tka["tick_spread_median_60s_p50"] is not None else "N/A"
        tc = f"{tka['tick_count_60s_p50']:.1f}" if tka["tick_count_60s_p50"] is not None else "N/A"
        ac = f"{tka['tick_accel_ratio_15s_p50']:.3f}" if tka["tick_accel_ratio_15s_p50"] is not None else "N/A"
        report_lines.append(
            f"| {sym} | {m1a['is_rows_deduped']:,} | {m1p['raw_breakout_signals_before_filters']:,} | "
            f"{m1p['excluded_viewed_band_count']:,} | {m1p['accepted_is_candidates_count']:,} | "
            f"{tka['candidates_with_tick_coverage']:,} / {m1p['accepted_is_candidates_count']:,} | {sp} | {tc} | {ac} |"
        )

    report_lines.extend(
        [
            "",
            "## 2. Tick Format & Seam Continuity Audit",
            "",
        ]
    )
    for sym, rep in symbol_reports.items():
        tka = rep["tick_audit"]
        report_lines.append(f"### {sym}")
        report_lines.append(
            f"- Active IS Tick Files: `{tka['files_active_is']}` / `{tka['files_discovered']}` "
            f"(OOS-Locked Skipped: `{tka['files_skipped_oos_locked']}`, "
            f"Total IS Ticks Evaluated: `{tka['total_is_ticks_evaluated']:,}`, "
            f"Seam Duplicates Removed: `{tka['seam_duplicate_ticks_removed']:,}`, "
            f"OOS Rows Inspected: `0`)"
        )
        for fd in tka["file_details"]:
            report_lines.append(
                f"  - `{fd['file_name']}`: cols=`{fd['columns']}`, fmt=`{fd['timestamp_format']}`, "
                f"IS range=`{fd['is_first_tick_utc']}` ～ `{fd['is_last_tick_utc']}`, "
                f"IS ticks=`{fd['is_ticks_read']:,}`, early_oos_stop=`{fd['oos_barrier_triggered_early_stop']}`"
            )

    report_path = report_out_dir / "GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md"
    report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")
    report_sha256 = compute_sha256(report_path)

    # Write Handover MD
    handover_lines = [
        f"# HANDOVER: {CASE_ID} Stage 1 -> Stage 2 (`{CANDIDATE_ID}`)",
        "",
        f"- **Case ID**: `{CASE_ID}` / **Candidate**: `{CANDIDATE_ID}` / **Parent**: `{PARENT_CASE_ID}`",
        f"- **Status**: `STAGE1_COMPLETE_READY_FOR_STAGE2_IS_ONLY`",
        f"- **Generated UTC**: `{generated_utc}`",
        f"- **OOS Lock**: `oos_locked: true` (`oos_rows_inspected: 0`)",
        f"- **Label-Free Purity**: `VERIFIED` (zero future price or outcome columns in ledger)",
        "",
        "## Verified Artifact Hashes (SHA256)",
        f"- `is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv` (Local NVMe, excluded from Git/Drive sync): `{ledger_sha256}`",
        f"- `stage1_to_stage2_handover_manifest_gsr_2026w52.json`: `{manifest_sha256}`",
        f"- `GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md`: `{report_sha256}`",
        "",
        "## Stage 2 Next Actions (IS 2015-2021 Only)",
        "1. Load local ledger CSV and verify SHA256 against `stage1_to_stage2_handover_manifest_gsr_2026w52.json`.",
        "2. Join `Open[t+1]` and `Open[t+6]` strictly within IS 2015-2021 to evaluate `BO_STANDARD` (5m expiry, Payoff 1.85, BE 54.0541%).",
        "3. Run Plateau / sensitivity analysis over `c_vol_prev`, `breakout_to_atr_ratio`, `tick_spread_median_60s`, and `tick_accel_ratio_15s`.",
        "4. Do NOT open OOS (2022-2026) until Stage 2 IS passes all 5 gates and receives Master Director authorization.",
    ]
    handover_path = report_out_dir / "HANDOVER_GSR_2026W52_STAGE1.md"
    handover_path.write_text("\n".join(handover_lines) + "\n", encoding="utf-8")
    handover_sha256 = compute_sha256(handover_path)

    return {
        "ledger_path": str(ledger_path),
        "ledger_sha256": ledger_sha256,
        "manifest_path": str(manifest_path),
        "manifest_sha256": manifest_sha256,
        "report_path": str(report_path),
        "report_sha256": report_sha256,
        "handover_path": str(handover_path),
        "handover_sha256": handover_sha256,
        "total_candidates": int(len(final_df)),
    }


# =============================================================================
# 8. CLI Entry Point
# =============================================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GSR-2026W52 Stage 1 Label-Free M1+Tick Opportunity Ledger Builder (GSR-VOLBRK-001)"
    )
    parser.add_argument("--local-m1-root", type=Path, default=Path(DEFAULT_LOCAL_M1_ROOT))
    parser.add_argument("--fallback-m1-root", type=Path, default=Path(DEFAULT_GDRIVE_M1_ROOT))
    parser.add_argument("--local-tick-root", type=Path, default=Path(DEFAULT_LOCAL_TICK_ROOT))
    parser.add_argument("--fallback-tick-root", type=Path, default=Path(DEFAULT_GDRIVE_TICK_ROOT))
    parser.add_argument("--ledger-out-dir", type=Path, default=Path(DEFAULT_LEDGER_OUT_DIR))
    parser.add_argument("--report-out-dir", type=Path, default=Path(DEFAULT_REPORT_OUT_DIR))
    parser.add_argument(
        "--chunksize",
        type=int,
        default=2_000_000,
        help="CSV streaming chunk size for tick files (default: 2,000,000 rows; fail-fast on MemoryError).",
    )
    parser.add_argument(
        "--m1-chunksize",
        type=int,
        default=500_000,
        help="CSV streaming chunk size for M1 files (default: 500,000 rows).",
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=["AUDJPY", "EURUSD", "USDJPY"],
        choices=list(SYMBOLS_CONFIG.keys()),
        help="Symbols to process (default: AUDJPY EURUSD USDJPY).",
    )
    parser.add_argument(
        "--compute-raw-tick-sha256",
        action="store_true",
        help="Also compute SHA256 for multi-GB raw tick files (default: off for speed; M1 & outputs always hashed).",
    )
    return parser.parse_args()


def main() -> int:
    t0 = time.perf_counter()
    args = parse_args()
    zones = verify_tzdata_available()

    print(f"[{CASE_ID}] Starting Stage 1 ({CANDIDATE_ID}) v{SCRIPT_VERSION}")
    print(
        f"[{CASE_ID}] Python={sys.version.split()[0]}, pandas={pd.__version__}, "
        f"numpy={np.__version__}, chunksize={args.chunksize:,}, OOS_LOCKED=True"
    )

    all_enriched_dfs: List[pd.DataFrame] = []
    symbol_reports: Dict[str, Any] = {}

    for sym in args.symbols:
        sym_t0 = time.perf_counter()
        cfg = SYMBOLS_CONFIG[sym]
        print(f"\n[{CASE_ID}][{sym}] Resolving M1 and Tick source paths...")

        m1_paths, m1_tier = resolve_symbol_files(
            sym, cfg["m1_expected"], args.local_m1_root, args.fallback_m1_root, kind="M1"
        )
        tick_paths, tick_tier = resolve_symbol_files(
            sym, cfg["tick_expected"], args.local_tick_root, args.fallback_tick_root, kind="TICK"
        )
        print(f"[{CASE_ID}][{sym}] M1 ({m1_tier}): {[p.name for p in m1_paths]}")
        print(f"[{CASE_ID}][{sym}] TICK ({tick_tier}): {[p.name for p in tick_paths]}")

        m1_df, m1_audit = load_m1_is_only(m1_paths[0], sym, chunksize=args.m1_chunksize)
        m1_audit["sha256"] = compute_sha256(m1_paths[0])
        m1_audit["source_tier"] = m1_tier

        cand_df, m1_profile = extract_volbrk_candidates_m1(m1_df, sym, cfg, zones)
        print(
            f"[{CASE_ID}][{sym}] M1 IS bars={m1_audit['is_rows_deduped']:,}, "
            f"raw_breakouts={m1_profile['raw_breakout_signals_before_filters']:,}, "
            f"viewed_excluded={m1_profile['excluded_viewed_band_count']:,}, "
            f"accepted_candidates={m1_profile['accepted_is_candidates_count']:,}"
        )

        # Release M1 DataFrame before streaming multi-GB ticks
        del m1_df

        enriched_df, tick_audit = enrich_candidates_with_ticks_streaming(
            cand_df=cand_df,
            tick_paths=tick_paths,
            symbol=sym,
            pip_size=float(cfg["pip_size"]),
            chunksize=args.chunksize,
            compute_raw_hash=args.compute_raw_tick_sha256,
        )
        tick_audit["source_tier"] = tick_tier
        all_enriched_dfs.append(enriched_df)

        sym_elapsed = time.perf_counter() - sym_t0
        print(
            f"[{CASE_ID}][{sym}] Tick enrichment complete in {sym_elapsed:.2f}s | "
            f"IS ticks evaluated={tick_audit['total_is_ticks_evaluated']:,} | "
            f"coverage={tick_audit['candidates_with_tick_coverage']:,}/{m1_profile['accepted_is_candidates_count']:,}"
        )

        symbol_reports[sym] = {
            "priority_rank": cfg["priority_rank"],
            "pip_size": cfg["pip_size"],
            "oos_status": cfg["oos_status"],
            "elapsed_seconds": round(sym_elapsed, 2),
            "m1_audit": m1_audit,
            "m1_profile": m1_profile,
            "tick_audit": tick_audit,
        }

    combined_df = pd.concat(all_enriched_dfs, ignore_index=True) if all_enriched_dfs else pd.DataFrame(columns=LEDGER_ALL_COLS)
    runtime_sec = time.perf_counter() - t0
    out_summary = write_outputs(
        combined_df=combined_df,
        symbol_reports=symbol_reports,
        ledger_out_dir=args.ledger_out_dir,
        report_out_dir=args.report_out_dir,
        runtime_sec=runtime_sec,
        chunksize=args.chunksize,
    )

    print(f"\n[{CASE_ID}] Stage 1 Completed in {runtime_sec:.2f}s | Total IS Candidates: {out_summary['total_candidates']:,}")
    print(f"  Ledger CSV   : {out_summary['ledger_path']} (SHA256: {out_summary['ledger_sha256']})")
    print(f"  Manifest JSON: {out_summary['manifest_path']} (SHA256: {out_summary['manifest_sha256']})")
    print(f"  Profile MD   : {out_summary['report_path']} (SHA256: {out_summary['report_sha256']})")
    print(f"  Handover MD  : {out_summary['handover_path']} (SHA256: {out_summary['handover_sha256']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
