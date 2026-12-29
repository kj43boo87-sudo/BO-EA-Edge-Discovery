#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w05/stage1_profile_oos_gsr_fxreg_001_audjpy.py

Order GSR-2027W05-S1-FXREG001-AUDJPY-OOS:
GSR-2027W05 Stage 1 Pure Label-Free One-Shot OOS (2022-2026) Profiling & Opportunity Ledger Builder
for GSR-FXREG-001 [AUDJPY ONLY, M=1, PRIMARY_PASS, CONTINUATION, EXIT_B_BE_TRAIL].

ABSOLUTE INVARIANTS:
1. AUDJPY ONLY (M=1 STRICT):
   - Authorized exclusively for AUDJPY under Owner Policy A (POLICY_A_APPROVED_2026-12-29_JST).
   - Passing any other symbol (USDJPY, EURUSD, etc.) immediately raises ValueError (Fail-Closed).
2. STRICTLY PURE LABEL-FREE (ZERO OOS OUTCOMES / ZERO FUTURE PRICE ACCESS):
   - ZERO win/loss/EV/PnL/R-multiple/MFE/MAE/entry-price/exit-price/future-price calculation.
   - Enforces FORBIDDEN_STAGE1_COLUMNS (22 columns) == empty set via RuntimeError.
   - Holding-window continuity checks inspect ONLY int64 M1 timestamp arrays (ZERO future OHLC reads).
3. EXACT W04 FEATURE & GATE PARITY (ZERO POST-HOC LOOPHOLES):
   - Directly imports frozen causal feature/gate functions from
     research/gsr_2027w04/stage1_profile_gsr_fxreg_001.py (SHA-256 ea083d98...7ed6).
   - Verifies exact <= 1e-12 parity on W04 2021 IS AUDJPY rows across all 67 ledger columns.
4. STRICT 2021 CAUSAL WARMUP EXCLUSION:
   - Uses parquet_is/raw_m1/AUDJPY/2021.parquet (and 2021 ticks if needed) strictly for causal
     rolling H4 (30 completed bars) and H1 (480 completed bars) warmup of 2022-01 entries.
   - Asserts min(entry_ts_ms) >= 1640995200000 and count(year_utc <= 2021) == 0 in OOS ledger.
5. ISOLATED LOCAL OOS PARQUET CACHE:
   - Never touches C:\\GSR_EdgeDiscovery\\data\\parquet_is (42 frozen IS Parquet files).
   - Writes OOS Parquet files strictly under C:\\GSR_EdgeDiscovery\\data\\oos_oneshot_audjpy_w05\\parquet_oos\\.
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
import io
import json
import math
import platform
import random
import shutil
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import gsr_audit_core
from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    EPS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    WARNING_PROCESS_TREE_RAM_GIB,
    series_to_epoch_ms,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env

from research.gsr_2027w04.stage1_profile_gsr_fxreg_001 import (
    ATR14_H1_REQUIRED,
    COHORT_FLAG_DEFS,
    CORE_SL_MAX_PIPS,
    FORBIDDEN_STAGE1_COLUMNS,
    GRID_9CELL_LABELS,
    H4_ATR14_WINDOW,
    LEDGER_COLUMNS,
    MIN_ASIA_M1_BARS,
    MIN_M30_M1_BARS,
    MS_PER_4H,
    MS_PER_HOUR,
    PROFILE_QUANTILE_FEATURES,
    SL_ATR_MULT,
    SL_FLOOR_PIPS,
    SL_SPREAD_MULT,
    THEORETICAL_SE_SIGMA_R,
    TZ_LONDON,
    _quantiles_for,
    _sl_binding_and_tax_summary,
    assert_label_free_columns,
    assign_offset_window_bin,
    assign_signed_z_trend_bin,
    assign_v_regime_bin,
    build_causal_bucket_ohlc,
    compute_gate_a_h4_trend_causal,
    compute_gate_b_h1_vol_causal,
    compute_label_free_holding_continuity,
    compute_pre_signal_60s_spread_causal,
    compute_session_schedule_for_london_date,
    compute_sma_atr_series_pips,
)
from tools.build_is_parquet_cache import (
    M1_SCHEMA,
    TICKS_SCHEMA,
    inspect_csv_header_and_format,
    parse_single_timestamp_ms,
    parse_timestamp_series_ms,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen W05 Stage 1 Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W05-S1-FXREG001-AUDJPY-OOS"
WEEK_ID = "GSR-2027W05"
CANDIDATE_ID = "GSR-FXREG-001"
STRATEGY_TRACK = "FX_EXPANSION_ONESHOT_OOS"
STAGE_NAME = "STAGE1_AUDJPY_M1_ONESHOT_OOS_LABEL_FREE_LEDGER_AND_COVARIATE_SHIFT"
SCRIPT_VERSION = "1.0.0"

AUTHORIZED_SYMBOL = "AUDJPY"
FORBIDDEN_SYMBOLS: Tuple[str, ...] = ("USDJPY", "EURUSD")
AUDJPY_PIP_SIZE = 0.01

JST = timezone(timedelta(hours=9))
OOS_YEARS: Tuple[int, ...] = (2022, 2023, 2024, 2025, 2026)
OOS_YEAR_BYTES: Dict[bytes, int] = {str(y).encode("ascii"): y for y in OOS_YEARS}
IS_2021_START_MS = int(round(datetime(2021, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))

PRIMARY_2X2_CELLS: Tuple[str, ...] = (
    "(0.00,0.10]|[1.00,1.30)",
    "(0.00,0.10]|[1.30,inf)",
    "(0.10,inf)|[1.00,1.30)",
    "(0.10,inf)|[1.30,inf)",
)

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_RAW_M1_AUDJPY_CSV = Path(r"C:\GSR_EdgeDiscovery\data\raw_m1\AUDJPY\2026.10.16AUDJPY(3)-M1-No Session.csv")
DEFAULT_RAW_TICKS_AUDJPY_CSV = Path(r"C:\GSR_EdgeDiscovery\data\ticks\AUDJPY\2026.10.15AUDJPY-TICK-No Session.csv")
DEFAULT_RAW_TICKS_EXPECTED_SIZE = 10_216_886_080

DEFAULT_OOS_PARQUET_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\oos_oneshot_audjpy_w05\parquet_oos")
DEFAULT_LOCAL_LEDGER_DIR_W05 = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w05")
DEFAULT_W04_IS_LEDGER_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w04\is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet"
)
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w05"
DEFAULT_DRIVE_STAGE1_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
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
        "name": "stage1_profile_gsr_fxreg_001.py (W04 frozen parity reference)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "stage1_profile_gsr_fxreg_001.py"),
        "sha256": "ea083d98b7eafacb0d45ae307f07d64b282c88f04e5094a1492e1bffa37b7ed6",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_fxreg_001.json (W04 IS covariate baseline)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w04" / "stage1_to_stage2_handover_manifest_gsr_fxreg_001.json"),
        "sha256": "e26889f0b04896c05cbb1a6c87e2c538112e774af9e33900799c739e6e553eeb",
    },
    {
        "name": "stage1_label_free_brief.md (KC01 compiled Label-Free brief)",
        "path": str(REPO_ROOT / "knowledge" / "compiled" / "stage1_label_free_brief.md"),
        "sha256": "d2308530aca399bfbfc6ff554d993ee723e2b3c6e1189df1d82ef61795848fe1",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet (W04 IS parity & covariate reference)",
        "path": str(DEFAULT_W04_IS_LEDGER_PARQUET),
        "sha256": "feb1572b07e894fb6528893c5d2965398742a4c678687a28a05ff56a8e0e6c79",
    },
    {
        "name": "2026.10.16AUDJPY(3)-M1-No Session.csv (AUDJPY Raw M1 CSV)",
        "path": str(DEFAULT_RAW_M1_AUDJPY_CSV),
        "sha256": "945f86d41648461feb7377775aed48dcb5faa3d5dc85053376f37ed07cea8691",
    },
    {
        "name": "parquet_is/raw_m1/AUDJPY/2021.parquet (causal warmup & parity reference)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\raw_m1\AUDJPY\2021.parquet",
        "sha256": "7ed2a43f6f9304701adb761c856ca69d5fc89e1c596f75d3dbf043c97e845118",
    },
    {
        "name": "parquet_is/ticks/AUDJPY/2021.parquet (causal warmup & parity reference)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\ticks\AUDJPY\2021.parquet",
        "sha256": "a21c1d85793108eb4a5dc4d76861efd0c78b83285308f21d0e69486f17c2a06d",
    },
)


# =============================================================================
# 2. Strict AUDJPY-Only & Gate 1 Guards
# =============================================================================
def validate_audjpy_only_symbol(symbol: str) -> str:
    s = str(symbol).strip().upper()
    if s != AUTHORIZED_SYMBOL:
        raise ValueError(
            f"[W05_OOS_GUARD] Only {AUTHORIZED_SYMBOL} is authorized for W05 One-Shot OOS "
            f"(received {symbol!r}; forbidden={FORBIDDEN_SYMBOLS})."
        )
    return s


def verify_gate1_w05_inputs(
    *,
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
    raw_ticks_csv: Path = DEFAULT_RAW_TICKS_AUDJPY_CSV,
    expected_ticks_size: int = DEFAULT_RAW_TICKS_EXPECTED_SIZE,
) -> Dict[str, Any]:
    verified_fixed: List[Dict[str, Any]] = []
    for item in required_files:
        res = verify_sha256(item["path"], item["sha256"], raise_on_mismatch=True)
        res["name"] = item["name"]
        res["size_bytes"] = int(Path(item["path"]).stat().st_size)
        verified_fixed.append(res)

    if not raw_ticks_csv.is_file():
        raise FileNotFoundError(f"[Gate1] Missing AUDJPY raw ticks CSV: {raw_ticks_csv}")
    actual_size = int(raw_ticks_csv.stat().st_size)
    if actual_size != int(expected_ticks_size):
        raise ValueError(
            f"[Gate1] AUDJPY raw ticks CSV size mismatch: expected={expected_ticks_size}, actual={actual_size}"
        )
    ticks_sha = compute_sha256(raw_ticks_csv)
    ticks_record = {
        "name": raw_ticks_csv.name,
        "path": str(raw_ticks_csv),
        "expected_size_bytes": int(expected_ticks_size),
        "actual_size_bytes": actual_size,
        "size_matched": True,
        "actual_sha256": ticks_sha,
    }
    return {
        "required_11_files": verified_fixed,
        "raw_ticks_audjpy_live_record": ticks_record,
        "all_verified": True,
    }


# =============================================================================
# 3. Step A: Isolated Local AUDJPY OOS Parquet Cache Builder (2022..2026)
# =============================================================================
def _parse_oos_buffer_to_arrow(
    raw_lines: List[bytes],
    *,
    data_type: str,
    fmt_info: Dict[str, Any],
    context: str,
) -> pa.Table:
    buf = io.BytesIO(b"".join(raw_lines))
    split_dt = fmt_info["split_date_time"]
    ts_fmt = fmt_info["ts_format"]

    if data_type == "raw_m1":
        if split_dt:
            col_names = ["date", "time", "open", "high", "low", "close", "volume"][: fmt_info["num_cols"]]
            dtype_map: Dict[str, Any] = {
                "date": str,
                "time": str,
                "open": np.float64,
                "high": np.float64,
                "low": np.float64,
                "close": np.float64,
            }
            if "volume" in col_names:
                dtype_map["volume"] = np.float64
            df = pd.read_csv(buf, header=None, names=col_names, dtype=dtype_map, engine="c", memory_map=False)
            ts_str = df["date"].str.strip() + " " + df["time"].str.strip()
        else:
            col_names = ["datetime", "open", "high", "low", "close", "volume"][: fmt_info["num_cols"]]
            dtype_map = {
                "datetime": str,
                "open": np.float64,
                "high": np.float64,
                "low": np.float64,
                "close": np.float64,
            }
            if "volume" in col_names:
                dtype_map["volume"] = np.float64
            df = pd.read_csv(buf, header=None, names=col_names, dtype=dtype_map, engine="c", memory_map=False)
            ts_str = df["datetime"].str.strip()

        ts_ms = parse_timestamp_series_ms(ts_str, fmt=ts_fmt)
        if ts_ms.size > 0 and int(np.min(ts_ms)) < OOS_START_MS:
            raise ValueError(f"[{context}] Pre-OOS timestamp leaked into OOS buffer: min={int(np.min(ts_ms))}")
        if ts_ms.size > 1 and bool(np.any(np.diff(ts_ms) < 0)):
            raise ValueError(f"[{context}] Non-monotonic timestamp reversal detected in OOS M1 buffer")
        vol_arr = (
            df["volume"].to_numpy(dtype=np.float64, copy=False)
            if "volume" in df.columns
            else np.zeros(len(df), dtype=np.float64)
        )
        arrays = [
            pa.array(ts_ms, type=pa.int64()),
            pa.array(df["open"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["high"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["low"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["close"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(vol_arr, type=pa.float64()),
        ]
        for idx, arr in enumerate(arrays[1:], start=1):
            if not np.all(np.isfinite(arr.to_numpy(zero_copy_only=False))):
                raise ValueError(f"[{context}] Non-finite/NaN value detected in M1 column index {idx}")
        return pa.Table.from_arrays(arrays, schema=M1_SCHEMA)

    # ticks
    if split_dt:
        col_names = ["date", "time", "bid", "ask", "volume"][: fmt_info["num_cols"]]
        dtype_map = {"date": str, "time": str, "bid": np.float64, "ask": np.float64}
        if "volume" in col_names:
            dtype_map["volume"] = np.float64
        df = pd.read_csv(buf, header=None, names=col_names, dtype=dtype_map, engine="c", memory_map=False)
        ts_str = df["date"].str.strip() + " " + df["time"].str.strip()
    else:
        col_names = ["datetime", "bid", "ask", "volume"][: fmt_info["num_cols"]]
        dtype_map = {"datetime": str, "bid": np.float64, "ask": np.float64}
        if "volume" in col_names:
            dtype_map["volume"] = np.float64
        df = pd.read_csv(buf, header=None, names=col_names, dtype=dtype_map, engine="c", memory_map=False)
        ts_str = df["datetime"].str.strip()

    ts_ms = parse_timestamp_series_ms(ts_str, fmt=ts_fmt)
    if ts_ms.size > 0 and int(np.min(ts_ms)) < OOS_START_MS:
        raise ValueError(f"[{context}] Pre-OOS timestamp leaked into OOS tick buffer: min={int(np.min(ts_ms))}")
    if ts_ms.size > 1 and bool(np.any(np.diff(ts_ms) < 0)):
        raise ValueError(f"[{context}] Non-monotonic timestamp reversal detected in OOS tick buffer")
    vol_arr = (
        df["volume"].to_numpy(dtype=np.float64, copy=False)
        if "volume" in df.columns
        else np.zeros(len(df), dtype=np.float64)
    )
    arrays = [
        pa.array(ts_ms, type=pa.int64()),
        pa.array(df["bid"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
        pa.array(df["ask"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
        pa.array(vol_arr, type=pa.float64()),
    ]
    for idx, arr in enumerate(arrays[1:], start=1):
        if not np.all(np.isfinite(arr.to_numpy(zero_copy_only=False))):
            raise ValueError(f"[{context}] Non-finite/NaN value detected in Ticks column index {idx}")
    return pa.Table.from_arrays(arrays, schema=TICKS_SCHEMA)


def _parse_single_oos_line_for_sample(
    raw_line: bytes,
    data_type: str,
    fmt_info: Dict[str, Any],
) -> Tuple[int, Tuple[float, ...]]:
    line_str = raw_line.decode("utf-8-sig").strip()
    parts = [p.strip() for p in line_str.split(",")]
    if fmt_info["split_date_time"]:
        ts_str = f"{parts[0]} {parts[1]}"
        val_tokens = parts[2:]
    else:
        ts_str = parts[0]
        val_tokens = parts[1:]
    ts_ms = parse_single_timestamp_ms(ts_str, fmt=fmt_info["ts_format"])
    if ts_ms < OOS_START_MS:
        raise ValueError(f"[sample_verify] Pre-OOS ts_ms={ts_ms} < {OOS_START_MS}")
    vals = tuple(float(v) for v in val_tokens)
    expected_len = 5 if data_type == "raw_m1" else 3
    if len(vals) < expected_len:
        vals = vals + (0.0,) * (expected_len - len(vals))
    return ts_ms, vals[:expected_len]


def stream_csv_to_oos_parquet_yearly(
    *,
    csv_path: Path,
    data_type: str,
    output_root: Path,
    symbol: str = AUTHORIZED_SYMBOL,
    buffer_lines: int = 500_000,
    sample_verify_per_year: int = 30,
    seed: int = 202705,
    guard: Optional[ResourceGuard] = None,
) -> Dict[str, Any]:
    """
    Stream a single AUDJPY raw CSV strictly extracting OOS rows (ts_ms >= 1640995200000)
    into isolated yearly Zstd float64 Parquet files under output_root/<data_type>/AUDJPY/2022..2026.parquet.
    Performs monotonic check, zero NaN/Inf check, and 30-row bit-exact sample verification per year.
    """
    validate_audjpy_only_symbol(symbol)
    if data_type not in ("raw_m1", "ticks"):
        raise ValueError(f"Unsupported data_type={data_type!r}")
    if not csv_path.is_file():
        raise FileNotFoundError(f"Missing CSV: {csv_path}")

    t0 = time.perf_counter()
    final_dir = output_root / data_type / symbol
    final_dir.mkdir(parents=True, exist_ok=True)
    schema = M1_SCHEMA if data_type == "raw_m1" else TICKS_SCHEMA
    fmt_info = inspect_csv_header_and_format(csv_path, data_type=data_type)
    fast_tick = fmt_info["fast_utc_tick_fmt"]
    fast_m1 = fmt_info["fast_utc_m1_fmt"]
    ts_fmt = fmt_info["ts_format"]
    split_dt = fmt_info["split_date_time"]

    rng = random.Random(f"{seed}:{data_type}:{symbol}")
    writers: Dict[int, pq.ParquetWriter] = {}
    tmp_paths: Dict[int, Path] = {}
    buffers: Dict[int, List[bytes]] = {y: [] for y in OOS_YEARS}
    year_row_counts: Dict[int, int] = {y: 0 for y in OOS_YEARS}
    year_min_ts: Dict[int, Optional[int]] = {y: None for y in OOS_YEARS}
    year_max_ts: Dict[int, Optional[int]] = {y: None for y in OOS_YEARS}
    year_last_ts_ms: Dict[int, Optional[int]] = {y: None for y in OOS_YEARS}

    # Reservoir samples: (row_index_within_year, raw_line_bytes)
    reservoir: Dict[int, List[Tuple[int, bytes]]] = {y: [] for y in OOS_YEARS}

    pre_oos_skipped = 0
    oos_lines_total = 0
    reversals = 0
    prev_oos_ts_key: Optional[bytes] = None
    prev_oos_ts_ms: Optional[int] = None
    lines_since_guard = 0

    def _flush_year(yr: int) -> None:
        buf = buffers[yr]
        if not buf:
            return
        if guard is not None:
            guard.check(stage=f"flush_oos_{data_type}_{yr}")
        tbl = _parse_oos_buffer_to_arrow(
            buf,
            data_type=data_type,
            fmt_info=fmt_info,
            context=f"oos_{data_type}/{symbol}/{yr}",
        )
        ts_col = tbl["timestamp_ms"].to_numpy(zero_copy_only=False)
        if ts_col.size > 0:
            first_t = int(ts_col[0])
            last_t = int(ts_col[-1])
            if year_last_ts_ms[yr] is not None and first_t < int(year_last_ts_ms[yr]):
                raise ValueError(
                    f"[oos_{data_type}/{yr}] Cross-chunk monotonic reversal: prev={year_last_ts_ms[yr]} > cur={first_t}"
                )
            year_last_ts_ms[yr] = last_t
            if year_min_ts[yr] is None:
                year_min_ts[yr] = first_t
            year_max_ts[yr] = last_t

        if yr not in writers:
            tmp_p = final_dir / f"{yr}.parquet.tmp"
            if tmp_p.exists():
                tmp_p.unlink()
            tmp_paths[yr] = tmp_p
            writers[yr] = pq.ParquetWriter(
                tmp_p,
                schema=schema,
                compression="zstd",
                use_dictionary=False,
            )
        writers[yr].write_table(tbl)
        buf.clear()

    try:
        with csv_path.open("rb") as f:
            if fmt_info["has_header"]:
                f.readline()

            for raw_line in f:
                lines_since_guard += 1
                if lines_since_guard >= 250_000:
                    lines_since_guard = 0
                    if guard is not None:
                        guard.check(stage=f"stream_oos_{data_type}")

                if not raw_line or raw_line in (b"\n", b"\r\n"):
                    continue

                yr_int: Optional[int] = None
                if fast_tick:
                    yr_b = raw_line[:4]
                    if yr_b < b"2022":
                        pre_oos_skipped += 1
                        continue
                    c1 = raw_line.find(b",")
                    if c1 in (17, 21) and raw_line[8:9] == b" " and yr_b in OOS_YEAR_BYTES:
                        ts_key = raw_line[:c1]
                        if prev_oos_ts_key is not None and ts_key < prev_oos_ts_key:
                            # Confirm with exact ms parse before flagging reversal (handles .000 vs no-ms)
                            cur_ms = parse_single_timestamp_ms(ts_key.decode("ascii"), fmt=ts_fmt)
                            prv_ms = parse_single_timestamp_ms(prev_oos_ts_key.decode("ascii"), fmt=ts_fmt)
                            if cur_ms < prv_ms:
                                reversals += 1
                                raise ValueError(
                                    f"[oos_ticks] Non-monotonic OOS tick timestamp: prev={prev_oos_ts_key!r} > cur={ts_key!r}"
                                )
                        prev_oos_ts_key = ts_key
                        yr_int = OOS_YEAR_BYTES[yr_b]
                    else:
                        ts_only = raw_line[:c1].decode("utf-8-sig", errors="replace").strip() if c1 > 0 else ""
                        ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                        if ts_ms < OOS_START_MS:
                            pre_oos_skipped += 1
                            continue
                        if prev_oos_ts_ms is not None and ts_ms < prev_oos_ts_ms:
                            reversals += 1
                            raise ValueError(f"[oos_ticks] Non-monotonic OOS tick ts_ms: {prev_oos_ts_ms} > {ts_ms}")
                        prev_oos_ts_ms = ts_ms
                        yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year
                elif fast_m1:
                    yr_b = raw_line[:4]
                    if yr_b < b"2022":
                        pre_oos_skipped += 1
                        continue
                    if (
                        len(raw_line) >= 17
                        and raw_line[4:5] == b"."
                        and raw_line[7:8] == b"."
                        and raw_line[10:11] == b","
                        and raw_line[16:17] == b","
                        and yr_b in OOS_YEAR_BYTES
                    ):
                        ts_key = raw_line[:16]
                        if prev_oos_ts_key is not None and ts_key < prev_oos_ts_key:
                            reversals += 1
                            raise ValueError(
                                f"[oos_m1] Non-monotonic OOS M1 timestamp: prev={prev_oos_ts_key!r} > cur={ts_key!r}"
                            )
                        prev_oos_ts_key = ts_key
                        yr_int = OOS_YEAR_BYTES[yr_b]
                    else:
                        c1 = raw_line.find(b",")
                        c2 = raw_line.find(b",", c1 + 1) if c1 >= 0 else -1
                        ts_only = (raw_line[:c1] + b" " + raw_line[c1 + 1 : c2]).decode("utf-8-sig", errors="replace").strip()
                        ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                        if ts_ms < OOS_START_MS:
                            pre_oos_skipped += 1
                            continue
                        if prev_oos_ts_ms is not None and ts_ms < prev_oos_ts_ms:
                            reversals += 1
                            raise ValueError(f"[oos_m1] Non-monotonic OOS M1 ts_ms: {prev_oos_ts_ms} > {ts_ms}")
                        prev_oos_ts_ms = ts_ms
                        yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year
                else:
                    parts = raw_line.split(b",")
                    ts_only = (
                        (parts[0] + b" " + parts[1]).decode("utf-8-sig", errors="replace").strip()
                        if split_dt
                        else parts[0].decode("utf-8-sig", errors="replace").strip()
                    )
                    ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                    if ts_ms < OOS_START_MS:
                        pre_oos_skipped += 1
                        continue
                    if prev_oos_ts_ms is not None and ts_ms < prev_oos_ts_ms:
                        reversals += 1
                        raise ValueError(f"[oos_{data_type}] Non-monotonic ts_ms: {prev_oos_ts_ms} > {ts_ms}")
                    prev_oos_ts_ms = ts_ms
                    yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year

                if yr_int not in buffers:
                    buffers[yr_int] = []
                    year_row_counts[yr_int] = 0
                    year_min_ts[yr_int] = None
                    year_max_ts[yr_int] = None
                    year_last_ts_ms[yr_int] = None
                    reservoir[yr_int] = []

                row_idx_in_yr = year_row_counts[yr_int]
                year_row_counts[yr_int] = row_idx_in_yr + 1
                oos_lines_total += 1

                # Reservoir sampling of exact raw CSV line & its row index in that year's Parquet
                res_list = reservoir[yr_int]
                if len(res_list) < sample_verify_per_year:
                    res_list.append((row_idx_in_yr, raw_line))
                else:
                    j = rng.randint(0, row_idx_in_yr)
                    if j < sample_verify_per_year:
                        res_list[j] = (row_idx_in_yr, raw_line)

                buffers[yr_int].append(raw_line)
                if len(buffers[yr_int]) >= buffer_lines:
                    _flush_year(yr_int)

        for yr in sorted(buffers.keys()):
            _flush_year(yr)
    finally:
        for w in writers.values():
            w.close()

    # Finalize atomically and run 30-row bit-exact verification per output Parquet file
    file_entries: List[Dict[str, Any]] = []
    val_cols = ("open", "high", "low", "close", "volume") if data_type == "raw_m1" else ("bid", "ask", "volume")
    for yr in sorted(tmp_paths.keys()):
        tmp_p = tmp_paths[yr]
        final_p = final_dir / f"{yr}.parquet"
        os.replace(tmp_p, final_p)

        # Bit-exact verification of 30 random sampled rows against raw CSV lines
        tbl_check = pq.read_table(final_p)
        n_rows = int(tbl_check.num_rows)
        if n_rows != year_row_counts[yr]:
            raise RuntimeError(f"[oos_{data_type}/{yr}] Row count mismatch: {n_rows} != {year_row_counts[yr]}")
        ts_arr = tbl_check["timestamp_ms"].to_numpy(zero_copy_only=False)
        if n_rows > 0 and int(np.min(ts_arr)) < OOS_START_MS:
            raise RuntimeError(f"[oos_{data_type}/{yr}] Pre-OOS row leaked into final Parquet!")
        if n_rows > 1 and bool(np.any(np.diff(ts_arr) < 0)):
            raise RuntimeError(f"[oos_{data_type}/{yr}] Final Parquet not monotonic!")

        col_np = {c: tbl_check[c].to_numpy(zero_copy_only=False) for c in val_cols}
        max_abs_diff = 0.0
        verified_samples = 0
        for row_idx, raw_line in reservoir[yr]:
            exp_ts, exp_vals = _parse_single_oos_line_for_sample(raw_line, data_type, fmt_info)
            act_ts = int(ts_arr[row_idx])
            if act_ts != exp_ts:
                raise RuntimeError(
                    f"[oos_{data_type}/{yr}] Sample row {row_idx} ts mismatch: act={act_ts} != exp={exp_ts}"
                )
            for c_name, exp_v in zip(val_cols, exp_vals):
                act_v = float(col_np[c_name][row_idx])
                diff = abs(act_v - exp_v)
                if diff > max_abs_diff:
                    max_abs_diff = diff
                if diff != 0.0:
                    raise RuntimeError(
                        f"[oos_{data_type}/{yr}] Bit-exact mismatch at row {row_idx} col {c_name}: act={act_v} exp={exp_v}"
                    )
            verified_samples += 1

        del tbl_check, ts_arr, col_np
        gc.collect()

        f_sha = compute_sha256(final_p)
        f_sz = int(final_p.stat().st_size)
        file_entries.append(
            {
                "year": int(yr),
                "path": str(final_p),
                "rows": n_rows,
                "size_bytes": f_sz,
                "sha256": f_sha,
                "min_ts_ms": int(year_min_ts[yr]) if year_min_ts[yr] is not None else None,
                "max_ts_ms": int(year_max_ts[yr]) if year_max_ts[yr] is not None else None,
                "min_ts_utc": datetime.fromtimestamp(year_min_ts[yr] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                if year_min_ts[yr] is not None
                else None,
                "max_ts_utc": datetime.fromtimestamp(year_max_ts[yr] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                if year_max_ts[yr] is not None
                else None,
                "sample_rows_verified": verified_samples,
                "sample_max_abs_diff": float(max_abs_diff),
                "bit_exact_passed": bool(max_abs_diff == 0.0 and verified_samples > 0),
            }
        )

    elapsed = round(time.perf_counter() - t0, 3)
    return {
        "data_type": data_type,
        "symbol": symbol,
        "source_csv": str(csv_path),
        "source_csv_size_bytes": int(csv_path.stat().st_size),
        "pre_oos_rows_skipped": int(pre_oos_skipped),
        "oos_rows_written": int(oos_lines_total),
        "monotonic_reversals": int(reversals),
        "elapsed_sec": elapsed,
        "files": file_entries,
    }


def load_verified_oos_parquet_manifest(output_root: Path) -> Dict[str, Any]:
    """Load an existing oos_audjpy_parquet_manifest.json and verify every file's SHA-256 fail-closed."""
    manifest_path = output_root / "oos_audjpy_parquet_manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing OOS Parquet manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not manifest.get("all_bit_exact_passed"):
        raise RuntimeError("Existing OOS Parquet manifest did not pass bit-exact verification")
    for dkey in ("raw_m1", "ticks"):
        for fe in manifest[dkey]["files"]:
            verify_sha256(fe["path"], fe["sha256"], raise_on_mismatch=True)
    manifest["manifest_path"] = str(manifest_path)
    manifest["manifest_sha256"] = compute_sha256(manifest_path)
    manifest["manifest_size_bytes"] = int(manifest_path.stat().st_size)
    return manifest


def build_audjpy_oos_parquet_cache(
    *,
    raw_m1_csv: Path = DEFAULT_RAW_M1_AUDJPY_CSV,
    raw_ticks_csv: Path = DEFAULT_RAW_TICKS_AUDJPY_CSV,
    output_root: Path = DEFAULT_OOS_PARQUET_ROOT,
    guard: Optional[ResourceGuard] = None,
) -> Dict[str, Any]:
    output_root.mkdir(parents=True, exist_ok=True)
    m1_res = stream_csv_to_oos_parquet_yearly(
        csv_path=raw_m1_csv,
        data_type="raw_m1",
        output_root=output_root,
        symbol=AUTHORIZED_SYMBOL,
        guard=guard,
    )
    ticks_res = stream_csv_to_oos_parquet_yearly(
        csv_path=raw_ticks_csv,
        data_type="ticks",
        output_root=output_root,
        symbol=AUTHORIZED_SYMBOL,
        guard=guard,
    )
    manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "symbol": AUTHORIZED_SYMBOL,
        "oos_start_ms": OOS_START_MS,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "parquet_is_untouched": True,
        "raw_m1": m1_res,
        "ticks": ticks_res,
        "all_bit_exact_passed": bool(
            all(f["bit_exact_passed"] for f in m1_res["files"])
            and all(f["bit_exact_passed"] for f in ticks_res["files"])
        ),
    }
    manifest_path = output_root / "oos_audjpy_parquet_manifest.json"
    manifest_sha = write_strict_json(manifest_path, manifest, indent=2)
    manifest["manifest_path"] = str(manifest_path)
    manifest["manifest_sha256"] = manifest_sha
    manifest["manifest_size_bytes"] = int(manifest_path.stat().st_size)
    return manifest


# =============================================================================
# 4. Step B: Pure Label-Free Profiling Engine (Exact W04 Parity + Warmup Exclusion)
# =============================================================================
def _calendar_breakdown_years(df_sub: pd.DataFrame, years: Sequence[int]) -> Dict[str, Any]:
    n = int(len(df_sub))
    yearly = {str(yr): int((df_sub["year_utc"] == yr).sum()) if n > 0 else 0 for yr in years}
    dow_counts = {str(d): int((df_sub["day_of_week"] == d).sum()) if n > 0 else 0 for d in range(5)}
    mon_n = dow_counts["0"]
    tue_fri_n = n - mon_n
    return {
        "n": n,
        "yearly_counts": yearly,
        "min_year_n": int(min(yearly.values())) if yearly else 0,
        "max_year_n": int(max(yearly.values())) if yearly else 0,
        "dow_counts": dow_counts,
        "monday_n": mon_n,
        "monday_rate_pct": round((mon_n / n) * 100.0, 4) if n > 0 else 0.0,
        "tue_fri_n": tue_fri_n,
        "tue_fri_rate_pct": round((tue_fri_n / n) * 100.0, 4) if n > 0 else 0.0,
    }


def build_audjpy_stage1_ledger(
    m1_df: pd.DataFrame,
    ticks_by_year: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]],
    *,
    symbol: str = AUTHORIZED_SYMBOL,
    pip_size: float = AUDJPY_PIP_SIZE,
    eval_start_ts_ms: int = OOS_START_MS,
    eval_end_ts_ms: Optional[int] = None,
    week_id: str = WEEK_ID,
    strategy_track: str = STRATEGY_TRACK,
    eval_years: Sequence[int] = OOS_YEARS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Pure causal, strictly Label-Free Stage 1 feature & ledger engine for GSR-FXREG-001 AUDJPY ONLY.
    Reuses frozen W04 functions directly for bit-exact mathematical parity.
    Warmup M1 bars strictly before eval_start_ts_ms are used ONLY for causal H4/H1 rolling warmup
    and NEVER emitted as opportunities in the output ledger.
    """
    validate_audjpy_only_symbol(symbol)

    m1 = m1_df[["timestamp_ms", "open", "high", "low", "close"]].copy()
    m1["timestamp_ms"] = m1["timestamp_ms"].astype(np.int64)
    for c in ("open", "high", "low", "close"):
        m1[c] = m1[c].astype(np.float64)
    if not m1["timestamp_ms"].is_monotonic_increasing:
        m1 = m1.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    ts = m1["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    o_arr = m1["open"].to_numpy(dtype=np.float64, copy=False)
    h_arr = m1["high"].to_numpy(dtype=np.float64, copy=False)
    l_arr = m1["low"].to_numpy(dtype=np.float64, copy=False)
    c_arr = m1["close"].to_numpy(dtype=np.float64, copy=False)

    # Completed UTC H1 & H4 tables across continuous warmup + target M1 history (strictly causal)
    h1_end, h1_high, h1_low, h1_close = build_causal_bucket_ohlc(ts, h_arr, l_arr, c_arr, MS_PER_HOUR)
    h1_atr14_pips = compute_sma_atr_series_pips(h1_high, h1_low, h1_close, window=ATR14_H1_REQUIRED, pip_size=pip_size)

    h4_end, h4_high, h4_low, h4_close = build_causal_bucket_ohlc(ts, h_arr, l_arr, c_arr, MS_PER_4H)
    h4_atr14_pips = compute_sma_atr_series_pips(h4_high, h4_low, h4_close, window=H4_ATR14_WINDOW, pip_size=pip_size)

    # Determine target Mon-Fri Europe/London dates strictly within [eval_start_ts_ms, eval_end_ts_ms)
    if ts.size > 0:
        target_mask = ts >= int(eval_start_ts_ms)
        if eval_end_ts_ms is not None:
            target_mask &= ts < int(eval_end_ts_ms)
        ts_target = ts[target_mask]
    else:
        ts_target = np.array([], dtype=np.int64)

    eval_start_date = datetime.fromtimestamp(eval_start_ts_ms / 1000.0, tz=timezone.utc).date()
    eval_end_date = (
        datetime.fromtimestamp((eval_end_ts_ms - 1) / 1000.0, tz=timezone.utc).date()
        if eval_end_ts_ms is not None
        else None
    )

    if ts_target.size > 0:
        dt_london = pd.to_datetime(ts_target, unit="ms", utc=True).tz_convert(TZ_LONDON)
        dow_arr = dt_london.day_of_week.to_numpy(dtype=np.int32)
        wk_dates = pd.Series(dt_london[dow_arr < 5].date).unique()
        london_dates = sorted(
            d
            for d in wk_dates.tolist()
            if d >= eval_start_date and (eval_end_date is None or d <= eval_end_date)
        )
    else:
        london_dates = []

    inv_pip = 1.0 / float(pip_size)
    excl_insufficient_asia_bars = 0
    excl_zero_asia_range = 0
    no_breakout_days = 0
    excl_insufficient_atr14_h1 = 0
    excl_insufficient_h1_atr_history = 0
    excl_insufficient_h4_bars = 0
    excl_missing_ticks_or_spread = 0

    records: List[Dict[str, Any]] = []

    for d in london_dates:
        sched = compute_session_schedule_for_london_date(d)
        asia_start_ms = sched["asia_start_ms"]
        london_open_ms = sched["london_open_ms"]
        forced_close_ts_ms = sched["forced_close_ts_ms"]

        a_lo = int(np.searchsorted(ts, asia_start_ms, side="left"))
        a_hi = int(np.searchsorted(ts, london_open_ms, side="left"))
        n_asia = a_hi - a_lo
        if n_asia < MIN_ASIA_M1_BARS:
            excl_insufficient_asia_bars += 1
            continue

        asia_high = float(np.max(h_arr[a_lo:a_hi]))
        asia_low = float(np.min(l_arr[a_lo:a_hi]))
        asia_range_px = asia_high - asia_low
        if not np.isfinite(asia_range_px) or asia_range_px <= EPS:
            excl_zero_asia_range += 1
            continue
        asia_range_pips = asia_range_px * inv_pip

        trigger: Optional[Dict[str, Any]] = None
        for k, (b_start, b_dec) in enumerate(zip(sched["m30_starts_ms"], sched["m30_decisions_ms"])):
            m_lo = int(np.searchsorted(ts, b_start, side="left"))
            m_hi = int(np.searchsorted(ts, b_dec, side="left"))
            n_m30 = m_hi - m_lo
            if n_m30 < MIN_M30_M1_BARS:
                continue
            m30_o = float(o_arr[m_lo])
            m30_h = float(np.max(h_arr[m_lo:m_hi]))
            m30_l = float(np.min(l_arr[m_lo:m_hi]))
            m30_c = float(c_arr[m_hi - 1])

            if m30_c > asia_high + EPS:
                trigger = {
                    "k": k,
                    "bar_start_ms": b_start,
                    "decision_ts_ms": b_dec,
                    "m30_m1_bars": n_m30,
                    "m30_open": m30_o,
                    "m30_high": m30_h,
                    "m30_low": m30_l,
                    "m30_close": m30_c,
                    "break_dir": 1,
                    "dir_continuation": "BUY",
                    "broken_boundary": asia_high,
                }
                break
            if m30_c < asia_low - EPS:
                trigger = {
                    "k": k,
                    "bar_start_ms": b_start,
                    "decision_ts_ms": b_dec,
                    "m30_m1_bars": n_m30,
                    "m30_open": m30_o,
                    "m30_high": m30_h,
                    "m30_low": m30_l,
                    "m30_close": m30_c,
                    "break_dir": -1,
                    "dir_continuation": "SELL",
                    "broken_boundary": asia_low,
                }
                break

        if trigger is None:
            no_breakout_days += 1
            continue

        bar_start_ms = int(trigger["bar_start_ms"])
        decision_ts_ms = int(trigger["decision_ts_ms"])
        entry_ts_ms = decision_ts_ms
        break_dir = int(trigger["break_dir"])

        # Hard boundary assertion against warmup leakage
        if entry_ts_ms < int(eval_start_ts_ms):
            raise RuntimeError(f"Warmup trade leaked before eval_start_ts_ms: {entry_ts_ms} < {eval_start_ts_ms}")
        if eval_end_ts_ms is not None and entry_ts_ms >= int(eval_end_ts_ms):
            raise RuntimeError(f"Trade exceeded eval_end_ts_ms: {entry_ts_ms} >= {eval_end_ts_ms}")

        atr14_h1_val, gate_b_res, _ = compute_gate_b_h1_vol_causal(
            decision_ts_ms, h1_end, h1_atr14_pips
        )
        if atr14_h1_val is None:
            excl_insufficient_atr14_h1 += 1
            continue
        if gate_b_res is None:
            excl_insufficient_h1_atr_history += 1
            continue

        gate_a_res = compute_gate_a_h4_trend_causal(
            decision_ts_ms, break_dir, h4_end, h4_close, h4_atr14_pips, pip_size=pip_size
        )
        if gate_a_res is None:
            excl_insufficient_h4_bars += 1
            continue

        dt_entry_utc = datetime.fromtimestamp(entry_ts_ms / 1000.0, tz=timezone.utc)
        yr_utc = int(dt_entry_utc.year)
        tk_tuple = ticks_by_year.get(yr_utc)
        if tk_tuple is None or tk_tuple[0].size == 0:
            excl_missing_ticks_or_spread += 1
            continue

        sp_res = compute_pre_signal_60s_spread_causal(
            decision_ts_ms=decision_ts_ms,
            pip_size=pip_size,
            tick_ts=tk_tuple[0],
            tick_bid=tk_tuple[1],
            tick_ask=tk_tuple[2],
        )
        if sp_res is None:
            excl_missing_ticks_or_spread += 1
            continue

        med_sp_60s = float(sp_res["median_spread_60s_pips"])
        pre_sp = float(sp_res["pre_signal_spread_pips"])
        sl_comp_floor = SL_FLOOR_PIPS
        sl_comp_spread = SL_SPREAD_MULT * med_sp_60s
        sl_comp_atr = SL_ATR_MULT * atr14_h1_val
        planned_sl_pips = float(max(sl_comp_floor, sl_comp_spread, sl_comp_atr))

        if sl_comp_atr >= sl_comp_spread and sl_comp_atr >= sl_comp_floor:
            sl_binding = "ATR14_H1"
        elif sl_comp_spread >= sl_comp_floor:
            sl_binding = "SPREAD_15X"
        else:
            sl_binding = "FLOOR_15P"

        sl_cohort = "CORE_SL_LE_45P" if planned_sl_pips <= CORE_SL_MAX_PIPS + 1e-12 else "EXCESS_SL_GT_45P"
        spread_to_sl_ratio = pre_sp / planned_sl_pips

        is_core = sl_cohort == "CORE_SL_LE_45P"
        ga_t00 = bool(gate_a_res["gate_a_pass_t00"])
        ga_t10 = bool(gate_a_res["gate_a_pass_t10"])
        gb = bool(gate_b_res["gate_b_pass"])

        # STRICTLY LABEL-FREE: timestamp-only continuity check (ZERO future OHLC reads)
        entry_m1_exists, fc_m1_exists, hold_cov_ratio = compute_label_free_holding_continuity(
            entry_ts_ms, forced_close_ts_ms, ts
        )

        ax1 = assign_signed_z_trend_bin(float(gate_a_res["signed_z_trend_h4"]))
        ax2 = assign_v_regime_bin(float(gate_b_res["v_regime_h1"]))
        grid9_id = f"{ax1}|{ax2}"
        london_offset_min = (int(trigger["k"]) + 1) * 30
        off_bin = assign_offset_window_bin(london_offset_min)

        dt_fc_utc = datetime.fromtimestamp(forced_close_ts_ms / 1000.0, tz=timezone.utc)
        dt_entry_london = dt_entry_utc.astimezone(TZ_LONDON)

        records.append(
            {
                "week_id": week_id,
                "candidate_id": CANDIDATE_ID,
                "strategy_track": strategy_track,
                "symbol": symbol,
                "london_date": sched["london_date"],
                "year_utc": yr_utc,
                "day_of_week": sched["day_of_week"],
                "is_monday": sched["is_monday"],
                "is_london_dst": sched["is_london_dst"],
                "is_ny_dst": sched["is_ny_dst"],
                "is_dst_mismatch_week": sched["is_dst_mismatch_week"],
                "asia_start_ms": asia_start_ms,
                "london_open_ms": london_open_ms,
                "bar_start_ms": bar_start_ms,
                "decision_ts_ms": decision_ts_ms,
                "entry_ts_ms": entry_ts_ms,
                "entry_ts_utc": dt_entry_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "entry_london_iso": dt_entry_london.isoformat(),
                "forced_close_ts_ms": forced_close_ts_ms,
                "forced_close_ts_utc": dt_fc_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "entry_m1_exists": entry_m1_exists,
                "forced_close_m1_window_exists": fc_m1_exists,
                "holding_m1_coverage_ratio": hold_cov_ratio,
                "break_dir": break_dir,
                "dir_continuation": trigger["dir_continuation"],
                "asia_m1_bars": int(n_asia),
                "asia_high": asia_high,
                "asia_low": asia_low,
                "asia_range_pips": asia_range_pips,
                "m30_m1_bars": int(trigger["m30_m1_bars"]),
                "m30_open": float(trigger["m30_open"]),
                "m30_high": float(trigger["m30_high"]),
                "m30_low": float(trigger["m30_low"]),
                "m30_close": float(trigger["m30_close"]),
                "broken_boundary": float(trigger["broken_boundary"]),
                "london_open_offset_min": london_offset_min,
                "offset_window_bin": off_bin,
                "pre_signal_60s_tick_count": sp_res["pre_signal_60s_tick_count"],
                "median_spread_60s_pips": med_sp_60s,
                "pre_signal_spread_pips": pre_sp,
                "atr14_h1_pips": float(atr14_h1_val),
                "planned_sl_pips": planned_sl_pips,
                "sl_binding_component": sl_binding,
                "sl_cohort": sl_cohort,
                "spread_to_sl_ratio": spread_to_sl_ratio,
                "h4_completed_bars_used": gate_a_res["h4_completed_bars_used"],
                "last_completed_h4_end_ms": gate_a_res["last_completed_h4_end_ms"],
                "atr14_h4_pips": gate_a_res["atr14_h4_pips"],
                "beta_h4_pips_per_bar": gate_a_res["beta_h4_pips_per_bar"],
                "z_trend_h4": gate_a_res["z_trend_h4"],
                "signed_z_trend_h4": gate_a_res["signed_z_trend_h4"],
                "gate_a_pass_t00": ga_t00,
                "gate_a_pass_t10": ga_t10,
                "h1_prior_atr_bars_used": gate_b_res["h1_prior_atr_bars_used"],
                "last_completed_h1_end_ms": gate_b_res["last_completed_h1_end_ms"],
                "med_20d_atr14_h1_pips": gate_b_res["med_20d_atr14_h1_pips"],
                "v_regime_h1": gate_b_res["v_regime_h1"],
                "gate_b_pass": gb,
                "fxreg_base_core": is_core,
                "fxreg_gate_a_t00_core": bool(is_core and ga_t00),
                "fxreg_gate_a_t10_core": bool(is_core and ga_t10),
                "fxreg_gate_b_core": bool(is_core and gb),
                "fxreg_primary_pass": bool(is_core and ga_t00 and gb),
                "fxreg_sens10_pass": bool(is_core and ga_t10 and gb),
                "axis1_signed_z_trend_bin": ax1,
                "axis2_v_regime_bin": ax2,
                "grid_9cell_id": grid9_id,
            }
        )

    ledger_df = pd.DataFrame(records, columns=list(LEDGER_COLUMNS))
    assert_label_free_columns(ledger_df.columns, context=f"w05_stage1_ledger/{symbol}")

    # Hard warmup-exclusion assertion
    if len(ledger_df) > 0:
        min_entry = int(ledger_df["entry_ts_ms"].min())
        if min_entry < int(eval_start_ts_ms):
            raise RuntimeError(f"Warmup row leaked into ledger: min_entry={min_entry} < {eval_start_ts_ms}")
        if eval_start_ts_ms >= OOS_START_MS and int((ledger_df["year_utc"] <= 2021).sum()) != 0:
            raise RuntimeError("2021 warmup row leaked into OOS ledger!")

    total_weekdays = len(london_dates)
    n_accepted = int(len(ledger_df))
    n_excluded_total = (
        excl_insufficient_asia_bars
        + excl_zero_asia_range
        + no_breakout_days
        + excl_insufficient_atr14_h1
        + excl_insufficient_h1_atr_history
        + excl_insufficient_h4_bars
        + excl_missing_ticks_or_spread
    )
    if n_accepted + n_excluded_total != total_weekdays:
        raise AssertionError(
            f"[{symbol}] Population conservation violation: {n_accepted} + {n_excluded_total} != {total_weekdays}"
        )

    quantiles: Dict[str, Any] = {}
    for feat in PROFILE_QUANTILE_FEATURES:
        arr_f = ledger_df[feat].to_numpy(dtype=np.float64) if n_accepted > 0 else np.array([], dtype=np.float64)
        quantiles[feat] = _quantiles_for(arr_f)

    def _grid9_summary(df_sub: pd.DataFrame) -> Dict[str, Any]:
        counts_map = {
            cid: int((df_sub["grid_9cell_id"] == cid).sum()) if len(df_sub) > 0 else 0
            for cid in GRID_9CELL_LABELS
        }
        vals = np.array(list(counts_map.values()), dtype=np.int64)
        assert int(np.sum(vals)) == len(df_sub)
        return {
            "total_rows": int(len(df_sub)),
            "min_cell_n": int(np.min(vals)),
            "median_cell_n": round(float(np.median(vals)), 2),
            "max_cell_n": int(np.max(vals)),
            "cells_n_eq_0": int(np.sum(vals == 0)),
            "cells_n_lt_30": int(np.sum(vals < 30)),
            "cells_n_ge_100": int(np.sum(vals >= 100)),
            "cell_counts": counts_map,
        }

    core_df = ledger_df[ledger_df["fxreg_base_core"]] if n_accepted > 0 else ledger_df
    primary_df = ledger_df[ledger_df["fxreg_primary_pass"]] if n_accepted > 0 else ledger_df
    sens10_df = ledger_df[ledger_df["fxreg_sens10_pass"]] if n_accepted > 0 else ledger_df
    gate_b_df = ledger_df[ledger_df["fxreg_gate_b_core"]] if n_accepted > 0 else ledger_df

    n_core = int(len(core_df))
    n_excess = n_accepted - n_core

    # Exact fractional OOS span in years (first weekday to last weekday in target data)
    if london_dates:
        span_days = max(1, (london_dates[-1] - london_dates[0]).days + 1)
        span_years = span_days / 365.25
    else:
        span_years = float(max(1, len(eval_years)))

    gate_power_diag: Dict[str, Any] = {}
    for flag_col, label in COHORT_FLAG_DEFS:
        sub_n = int(ledger_df[flag_col].sum()) if n_accepted > 0 else 0
        pass_rate = round((sub_n / n_core) * 100.0, 4) if n_core > 0 else 0.0
        avg_per_yr = round(sub_n / span_years, 2) if span_years > 0 else 0.0
        theo_se = round(THEORETICAL_SE_SIGMA_R / math.sqrt(sub_n), 6) if sub_n > 0 else None
        gate_power_diag[flag_col] = {
            "label": label,
            "n": sub_n,
            "pass_rate_vs_base_core_pct": pass_rate,
            "avg_trades_per_year": avg_per_yr,
            "theoretical_se_125": theo_se,
        }

    primary_2x2 = {
        cid: int((primary_df["grid_9cell_id"] == cid).sum()) if len(primary_df) > 0 else 0
        for cid in PRIMARY_2X2_CELLS
    }
    assert sum(primary_2x2.values()) == len(primary_df)

    profile: Dict[str, Any] = {
        "symbol": symbol,
        "pip_size": float(pip_size),
        "eval_start_ts_ms": int(eval_start_ts_ms),
        "eval_end_ts_ms": int(eval_end_ts_ms) if eval_end_ts_ms is not None else None,
        "first_london_date": london_dates[0].isoformat() if london_dates else None,
        "last_london_date": london_dates[-1].isoformat() if london_dates else None,
        "span_years_exact": round(float(span_years), 4),
        "min_entry_ts_ms": int(ledger_df["entry_ts_ms"].min()) if n_accepted > 0 else None,
        "max_entry_ts_ms": int(ledger_df["entry_ts_ms"].max()) if n_accepted > 0 else None,
        "warmup_2021_rows_in_ledger": int((ledger_df["year_utc"] <= 2021).sum()) if n_accepted > 0 else 0,
        "population_flow": {
            "total_m1_bars_with_warmup": int(ts.size),
            "target_m1_bars": int(ts_target.size),
            "total_h1_bars_with_warmup": int(h1_end.size),
            "total_h4_bars_with_warmup": int(h4_end.size),
            "total_weekday_sessions": total_weekdays,
            "excluded_total": n_excluded_total,
            "excluded_breakdown": {
                "insufficient_asia_m1_bars_lt_300": excl_insufficient_asia_bars,
                "zero_asia_range": excl_zero_asia_range,
                "no_breakout_in_7bar_window": no_breakout_days,
                "insufficient_atr14_h1": excl_insufficient_atr14_h1,
                "insufficient_h1_atr_history_warmup": excl_insufficient_h1_atr_history,
                "insufficient_h4_bars_warmup": excl_insufficient_h4_bars,
                "missing_ticks_or_spread": excl_missing_ticks_or_spread,
            },
            "final_accepted": n_accepted,
            "conservation_verified": True,
        },
        "continuity_summary": {
            "entry_m1_exists_true": int(ledger_df["entry_m1_exists"].sum()) if n_accepted > 0 else 0,
            "entry_m1_exists_rate_pct": round(float(ledger_df["entry_m1_exists"].mean()) * 100.0, 4) if n_accepted > 0 else 0.0,
            "forced_close_m1_window_exists_true": int(ledger_df["forced_close_m1_window_exists"].sum()) if n_accepted > 0 else 0,
            "forced_close_m1_window_exists_rate_pct": round(float(ledger_df["forced_close_m1_window_exists"].mean()) * 100.0, 4) if n_accepted > 0 else 0.0,
            "both_entry_and_fc_exists": int((ledger_df["entry_m1_exists"] & ledger_df["forced_close_m1_window_exists"]).sum()) if n_accepted > 0 else 0,
            "holding_m1_coverage_ratio_p50": quantiles["holding_m1_coverage_ratio"]["p50"],
        },
        "gate_density_and_power": gate_power_diag,
        "calendar_breakdowns": {
            "ALL_ACCEPTED": _calendar_breakdown_years(ledger_df, eval_years),
            "BASE_CORE": _calendar_breakdown_years(core_df, eval_years),
            "PRIMARY_PASS": _calendar_breakdown_years(primary_df, eval_years),
            "SENS10_PASS": _calendar_breakdown_years(sens10_df, eval_years),
        },
        "sl_and_spread_tax_summary": {
            "core_sl_le_45p_count": n_core,
            "core_sl_le_45p_rate_pct": round((n_core / n_accepted) * 100.0, 4) if n_accepted > 0 else 0.0,
            "excess_sl_gt_45p_count": n_excess,
            "excess_sl_gt_45p_rate_pct": round((n_excess / n_accepted) * 100.0, 4) if n_accepted > 0 else 0.0,
            "ALL_ACCEPTED": _sl_binding_and_tax_summary(ledger_df),
            "BASE_CORE": _sl_binding_and_tax_summary(core_df),
            "GATE_B_CORE": _sl_binding_and_tax_summary(gate_b_df),
            "PRIMARY_PASS": _sl_binding_and_tax_summary(primary_df),
            "SENS10_PASS": _sl_binding_and_tax_summary(sens10_df),
        },
        "direction_and_offset_summary": {
            "break_up_count": int((ledger_df["break_dir"] == 1).sum()) if n_accepted > 0 else 0,
            "break_down_count": int((ledger_df["break_dir"] == -1).sum()) if n_accepted > 0 else 0,
            "primary_break_up_count": int((primary_df["break_dir"] == 1).sum()) if len(primary_df) > 0 else 0,
            "primary_break_down_count": int((primary_df["break_dir"] == -1).sum()) if len(primary_df) > 0 else 0,
            "london_dst_true_count": int(ledger_df["is_london_dst"].sum()) if n_accepted > 0 else 0,
            "primary_london_dst_true_count": int(primary_df["is_london_dst"].sum()) if len(primary_df) > 0 else 0,
            "dst_mismatch_week_count": int(ledger_df["is_dst_mismatch_week"].sum()) if n_accepted > 0 else 0,
            "offset_window_counts_all": {
                b: int((ledger_df["offset_window_bin"] == b).sum()) if n_accepted > 0 else 0
                for b in ("EARLY_30M", "MID_60_90M", "LATE_120_210M")
            },
            "offset_window_counts_primary": {
                b: int((primary_df["offset_window_bin"] == b).sum()) if len(primary_df) > 0 else 0
                for b in ("EARLY_30M", "MID_60_90M", "LATE_120_210M")
            },
        },
        "grid_9cell_all": _grid9_summary(ledger_df),
        "grid_9cell_core_sl_le_45p": _grid9_summary(core_df),
        "primary_2x2_internal_counts": primary_2x2,
        "feature_quantiles": quantiles,
    }
    return ledger_df, profile


# =============================================================================
# 5. Step C: W04 2021 IS Parity Audit & IS vs OOS Covariate Shift (Label-Free)
# =============================================================================
def verify_w04_2021_is_parity(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    w04_is_ledger_parquet: Path = DEFAULT_W04_IS_LEDGER_PARQUET,
    tol: float = 1e-12,
) -> Dict[str, Any]:
    """
    Re-run W05 Stage 1 engine on AUDJPY 2021 IS (with 2020 warmup M1) and assert
    exact row-by-row, column-by-column parity (<= 1e-12) against W04 frozen IS ledger.
    """
    m1_frames = [
        pq.read_table(
            parquet_is_root / "raw_m1" / AUTHORIZED_SYMBOL / f"{yr}.parquet",
            columns=["timestamp_ms", "open", "high", "low", "close"],
        ).to_pandas()
        for yr in range(2015, 2022)
    ]
    m1_df = pd.concat(m1_frames, ignore_index=True)

    tk_2021 = pq.read_table(
        parquet_is_root / "ticks" / AUTHORIZED_SYMBOL / "2021.parquet",
        columns=["timestamp_ms", "bid", "ask"],
    )
    ticks_by_year = {
        2021: (
            tk_2021["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False),
            tk_2021["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False),
            tk_2021["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False),
        )
    }

    w05_2021_df, _ = build_audjpy_stage1_ledger(
        m1_df,
        ticks_by_year,
        symbol=AUTHORIZED_SYMBOL,
        pip_size=AUDJPY_PIP_SIZE,
        eval_start_ts_ms=IS_2021_START_MS,
        eval_end_ts_ms=OOS_START_MS,
        week_id="GSR-2027W04",
        strategy_track="FX_EXPANSION",
        eval_years=(2021,),
    )

    w04_full = pq.read_table(w04_is_ledger_parquet).to_pandas()
    w04_2021 = (
        w04_full[(w04_full["symbol"] == AUTHORIZED_SYMBOL) & (w04_full["year_utc"] == 2021)]
        .sort_values("entry_ts_ms", kind="mergesort")
        .reset_index(drop=True)
    )
    w05_sorted = w05_2021_df.sort_values("entry_ts_ms", kind="mergesort").reset_index(drop=True)

    if len(w04_2021) != len(w05_sorted):
        raise AssertionError(
            f"[W04_2021_PARITY] Row count mismatch: w04={len(w04_2021)} vs w05={len(w05_sorted)}"
        )

    max_abs_diff = 0.0
    mismatched_cols: List[str] = []
    for col in LEDGER_COLUMNS:
        s_ref = w04_2021[col]
        s_new = w05_sorted[col]
        if pd.api.types.is_bool_dtype(s_ref) or pd.api.types.is_integer_dtype(s_ref):
            if not bool((s_ref.to_numpy() == s_new.to_numpy()).all()):
                mismatched_cols.append(col)
        elif pd.api.types.is_float_dtype(s_ref):
            a_ref = s_ref.to_numpy(dtype=np.float64)
            a_new = s_new.to_numpy(dtype=np.float64)
            diff = float(np.max(np.abs(a_ref - a_new))) if a_ref.size > 0 else 0.0
            if diff > max_abs_diff:
                max_abs_diff = diff
            if diff > tol:
                mismatched_cols.append(f"{col}(diff={diff:.3e})")
        else:
            if not bool((s_ref.astype(str).to_numpy() == s_new.astype(str).to_numpy()).all()):
                mismatched_cols.append(col)

    if mismatched_cols:
        raise AssertionError(f"[W04_2021_PARITY] Column mismatches: {mismatched_cols}")

    return {
        "rows_compared": int(len(w04_2021)),
        "columns_compared": int(len(LEDGER_COLUMNS)),
        "max_abs_float_diff": float(max_abs_diff),
        "tolerance": float(tol),
        "primary_pass_2021_count": int(w05_sorted["fxreg_primary_pass"].sum()),
        "passed": True,
    }


def _cohort_covariate_snapshot(df_sub: pd.DataFrame, span_years: float) -> Dict[str, Any]:
    n = int(len(df_sub))
    if n == 0:
        return {"n": 0, "annualized_n": 0.0}
    buy_n = int((df_sub["break_dir"] == 1).sum())
    sell_n = int((df_sub["break_dir"] == -1).sum())
    bst_n = int(df_sub["is_london_dst"].sum())
    gmt_n = n - bst_n
    sl_info = _sl_binding_and_tax_summary(df_sub)
    dow_rates = {
        str(d): round((int((df_sub["day_of_week"] == d).sum()) / n) * 100.0, 2)
        for d in range(5)
    }
    off_rates = {
        b: round((int((df_sub["offset_window_bin"] == b).sum()) / n) * 100.0, 2)
        for b in ("EARLY_30M", "MID_60_90M", "LATE_120_210M")
    }
    return {
        "n": n,
        "annualized_n": round(n / max(span_years, 1e-9), 2),
        "buy_count": buy_n,
        "sell_count": sell_n,
        "buy_share_pct": round((buy_n / n) * 100.0, 2),
        "sell_share_pct": round((sell_n / n) * 100.0, 2),
        "bst_share_pct": round((bst_n / n) * 100.0, 2),
        "gmt_share_pct": round((gmt_n / n) * 100.0, 2),
        "dow_share_pct": dow_rates,
        "offset_window_share_pct": off_rates,
        "atr14_h1_pips": _quantiles_for(df_sub["atr14_h1_pips"].to_numpy(dtype=np.float64)),
        "median_spread_60s_pips": _quantiles_for(df_sub["median_spread_60s_pips"].to_numpy(dtype=np.float64)),
        "pre_signal_spread_pips": _quantiles_for(df_sub["pre_signal_spread_pips"].to_numpy(dtype=np.float64)),
        "planned_sl_pips": _quantiles_for(df_sub["planned_sl_pips"].to_numpy(dtype=np.float64)),
        "spread_to_sl_ratio": _quantiles_for(df_sub["spread_to_sl_ratio"].to_numpy(dtype=np.float64)),
        "signed_z_trend_h4": _quantiles_for(df_sub["signed_z_trend_h4"].to_numpy(dtype=np.float64)),
        "v_regime_h1": _quantiles_for(df_sub["v_regime_h1"].to_numpy(dtype=np.float64)),
        "sl_binding_rates_pct": sl_info["sl_binding_rates_pct"],
    }


def compute_is_vs_oos_covariate_shift(
    *,
    is_audjpy_df: pd.DataFrame,
    oos_audjpy_df: pd.DataFrame,
    is_span_years: float = 7.0,
    oos_span_years: float = 4.78,
) -> Dict[str, Any]:
    """
    Strictly Label-Free IS (W04 2015-2021) vs OOS (W05 2022-2026) Covariate Shift comparison.
    """
    assert_label_free_columns(is_audjpy_df.columns, context="covariate_shift_is")
    assert_label_free_columns(oos_audjpy_df.columns, context="covariate_shift_oos")

    def _excess_info(df: pd.DataFrame) -> Dict[str, Any]:
        n_all = int(len(df))
        n_ex = int((df["sl_cohort"] == "EXCESS_SL_GT_45P").sum()) if n_all > 0 else 0
        return {
            "all_accepted_n": n_all,
            "excess_sl_gt_45p_n": n_ex,
            "excess_sl_gt_45p_rate_pct": round((n_ex / n_all) * 100.0, 4) if n_all > 0 else 0.0,
        }

    def _safe_ratio(oos_val: Optional[float], is_val: Optional[float]) -> Optional[float]:
        if oos_val is None or is_val is None or abs(is_val) <= 1e-12:
            return None
        return round(float(oos_val) / float(is_val), 4)

    cohorts_out: Dict[str, Any] = {}
    for cohort_name, col_flag in (("BASE_CORE", "fxreg_base_core"), ("PRIMARY_PASS", "fxreg_primary_pass")):
        sub_is = is_audjpy_df[is_audjpy_df[col_flag]]
        sub_oos = oos_audjpy_df[oos_audjpy_df[col_flag]]
        snap_is = _cohort_covariate_snapshot(sub_is, is_span_years)
        snap_oos = _cohort_covariate_snapshot(sub_oos, oos_span_years)

        ratios = {}
        if snap_is.get("n", 0) > 0 and snap_oos.get("n", 0) > 0:
            ratios = {
                "annualized_n_ratio": _safe_ratio(snap_oos["annualized_n"], snap_is["annualized_n"]),
                "atr14_h1_p50_ratio": _safe_ratio(snap_oos["atr14_h1_pips"]["p50"], snap_is["atr14_h1_pips"]["p50"]),
                "median_spread_60s_p50_ratio": _safe_ratio(
                    snap_oos["median_spread_60s_pips"]["p50"], snap_is["median_spread_60s_pips"]["p50"]
                ),
                "pre_signal_spread_p50_ratio": _safe_ratio(
                    snap_oos["pre_signal_spread_pips"]["p50"], snap_is["pre_signal_spread_pips"]["p50"]
                ),
                "planned_sl_p50_ratio": _safe_ratio(snap_oos["planned_sl_pips"]["p50"], snap_is["planned_sl_pips"]["p50"]),
                "spread_to_sl_p50_ratio": _safe_ratio(
                    snap_oos["spread_to_sl_ratio"]["p50"], snap_is["spread_to_sl_ratio"]["p50"]
                ),
                "buy_share_delta_pp": round(snap_oos["buy_share_pct"] - snap_is["buy_share_pct"], 2),
                "sell_share_delta_pp": round(snap_oos["sell_share_pct"] - snap_is["sell_share_pct"], 2),
            }
        cohorts_out[cohort_name] = {
            "IS_2015_2021": snap_is,
            "OOS_2022_2026": snap_oos,
            "oos_to_is_ratios_and_deltas": ratios,
        }

    return {
        "is_span_years": round(float(is_span_years), 4),
        "oos_span_years": round(float(oos_span_years), 4),
        "excess_sl_gt_45p_comparison": {
            "IS_2015_2021": _excess_info(is_audjpy_df),
            "OOS_2022_2026": _excess_info(oos_audjpy_df),
        },
        "cohorts": cohorts_out,
    }


# =============================================================================
# 6. Markdown Report Renderer (Pure LF, 8 Mandatory Sections)
# =============================================================================
def render_stage1_oos_report(
    *,
    manifest: Dict[str, Any],
) -> str:
    prof = manifest["oos_profile"]
    pf = prof["population_flow"]
    ex = pf["excluded_breakdown"]
    cont = prof["continuity_summary"]
    gp = prof["gate_density_and_power"]
    cal = prof["calendar_breakdowns"]
    sl_sum = prof["sl_and_spread_tax_summary"]
    g9 = prof["grid_9cell_core_sl_le_45p"]
    p2x2 = prof["primary_2x2_internal_counts"]
    cov = manifest["is_vs_oos_covariate_shift"]
    par = manifest["w04_2021_is_parity"]
    pq_m = manifest["oos_parquet_cache_summary"]
    rg = manifest["resource_guard"]

    prim_n = gp["fxreg_primary_pass"]["n"]
    prim_se = gp["fxreg_primary_pass"]["theoretical_se_125"]
    prim_is = cov["cohorts"]["PRIMARY_PASS"]["IS_2015_2021"]
    prim_oos = cov["cohorts"]["PRIMARY_PASS"]["OOS_2022_2026"]
    prim_rat = cov["cohorts"]["PRIMARY_PASS"]["oos_to_is_ratios_and_deltas"]
    base_is = cov["cohorts"]["BASE_CORE"]["IS_2015_2021"]
    base_oos = cov["cohorts"]["BASE_CORE"]["OOS_2022_2026"]
    base_rat = cov["cohorts"]["BASE_CORE"]["oos_to_is_ratios_and_deltas"]
    ex_is = cov["excess_sl_gt_45p_comparison"]["IS_2015_2021"]
    ex_oos = cov["excess_sl_gt_45p_comparison"]["OOS_2022_2026"]

    lines: List[str] = []
    lines.append("# GSR-2027W05 第1工程（Pure Label-Free One-Shot OOS）構造プロファイリング ＆ IS–OOS 共変量シフト報告書 (`GSR-FXREG-001 [AUDJPY 単独 M=1]`)")
    lines.append("")
    lines.append("## 0. 実行メタ情報 & ガバナンス不変条件")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |")
    lines.append(f"| `strategy_track` / 対象通貨・多重検定数 | `{STRATEGY_TRACK}` / **`AUDJPY` 単独 (`M = 1`)**（`USDJPY`/`EURUSD` 完全物理遮断） |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{manifest['generated_at_jst']}` / `{manifest['machine']}` (`Python {manifest['python_version']}`, `gsr_audit_core v{manifest['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 勝敗物理遮断 (`oos_outcomes_locked` / `forbidden_columns_present`) | **`True` / `[]`**（全 22 禁止列ゼロ・勝敗／未来価格 0 bit 完全遮断） |")
    lines.append(f"| OOS 評価期間 (`first_london_date` .. `last_london_date`) | `{prof['first_london_date']}` .. `{prof['last_london_date']}`（実測 **`{prof['span_years_exact']}` 年**） |")
    lines.append(f"| 2021年ウォームアップ混入件数 (`warmup_2021_rows_in_ledger`) | **`{prof['warmup_2021_rows_in_ledger']}`**（`min_entry_ts_ms = {prof['min_entry_ts_ms']} >= 1640995200000`） |")
    lines.append(f"| OOS 総受理件数 (`AUDJPY`) | ALL **`{pf['final_accepted']:,}`** / Base CORE **`{sl_sum['core_sl_le_45p_count']:,}`** / **Primary `{prim_n:,}`** / Sens10 (読取専用) `{gp['fxreg_sens10_pass']['n']:,}` |")
    lines.append("")
    lines.append("## 1. Label-Free 自己反証ゲート（Self-Ask A〜C）")
    lines.append("")
    lines.append("- **Self-Ask A（勝敗・未来価格 0 bit 遮断および進行中 H4/H1 混入ゼロか？）**: **PASS**。本第1工程では `entry_ts_ms` 以降の M1 OHLC および Tick Bid/Ask を 1 bit も読まず、保有期間連続性検査（`entry_m1_exists`, `forced_close_m1_window_exists`, `holding_m1_coverage_ratio`）も int64 タイムスタンプ集合のみを参照した。全 22 禁止列ゼロ（`forbidden_columns_present=[]`）をアサート済みであり、単体反証テスト `test_2`（未来価格破壊ビット一致）および `test_3`（22 禁止列 Fail-Closed）で機械証明済み。")
    lines.append(f"- **Self-Ask B（W04 凍結仕様との 100% 特徴量・ゲート同一性は担保され、事後抜け穴ゼロか？）**: **PASS**。W04 凍結スクリプト `stage1_profile_gsr_fxreg_001.py`（SHA-256 `ea083d98...7ed6`）の因果特徴量・ゲート関数を直接 import し、W04 2021 IS AUDJPY 実データでのパリティ照合（`test_1`）にて全 `{par['rows_compared']}` 行・全 `{par['columns_compared']}` 列の最大誤差 **`{par['max_abs_float_diff']:.3e}`**（`<= 1e-12`）を確認。`SENS10` 差替・金曜限定・SELL 限定・LATE 除外・SL/ゲート閾値改変は一切行っていない。")
    lines.append("- **Self-Ask C（AUDJPY 単独・2021 ウォームアップ厳格除外・既存 42 IS Parquet 0 バイト非改変は守られたか？）**: **PASS**。`AUDJPY` 以外の通貨は `validate_audjpy_only_symbol()` が即座に `ValueError` で遮断（`test_4`）。OOS Parquet キャッシュは独立領域 `C:\\GSR_EdgeDiscovery\\data\\oos_oneshot_audjpy_w05\\parquet_oos\\` へ分離構築し、既存 42 IS Parquet および `parquet_is_manifest.json`（v1.3）には 1 バイトも触れていない。2021年 M1 履歴は 2022-01 の H4/H1 因果ウォームアップ専用であり、OOS 機会台帳への 2021年トレード混入は **`0` 件**。")
    lines.append("")
    lines.append("## 2. AUDJPY OOS 2022–2026 分離 Parquet キャッシュ変換 ＆ 30件ビット完全一致検証")
    lines.append("")
    lines.append(f"- 入力生 Tick CSV サイズ照合: **`{manifest['gate1_inputs']['raw_ticks_audjpy_live_record']['actual_size_bytes']:,} B`**（期待 `10,216,886,080 B` 完全一致 / 実測 SHA-256: `{manifest['gate1_inputs']['raw_ticks_audjpy_live_record']['actual_sha256']}`）")
    lines.append(f"- OOS Parquet 全体ビット一致 (`all_bit_exact_passed`): **`{pq_m['all_bit_exact_passed']}`**（単調性逆転 `M1={pq_m['raw_m1']['monotonic_reversals']}`, `Ticks={pq_m['ticks']['monotonic_reversals']}`, 非有限 NaN/Inf `0`）")
    lines.append("")
    lines.append("| 種別 | 年 | 行数 | サイズ (B) | 最小時刻 (UTC) | 最大時刻 (UTC) | 30件サンプル最大誤差 | SHA-256 |")
    lines.append("|---|---:|---:|---:|---|---|---:|---|")
    for dtype_label, dkey in (("M1", "raw_m1"), ("Ticks", "ticks")):
        for fe in pq_m[dkey]["files"]:
            lines.append(
                f"| `{dtype_label}` | {fe['year']} | {fe['rows']:,} | {fe['size_bytes']:,} | `{fe['min_ts_utc']}` | `{fe['max_ts_utc']}` | `{fe['sample_max_abs_diff']:.1f}` (`{fe['sample_rows_verified']}`件) | `{fe['sha256'][:16]}...` |"
            )
    lines.append("")
    lines.append("## 3. W04 凍結 2021 IS パリティ反証検証（`AUDJPY` 2021 全行・全 67 列）")
    lines.append("")
    lines.append(f"- 比較対象: `is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet` (`symbol=='AUDJPY' & year_utc==2021`) vs W05 エンジン（W04 同一 IS 連続 M1 履歴 `2015–2021`＋2021年 Tick）")
    lines.append(f"- 照合結果: **`PASS`** — 行数 **`{par['rows_compared']}` == `{par['rows_compared']}`**（うち `PRIMARY_PASS = {par['primary_pass_2021_count']}` 件）、全 **`{par['columns_compared']}` 列完全一致**、float64 最大絶対誤差 **`{par['max_abs_float_diff']:.3e}`**（許容 `<= 1e-12`）。")
    lines.append("")
    lines.append("## 4. OOS 平日母数保存則フロー（2021 ウォームアップ混入 0 件証明）")
    lines.append("")
    lines.append("| 通貨 | OOS 平日セッション数 | Asia不足 (<300m) | Asia幅0 | 7本窓ブレイク無 | H1-ATR14不足 | H1履歴不足 | H4不足 | Tick/SP欠損 | **最終受理 `n`** | 保存則 | 2021混入 | `entry_m1` & `FC窓` 連続率 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|---:|---:|")
    lines.append(
        f"| `AUDJPY` | {pf['total_weekday_sessions']:,} | {ex['insufficient_asia_m1_bars_lt_300']} | {ex['zero_asia_range']} | {ex['no_breakout_in_7bar_window']} | {ex['insufficient_atr14_h1']} | {ex['insufficient_h1_atr_history_warmup']} | {ex['insufficient_h4_bars_warmup']} | {ex['missing_ticks_or_spread']} | **{pf['final_accepted']:,}** | **PASS** | **`{prof['warmup_2021_rows_in_ledger']}`** | `{cont['entry_m1_exists_rate_pct']:.2f}%` / `{cont['forced_close_m1_window_exists_rate_pct']:.2f}%` (`cov p50={cont['holding_m1_coverage_ratio_p50']}`) |"
    )
    lines.append("")
    lines.append("## 5. OOS 年次（2022–2026）・曜日・9セル・内部 2×2 密度 ＆ 理論検出力")
    lines.append("")
    lines.append("### 5.1 ゲート通過密度 ＆ 理論 SE (`1.25 / sqrt(n)`)")
    lines.append("")
    lines.append("| コホート | OOS `n` | Base CORE 比通過率 | 年平均回数 | 理論 SE (`1.25/sqrt(n)`) |")
    lines.append("|---|---:|---:|---:|---:|")
    for flag_col, _ in COHORT_FLAG_DEFS:
        g = gp[flag_col]
        se_str = f"`{g['theoretical_se_125']:.4f}`" if g["theoretical_se_125"] is not None else "—"
        lines.append(
            f"| {g['label']} | **{g['n']:,}** | {g['pass_rate_vs_base_core_pct']:.2f}% | {g['avg_trades_per_year']:.1f} | {se_str} |"
        )
    lines.append("")
    lines.append("### 5.2 年次分布（2022–2026）＆ 曜日分布")
    lines.append("")
    lines.append("| コホート | 合計 `n` | `2022` | `2023` | `2024` | `2025` | `2026` | Mon | Tue | Wed | Thu | Fri | 月曜比率 (%) | 火〜金件数 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for cname in ("ALL_ACCEPTED", "BASE_CORE", "PRIMARY_PASS", "SENS10_PASS"):
        cb = cal[cname]
        yc = cb["yearly_counts"]
        dc = cb["dow_counts"]
        lines.append(
            f"| `{cname}` | **{cb['n']:,}** | {yc.get('2022', 0)} | {yc.get('2023', 0)} | {yc.get('2024', 0)} | {yc.get('2025', 0)} | {yc.get('2026', 0)} | {dc['0']} | {dc['1']} | {dc['2']} | {dc['3']} | {dc['4']} | {cb['monday_rate_pct']:.2f}% | {cb['tue_fri_n']:,} |"
        )
    lines.append("")
    lines.append("### 5.3 9セル（`BASE_CORE`）＆ `PRIMARY_PASS` 内部 2×2 密度")
    lines.append("")
    lines.append("| `grid_9cell_id` (`signed_z_trend_h4 | v_regime_h1`) | 領域 | OOS `BASE_CORE n` | OOS `PRIMARY_PASS n` |")
    lines.append("|---|---|---:|---:|")
    for cid in GRID_9CELL_LABELS:
        is_p = cid in p2x2
        tag = "**PRIMARY 2x2**" if is_p else "Gate外 (対照)"
        p_cnt = p2x2.get(cid, 0)
        lines.append(f"| `{cid}` | {tag} | {g9['cell_counts'][cid]} | {p_cnt if is_p else '—'} |")
    lines.append("")
    lines.append("## 6. IS (W04: 2015–2021) vs OOS (W05: 2022–2026) 純粋 Label-Free 共変量シフト完全対比")
    lines.append("")
    lines.append(f"- **`EXCESS_SL_GT_45P` 比率シフト（高ボラ円相場チェック）**: IS `{ex_is['excess_sl_gt_45p_n']}/{ex_is['all_accepted_n']}` (**`{ex_is['excess_sl_gt_45p_rate_pct']:.2f}%`**) ➔ OOS **`{ex_oos['excess_sl_gt_45p_n']}/{ex_oos['all_accepted_n']}` (`{ex_oos['excess_sl_gt_45p_rate_pct']:.2f}%`)**")
    lines.append("")
    lines.append("| 共変量指標 | `BASE_CORE` IS | `BASE_CORE` OOS | OOS/IS 比・差 | **`PRIMARY_PASS` IS** | **`PRIMARY_PASS` OOS** | **OOS/IS 比・差** |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    lines.append(f"| 総数 `n`（年平均 `/yr`） | {base_is['n']:,} (`{base_is['annualized_n']:.1f}`) | {base_oos['n']:,} (`{base_oos['annualized_n']:.1f}`) | `{base_rat.get('annualized_n_ratio')}x` | **{prim_is['n']:,}** (`{prim_is['annualized_n']:.1f}`) | **{prim_oos['n']:,}** (`{prim_oos['annualized_n']:.1f}`) | **`{prim_rat.get('annualized_n_ratio')}x`** |")
    lines.append(f"| `atr14_h1_pips` (`p25 / p50 / p75 / p95`) | `{base_is['atr14_h1_pips']['p25']:.2f} / {base_is['atr14_h1_pips']['p50']:.2f} / {base_is['atr14_h1_pips']['p75']:.2f} / {base_is['atr14_h1_pips']['p95']:.2f}` | `{base_oos['atr14_h1_pips']['p25']:.2f} / {base_oos['atr14_h1_pips']['p50']:.2f} / {base_oos['atr14_h1_pips']['p75']:.2f} / {base_oos['atr14_h1_pips']['p95']:.2f}` | **`{base_rat.get('atr14_h1_p50_ratio')}x`** | `{prim_is['atr14_h1_pips']['p25']:.2f} / {prim_is['atr14_h1_pips']['p50']:.2f} / {prim_is['atr14_h1_pips']['p75']:.2f} / {prim_is['atr14_h1_pips']['p95']:.2f}` | `{prim_oos['atr14_h1_pips']['p25']:.2f} / {prim_oos['atr14_h1_pips']['p50']:.2f} / {prim_oos['atr14_h1_pips']['p75']:.2f} / {prim_oos['atr14_h1_pips']['p95']:.2f}` | **`{prim_rat.get('atr14_h1_p50_ratio')}x`** |")
    lines.append(f"| `median_spread_60s_pips` (`p50 / p95`) | `{base_is['median_spread_60s_pips']['p50']:.2f} / {base_is['median_spread_60s_pips']['p95']:.2f}` | `{base_oos['median_spread_60s_pips']['p50']:.2f} / {base_oos['median_spread_60s_pips']['p95']:.2f}` | `{base_rat.get('median_spread_60s_p50_ratio')}x` | `{prim_is['median_spread_60s_pips']['p50']:.2f} / {prim_is['median_spread_60s_pips']['p95']:.2f}` | `{prim_oos['median_spread_60s_pips']['p50']:.2f} / {prim_oos['median_spread_60s_pips']['p95']:.2f}` | `{prim_rat.get('median_spread_60s_p50_ratio')}x` |")
    lines.append(f"| `pre_signal_spread_pips` (`p50 / p95`) | `{base_is['pre_signal_spread_pips']['p50']:.2f} / {base_is['pre_signal_spread_pips']['p95']:.2f}` | `{base_oos['pre_signal_spread_pips']['p50']:.2f} / {base_oos['pre_signal_spread_pips']['p95']:.2f}` | `{base_rat.get('pre_signal_spread_p50_ratio')}x` | `{prim_is['pre_signal_spread_pips']['p50']:.2f} / {prim_is['pre_signal_spread_pips']['p95']:.2f}` | `{prim_oos['pre_signal_spread_pips']['p50']:.2f} / {prim_oos['pre_signal_spread_pips']['p95']:.2f}` | `{prim_rat.get('pre_signal_spread_p50_ratio')}x` |")
    lines.append(f"| `planned_sl_pips` (`p50 / p95`) | `{base_is['planned_sl_pips']['p50']:.2f} / {base_is['planned_sl_pips']['p95']:.2f}` | `{base_oos['planned_sl_pips']['p50']:.2f} / {base_oos['planned_sl_pips']['p95']:.2f}` | `{base_rat.get('planned_sl_p50_ratio')}x` | `{prim_is['planned_sl_pips']['p50']:.2f} / {prim_is['planned_sl_pips']['p95']:.2f}` | `{prim_oos['planned_sl_pips']['p50']:.2f} / {prim_oos['planned_sl_pips']['p95']:.2f}` | `{prim_rat.get('planned_sl_p50_ratio')}x` |")
    lines.append(f"| `spread_to_sl_ratio` (`p50 / p95`) | `{base_is['spread_to_sl_ratio']['p50']*100:.2f}% / {base_is['spread_to_sl_ratio']['p95']*100:.2f}%` | `{base_oos['spread_to_sl_ratio']['p50']*100:.2f}% / {base_oos['spread_to_sl_ratio']['p95']*100:.2f}%` | `{base_rat.get('spread_to_sl_p50_ratio')}x` | `{prim_is['spread_to_sl_ratio']['p50']*100:.2f}% / {prim_is['spread_to_sl_ratio']['p95']*100:.2f}%` | `{prim_oos['spread_to_sl_ratio']['p50']*100:.2f}% / {prim_oos['spread_to_sl_ratio']['p95']*100:.2f}%` | `{prim_rat.get('spread_to_sl_p50_ratio')}x` |")
    lines.append(f"| SL支配要素 (`FLOOR / ATR / SP15X` %) | `{base_is['sl_binding_rates_pct']['FLOOR_15P']:.1f} / {base_is['sl_binding_rates_pct']['ATR14_H1']:.1f} / {base_is['sl_binding_rates_pct']['SPREAD_15X']:.1f}` | `{base_oos['sl_binding_rates_pct']['FLOOR_15P']:.1f} / {base_oos['sl_binding_rates_pct']['ATR14_H1']:.1f} / {base_oos['sl_binding_rates_pct']['SPREAD_15X']:.1f}` | — | `{prim_is['sl_binding_rates_pct']['FLOOR_15P']:.1f} / {prim_is['sl_binding_rates_pct']['ATR14_H1']:.1f} / {prim_is['sl_binding_rates_pct']['SPREAD_15X']:.1f}` | `{prim_oos['sl_binding_rates_pct']['FLOOR_15P']:.1f} / {prim_oos['sl_binding_rates_pct']['ATR14_H1']:.1f} / {prim_oos['sl_binding_rates_pct']['SPREAD_15X']:.1f}` | — |")
    lines.append(f"| 方向比率 (`BUY% / SELL%`) | `{base_is['buy_share_pct']:.1f}% / {base_is['sell_share_pct']:.1f}%` | `{base_oos['buy_share_pct']:.1f}% / {base_oos['sell_share_pct']:.1f}%` | `BUY {base_rat.get('buy_share_delta_pp'):+.1f}pp` | **`{prim_is['buy_share_pct']:.1f}% / {prim_is['sell_share_pct']:.1f}%`** | **`{prim_oos['buy_share_pct']:.1f}% / {prim_oos['sell_share_pct']:.1f}%`** | **`BUY {prim_rat.get('buy_share_delta_pp'):+.1f}pp`** |")
    lines.append(f"| `signed_z_trend_h4` (`p25 / p50 / p75`) | `{base_is['signed_z_trend_h4']['p25']:.3f} / {base_is['signed_z_trend_h4']['p50']:.3f} / {base_is['signed_z_trend_h4']['p75']:.3f}` | `{base_oos['signed_z_trend_h4']['p25']:.3f} / {base_oos['signed_z_trend_h4']['p50']:.3f} / {base_oos['signed_z_trend_h4']['p75']:.3f}` | — | `{prim_is['signed_z_trend_h4']['p25']:.3f} / {prim_is['signed_z_trend_h4']['p50']:.3f} / {prim_is['signed_z_trend_h4']['p75']:.3f}` | `{prim_oos['signed_z_trend_h4']['p25']:.3f} / {prim_oos['signed_z_trend_h4']['p50']:.3f} / {prim_oos['signed_z_trend_h4']['p75']:.3f}` | — |")
    lines.append(f"| `v_regime_h1` (`p25 / p50 / p75`) | `{base_is['v_regime_h1']['p25']:.3f} / {base_is['v_regime_h1']['p50']:.3f} / {base_is['v_regime_h1']['p75']:.3f}` | `{base_oos['v_regime_h1']['p25']:.3f} / {base_oos['v_regime_h1']['p50']:.3f} / {base_oos['v_regime_h1']['p75']:.3f}` | — | `{prim_is['v_regime_h1']['p25']:.3f} / {prim_is['v_regime_h1']['p50']:.3f} / {prim_is['v_regime_h1']['p75']:.3f}` | `{prim_oos['v_regime_h1']['p25']:.3f} / {prim_oos['v_regime_h1']['p50']:.3f} / {prim_oos['v_regime_h1']['p75']:.3f}` | — |")
    lines.append(f"| 時間窓 (`EARLY / MID / LATE` %) | `{base_is['offset_window_share_pct']['EARLY_30M']:.1f} / {base_is['offset_window_share_pct']['MID_60_90M']:.1f} / {base_is['offset_window_share_pct']['LATE_120_210M']:.1f}` | `{base_oos['offset_window_share_pct']['EARLY_30M']:.1f} / {base_oos['offset_window_share_pct']['MID_60_90M']:.1f} / {base_oos['offset_window_share_pct']['LATE_120_210M']:.1f}` | — | `{prim_is['offset_window_share_pct']['EARLY_30M']:.1f} / {prim_is['offset_window_share_pct']['MID_60_90M']:.1f} / {prim_is['offset_window_share_pct']['LATE_120_210M']:.1f}` | `{prim_oos['offset_window_share_pct']['EARLY_30M']:.1f} / {prim_oos['offset_window_share_pct']['MID_60_90M']:.1f} / {prim_oos['offset_window_share_pct']['LATE_120_210M']:.1f}` | — |")
    lines.append(f"| ロンドン夏冬時間 (`BST% / GMT%`) | `{base_is['bst_share_pct']:.1f}% / {base_is['gmt_share_pct']:.1f}%` | `{base_oos['bst_share_pct']:.1f}% / {base_oos['gmt_share_pct']:.1f}%` | — | `{prim_is['bst_share_pct']:.1f}% / {prim_is['gmt_share_pct']:.1f}%` | `{prim_oos['bst_share_pct']:.1f}% / {prim_oos['gmt_share_pct']:.1f}%` | — |")
    lines.append("")
    lines.append("## 7. ResourceGuard 実測テレメトリ")
    lines.append("")
    lines.append("| 指標 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `max_workers` / 内部スレッド | `{rg['max_workers']}`（全内部スレッド `1` 固定） |")
    lines.append(f"| 総実行時間 | `{rg['total_elapsed_sec']:.3f} s`（`sample_count={rg['sample_count']}`） |")
    lines.append(f"| ピーク親・子合算 RSS | **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（警戒 `22.0 GiB` / 上限 `24.0 GiB`） |")
    lines.append(f"| システム最小空き RAM | **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`） |")
    lines.append(f"| 閾値超過 / 警告停止 | `breached={rg['breached']}`, `warning_triggered={rg['warning_triggered']}` |")
    lines.append("")
    lines.append("## 8. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append(f"- **ちゃぶ台返し①：『2022–2026 の歴史的円安・高ボラ相場は、AUDJPY の SL 上限 `45p` や `BUY/SELL` バランスをどう変容させたか？』**:")
    lines.append(f"  - OOS 勝敗を 1 bit も見ない段階で明らかになった構造変化が 2 点ある。(1) `PRIMARY_PASS` の `atr14_h1_pips` 中央値は IS `{prim_is['atr14_h1_pips']['p50']:.2f}p` ➔ OOS **`{prim_oos['atr14_h1_pips']['p50']:.2f}p`**（**`{prim_rat.get('atr14_h1_p50_ratio')}x`**）へ拡大し、`EXCESS_SL_GT_45P` 除外率も `{ex_is['excess_sl_gt_45p_rate_pct']:.2f}%` ➔ **`{ex_oos['excess_sl_gt_45p_rate_pct']:.2f}%`** へ変化した。(2) `PRIMARY_PASS` の方向構成は IS の `BUY {prim_is['buy_share_pct']:.1f}% / SELL {prim_is['sell_share_pct']:.1f}%` から OOS では **`BUY {prim_oos['buy_share_pct']:.1f}% / SELL {prim_oos['sell_share_pct']:.1f}%`**（`BUY {prim_rat.get('buy_share_delta_pp'):+.1f}pp`）へシフトしている。W04 IS では SELL 優位（かつ BUY も黒字）であったため、この方向構成変化の下で `PRIMARY_PASS` 全体が正の期待値と `CLB > 0` を貫けるかが、第 2 工程 One-Shot OOS の最大の構造的試金石となる。")
    lines.append(f"- **ちゃぶ台返し②：『実測 OOS 標本数 `n = {prim_n}` は Aegis の事前検出力試算（想定 `n ≈ 151`）と比べてどう着地したか？』**:")
    lines.append(f"  - Aegis 監査 `GSR-202701-W3-SPARK` の事前想定 `n_OOS ≈ 151`（理論 SE `≈ 0.101`）に対し、実測 OOS `PRIMARY_PASS` は **`n = {prim_n}`**（年平均 `{prim_oos['annualized_n']:.1f}` 件、理論 SE **`{prim_se:.4f}`**）となった。W04 と同一の不変契約のまま第 2 工程で一度限りのフルティック厳密 Bid/Ask 審判へ臨む準備が 100% 整った。")
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 7. Main Orchestrator
# =============================================================================
def run_w05_stage1_pipeline(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    raw_m1_csv: Path = DEFAULT_RAW_M1_AUDJPY_CSV,
    raw_ticks_csv: Path = DEFAULT_RAW_TICKS_AUDJPY_CSV,
    oos_parquet_root: Path = DEFAULT_OOS_PARQUET_ROOT,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR_W05,
    w04_is_ledger_parquet: Path = DEFAULT_W04_IS_LEDGER_PARQUET,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage1_dir: Optional[Path] = DEFAULT_DRIVE_STAGE1_DIR,
    max_workers: int = DEFAULT_WORKERS,
    reuse_verified_oos_parquet: bool = False,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t_total = time.perf_counter()

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_ledger_dir,
        label="w05_stage1_audjpy_oos",
        enforce_threads=True,
    )
    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)
    guard.check(stage="pipeline_start")

    # 1. Gate 1 11+1 input verification
    gate1_res = verify_gate1_w05_inputs(raw_ticks_csv=raw_ticks_csv)
    guard.check(stage="after_gate1")

    # 2. Step A: Build (or SHA-256 verify & reuse) isolated AUDJPY OOS Parquet cache (2022..2026)
    if reuse_verified_oos_parquet:
        oos_pq_manifest = load_verified_oos_parquet_manifest(oos_parquet_root)
    else:
        oos_pq_manifest = build_audjpy_oos_parquet_cache(
            raw_m1_csv=raw_m1_csv,
            raw_ticks_csv=raw_ticks_csv,
            output_root=oos_parquet_root,
            guard=guard,
        )
    guard.check(stage="after_oos_parquet_build")

    # 3. Step C-1: W04 2021 IS parity verification
    parity_res = verify_w04_2021_is_parity(
        parquet_is_root=parquet_is_root,
        w04_is_ledger_parquet=w04_is_ledger_parquet,
    )
    guard.check(stage="after_w04_parity")

    # 4. Step B: Pure Label-Free OOS Profiling (2021 M1 warmup + 2022..2026 OOS M1/Ticks)
    m1_parts = [
        pq.read_table(
            parquet_is_root / "raw_m1" / AUTHORIZED_SYMBOL / "2021.parquet",
            columns=["timestamp_ms", "open", "high", "low", "close"],
        ).to_pandas()
    ]
    oos_years_present = sorted(int(f["year"]) for f in oos_pq_manifest["raw_m1"]["files"])
    for yr in oos_years_present:
        m1_parts.append(
            pq.read_table(
                oos_parquet_root / "raw_m1" / AUTHORIZED_SYMBOL / f"{yr}.parquet",
                columns=["timestamp_ms", "open", "high", "low", "close"],
            ).to_pandas()
        )
    m1_all_df = pd.concat(m1_parts, ignore_index=True)
    del m1_parts
    gc.collect()

    # Load ticks year-by-year (OOS years only; check 2021 warmup ticks not needed unless 2022-01-01 boundary)
    # To keep peak RSS low, pre-slice only ticks in London session pre-signal windows [08:29..11:30 London] or load per-year cleanly
    # Actually 1 year of AUDJPY ticks (~55M rows x 24B = ~1.3 GiB) is tiny, and loading 5 years sequentially per year keeps RSS < 3 GiB!
    # Wait: let's stream year-by-year by extracting pre-signal ticks for each year's dates cleanly!
    # Even simpler & 100% identical to build_audjpy_stage1_ledger: load one year's ticks at a time into ticks_by_year
    # by running build_audjpy_stage1_ledger per OOS year with the full continuous M1 warmup history!
    # Check: Does running year-by-year with full M1 (2021..2026) produce 100% identical H1/H4 and continuity as single call?
    # YES! Because M1 (2021..2026) is ~1.8M rows (~90 MB total!), H1/H4 are computed over the full M1,
    # and ticks are ONLY accessed for yr_utc == dt_entry_utc.year!
    yearly_ledgers: List[pd.DataFrame] = []
    agg_excl = {
        "insufficient_asia_m1_bars_lt_300": 0,
        "zero_asia_range": 0,
        "no_breakout_in_7bar_window": 0,
        "insufficient_atr14_h1": 0,
        "insufficient_h1_atr_history_warmup": 0,
        "insufficient_h4_bars_warmup": 0,
        "missing_ticks_or_spread": 0,
    }
    total_weekdays_all = 0
    for yr in oos_years_present:
        guard.check(stage=f"profile_oos_year_{yr}")
        yr_start_ms = int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
        yr_end_ms = int(round(datetime(yr + 1, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
        tk_p = oos_parquet_root / "ticks" / AUTHORIZED_SYMBOL / f"{yr}.parquet"
        tk_tbl = pq.read_table(tk_p, columns=["timestamp_ms", "bid", "ask"])
        tk_dict = {
            yr: (
                tk_tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False),
                tk_tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False),
                tk_tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False),
            )
        }
        yr_df, yr_prof = build_audjpy_stage1_ledger(
            m1_all_df,
            tk_dict,
            symbol=AUTHORIZED_SYMBOL,
            pip_size=AUDJPY_PIP_SIZE,
            eval_start_ts_ms=yr_start_ms,
            eval_end_ts_ms=yr_end_ms,
            week_id=WEEK_ID,
            strategy_track=STRATEGY_TRACK,
            eval_years=(yr,),
        )
        yearly_ledgers.append(yr_df)
        total_weekdays_all += int(yr_prof["population_flow"]["total_weekday_sessions"])
        for ek in agg_excl:
            agg_excl[ek] += int(yr_prof["population_flow"]["excluded_breakdown"][ek])
        del tk_tbl, tk_dict
        gc.collect()

    oos_ledger_df = (
        pd.concat(yearly_ledgers, ignore_index=True)
        .sort_values("entry_ts_ms", kind="mergesort")
        .reset_index(drop=True)
    )
    assert_label_free_columns(oos_ledger_df.columns, context="oos_ledger_final")
    if len(oos_ledger_df) > 0:
        if int(oos_ledger_df["entry_ts_ms"].min()) < OOS_START_MS:
            raise RuntimeError("2021 warmup trade leaked into combined OOS ledger!")
        if int((oos_ledger_df["year_utc"] <= 2021).sum()) != 0:
            raise RuntimeError("year_utc <= 2021 found in combined OOS ledger!")

    # Compute full OOS summary stats (matching build_audjpy_stage1_ledger schema)
    n_accepted = int(len(oos_ledger_df))
    n_excluded_total = int(sum(agg_excl.values()))
    if n_accepted + n_excluded_total != total_weekdays_all:
        raise AssertionError(f"OOS conservation failed: {n_accepted} + {n_excluded_total} != {total_weekdays_all}")

    ts_all = m1_all_df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    ts_oos_only = ts_all[ts_all >= OOS_START_MS]
    dt_london_oos = pd.to_datetime(ts_oos_only, unit="ms", utc=True).tz_convert(TZ_LONDON)
    dow_oos = dt_london_oos.day_of_week.to_numpy(dtype=np.int32)
    oos_dates = sorted(d for d in pd.Series(dt_london_oos[dow_oos < 5].date).unique().tolist() if d >= date(2022, 1, 1))
    span_days = max(1, (oos_dates[-1] - oos_dates[0]).days + 1)
    span_years = span_days / 365.25

    core_df = oos_ledger_df[oos_ledger_df["fxreg_base_core"]]
    primary_df = oos_ledger_df[oos_ledger_df["fxreg_primary_pass"]]
    sens10_df = oos_ledger_df[oos_ledger_df["fxreg_sens10_pass"]]
    gate_b_df = oos_ledger_df[oos_ledger_df["fxreg_gate_b_core"]]
    n_core = int(len(core_df))
    n_excess = n_accepted - n_core

    quantiles = {
        feat: _quantiles_for(oos_ledger_df[feat].to_numpy(dtype=np.float64))
        for feat in PROFILE_QUANTILE_FEATURES
    }

    def _grid9_summary_local(df_sub: pd.DataFrame) -> Dict[str, Any]:
        counts_map = {cid: int((df_sub["grid_9cell_id"] == cid).sum()) for cid in GRID_9CELL_LABELS}
        vals = np.array(list(counts_map.values()), dtype=np.int64)
        return {
            "total_rows": int(len(df_sub)),
            "min_cell_n": int(np.min(vals)),
            "median_cell_n": round(float(np.median(vals)), 2),
            "max_cell_n": int(np.max(vals)),
            "cells_n_eq_0": int(np.sum(vals == 0)),
            "cells_n_lt_30": int(np.sum(vals < 30)),
            "cells_n_ge_100": int(np.sum(vals >= 100)),
            "cell_counts": counts_map,
        }

    gate_power_diag: Dict[str, Any] = {}
    for flag_col, label in COHORT_FLAG_DEFS:
        sub_n = int(oos_ledger_df[flag_col].sum())
        pass_rate = round((sub_n / n_core) * 100.0, 4) if n_core > 0 else 0.0
        avg_per_yr = round(sub_n / span_years, 2)
        theo_se = round(THEORETICAL_SE_SIGMA_R / math.sqrt(sub_n), 6) if sub_n > 0 else None
        gate_power_diag[flag_col] = {
            "label": label,
            "n": sub_n,
            "pass_rate_vs_base_core_pct": pass_rate,
            "avg_trades_per_year": avg_per_yr,
            "theoretical_se_125": theo_se,
        }

    primary_2x2 = {cid: int((primary_df["grid_9cell_id"] == cid).sum()) for cid in PRIMARY_2X2_CELLS}
    assert sum(primary_2x2.values()) == len(primary_df)

    oos_profile: Dict[str, Any] = {
        "symbol": AUTHORIZED_SYMBOL,
        "pip_size": AUDJPY_PIP_SIZE,
        "eval_start_ts_ms": OOS_START_MS,
        "eval_end_ts_ms": None,
        "first_london_date": oos_dates[0].isoformat(),
        "last_london_date": oos_dates[-1].isoformat(),
        "span_years_exact": round(float(span_years), 4),
        "min_entry_ts_ms": int(oos_ledger_df["entry_ts_ms"].min()),
        "max_entry_ts_ms": int(oos_ledger_df["entry_ts_ms"].max()),
        "warmup_2021_rows_in_ledger": int((oos_ledger_df["year_utc"] <= 2021).sum()),
        "population_flow": {
            "total_m1_bars_with_warmup": int(ts_all.size),
            "target_m1_bars": int(ts_oos_only.size),
            "total_weekday_sessions": int(total_weekdays_all),
            "excluded_total": n_excluded_total,
            "excluded_breakdown": agg_excl,
            "final_accepted": n_accepted,
            "conservation_verified": True,
        },
        "continuity_summary": {
            "entry_m1_exists_true": int(oos_ledger_df["entry_m1_exists"].sum()),
            "entry_m1_exists_rate_pct": round(float(oos_ledger_df["entry_m1_exists"].mean()) * 100.0, 4),
            "forced_close_m1_window_exists_true": int(oos_ledger_df["forced_close_m1_window_exists"].sum()),
            "forced_close_m1_window_exists_rate_pct": round(
                float(oos_ledger_df["forced_close_m1_window_exists"].mean()) * 100.0, 4
            ),
            "both_entry_and_fc_exists": int(
                (oos_ledger_df["entry_m1_exists"] & oos_ledger_df["forced_close_m1_window_exists"]).sum()
            ),
            "holding_m1_coverage_ratio_p50": quantiles["holding_m1_coverage_ratio"]["p50"],
        },
        "gate_density_and_power": gate_power_diag,
        "calendar_breakdowns": {
            "ALL_ACCEPTED": _calendar_breakdown_years(oos_ledger_df, oos_years_present),
            "BASE_CORE": _calendar_breakdown_years(core_df, oos_years_present),
            "PRIMARY_PASS": _calendar_breakdown_years(primary_df, oos_years_present),
            "SENS10_PASS": _calendar_breakdown_years(sens10_df, oos_years_present),
        },
        "sl_and_spread_tax_summary": {
            "core_sl_le_45p_count": n_core,
            "core_sl_le_45p_rate_pct": round((n_core / n_accepted) * 100.0, 4),
            "excess_sl_gt_45p_count": n_excess,
            "excess_sl_gt_45p_rate_pct": round((n_excess / n_accepted) * 100.0, 4),
            "ALL_ACCEPTED": _sl_binding_and_tax_summary(oos_ledger_df),
            "BASE_CORE": _sl_binding_and_tax_summary(core_df),
            "GATE_B_CORE": _sl_binding_and_tax_summary(gate_b_df),
            "PRIMARY_PASS": _sl_binding_and_tax_summary(primary_df),
            "SENS10_PASS": _sl_binding_and_tax_summary(sens10_df),
        },
        "direction_and_offset_summary": {
            "break_up_count": int((oos_ledger_df["break_dir"] == 1).sum()),
            "break_down_count": int((oos_ledger_df["break_dir"] == -1).sum()),
            "primary_break_up_count": int((primary_df["break_dir"] == 1).sum()),
            "primary_break_down_count": int((primary_df["break_dir"] == -1).sum()),
            "london_dst_true_count": int(oos_ledger_df["is_london_dst"].sum()),
            "primary_london_dst_true_count": int(primary_df["is_london_dst"].sum()),
            "dst_mismatch_week_count": int(oos_ledger_df["is_dst_mismatch_week"].sum()),
            "offset_window_counts_all": {
                b: int((oos_ledger_df["offset_window_bin"] == b).sum())
                for b in ("EARLY_30M", "MID_60_90M", "LATE_120_210M")
            },
            "offset_window_counts_primary": {
                b: int((primary_df["offset_window_bin"] == b).sum())
                for b in ("EARLY_30M", "MID_60_90M", "LATE_120_210M")
            },
        },
        "grid_9cell_all": _grid9_summary_local(oos_ledger_df),
        "grid_9cell_core_sl_le_45p": _grid9_summary_local(core_df),
        "primary_2x2_internal_counts": primary_2x2,
        "feature_quantiles": quantiles,
    }

    # 5. Write local SSD-only OOS ledger (Parquet + CSV)
    ledger_pq_path = local_ledger_dir / "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.parquet"
    ledger_csv_path = local_ledger_dir / "oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.csv"
    oos_ledger_df.to_parquet(ledger_pq_path, index=False, compression="zstd")
    oos_ledger_df.to_csv(ledger_csv_path, index=False, lineterminator="\n")
    ledger_pq_sha = compute_sha256(ledger_pq_path)
    ledger_csv_sha = compute_sha256(ledger_csv_path)

    # 6. Step C-2: IS vs OOS Pure Label-Free Covariate Shift Diagnostic
    w04_is_full = pq.read_table(w04_is_ledger_parquet).to_pandas()
    w04_is_audjpy = w04_is_full[w04_is_full["symbol"] == AUTHORIZED_SYMBOL].reset_index(drop=True)
    cov_shift = compute_is_vs_oos_covariate_shift(
        is_audjpy_df=w04_is_audjpy,
        oos_audjpy_df=oos_ledger_df,
        is_span_years=7.0,
        oos_span_years=span_years,
    )

    guard.check(stage="pipeline_end")
    rg_summary = guard.telemetry()
    rg_summary["max_workers"] = int(max_workers)
    rg_summary["total_elapsed_sec"] = round(time.perf_counter() - t_total, 3)

    manifest: Dict[str, Any] = {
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
        "symbol": AUTHORIZED_SYMBOL,
        "m": 1,
        "oos_outcomes_locked": True,
        "stage1_label_free_strict": True,
        "forbidden_columns_present": [],
        "gate1_inputs": gate1_res,
        "oos_parquet_cache_summary": oos_pq_manifest,
        "w04_2021_is_parity": parity_res,
        "local_ssd_oos_ledgers_never_git_or_drive": {
            "parquet_path": str(ledger_pq_path),
            "parquet_size_bytes": int(ledger_pq_path.stat().st_size),
            "parquet_sha256": ledger_pq_sha,
            "csv_path": str(ledger_csv_path),
            "csv_size_bytes": int(ledger_csv_path.stat().st_size),
            "csv_sha256": ledger_csv_sha,
            "rows": n_accepted,
        },
        "oos_profile": oos_profile,
        "is_vs_oos_covariate_shift": cov_shift,
        "resource_guard": rg_summary,
    }

    manifest_path = repo_out_dir / "stage1_oos_to_stage2_handover_manifest_gsr_fxreg_001_audjpy.json"
    manifest_sha = write_strict_json(manifest_path, manifest, indent=2)

    report_md = render_stage1_oos_report(manifest=manifest)
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in Stage 1 OOS report")
    report_path = repo_out_dir / "GSR-2027W05_Stage1_OOS_AUDJPY_Profile_Report.md"
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    # Byte-identical sync to Drive Stage 1 folder
    drive_synced: List[Dict[str, Any]] = []
    if drive_stage1_dir is not None:
        drive_stage1_dir.mkdir(parents=True, exist_ok=True)
        for src_p, exp_sha in ((manifest_path, manifest_sha), (report_path, report_sha)):
            dst_p = drive_stage1_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            dst_sha = compute_sha256(dst_p)
            if dst_sha != exp_sha:
                raise RuntimeError(f"Drive sync SHA mismatch: {dst_p}")
            drive_synced.append(
                {
                    "name": src_p.name,
                    "repo_path": str(src_p),
                    "drive_path": str(dst_p),
                    "size_bytes": int(src_p.stat().st_size),
                    "sha256": dst_sha,
                    "byte_identical": True,
                }
            )

    print(
        f"[W05 STAGE 1 COMPLETE] AUDJPY OOS ALL={n_accepted} CORE={n_core} PRIMARY={len(primary_df)} "
        f"SENS10={len(sens10_df)} | W04_2021_PARITY={parity_res['passed']} (max_diff={parity_res['max_abs_float_diff']:.2e}) | "
        f"elapsed={rg_summary['total_elapsed_sec']}s | peak_rss={rg_summary['peak_process_tree_rss_gib']:.4f}GiB"
    )
    print(f"  [MANIFEST] {manifest_path} | {manifest_path.stat().st_size} B | {manifest_sha}")
    print(f"  [REPORT]   {report_path} | {report_path.stat().st_size} B | {report_sha}")
    return {
        "manifest_path": str(manifest_path),
        "manifest_sha256": manifest_sha,
        "report_path": str(report_path),
        "report_sha256": report_sha,
        "drive_synced": drive_synced,
        "manifest": manifest,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="GSR-2027W05 Stage 1 Pure Label-Free AUDJPY One-Shot OOS Profiler"
    )
    parser.add_argument("--no-drive-sync", action="store_true", help="Skip copying outputs to Google Drive S1")
    parser.add_argument(
        "--reuse-verified-oos-parquet",
        action="store_true",
        help="Verify SHA-256 of existing OOS Parquet manifest and reuse instead of re-streaming raw CSVs",
    )
    args = parser.parse_args(argv)
    run_w05_stage1_pipeline(
        drive_stage1_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE1_DIR,
        reuse_verified_oos_parquet=bool(args.reuse_verified_oos_parquet),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
