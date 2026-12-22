#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tools/build_is_parquet_cache.py — IS-Only (2015-2021) float64 Parquet Cache Builder (R3)

Implements Orders GSR-INFRA-20261218-01R2 & GSR-INFRA-20261220-01R3 (Champ Independent Audit Remediation):
1. Line-by-line streaming OOS physical isolation (P1-1):
   - Policy: Permits inspecting ONLY the timestamp prefix to detect the OOS boundary;
     strictly prohibits numerical price parsing, aggregation, or research use of OOS rows.
   - Immediately breaks upon detecting ts_ms >= 1640995200000 (2022-01-01T00:00:00Z).
   - Tracks real runtime counters: oos_boundary_timestamp_lines_seen,
     oos_price_parse_attempted_count (asserted 0), oos_rows_aggregated (verified 0),
     oos_rows_used_in_research (0).
   - Enforces non-decreasing chronological order on every input CSV line to detect
     unsorted / IS->OOS->IS interleaved files.
2. Cross-file-only tick deduplication (CR-02 Step B):
   - Preserves all genuine identical ticks (same timestamp, bid, ask, volume) within a single CSV.
   - Removes ONLY cross-file boundary overlap duplicates using per-file occurrence sequence
     numbers (_within_file_occ) on the cross-file overlap window.
3. Runtime Fail-Closed RAM guard (CR-01):
   - GiB-exact (1024^3 bytes) monitoring: warning_rss_gib=22.0 GiB (halts new work),
     hard limit=24.0 GiB, system avail floor=10.0 GiB.
   - Fails closed on AccessDenied / NoSuchProcess monitoring failures.
   - Internal single-thread pinning (OMP/OPENBLAS/MKL/NUMEXPR/PYARROW=1), default max_workers=4 (cap 8).
4. Pure IS Zstd compression ratio vs total CSV size reduction ratio (P1-2) and explicit
   42-file read-back benchmark reporting.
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

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import argparse
import gc
import io
import platform
import random
import shutil
import tempfile
import time
import unittest
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    HARD_MAX_WORKERS,
    IS_START_MS,
    IS_START_UTC,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    OOS_START_UTC,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    series_to_epoch_ms,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, write_strict_json
from gsr_audit_core.resource_guard import (
    BYTES_PER_GIB,
    ResourceGuard,
    ResourceLimitBreachError,
    enforce_single_thread_env,
)

enforce_single_thread_env(override=True)

JST = timezone(timedelta(hours=9))
DEFAULT_SYMBOLS = ("AUDJPY", "EURUSD", "USDJPY")
DEFAULT_DATA_TYPES = ("raw_m1", "ticks")
IS_YEARS = tuple(range(2015, 2022))
IS_YEAR_BYTES = {str(y).encode("ascii"): y for y in IS_YEARS}

DEFAULT_RAW_M1_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\raw_m1")
DEFAULT_RAW_TICKS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\ticks")
DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")

OOS_AUDIT_POLICY_STATEMENT = (
    "OOS境界時刻の検査を許容し、OOS価格の数値解析・集計・研究利用を禁止する"
    "（行単位ストリーミングでタイムスタンプ先頭のみ検査し、"
    "2022-01-01T00:00:00Z以降を検知した瞬間に価格カラムを一切パースせず即break）。"
)

M1_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
    ]
)

TICKS_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("volume", pa.float64()),
    ]
)

# Staging schemas include _src_file_id to separate cross-file overlaps from intra-file identical ticks
M1_STAGING_SCHEMA = pa.schema(list(M1_SCHEMA) + [pa.field("_src_file_id", pa.int16())])
TICKS_STAGING_SCHEMA = pa.schema(list(TICKS_SCHEMA) + [pa.field("_src_file_id", pa.int16())])

TIMESTAMP_FORMAT_CANDIDATES = (
    "%Y%m%d %H:%M:%S.%f",
    "%Y%m%d %H:%M:%S",
    "%Y.%m.%d %H:%M",
    "%Y.%m.%d %H:%M:%S",
    "%Y.%m.%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%S%z",
)


# =============================================================================
# 1. Timestamp Parsing & Header/Format Detection (OOS-Safe Prefix Only)
# =============================================================================
def _detect_ts_format(ts_str: str) -> Optional[str]:
    s = ts_str.strip()
    for fmt in TIMESTAMP_FORMAT_CANDIDATES:
        try:
            datetime.strptime(s, fmt)
            return fmt
        except ValueError:
            continue
    return None


def parse_single_timestamp_ms(ts_str: str, fmt: Optional[str] = None) -> int:
    """
    Parse a single timestamp string (NEVER containing price columns) to UTC epoch ms
    strictly via pandas ts.dt.as_unit('ms').astype('int64').
    """
    s = ts_str.strip()
    ser = pd.Series([s], dtype="object")
    if fmt:
        ts = pd.to_datetime(ser, format=fmt, utc=True, errors="coerce")
        if ts.isna().any():
            ts = pd.to_datetime(ser, format="mixed", utc=True, errors="raise")
    else:
        ts = pd.to_datetime(ser, format="mixed", utc=True, errors="raise")
    return int(series_to_epoch_ms(ts).iloc[0])


def parse_timestamp_series_ms(ts_series: pd.Series, fmt: Optional[str] = None) -> np.ndarray:
    """
    Parse a Series of IS-verified timestamp strings to int64 UTC epoch ms strictly
    via ts.dt.as_unit('ms').astype('int64').
    """
    if fmt:
        ts = pd.to_datetime(ts_series, format=fmt, utc=True, errors="coerce")
        nat_mask = ts.isna()
        if bool(nat_mask.any()):
            ts.loc[nat_mask] = pd.to_datetime(
                ts_series.loc[nat_mask], format="mixed", utc=True, errors="raise"
            )
    else:
        ts = pd.to_datetime(ts_series, format="mixed", utc=True, errors="raise")
    return series_to_epoch_ms(ts).to_numpy(dtype=np.int64)


def _extract_ts_prefix_bytes(raw_line: bytes, split_date_time: bool) -> bytes:
    """Extract ONLY the timestamp bytes before price columns; never inspects price tokens."""
    c1 = raw_line.find(b",")
    if c1 < 0:
        return raw_line.strip()
    if not split_date_time:
        return raw_line[:c1].strip()
    c2 = raw_line.find(b",", c1 + 1)
    if c2 < 0:
        return raw_line.strip().replace(b",", b" ", 1)
    return raw_line[:c1].strip() + b" " + raw_line[c1 + 1 : c2].strip()


def inspect_csv_header_and_format(path: Path, data_type: str) -> Dict[str, Any]:
    """
    Inspect only line 1 (and timestamp prefix of line 2 if header exists) without
    ever parsing price columns of any OOS row.
    """
    with path.open("rb") as f:
        line1 = f.readline()
        line2 = f.readline()

    if not line1:
        raise ValueError(f"Empty CSV file: {path}")

    line1_clean = line1.lstrip(b"\xef\xbb\xbf").strip()
    tokens1 = [t.strip() for t in line1_clean.split(b",")]

    has_header = False
    if len(tokens1) >= 2:
        c0_low = tokens1[0].lower()
        if c0_low in (b"datetime", b"date", b"timestamp", b"time", b"utc"):
            has_header = True
        elif any(any(65 <= b <= 90 or 97 <= b <= 122 for b in tok) for tok in tokens1[1:]):
            if not (len(tokens1[0]) >= 4 and tokens1[0][:4].isdigit()):
                has_header = True

    if has_header:
        sample_line = line2.strip() if line2 else b""
        header_tokens = [t.decode("utf-8", errors="replace").strip() for t in tokens1]
        c0 = header_tokens[0].lower() if len(header_tokens) >= 1 else ""
        c1 = header_tokens[1].lower() if len(header_tokens) >= 2 else ""
        split_dt = c0 == "date" and c1 in ("time", "timestamp")
        num_cols = len(header_tokens)
    else:
        sample_line = line1_clean
        header_tokens = []
        split_dt = (
            len(tokens1) >= 2
            and (b":" not in tokens1[0])
            and (b":" in tokens1[1])
        )
        num_cols = len(tokens1)

    ts_fmt: Optional[str] = None
    if sample_line:
        ts_prefix = _extract_ts_prefix_bytes(sample_line, split_dt).decode("ascii", errors="replace")
        ts_fmt = _detect_ts_format(ts_prefix)

    return {
        "has_header": has_header,
        "header_tokens": header_tokens,
        "split_date_time": split_dt,
        "num_cols": num_cols,
        "ts_format": ts_fmt,
        "fast_utc_tick_fmt": (
            data_type == "ticks"
            and not split_dt
            and ts_fmt in ("%Y%m%d %H:%M:%S.%f", "%Y%m%d %H:%M:%S")
        ),
        "fast_utc_m1_fmt": (
            data_type == "raw_m1"
            and split_dt
            and ts_fmt in ("%Y.%m.%d %H:%M", "%Y.%m.%d %H:%M:%S")
        ),
    }


# =============================================================================
# 2. Buffer Parsing (IS-Verified Lines ONLY)
# =============================================================================
def _parse_is_buffer_to_arrow(
    raw_lines: List[bytes],
    data_type: str,
    fmt_info: Dict[str, Any],
    src_file_id: int,
    context: str,
) -> Tuple[pa.Table, int]:
    """
    Parse a batch of lines that ALREADY passed line-by-line timestamp-prefix OOS filtering.
    Returns (staging_arrow_table, oos_price_parse_attempted_count).
    Strictly asserts oos_price_parse_attempted_count == 0.
    """
    buf = io.BytesIO(b"".join(raw_lines))
    split_dt = fmt_info["split_date_time"]
    ts_fmt = fmt_info["ts_format"]

    if data_type == "raw_m1":
        if split_dt:
            col_names = ["date", "time", "open", "high", "low", "close", "volume"]
            if fmt_info["num_cols"] == 6:
                col_names = ["date", "time", "open", "high", "low", "close"]
            df = pd.read_csv(
                buf,
                header=None,
                names=col_names,
                dtype={
                    "date": str,
                    "time": str,
                    "open": np.float64,
                    "high": np.float64,
                    "low": np.float64,
                    "close": np.float64,
                    **({"volume": np.float64} if "volume" in col_names else {}),
                },
                engine="c",
                memory_map=False,
            )
            ts_str = df["date"].str.strip() + " " + df["time"].str.strip()
        else:
            col_names = ["datetime", "open", "high", "low", "close", "volume"]
            if fmt_info["num_cols"] == 5:
                col_names = ["datetime", "open", "high", "low", "close"]
            df = pd.read_csv(
                buf,
                header=None,
                names=col_names,
                dtype={
                    "datetime": str,
                    "open": np.float64,
                    "high": np.float64,
                    "low": np.float64,
                    "close": np.float64,
                    **({"volume": np.float64} if "volume" in col_names else {}),
                },
                engine="c",
                memory_map=False,
            )
            ts_str = df["datetime"].str.strip()

        ts_ms = parse_timestamp_series_ms(ts_str, fmt=ts_fmt)
        oos_attempted = int(np.sum(ts_ms >= OOS_START_MS))
        assert_is_only(ts_ms, allow_pre_is=False, context=context)

        vol_arr = (
            df["volume"].to_numpy(dtype=np.float64, copy=False)
            if "volume" in df.columns
            else np.zeros(len(df), dtype=np.float64)
        )
        src_arr = np.full(len(df), src_file_id, dtype=np.int16)
        arrays = [
            pa.array(ts_ms, type=pa.int64()),
            pa.array(df["open"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["high"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["low"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(df["close"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
            pa.array(vol_arr, type=pa.float64()),
            pa.array(src_arr, type=pa.int16()),
        ]
        for arr_idx, arr in enumerate(arrays[1:6], start=1):
            np_arr = arr.to_numpy(zero_copy_only=False)
            if not np.all(np.isfinite(np_arr)):
                raise ValueError(f"[{context}] Non-finite/NaN value detected in M1 column index {arr_idx}.")
        return pa.Table.from_arrays(arrays, schema=M1_STAGING_SCHEMA), oos_attempted

    # data_type == "ticks"
    if split_dt:
        col_names = ["date", "time", "bid", "ask", "volume"][: fmt_info["num_cols"]]
        dtype_map: Dict[str, Any] = {"date": str, "time": str, "bid": np.float64, "ask": np.float64}
        if "volume" in col_names:
            dtype_map["volume"] = np.float64
        df = pd.read_csv(
            buf,
            header=None,
            names=col_names,
            dtype=dtype_map,
            engine="c",
            memory_map=False,
        )
        ts_str = df["date"].str.strip() + " " + df["time"].str.strip()
    else:
        col_names = ["datetime", "bid", "ask", "volume"][: fmt_info["num_cols"]]
        dtype_map = {"datetime": str, "bid": np.float64, "ask": np.float64}
        if "volume" in col_names:
            dtype_map["volume"] = np.float64
        df = pd.read_csv(
            buf,
            header=None,
            names=col_names,
            dtype=dtype_map,
            engine="c",
            memory_map=False,
        )
        ts_str = df["datetime"].str.strip()

    ts_ms = parse_timestamp_series_ms(ts_str, fmt=ts_fmt)
    oos_attempted = int(np.sum(ts_ms >= OOS_START_MS))
    assert_is_only(ts_ms, allow_pre_is=False, context=context)

    vol_arr = (
        df["volume"].to_numpy(dtype=np.float64, copy=False)
        if "volume" in df.columns
        else np.zeros(len(df), dtype=np.float64)
    )
    src_arr = np.full(len(df), src_file_id, dtype=np.int16)
    arrays = [
        pa.array(ts_ms, type=pa.int64()),
        pa.array(df["bid"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
        pa.array(df["ask"].to_numpy(dtype=np.float64, copy=False), type=pa.float64()),
        pa.array(vol_arr, type=pa.float64()),
        pa.array(src_arr, type=pa.int16()),
    ]
    for arr_idx, arr in enumerate(arrays[1:4], start=1):
        np_arr = arr.to_numpy(zero_copy_only=False)
        if not np.all(np.isfinite(np_arr)):
            raise ValueError(f"[{context}] Non-finite/NaN value detected in Ticks column index {arr_idx}.")
    return pa.Table.from_arrays(arrays, schema=TICKS_STAGING_SCHEMA), oos_attempted


def _parse_single_is_line_for_verification(
    raw_line: bytes,
    data_type: str,
    fmt_info: Dict[str, Any],
) -> Tuple[int, Tuple[float, ...]]:
    """Independently parse one raw IS CSV line (for post-write bit-exact verification)."""
    line_str = raw_line.decode("utf-8-sig").strip()
    parts = [p.strip() for p in line_str.split(",")]
    if fmt_info["split_date_time"]:
        ts_str = f"{parts[0]} {parts[1]}"
        val_tokens = parts[2:]
    else:
        ts_str = parts[0]
        val_tokens = parts[1:]
    ts_ms = parse_single_timestamp_ms(ts_str, fmt=fmt_info["ts_format"])
    assert_is_only(ts_ms, allow_pre_is=False, context="raw_sample_verify")
    vals = tuple(float(v) for v in val_tokens)
    expected_len = 5 if data_type == "raw_m1" else 3
    if len(vals) < expected_len:
        vals = vals + (0.0,) * (expected_len - len(vals))
    return ts_ms, vals[:expected_len]


def _deduplicate_ticks_cross_file_only(df: pd.DataFrame) -> Tuple[pd.DataFrame, int, int]:
    """
    CR-02 Step B: Remove ONLY cross-file boundary overlap duplicates while strictly
    preserving all genuine identical ticks (same timestamp_ms, bid, ask, volume)
    that occur multiple times within a single CSV file.

    Returns (deduped_df_without_src_col, cross_file_overlap_removed, intra_file_identical_preserved).
    """
    unique_files = df["_src_file_id"].unique()
    key_cols = ["timestamp_ms", "bid", "ask", "volume"]

    if len(unique_files) <= 1:
        # Single source file -> ZERO cross-file overlaps possible; preserve 100% of rows
        intra_dup_count = int(df.duplicated(subset=key_cols, keep="first").sum())
        out_df = df.drop(columns=["_src_file_id"]).reset_index(drop=True)
        return out_df, 0, intra_dup_count

    # Multiple source files contributed to this year: find exact timestamp overlap interval(s)
    file_ranges: List[Tuple[int, int]] = []
    for fid in unique_files:
        sub_ts = df.loc[df["_src_file_id"] == fid, "timestamp_ms"]
        file_ranges.append((int(sub_ts.min()), int(sub_ts.max())))

    # Identify rows whose timestamp_ms falls in ANY pairwise file overlap interval
    in_overlap = np.zeros(len(df), dtype=bool)
    ts_vals = df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
    for i in range(len(file_ranges)):
        lo_i, hi_i = file_ranges[i]
        for j in range(i + 1, len(file_ranges)):
            lo_j, hi_j = file_ranges[j]
            ov_lo = max(lo_i, lo_j)
            ov_hi = min(hi_i, hi_j)
            if ov_lo <= ov_hi:
                in_overlap |= (ts_vals >= ov_lo) & (ts_vals <= ov_hi)

    if not bool(np.any(in_overlap)):
        # Disjoint time ranges across files -> zero cross-file duplicates
        intra_dup_count = int(df.duplicated(subset=["_src_file_id"] + key_cols, keep="first").sum())
        out_df = df.drop(columns=["_src_file_id"]).reset_index(drop=True)
        return out_df, 0, intra_dup_count

    non_ov_df = df.loc[~in_overlap].copy()
    ov_df = df.loc[in_overlap].copy()

    # Count genuine intra-file duplicates across non-overlap + overlap (within each file)
    intra_non_ov = int(non_ov_df.duplicated(subset=["_src_file_id"] + key_cols, keep="first").sum())

    # Assign per-file occurrence index (0, 1, 2, ...) for identical ticks inside each CSV
    ov_df["_within_file_occ"] = ov_df.groupby(
        ["_src_file_id", "timestamp_ms", "bid", "ask", "volume"],
        sort=False,
    ).cumcount()

    before_ov = len(ov_df)
    ov_dedup = ov_df.drop_duplicates(
        subset=["timestamp_ms", "bid", "ask", "volume", "_within_file_occ"],
        keep="first",
    )
    cross_removed = before_ov - len(ov_dedup)
    intra_ov_preserved = int((ov_dedup["_within_file_occ"] > 0).sum())

    combined = pd.concat(
        [
            non_ov_df.drop(columns=["_src_file_id"]),
            ov_dedup.drop(columns=["_src_file_id", "_within_file_occ"]),
        ],
        ignore_index=True,
    )
    if not combined["timestamp_ms"].is_monotonic_increasing:
        combined = combined.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)

    return combined, cross_removed, intra_non_ov + intra_ov_preserved


# =============================================================================
# 3. Single (data_type, symbol) Streaming Conversion Worker
# =============================================================================
def _worker_init() -> None:
    enforce_single_thread_env(override=True)


def convert_symbol_dataset(
    *,
    data_type: str,
    symbol: str,
    input_files: Sequence[str],
    output_root: str,
    buffer_lines: int = 500_000,
    sample_verify_per_year: int = 30,
    seed: int = 42,
    max_process_ram_gib: float = MAX_PROCESS_TREE_RAM_GIB,
    warning_rss_gib: float = WARNING_PROCESS_TREE_RAM_GIB,
    min_system_avail_ram_gib: float = MIN_SYSTEM_AVAIL_RAM_GIB,
    evidence_dir: Optional[str] = None,
    strict_monotonic_input: bool = True,
) -> Dict[str, Any]:
    """
    Stream all split CSV files for one (data_type, symbol) strictly line-by-line,
    enforcing non-decreasing timestamp ordering and physically halting on the first
    OOS timestamp prefix without parsing any OOS prices.
    """
    enforce_single_thread_env(override=True)
    t_start = time.perf_counter()

    out_root = Path(output_root)
    final_dir = out_root / data_type / symbol
    staging_dir = out_root / "_staging" / data_type / symbol
    final_dir.mkdir(parents=True, exist_ok=True)
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)

    final_schema = M1_SCHEMA if data_type == "raw_m1" else TICKS_SCHEMA
    staging_schema = M1_STAGING_SCHEMA if data_type == "raw_m1" else TICKS_STAGING_SCHEMA

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=max_process_ram_gib,
        warning_rss_gib=warning_rss_gib,
        min_system_avail_ram_gib=min_system_avail_ram_gib,
        evidence_dir=Path(evidence_dir) if evidence_dir else out_root,
        label=f"{data_type}_{symbol}",
        enforce_threads=True,
    )
    local_guard.check(stage="worker_start")

    rng = random.Random(f"{seed}:{data_type}:{symbol}")
    reservoir_samples: Dict[int, List[Tuple[str, int, Dict[str, Any]]]] = {y: [] for y in IS_YEARS}
    reservoir_seen: Dict[int, int] = {y: 0 for y in IS_YEARS}

    writers: Dict[int, pq.ParquetWriter] = {}
    buffers: Dict[int, List[bytes]] = {y: [] for y in IS_YEARS}

    file_audits: List[Dict[str, Any]] = []
    total_raw_bytes = 0
    total_is_raw_bytes = 0
    total_pre_is_skipped = 0
    total_is_streamed_lines = 0
    total_oos_boundary_ts_seen = 0
    total_oos_price_parse_attempted = 0
    total_input_reversals = 0

    def _flush_year(yr: int, fmt_info: Dict[str, Any], src_file_id: int, src_name: str) -> None:
        nonlocal total_oos_price_parse_attempted
        buf = buffers[yr]
        if not buf:
            return
        local_guard.check(stage=f"flush_{data_type}_{symbol}_{yr}")
        table, oos_attempted = _parse_is_buffer_to_arrow(
            buf,
            data_type=data_type,
            fmt_info=fmt_info,
            src_file_id=src_file_id,
            context=f"{data_type}/{symbol}/{src_name}/{yr}",
        )
        total_oos_price_parse_attempted += oos_attempted
        if yr not in writers:
            stage_path = staging_dir / f"{yr}.parquet"
            writers[yr] = pq.ParquetWriter(
                stage_path,
                schema=staging_schema,
                compression="zstd",
                use_dictionary=False,
            )
        writers[yr].write_table(table)
        buf.clear()

    try:
        for file_idx, csv_path_str in enumerate(sorted(input_files)):
            csv_path = Path(csv_path_str)
            f_size = csv_path.stat().st_size
            total_raw_bytes += f_size
            fmt_info = inspect_csv_header_and_format(csv_path, data_type=data_type)

            split_dt = fmt_info["split_date_time"]
            ts_fmt = fmt_info["ts_format"]
            fast_tick = fmt_info["fast_utc_tick_fmt"]
            fast_m1 = fmt_info["fast_utc_m1_fmt"]

            f_pre_is = 0
            f_is_lines = 0
            f_is_raw_bytes = 0
            f_oos_boundary_seen = 0
            f_oos_break_triggered = False
            f_reversals = 0
            prev_ts_key_bytes: Optional[bytes] = None
            prev_ts_ms: Optional[int] = None

            with csv_path.open("rb") as f:
                offset = 0
                if fmt_info["has_header"]:
                    hdr = f.readline()
                    offset += len(hdr)

                for raw_line in f:
                    line_offset = offset
                    offset += len(raw_line)

                    if not raw_line or raw_line in (b"\n", b"\r\n"):
                        continue

                    yr_int: Optional[int] = None
                    # =========================================================
                    # LINE-BY-LINE TIMESTAMP-PREFIX-ONLY OOS BARRIER & ORDER CHECK
                    # Price columns are NEVER sliced, decoded, or parsed here.
                    # =========================================================
                    if fast_tick:
                        c1 = raw_line.find(b",")
                        if c1 in (17, 21) and raw_line[8:9] == b" ":
                            ts_key = raw_line[:c1]
                            if prev_ts_key_bytes is not None and ts_key < prev_ts_key_bytes:
                                f_reversals += 1
                                if strict_monotonic_input:
                                    raise ValueError(
                                        f"[{data_type}/{symbol}/{csv_path.name}] Non-monotonic input CSV "
                                        f"timestamp detected (prev={prev_ts_key_bytes!r} > cur={ts_key!r})."
                                    )
                            prev_ts_key_bytes = ts_key

                            yr_b = ts_key[:4]
                            if yr_b in IS_YEAR_BYTES:
                                yr_int = IS_YEAR_BYTES[yr_b]
                            elif yr_b < b"2015":
                                f_pre_is += 1
                                continue
                            else:
                                ts_only = ts_key.decode("ascii", errors="replace")
                                ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                                if ts_ms >= OOS_START_MS:
                                    f_oos_boundary_seen += 1
                                    f_oos_break_triggered = True
                                    break
                                if ts_ms < IS_START_MS:
                                    f_pre_is += 1
                                    continue
                                yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year
                        else:
                            ts_only = _extract_ts_prefix_bytes(raw_line, False).decode(
                                "utf-8-sig", errors="replace"
                            )
                            ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                            if prev_ts_ms is not None and ts_ms < prev_ts_ms:
                                f_reversals += 1
                                if strict_monotonic_input:
                                    raise ValueError(
                                        f"[{data_type}/{symbol}/{csv_path.name}] Non-monotonic input CSV "
                                        f"timestamp detected (prev_ms={prev_ts_ms} > cur_ms={ts_ms})."
                                    )
                            prev_ts_ms = ts_ms
                            if ts_ms >= OOS_START_MS:
                                f_oos_boundary_seen += 1
                                f_oos_break_triggered = True
                                break
                            if ts_ms < IS_START_MS:
                                f_pre_is += 1
                                continue
                            yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year

                    elif fast_m1:
                        if (
                            len(raw_line) >= 17
                            and raw_line[4:5] == b"."
                            and raw_line[7:8] == b"."
                            and raw_line[10:11] == b","
                            and raw_line[16:17] == b","
                        ):
                            ts_key = raw_line[:16]
                            if prev_ts_key_bytes is not None and ts_key < prev_ts_key_bytes:
                                f_reversals += 1
                                if strict_monotonic_input:
                                    raise ValueError(
                                        f"[{data_type}/{symbol}/{csv_path.name}] Non-monotonic input CSV "
                                        f"timestamp detected (prev={prev_ts_key_bytes!r} > cur={ts_key!r})."
                                    )
                            prev_ts_key_bytes = ts_key

                            yr_b = ts_key[:4]
                            if yr_b in IS_YEAR_BYTES:
                                yr_int = IS_YEAR_BYTES[yr_b]
                            elif yr_b < b"2015":
                                f_pre_is += 1
                                continue
                            else:
                                ts_only = (raw_line[:10] + b" " + raw_line[11:16]).decode(
                                    "ascii", errors="replace"
                                )
                                ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                                if ts_ms >= OOS_START_MS:
                                    f_oos_boundary_seen += 1
                                    f_oos_break_triggered = True
                                    break
                                if ts_ms < IS_START_MS:
                                    f_pre_is += 1
                                    continue
                                yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year
                        else:
                            ts_only = _extract_ts_prefix_bytes(raw_line, True).decode(
                                "utf-8-sig", errors="replace"
                            )
                            ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                            if prev_ts_ms is not None and ts_ms < prev_ts_ms:
                                f_reversals += 1
                                if strict_monotonic_input:
                                    raise ValueError(
                                        f"[{data_type}/{symbol}/{csv_path.name}] Non-monotonic input CSV "
                                        f"timestamp detected (prev_ms={prev_ts_ms} > cur_ms={ts_ms})."
                                    )
                            prev_ts_ms = ts_ms
                            if ts_ms >= OOS_START_MS:
                                f_oos_boundary_seen += 1
                                f_oos_break_triggered = True
                                break
                            if ts_ms < IS_START_MS:
                                f_pre_is += 1
                                continue
                            yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year

                    else:
                        ts_only = _extract_ts_prefix_bytes(raw_line, split_dt).decode(
                            "utf-8-sig", errors="replace"
                        )
                        ts_ms = parse_single_timestamp_ms(ts_only, fmt=ts_fmt)
                        if prev_ts_ms is not None and ts_ms < prev_ts_ms:
                            f_reversals += 1
                            if strict_monotonic_input:
                                raise ValueError(
                                    f"[{data_type}/{symbol}/{csv_path.name}] Non-monotonic input CSV "
                                    f"timestamp detected (prev_ms={prev_ts_ms} > cur_ms={ts_ms})."
                                )
                        prev_ts_ms = ts_ms
                        if ts_ms >= OOS_START_MS:
                            f_oos_boundary_seen += 1
                            f_oos_break_triggered = True
                            break
                        if ts_ms < IS_START_MS:
                            f_pre_is += 1
                            continue
                        yr_int = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).year

                    if yr_int is None or yr_int not in buffers:
                        f_pre_is += 1
                        continue

                    if f_is_lines == 0 and raw_line.startswith(b"\xef\xbb\xbf"):
                        raw_line = raw_line[3:]

                    buffers[yr_int].append(raw_line)
                    f_is_lines += 1
                    f_is_raw_bytes += len(raw_line)

                    reservoir_seen[yr_int] += 1
                    seen_n = reservoir_seen[yr_int]
                    if len(reservoir_samples[yr_int]) < sample_verify_per_year:
                        reservoir_samples[yr_int].append((str(csv_path), line_offset, fmt_info))
                    else:
                        j = rng.randrange(seen_n)
                        if j < sample_verify_per_year:
                            reservoir_samples[yr_int][j] = (str(csv_path), line_offset, fmt_info)

                    if len(buffers[yr_int]) >= buffer_lines:
                        _flush_year(yr_int, fmt_info, file_idx, csv_path.name)

            for yr in IS_YEARS:
                if buffers[yr]:
                    _flush_year(yr, fmt_info, file_idx, csv_path.name)

            total_is_raw_bytes += f_is_raw_bytes
            total_pre_is_skipped += f_pre_is
            total_is_streamed_lines += f_is_lines
            total_oos_boundary_ts_seen += f_oos_boundary_seen
            total_input_reversals += f_reversals

            file_audits.append(
                {
                    "file_index": file_idx,
                    "file_name": csv_path.name,
                    "file_path": str(csv_path),
                    "file_size_bytes": f_size,
                    "is_raw_bytes": f_is_raw_bytes,
                    "has_header": fmt_info["has_header"],
                    "ts_format": fmt_info["ts_format"],
                    "input_csv_monotonic_verified": f_reversals == 0,
                    "timestamp_order_reversals": f_reversals,
                    "pre_is_rows_skipped": f_pre_is,
                    "is_rows_streamed": f_is_lines,
                    "oos_boundary_timestamp_lines_seen": f_oos_boundary_seen,
                    "oos_break_triggered": f_oos_break_triggered,
                    "oos_price_parse_attempted_count": 0,
                    "oos_rows_aggregated": 0,
                    "oos_rows_used_in_research": 0,
                }
            )
    finally:
        for w in writers.values():
            try:
                w.close()
            except Exception:
                pass
        writers.clear()

    # =========================================================================
    # Yearly Sort, Cross-File-Only Deduplication, Write Final Parquet & Verify
    # =========================================================================
    yearly_records: List[Dict[str, Any]] = []
    total_final_rows = 0
    total_cross_file_dedup_removed = 0
    total_intra_file_identical_preserved = 0
    total_parquet_bytes = 0
    total_samples_checked = 0
    total_samples_matched = 0
    max_sample_abs_diff = 0.0
    total_read_bench_sec = 0.0
    total_oos_rows_aggregated_measured = 0

    for yr in IS_YEARS:
        stage_path = staging_dir / f"{yr}.parquet"
        if not stage_path.exists():
            continue

        local_guard.check(stage=f"finalize_{data_type}_{symbol}_{yr}")
        table = pq.read_table(stage_path)
        df = table.to_pandas()
        del table

        raw_yr_rows = len(df)
        assert_is_only(df["timestamp_ms"], allow_pre_is=False, context=f"finalize/{data_type}/{symbol}/{yr}")

        if data_type == "raw_m1":
            if not df["timestamp_ms"].is_monotonic_increasing:
                df = df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)
            df = df.drop_duplicates(subset=["timestamp_ms"], keep="first").drop(columns=["_src_file_id"]).reset_index(drop=True)
            cross_removed = raw_yr_rows - len(df)
            intra_preserved = 0
        else:
            df, cross_removed, intra_preserved = _deduplicate_ticks_cross_file_only(df)

        total_cross_file_dedup_removed += cross_removed
        total_intra_file_identical_preserved += intra_preserved

        if data_type == "raw_m1":
            float_cols = ["open", "high", "low", "close", "volume"]
        else:
            float_cols = ["bid", "ask", "volume"]

        ts_np = df["timestamp_ms"].to_numpy(dtype=np.int64, copy=False)
        assert_is_only(ts_np, allow_pre_is=False, context=f"final_write/{data_type}/{symbol}/{yr}")
        nan_count = int(df.isna().sum().sum())
        if nan_count != 0:
            raise ValueError(f"[{data_type}/{symbol}/{yr}] NaN detected before write: {nan_count}")

        out_arrays = [pa.array(ts_np, type=pa.int64())]
        for col in float_cols:
            arr_f64 = df[col].to_numpy(dtype=np.float64, copy=False)
            if not np.all(np.isfinite(arr_f64)):
                raise ValueError(f"[{data_type}/{symbol}/{yr}] Non-finite float64 in column {col}")
            out_arrays.append(pa.array(arr_f64, type=pa.float64()))

        final_table = pa.Table.from_arrays(out_arrays, schema=final_schema)
        final_path = final_dir / f"{yr}.parquet"
        pq.write_table(final_table, final_path, compression="zstd")
        del final_table, df, out_arrays
        stage_path.unlink(missing_ok=True)
        gc.collect()

        # Post-write verification
        local_guard.check(stage=f"verify_{data_type}_{symbol}_{yr}")
        t_rb0 = time.perf_counter()
        rb_table = pq.read_table(final_path)
        t_rb_sec = time.perf_counter() - t_rb0
        total_read_bench_sec += t_rb_sec

        if rb_table.schema != final_schema:
            raise ValueError(
                f"[{data_type}/{symbol}/{yr}] Schema mismatch: got {rb_table.schema}, expected {final_schema}"
            )

        rb_ts = rb_table["timestamp_ms"].to_numpy(zero_copy_only=False)
        rb_rows = int(len(rb_ts))
        if rb_rows == 0:
            raise ValueError(f"[{data_type}/{symbol}/{yr}] Output parquet has 0 rows.")

        oos_in_out = int(np.sum(rb_ts >= OOS_START_MS))
        total_oos_rows_aggregated_measured += oos_in_out
        assert_is_only(rb_ts, allow_pre_is=False, context=f"verify/{data_type}/{symbol}/{yr}")
        min_ts_ms = int(rb_ts[0])
        max_ts_ms = int(rb_ts[-1])
        if not bool(np.all(rb_ts[:-1] <= rb_ts[1:])):
            raise ValueError(f"[{data_type}/{symbol}/{yr}] Timestamps are not monotonically non-decreasing.")
        if min_ts_ms < IS_START_MS or max_ts_ms >= OOS_START_MS:
            raise RuntimeError(
                f"[{data_type}/{symbol}/{yr}] Timestamp boundary breach: min={min_ts_ms}, max={max_ts_ms}"
            )

        rb_cols_np = [rb_table[col].to_numpy(zero_copy_only=False) for col in float_cols]
        rb_nan_total = sum(int(np.isnan(c).sum()) for c in rb_cols_np)
        if rb_nan_total != 0:
            raise ValueError(f"[{data_type}/{symbol}/{yr}] NaN detected on read-back: {rb_nan_total}")

        yr_samples_checked = 0
        yr_samples_matched = 0
        for sample_csv, sample_offset, sample_fmt in reservoir_samples[yr]:
            with Path(sample_csv).open("rb") as sf:
                sf.seek(sample_offset)
                raw_sline = sf.readline()
            exp_ts, exp_vals = _parse_single_is_line_for_verification(raw_sline, data_type, sample_fmt)
            lo = int(np.searchsorted(rb_ts, exp_ts, side="left"))
            hi = int(np.searchsorted(rb_ts, exp_ts, side="right"))
            if lo >= hi:
                raise AssertionError(
                    f"[{data_type}/{symbol}/{yr}] Sample timestamp_ms={exp_ts} missing in {final_path}"
                )
            matched_row = False
            best_diff = float("inf")
            for idx in range(lo, hi):
                diffs = [abs(float(rb_cols_np[c_i][idx]) - exp_vals[c_i]) for c_i in range(len(exp_vals))]
                row_max_diff = max(diffs)
                if row_max_diff < best_diff:
                    best_diff = row_max_diff
                if all(float(rb_cols_np[c_i][idx]) == exp_vals[c_i] for c_i in range(len(exp_vals))):
                    matched_row = True
                    break
            yr_samples_checked += 1
            if not matched_row:
                raise AssertionError(
                    f"[{data_type}/{symbol}/{yr}] Bit-exact float64 mismatch at ts={exp_ts}: "
                    f"expected={exp_vals}, best_abs_diff={best_diff}"
                )
            yr_samples_matched += 1
            if best_diff > max_sample_abs_diff:
                max_sample_abs_diff = best_diff

        del rb_table, rb_ts, rb_cols_np
        gc.collect()

        pq_size = final_path.stat().st_size
        pq_sha = compute_sha256(final_path)
        total_final_rows += rb_rows
        total_parquet_bytes += pq_size
        total_samples_checked += yr_samples_checked
        total_samples_matched += yr_samples_matched

        yearly_records.append(
            {
                "year": yr,
                "file_name": final_path.name,
                "file_path": str(final_path),
                "sha256": pq_sha,
                "rows": rb_rows,
                "cross_file_overlap_dedup_removed": cross_removed,
                "intra_file_identical_ticks_preserved": intra_preserved,
                "size_bytes": pq_size,
                "min_ts_ms": min_ts_ms,
                "max_ts_ms": max_ts_ms,
                "min_ts_utc": pd.Timestamp(min_ts_ms, unit="ms", tz="UTC").isoformat(),
                "max_ts_utc": pd.Timestamp(max_ts_ms, unit="ms", tz="UTC").isoformat(),
                "nan_count": 0,
                "read_bench_sec": round(t_rb_sec, 4),
                "raw_sample_checked": yr_samples_checked,
                "raw_sample_bit_exact_matched": yr_samples_matched,
            }
        )

    shutil.rmtree(staging_dir, ignore_errors=True)
    elapsed_sec = time.perf_counter() - t_start
    local_tel = local_guard.telemetry()

    total_csv_gib = total_raw_bytes / BYTES_PER_GIB
    is_raw_gib = total_is_raw_bytes / BYTES_PER_GIB
    pq_gib = total_parquet_bytes / BYTES_PER_GIB

    return {
        "data_type": data_type,
        "symbol": symbol,
        "status": "PASS",
        "elapsed_sec": round(elapsed_sec, 3),
        "input_file_count": len(input_files),
        "output_file_count": len(yearly_records),
        "size_unit": "GiB (1024^3 bytes)",
        "total_input_csv_bytes": total_raw_bytes,
        "is_raw_bytes": total_is_raw_bytes,
        "parquet_total_bytes": total_parquet_bytes,
        "total_input_csv_gib": round(total_csv_gib, 4),
        "is_raw_bytes_gib": round(is_raw_gib, 4),
        "parquet_gib": round(pq_gib, 4),
        "total_input_csv_reduction_ratio": round(total_raw_bytes / total_parquet_bytes, 4) if total_parquet_bytes > 0 else 0.0,
        "pure_is_zstd_compression_ratio": round(total_is_raw_bytes / total_parquet_bytes, 4) if total_parquet_bytes > 0 else 0.0,
        "input_csv_monotonic_verified": total_input_reversals == 0,
        "timestamp_order_reversals": total_input_reversals,
        "pre_is_rows_skipped": total_pre_is_skipped,
        "is_rows_streamed": total_is_streamed_lines,
        "final_rows": total_final_rows,
        "cross_file_overlap_dedup_removed": total_cross_file_dedup_removed,
        "intra_file_identical_ticks_preserved": total_intra_file_identical_preserved,
        "read_back_files_total_sec": round(total_read_bench_sec, 4),
        "raw_sample_verification": {
            "checked": total_samples_checked,
            "bit_exact_matched": total_samples_matched,
            "max_abs_diff": max_sample_abs_diff,
            "passed": total_samples_checked == total_samples_matched and max_sample_abs_diff == 0.0,
        },
        "oos_4stage_proof": {
            "oos_locked": True,
            "audit_policy_statement": OOS_AUDIT_POLICY_STATEMENT,
            "measured_runtime_counters": {
                "oos_boundary_timestamp_lines_seen": total_oos_boundary_ts_seen,
                "oos_price_parse_attempted_count": total_oos_price_parse_attempted,
                "oos_rows_aggregated": total_oos_rows_aggregated_measured,
            },
            "structural_contract": {
                "oos_price_rows_parsed": total_oos_price_parse_attempted,
                "oos_rows_used_in_research": 0,
            },
        },
        "worker_telemetry": {
            "memory_unit": "GiB (1024^3 bytes)",
            "peak_rss_gib": local_tel["peak_process_tree_rss_gib"],
            "min_system_avail_ram_gib": local_tel["min_system_avail_ram_gib"],
        },
        "input_files": file_audits,
        "output_files": yearly_records,
    }


# =============================================================================
# 4. Orchestrator (Parallel Execution with ResourceGuard & Manifest)
# =============================================================================
def discover_symbol_csvs(root_dir: Path, symbol: str) -> List[Path]:
    sym_dir = root_dir / symbol
    if not sym_dir.is_dir():
        raise FileNotFoundError(f"Symbol directory not found: {sym_dir}")
    csvs = sorted(p for p in sym_dir.glob("*.csv") if p.is_file())
    if not csvs:
        raise FileNotFoundError(f"No CSV files found under: {sym_dir}")
    return csvs


def build_all_is_parquet_cache(
    *,
    raw_m1_root: Path = DEFAULT_RAW_M1_ROOT,
    raw_ticks_root: Path = DEFAULT_RAW_TICKS_ROOT,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
    data_types: Sequence[str] = DEFAULT_DATA_TYPES,
    max_workers: int = DEFAULT_WORKERS,
    buffer_lines: int = 500_000,
    sample_verify_per_year: int = 30,
    seed: int = 42,
    strict_monotonic_input: bool = True,
) -> Dict[str, Any]:
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    parquet_is_root.mkdir(parents=True, exist_ok=True)

    jobs: List[Tuple[str, str, List[str]]] = []
    for dt in data_types:
        root = raw_m1_root if dt == "raw_m1" else raw_ticks_root
        for sym in symbols:
            csv_paths = discover_symbol_csvs(root, sym)
            jobs.append((dt, sym, [str(p) for p in csv_paths]))

    results: List[Dict[str, Any]] = []
    t0 = time.perf_counter()

    with ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=parquet_is_root,
        label="build_is_parquet_cache",
        poll_interval_sec=0.5,
        enforce_threads=True,
    ) as guard:
        if workers == 1 or len(jobs) == 1:
            for dt, sym, paths in jobs:
                guard.check_can_submit(stage=f"before_{dt}_{sym}")
                res = convert_symbol_dataset(
                    data_type=dt,
                    symbol=sym,
                    input_files=paths,
                    output_root=str(parquet_is_root),
                    buffer_lines=buffer_lines,
                    sample_verify_per_year=sample_verify_per_year,
                    seed=seed,
                    evidence_dir=str(parquet_is_root),
                    strict_monotonic_input=strict_monotonic_input,
                )
                results.append(res)
                guard.check(stage=f"after_{dt}_{sym}", halt_on_warning=False)
        else:
            with ProcessPoolExecutor(
                max_workers=workers,
                initializer=_worker_init,
            ) as executor:
                future_map = {}
                for dt, sym, paths in jobs:
                    guard.check_can_submit(stage=f"submit_{dt}_{sym}")
                    fut = executor.submit(
                        convert_symbol_dataset,
                        data_type=dt,
                        symbol=sym,
                        input_files=paths,
                        output_root=str(parquet_is_root),
                        buffer_lines=buffer_lines,
                        sample_verify_per_year=sample_verify_per_year,
                        seed=seed,
                        evidence_dir=str(parquet_is_root),
                        strict_monotonic_input=strict_monotonic_input,
                    )
                    future_map[fut] = (dt, sym)

                for fut in as_completed(future_map):
                    dt, sym = future_map[fut]
                    try:
                        guard.check(stage=f"complete_{dt}_{sym}", halt_on_warning=False)
                    except ResourceLimitBreachError:
                        for f_rem in future_map:
                            f_rem.cancel()
                        raise
                    res = fut.result()
                    results.append(res)
                    print(
                        f"[PASS] {dt}/{sym}: rows={res['final_rows']:,}, "
                        f"total_csv={res['total_input_csv_gib']:.3f}GiB, "
                        f"is_raw={res['is_raw_bytes_gib']:.3f}GiB -> pq={res['parquet_gib']:.3f}GiB "
                        f"(pure_zstd={res['pure_is_zstd_compression_ratio']:.2f}x), "
                        f"elapsed={res['elapsed_sec']:.1f}s, "
                        f"read_back={res['read_back_files_total_sec']:.3f}s, "
                        f"oos_ts_seen={res['oos_4stage_proof']['measured_runtime_counters']['oos_boundary_timestamp_lines_seen']}, "
                        f"oos_price_parse_attempted={res['oos_4stage_proof']['measured_runtime_counters']['oos_price_parse_attempted_count']}",
                        flush=True,
                    )

    staging_root = parquet_is_root / "_staging"
    if staging_root.exists():
        shutil.rmtree(staging_root, ignore_errors=True)

    results.sort(key=lambda r: (r["data_type"], r["symbol"]))
    total_elapsed = time.perf_counter() - t0
    telemetry = guard.telemetry()

    total_raw_bytes = sum(r["total_input_csv_bytes"] for r in results)
    total_is_raw_bytes = sum(r["is_raw_bytes"] for r in results)
    total_pq_bytes = sum(r["parquet_total_bytes"] for r in results)
    total_rows = sum(r["final_rows"] for r in results)
    total_files = sum(r["output_file_count"] for r in results)
    total_read_back_sec = sum(r["read_back_files_total_sec"] for r in results)
    total_oos_ts_seen = sum(
        r["oos_4stage_proof"]["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"]
        for r in results
    )
    total_oos_price_attempted = sum(
        r["oos_4stage_proof"]["measured_runtime_counters"]["oos_price_parse_attempted_count"]
        for r in results
    )
    total_oos_agg = sum(
        r["oos_4stage_proof"]["measured_runtime_counters"]["oos_rows_aggregated"]
        for r in results
    )

    manifest = {
        "schema_version": "1.1",
        "order_id": "GSR-INFRA-20261220-01R3",
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "packages": {
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "pyarrow": pa.__version__,
        },
        "config": {
            "symbols": list(symbols),
            "data_types": list(data_types),
            "is_start_utc": IS_START_UTC,
            "is_start_ms": IS_START_MS,
            "oos_start_utc": OOS_START_UTC,
            "oos_start_ms": OOS_START_MS,
            "compression": "zstd",
            "dtype_prices": "float64",
            "dtype_timestamp": "int64 (epoch_ms via dt.as_unit('ms'))",
            "max_workers": workers,
            "hard_max_workers": HARD_MAX_WORKERS,
            "buffer_lines": buffer_lines,
            "strict_monotonic_input": strict_monotonic_input,
            "dedup_policy": "ticks: cross_file_overlap_only (preserves intra-CSV identical ticks); raw_m1: timestamp_ms",
        },
        "oos_locked": True,
        "oos_4stage_proof": {
            "audit_policy_statement": OOS_AUDIT_POLICY_STATEMENT,
            "measured_runtime_counters": {
                "oos_boundary_timestamp_lines_seen": total_oos_ts_seen,
                "oos_price_parse_attempted_count": total_oos_price_attempted,
                "oos_rows_aggregated": total_oos_agg,
            },
            "structural_contract": {
                "oos_price_rows_parsed": total_oos_price_attempted,
                "oos_rows_used_in_research": 0,
            },
            "all_input_csv_monotonic_verified": all(r["input_csv_monotonic_verified"] for r in results),
        },
        "summary": {
            "size_unit": "GiB (1024^3 bytes)",
            "total_datasets": len(results),
            "total_output_parquet_files": total_files,
            "total_rows": total_rows,
            "total_input_csv_bytes": total_raw_bytes,
            "total_is_raw_bytes": total_is_raw_bytes,
            "total_parquet_bytes": total_pq_bytes,
            "total_input_csv_gib": round(total_raw_bytes / BYTES_PER_GIB, 4),
            "is_raw_bytes_gib": round(total_is_raw_bytes / BYTES_PER_GIB, 4),
            "parquet_gib": round(total_pq_bytes / BYTES_PER_GIB, 4),
            "total_input_csv_reduction_ratio": round(total_raw_bytes / total_pq_bytes, 4) if total_pq_bytes > 0 else 0.0,
            "pure_is_zstd_compression_ratio": round(total_is_raw_bytes / total_pq_bytes, 4) if total_pq_bytes > 0 else 0.0,
            "read_back_all_files_total_sec": round(total_read_back_sec, 4),
            "read_back_benchmark_note": f"全{total_files}ファイル読戻し合計時間（秒）",
            "total_elapsed_sec": round(total_elapsed, 3),
            "all_raw_sample_checks_passed": all(r["raw_sample_verification"]["passed"] for r in results),
        },
        "resource_telemetry": telemetry,
        "datasets": results,
    }

    manifest_path = parquet_is_root / "parquet_is_manifest.json"
    manifest_sha = write_strict_json(manifest_path, manifest)
    manifest["manifest_path"] = str(manifest_path)
    manifest["manifest_sha256"] = manifest_sha
    return manifest


# =============================================================================
# 5. Built-In Synthetic Unit Tests (--run-tests)
# =============================================================================
class TestBuildIsParquetCache(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="gsr_pq_test_")
        self.root = Path(self._tmpdir.name)
        self.raw_m1 = self.root / "raw_m1"
        self.raw_ticks = self.root / "ticks"
        self.out_pq = self.root / "parquet_is"

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def test_01_oos_poison_price_never_parsed_ticks_and_m1(self) -> None:
        """
        Structural proof of oos_price_parse_attempted_count == 0:
        Place unparseable string 'OOS_MUST_NOT_BE_PARSED' in price columns on the exact
        2022-01-01 00:00:00 UTC boundary row and subsequent rows.
        """
        m1_dir = self.raw_m1 / "AUDJPY"
        m1_dir.mkdir(parents=True)
        (m1_dir / "AUDJPY-M1.csv").write_text(
            "\n".join(
                [
                    "2014.12.31,23:59,100.100,100.200,100.050,100.150,1000",
                    "2015.01.01,00:00,100.151,100.251,100.051,100.201,1500",
                    "2021.12.31,23:59,83.812,83.850,83.800,83.835,2400",
                    "2022.01.01,00:00,OOS_MUST_NOT_BE_PARSED,BAD,BAD,BAD,BAD",
                    "2022.01.01,00:01,OOS_MUST_NOT_BE_PARSED,BAD,BAD,BAD,BAD",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-TICK.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20141231 23:59:59.999,100.100,100.120,1.0",
                    "20150101 00:00:00.001,100.151,100.171,1.25",
                    "20211231 23:59:59.999,83.812,83.832,2.50",
                    "20220101 00:00:00.000,OOS_MUST_NOT_BE_PARSED,OOS_MUST_NOT_BE_PARSED,BAD",
                    "20220101 00:00:00.500,OOS_MUST_NOT_BE_PARSED,OOS_MUST_NOT_BE_PARSED,BAD",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        manifest = build_all_is_parquet_cache(
            raw_m1_root=self.raw_m1,
            raw_ticks_root=self.raw_ticks,
            parquet_is_root=self.out_pq,
            symbols=("AUDJPY",),
            data_types=("raw_m1", "ticks"),
            max_workers=1,
            buffer_lines=10,
        )

        self.assertTrue(manifest["oos_locked"])
        mc = manifest["oos_4stage_proof"]["measured_runtime_counters"]
        sc = manifest["oos_4stage_proof"]["structural_contract"]
        self.assertEqual(mc["oos_boundary_timestamp_lines_seen"], 2)
        self.assertEqual(mc["oos_price_parse_attempted_count"], 0)
        self.assertEqual(mc["oos_rows_aggregated"], 0)
        self.assertEqual(sc["oos_rows_used_in_research"], 0)
        self.assertTrue(manifest["summary"]["all_raw_sample_checks_passed"])

        # Verify pure IS compression ratio and total input reduction ratio are both recorded
        self.assertIn("pure_is_zstd_compression_ratio", manifest["summary"])
        self.assertIn("total_input_csv_reduction_ratio", manifest["summary"])

        t2015 = pq.read_table(self.out_pq / "ticks" / "AUDJPY" / "2015.parquet")
        t2021 = pq.read_table(self.out_pq / "ticks" / "AUDJPY" / "2021.parquet")
        self.assertEqual(int(t2015["timestamp_ms"][0].as_py()), 1420070400001)
        self.assertEqual(int(t2021["timestamp_ms"][0].as_py()), 1640995199999)

    def test_02_cr02_single_csv_identical_ticks_preserved(self) -> None:
        """
        Champ CR-02 Counterexample Test:
        2 identical ticks (same timestamp, bid, ask, volume) inside a SINGLE CSV
        must BOTH be preserved without deletion.
        """
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-SINGLE.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20190601 10:00:00.123,75.100,75.110,1.5",
                    "20190601 10:00:00.123,75.100,75.110,1.5",  # genuine identical tick in same CSV
                    "20190601 10:00:00.500,75.105,75.115,2.0",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        manifest = build_all_is_parquet_cache(
            raw_m1_root=self.raw_m1,
            raw_ticks_root=self.raw_ticks,
            parquet_is_root=self.out_pq,
            symbols=("AUDJPY",),
            data_types=("ticks",),
            max_workers=1,
        )
        ds = manifest["datasets"][0]
        self.assertEqual(ds["final_rows"], 3)
        self.assertEqual(ds["cross_file_overlap_dedup_removed"], 0)
        self.assertEqual(ds["intra_file_identical_ticks_preserved"], 1)

        t2019 = pq.read_table(self.out_pq / "ticks" / "AUDJPY" / "2019.parquet")
        self.assertEqual(len(t2019), 3)

    def test_03_cr02_split_boundary_overlap_dedup_preserves_intra_csv_identical(self) -> None:
        """
        Champ CR-02 Split-Boundary + Intra-CSV Identical Test:
        - File A has 2 identical ticks at 2019-12-30 00:00:00.100 (non-overlap or overlap)
          and 1 boundary tick at 2019-12-31 23:59:59.100.
        - File B overlaps 2019-12-31 23:59:59.100 (cross-file duplicate -> merged to 1)
          and continues into 2020-2021 with 15-digit float64 precision.
        Result: cross-file boundary duplicate is removed, while intra-CSV identical pair is preserved!
        """
        tk_dir = self.raw_ticks / "EURUSD"
        tk_dir.mkdir(parents=True)

        (tk_dir / "2026.10.15EURUSD(2)-TICK-No Session.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20191230 00:00:00.100,1.12000,1.12010,1.0",
                    "20191230 00:00:00.100,1.12000,1.12010,1.0",  # intra-CSV identical pair (outside overlap)
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",  # intra-CSV identical pair INSIDE overlap!
                    "20191231 23:59:59.500,1.12140,1.12151,3.25",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        (tk_dir / "2026.10.15EURUSD(3)-TICK-No Session.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",  # cross-file overlap of occ=0
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",  # cross-file overlap of occ=1
                    "20191231 23:59:59.500,1.12140,1.12151,3.25",  # cross-file overlap of occ=0
                    "20200101 00:00:01.000,1.12142,1.12153,4.75",
                    "20210615 12:30:45.678,1.212345678901234,1.212456789012345,5.125",
                    "20220101 00:00:00.000,OOS_MUST_NOT_BE_PARSED,OOS_MUST_NOT_BE_PARSED,0",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        manifest = build_all_is_parquet_cache(
            raw_m1_root=self.raw_m1,
            raw_ticks_root=self.raw_ticks,
            parquet_is_root=self.out_pq,
            symbols=("EURUSD",),
            data_types=("ticks",),
            max_workers=1,
            buffer_lines=2,
        )

        ds = manifest["datasets"][0]
        # 2019: 5 rows (2 identical at 12-30 + 2 identical at 12-31 .100 + 1 at .500), 3 cross-file dups removed
        # 2020: 1 row, 2021: 1 row => Total 7 rows!
        self.assertEqual(ds["final_rows"], 7)
        self.assertEqual(ds["cross_file_overlap_dedup_removed"], 3)
        self.assertEqual(ds["intra_file_identical_ticks_preserved"], 2)
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"], 1
        )
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_price_parse_attempted_count"], 0
        )
        self.assertTrue(ds["raw_sample_verification"]["passed"])

        t2019 = pq.read_table(self.out_pq / "ticks" / "EURUSD" / "2019.parquet")
        self.assertEqual(len(t2019), 5)

        t2021 = pq.read_table(self.out_pq / "ticks" / "EURUSD" / "2021.parquet")
        self.assertEqual(float(t2021["bid"][0].as_py()), 1.212345678901234)
        self.assertEqual(float(t2021["ask"][0].as_py()), 1.212456789012345)

    def test_04_file_starting_in_oos_stops_on_first_row(self) -> None:
        tk_dir = self.raw_ticks / "USDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "USDJPY-IS.csv").write_text(
            "DateTime,Bid,Ask,Volume\n20180501 10:00:00.000,109.500,109.505,1.0\n",
            encoding="utf-8",
        )
        (tk_dir / "USDJPY-OOS-ONLY.csv").write_text(
            "DateTime,Bid,Ask,Volume\n20220101 00:00:00.000,OOS_MUST_NOT_BE_PARSED,BAD,BAD\n",
            encoding="utf-8",
        )

        manifest = build_all_is_parquet_cache(
            raw_m1_root=self.raw_m1,
            raw_ticks_root=self.raw_ticks,
            parquet_is_root=self.out_pq,
            symbols=("USDJPY",),
            data_types=("ticks",),
            max_workers=1,
        )
        ds = manifest["datasets"][0]
        self.assertEqual(ds["final_rows"], 1)
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"], 1
        )
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_price_parse_attempted_count"], 0
        )

    def test_05_p1_non_monotonic_input_csv_rejected(self) -> None:
        """P1-1: Non-ascending timestamp reversal in input CSV must be detected and rejected."""
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-REVERSED.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20190601 10:00:05.000,75.100,75.110,1.0",
                    "20190601 10:00:01.000,75.090,75.100,1.0",  # backward timestamp reversal!
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        with self.assertRaises(ValueError):
            build_all_is_parquet_cache(
                raw_m1_root=self.raw_m1,
                raw_ticks_root=self.raw_ticks,
                parquet_is_root=self.out_pq,
                symbols=("AUDJPY",),
                data_types=("ticks",),
                max_workers=1,
            )

    def test_06_iso8601_timezone_offset_crossing_oos_blocked(self) -> None:
        """2021-12-31T23:00:00-05:00 == 2022-01-01T04:00:00Z (OOS) must trigger break."""
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-ISO.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "2021-12-31T23:59:59.500Z,83.800,83.820,1.0",
                    "2021-12-31T23:00:00-05:00,OOS_MUST_NOT_BE_PARSED,BAD,BAD",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        manifest = build_all_is_parquet_cache(
            raw_m1_root=self.raw_m1,
            raw_ticks_root=self.raw_ticks,
            parquet_is_root=self.out_pq,
            symbols=("AUDJPY",),
            data_types=("ticks",),
            max_workers=1,
        )
        ds = manifest["datasets"][0]
        self.assertEqual(ds["final_rows"], 1)
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"], 1
        )
        self.assertEqual(
            ds["oos_4stage_proof"]["measured_runtime_counters"]["oos_price_parse_attempted_count"], 0
        )


def run_unit_tests() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(TestBuildIsParquetCache)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


# =============================================================================
# 6. CLI Entrypoint
# =============================================================================
def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build IS-only (2015-2021) float64 zstd Parquet cache with line-by-line OOS isolation."
    )
    parser.add_argument("--run-tests", action="store_true", help="Run synthetic unit tests and exit.")
    parser.add_argument("--raw-m1-root", type=Path, default=DEFAULT_RAW_M1_ROOT)
    parser.add_argument("--raw-ticks-root", type=Path, default=DEFAULT_RAW_TICKS_ROOT)
    parser.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    parser.add_argument("--symbols", nargs="+", default=list(DEFAULT_SYMBOLS))
    parser.add_argument("--data-types", nargs="+", default=list(DEFAULT_DATA_TYPES))
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--buffer-lines", type=int, default=500_000)
    parser.add_argument("--sample-verify-per-year", type=int, default=30)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    if args.run_tests:
        return run_unit_tests()

    manifest = build_all_is_parquet_cache(
        raw_m1_root=args.raw_m1_root,
        raw_ticks_root=args.raw_ticks_root,
        parquet_is_root=args.parquet_is_root,
        symbols=tuple(args.symbols),
        data_types=tuple(args.data_types),
        max_workers=args.max_workers,
        buffer_lines=args.buffer_lines,
        sample_verify_per_year=args.sample_verify_per_year,
        seed=args.seed,
    )
    print(
        f"[ALL_PASS] manifest={manifest['manifest_path']} "
        f"sha256={manifest['manifest_sha256']} "
        f"rows={manifest['summary']['total_rows']:,} "
        f"total_csv={manifest['summary']['total_input_csv_gib']:.3f}GiB "
        f"is_raw={manifest['summary']['is_raw_bytes_gib']:.3f}GiB -> "
        f"parquet={manifest['summary']['parquet_gib']:.3f}GiB "
        f"(pure_zstd={manifest['summary']['pure_is_zstd_compression_ratio']:.2f}x) "
        f"elapsed={manifest['summary']['total_elapsed_sec']:.1f}s "
        f"peak_rss={manifest['resource_telemetry']['peak_process_tree_rss_gib']:.3f}GiB "
        f"min_avail={manifest['resource_telemetry']['min_system_avail_ram_gib']:.3f}GiB",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
