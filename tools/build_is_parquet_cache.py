#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tools/build_is_parquet_cache.py — IS-Only (2015-2021) float64 Parquet Cache Builder (R4)

Implements Orders GSR-INFRA-20261218-01R2, GSR-INFRA-20261220-01R3 & GSR-INFRA-20261222-01R4:
1. Line-by-line streaming OOS physical isolation (P1-1 / P1-1B / P1-1C):
   - Policy: Permits inspecting ONLY the timestamp prefix to detect the OOS boundary;
     strictly prohibits numerical price parsing, aggregation, or research use of OOS rows.
   - Immediately breaks upon detecting ts_ms >= 1640995200000 (2022-01-01T00:00:00Z).
   - Separates measured_runtime_counters vs structural_contract at BOTH global/dataset AND
     individual input_files level (P1-1C).
   - Honest monotonic guarantee scope (P1-1B): reports is_prefix_monotonic_verified,
     full_file_monotonic_verified (None if stopped_at_oos_boundary else True),
     stopped_at_oos_boundary, and post_boundary_order_status ("NOT_INSPECTED" if stopped at OOS
     else "NO_OOS_BOUNDARY_ENCOUNTERED"). Reversals inside IS prefix raise ValueError.
2. Cross-file-only tick deduplication (CR-02 Step B):
   - Preserves all genuine identical ticks within a single CSV; removes ONLY cross-file boundary overlaps.
3. Bounded parallel dispatch + cross-process stop synchronization + atomic commit (CR-01 / CR-01B):
   - In-flight jobs strictly bounded to <= max_workers (never bulk-submits pending jobs).
   - Windows spawn-safe multiprocessing.Manager().Event() shares stop requests from parent to all workers.
   - Workers check shared stop event (1) before starting, (2) periodically during processing, and
     (3) immediately before atomic os.replace(.tmp -> final.parquet); discards .tmp on abort so
     zero unverified/partial official Parquet files remain.
4. Pure IS CSV->Parquet storage compression ratio note & 42-file read-back reporting (P1-2).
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
import contextlib
import gc
import io
import multiprocessing
import platform
import random
import shutil
import tempfile
import threading
import time
import unittest
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from unittest import mock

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
    ResourceWarningThresholdError,
    SharedStopRequestedError,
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

COMPRESSION_RATIO_NOTE = (
    "pure_is_zstd_compression_ratio は IS対象CSV生バイト数→出力Parquet容量の総合圧縮倍率"
    "（Zstd圧縮に加え、分割重複排除およびテキスト→列指向バイナリ変換効果を含む）。"
    "total_input_csv_reduction_ratio は OOS・2014年ウォームアップを含む全入力CSV容量との比較倍率。"
)

COMMIT_STOP_SERIALIZATION_CONTRACT = (
    "STOP が共有ロック (commit_stop_lock) を取得して共有停止フラグ (shared_stop_event) をセットするより前に、"
    "同ロックを取得して未停止を確認した検証済み .tmp の1回のみを受理済み確定 (accepted-before-stop) として許容し、"
    "STOP フラグ設定後の新規確定受理 (os.replace) は構造的に0件（完全禁止）とする。"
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
        split_dt = len(tokens1) >= 2 and (b":" not in tokens1[0]) and (b":" in tokens1[1])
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


def _build_monotonic_scope_fields(
    *,
    is_prefix_monotonic_verified: bool,
    stopped_at_oos_boundary: bool,
) -> Dict[str, Any]:
    """P1-1B: Honest monotonic verification scope without overstating post-OOS order."""
    return {
        "is_prefix_monotonic_verified": bool(is_prefix_monotonic_verified),
        "full_file_monotonic_verified": None if stopped_at_oos_boundary else bool(is_prefix_monotonic_verified),
        "stopped_at_oos_boundary": bool(stopped_at_oos_boundary),
        "post_boundary_order_status": (
            "NOT_INSPECTED" if stopped_at_oos_boundary else "NO_OOS_BOUNDARY_ENCOUNTERED"
        ),
    }


# =============================================================================
# 2. Buffer Parsing & Cross-File Deduplication
# =============================================================================
def _parse_is_buffer_to_arrow(
    raw_lines: List[bytes],
    data_type: str,
    fmt_info: Dict[str, Any],
    src_file_id: int,
    context: str,
) -> Tuple[pa.Table, int]:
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

    if split_dt:
        col_names = ["date", "time", "bid", "ask", "volume"][: fmt_info["num_cols"]]
        dtype_map: Dict[str, Any] = {"date": str, "time": str, "bid": np.float64, "ask": np.float64}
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
    unique_files = df["_src_file_id"].unique()
    key_cols = ["timestamp_ms", "bid", "ask", "volume"]

    if len(unique_files) <= 1:
        intra_dup_count = int(df.duplicated(subset=key_cols, keep="first").sum())
        out_df = df.drop(columns=["_src_file_id"]).reset_index(drop=True)
        return out_df, 0, intra_dup_count

    file_ranges: List[Tuple[int, int]] = []
    for fid in unique_files:
        sub_ts = df.loc[df["_src_file_id"] == fid, "timestamp_ms"]
        file_ranges.append((int(sub_ts.min()), int(sub_ts.max())))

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
        intra_dup_count = int(df.duplicated(subset=["_src_file_id"] + key_cols, keep="first").sum())
        out_df = df.drop(columns=["_src_file_id"]).reset_index(drop=True)
        return out_df, 0, intra_dup_count

    non_ov_df = df.loc[~in_overlap].copy()
    ov_df = df.loc[in_overlap].copy()

    intra_non_ov = int(non_ov_df.duplicated(subset=["_src_file_id"] + key_cols, keep="first").sum())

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
# 3. Single (data_type, symbol) Streaming Conversion Worker (CR-01B Hardened)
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
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
    _worker_delay_sec: float = 0.0,
    _worker_started_dir: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Stream all split CSV files for one (data_type, symbol) strictly line-by-line,
    checking the cross-process shared_stop_event:
      (1) before starting any work,
      (2) periodically during streaming & finalization, and
      (3) immediately before atomic os.replace(.tmp -> final.parquet).
    On stop request or error, deletes all temporary files so zero unverified Parquet files remain.
    """
    enforce_single_thread_env(override=True)
    t_start = time.perf_counter()

    out_root = Path(output_root)
    final_dir = out_root / data_type / symbol
    staging_dir = out_root / "_staging" / data_type / symbol

    local_guard = ResourceGuard(
        max_process_tree_ram_gib=max_process_ram_gib,
        warning_rss_gib=warning_rss_gib,
        min_system_avail_ram_gib=min_system_avail_ram_gib,
        evidence_dir=Path(evidence_dir) if evidence_dir else out_root,
        label=f"{data_type}_{symbol}",
        enforce_threads=True,
        shared_stop_event=shared_stop_event,
        commit_stop_lock=commit_stop_lock,
    )

    def _check_stop(stage: str) -> None:
        if shared_stop_event is not None:
            try:
                if shared_stop_event.is_set():
                    raise SharedStopRequestedError(
                        f"[CR-01B:{data_type}/{symbol}] Shared stop flag set at stage={stage}; aborting cleanly."
                    )
            except SharedStopRequestedError:
                raise
            except Exception as exc:
                raise SharedStopRequestedError(
                    f"[CR-01B:{data_type}/{symbol}] Shared stop IPC error at stage={stage}: {exc}"
                ) from exc
        local_guard.check(stage=stage)

    # Checkpoint (1): BEFORE touching any input/output directory or recording start
    _check_stop("worker_start")

    if _worker_started_dir is not None:
        marker_dir = Path(_worker_started_dir)
        marker_dir.mkdir(parents=True, exist_ok=True)
        (marker_dir / f"started_{data_type}_{symbol}.flag").write_text(
            f"pid={os.getpid()} started_at={datetime.now(JST).isoformat()}\n",
            encoding="utf-8",
        )

    if _worker_delay_sec > 0.0:
        # Sleep in short slices while polling shared_stop_event
        deadline = time.perf_counter() + float(_worker_delay_sec)
        while time.perf_counter() < deadline:
            _check_stop("worker_delay_poll")
            time.sleep(min(0.05, max(0.0, deadline - time.perf_counter())))

    final_dir.mkdir(parents=True, exist_ok=True)
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)

    final_schema = M1_SCHEMA if data_type == "raw_m1" else TICKS_SCHEMA
    staging_schema = M1_STAGING_SCHEMA if data_type == "raw_m1" else TICKS_STAGING_SCHEMA

    rng = random.Random(f"{seed}:{data_type}:{symbol}")
    reservoir_samples: Dict[int, List[Tuple[str, int, Dict[str, Any]]]] = {y: [] for y in IS_YEARS}
    reservoir_seen: Dict[int, int] = {y: 0 for y in IS_YEARS}

    writers: Dict[int, pq.ParquetWriter] = {}
    buffers: Dict[int, List[bytes]] = {y: [] for y in IS_YEARS}
    active_tmp_files: List[Path] = []

    file_audits: List[Dict[str, Any]] = []
    total_raw_bytes = 0
    total_is_raw_bytes = 0
    total_pre_is_skipped = 0
    total_is_streamed_lines = 0
    total_oos_boundary_ts_seen = 0
    total_oos_price_parse_attempted = 0
    total_input_reversals = 0
    any_stopped_at_oos = False

    def _flush_year(yr: int, fmt_info: Dict[str, Any], src_file_id: int, src_name: str) -> int:
        buf = buffers[yr]
        if not buf:
            return 0
        # Checkpoint (2): periodic check before buffer parse/write
        _check_stop(f"flush_{data_type}_{symbol}_{yr}")
        table, oos_attempted = _parse_is_buffer_to_arrow(
            buf,
            data_type=data_type,
            fmt_info=fmt_info,
            src_file_id=src_file_id,
            context=f"{data_type}/{symbol}/{src_name}/{yr}",
        )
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
        return oos_attempted

    try:
        for file_idx, csv_path_str in enumerate(sorted(input_files)):
            _check_stop(f"before_file_{file_idx}")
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
            f_oos_price_parse_attempted = 0
            f_reversals = 0
            prev_ts_key_bytes: Optional[bytes] = None
            prev_ts_ms: Optional[int] = None
            lines_since_check = 0

            with csv_path.open("rb") as f:
                offset = 0
                if fmt_info["has_header"]:
                    hdr = f.readline()
                    offset += len(hdr)

                for raw_line in f:
                    line_offset = offset
                    offset += len(raw_line)

                    lines_since_check += 1
                    if lines_since_check >= 100_000:
                        lines_since_check = 0
                        _check_stop(f"stream_{csv_path.name}")

                    if not raw_line or raw_line in (b"\n", b"\r\n"):
                        continue

                    yr_int: Optional[int] = None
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
                        f_oos_price_parse_attempted += _flush_year(yr_int, fmt_info, file_idx, csv_path.name)

            for yr in IS_YEARS:
                if buffers[yr]:
                    f_oos_price_parse_attempted += _flush_year(yr, fmt_info, file_idx, csv_path.name)

            total_is_raw_bytes += f_is_raw_bytes
            total_pre_is_skipped += f_pre_is
            total_is_streamed_lines += f_is_lines
            total_oos_boundary_ts_seen += f_oos_boundary_seen
            total_oos_price_parse_attempted += f_oos_price_parse_attempted
            total_input_reversals += f_reversals
            if f_oos_break_triggered:
                any_stopped_at_oos = True

            file_monotonic = _build_monotonic_scope_fields(
                is_prefix_monotonic_verified=(f_reversals == 0),
                stopped_at_oos_boundary=f_oos_break_triggered,
            )

            # P1-1C: Separate measured_runtime_counters vs structural_contract per input file
            file_audits.append(
                {
                    "file_index": file_idx,
                    "file_name": csv_path.name,
                    "file_path": str(csv_path),
                    "file_size_bytes": f_size,
                    "is_raw_bytes": f_is_raw_bytes,
                    "has_header": fmt_info["has_header"],
                    "ts_format": fmt_info["ts_format"],
                    "timestamp_order_reversals": f_reversals,
                    **file_monotonic,
                    "pre_is_rows_skipped": f_pre_is,
                    "is_rows_streamed": f_is_lines,
                    "oos_4stage_proof": {
                        "measurement_scope": "DATASET_OUTPUT_VERIFICATION",
                        "oos_rows_aggregated_measurement_scope": "DATASET_OUTPUT_VERIFICATION",
                        "measured_runtime_counters": {
                            "oos_boundary_timestamp_lines_seen": f_oos_boundary_seen,
                            "oos_price_parse_attempted_count": f_oos_price_parse_attempted,
                            "oos_rows_aggregated": 0,  # updated after final output verification
                            "oos_rows_aggregated_measurement_scope": "DATASET_OUTPUT_VERIFICATION",
                        },
                        "structural_contract": {
                            "oos_price_rows_parsed": f_oos_price_parse_attempted,
                            "oos_rows_used_in_research": 0,
                        },
                    },
                }
            )

        for w in writers.values():
            w.close()
        writers.clear()

        # =====================================================================
        # Yearly Sort, Cross-File-Only Dedup, Write to .tmp, Verify, Atomic Rename
        # =====================================================================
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

            _check_stop(f"finalize_{data_type}_{symbol}_{yr}")
            table = pq.read_table(stage_path)
            df = table.to_pandas()
            del table

            raw_yr_rows = len(df)
            assert_is_only(df["timestamp_ms"], allow_pre_is=False, context=f"finalize/{data_type}/{symbol}/{yr}")

            if data_type == "raw_m1":
                if not df["timestamp_ms"].is_monotonic_increasing:
                    df = df.sort_values("timestamp_ms", kind="mergesort", ignore_index=True)
                df = (
                    df.drop_duplicates(subset=["timestamp_ms"], keep="first")
                    .drop(columns=["_src_file_id"])
                    .reset_index(drop=True)
                )
                cross_removed = raw_yr_rows - len(df)
                intra_preserved = 0
                float_cols = ["open", "high", "low", "close", "volume"]
            else:
                df, cross_removed, intra_preserved = _deduplicate_ticks_cross_file_only(df)
                float_cols = ["bid", "ask", "volume"]

            total_cross_file_dedup_removed += cross_removed
            total_intra_file_identical_preserved += intra_preserved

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
            tmp_path = final_dir / f".{yr}.parquet.tmp.{os.getpid()}"
            active_tmp_files.append(tmp_path)

            pq.write_table(final_table, tmp_path, compression="zstd")
            del final_table, df, out_arrays
            stage_path.unlink(missing_ok=True)
            gc.collect()

            # Verify .tmp BEFORE atomic commit
            _check_stop(f"verify_tmp_{data_type}_{symbol}_{yr}")
            t_rb0 = time.perf_counter()
            rb_table = pq.read_table(tmp_path)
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
                        f"[{data_type}/{symbol}/{yr}] Sample timestamp_ms={exp_ts} missing in {tmp_path}"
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

            # Checkpoint (3) CR-01C Atomic Commit Serialization Critical Section:
            # Step (1): Finish all .tmp I/O, verification, and final ResourceGuard.sample()
            #           OUTSIDE commit_stop_lock.
            _check_stop(f"before_atomic_commit_{data_type}_{symbol}_{yr}")

            # Step (2)-(4): Acquire commit_stop_lock, re-check shared_stop_event inside lock
            #               (eliminating TOCTOU window), and atomically os.replace ONLY if unset.
            # Contract (COMMIT_STOP_SERIALIZATION_CONTRACT):
            #   Only a verified .tmp that acquires commit_stop_lock and observes unset BEFORE
            #   STOP sets shared_stop_event under the same lock is accepted (accepted-before-stop).
            #   Zero new os.replace commits are structurally possible after STOP is set.
            lock_ctx = commit_stop_lock if commit_stop_lock is not None else contextlib.nullcontext()
            aborted_under_lock = False
            with lock_ctx:
                if shared_stop_event is not None:
                    try:
                        stop_now = bool(shared_stop_event.is_set())
                    except Exception:
                        stop_now = True
                    if stop_now:
                        aborted_under_lock = True
                if not aborted_under_lock:
                    os.replace(tmp_path, final_path)
                    active_tmp_files.remove(tmp_path)

            if aborted_under_lock:
                raise SharedStopRequestedError(
                    f"[CR-01C:{data_type}/{symbol}/{yr}] STOP observed inside commit_stop_lock "
                    f"before os.replace; aborting commit and discarding {tmp_path.name}."
                )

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

        # Backfill measured oos_rows_aggregated into each input file record
        for fa in file_audits:
            fa["oos_4stage_proof"]["measured_runtime_counters"]["oos_rows_aggregated"] = (
                total_oos_rows_aggregated_measured
            )

    except BaseException:
        for w in writers.values():
            try:
                w.close()
            except Exception:
                pass
        writers.clear()
        for tp in active_tmp_files:
            try:
                tp.unlink(missing_ok=True)
            except Exception:
                pass
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    finally:
        for w in writers.values():
            try:
                w.close()
            except Exception:
                pass
        writers.clear()
        shutil.rmtree(staging_dir, ignore_errors=True)

    elapsed_sec = time.perf_counter() - t_start
    local_tel = local_guard.telemetry()

    total_csv_gib = total_raw_bytes / BYTES_PER_GIB
    is_raw_gib = total_is_raw_bytes / BYTES_PER_GIB
    pq_gib = total_parquet_bytes / BYTES_PER_GIB
    ds_monotonic = _build_monotonic_scope_fields(
        is_prefix_monotonic_verified=(total_input_reversals == 0),
        stopped_at_oos_boundary=any_stopped_at_oos,
    )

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
        "timestamp_order_reversals": total_input_reversals,
        **ds_monotonic,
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
# 4. Orchestrator (CR-01B Bounded In-Flight Dispatch + Shared Stop Event)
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
    warning_rss_gib: float = WARNING_PROCESS_TREE_RAM_GIB,
    max_process_ram_gib: float = MAX_PROCESS_TREE_RAM_GIB,
    min_system_avail_ram_gib: float = MIN_SYSTEM_AVAIL_RAM_GIB,
    poll_interval_sec: float = 0.5,
    shared_stop_event: Optional[Any] = None,
    commit_stop_lock: Optional[Any] = None,
    _worker_delay_sec: float = 0.0,
    _worker_started_dir: Optional[Path] = None,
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

    if workers == 1 or len(jobs) == 1:
        # CR-01C-SERIAL: Wire thread-safe Event & Lock between parent ResourceGuard and worker
        # so serial mode enforces the exact same STOP/os.replace serialization contract as parallel mode.
        serial_stop_event = shared_stop_event if shared_stop_event is not None else threading.Event()
        serial_commit_lock = commit_stop_lock if commit_stop_lock is not None else threading.Lock()
        with ResourceGuard(
            max_process_tree_ram_gib=max_process_ram_gib,
            warning_rss_gib=warning_rss_gib,
            min_system_avail_ram_gib=min_system_avail_ram_gib,
            evidence_dir=parquet_is_root,
            label="build_is_parquet_cache",
            poll_interval_sec=poll_interval_sec,
            enforce_threads=True,
            shared_stop_event=serial_stop_event,
            commit_stop_lock=serial_commit_lock,
        ) as guard:
            try:
                for job_idx, (dt, sym, paths) in enumerate(jobs):
                    guard.check_can_submit(stage=f"before_{dt}_{sym}")
                    res = convert_symbol_dataset(
                        data_type=dt,
                        symbol=sym,
                        input_files=paths,
                        output_root=str(parquet_is_root),
                        buffer_lines=buffer_lines,
                        sample_verify_per_year=sample_verify_per_year,
                        seed=seed,
                        max_process_ram_gib=max_process_ram_gib,
                        warning_rss_gib=warning_rss_gib,
                        min_system_avail_ram_gib=min_system_avail_ram_gib,
                        evidence_dir=str(parquet_is_root),
                        strict_monotonic_input=strict_monotonic_input,
                        shared_stop_event=serial_stop_event,
                        commit_stop_lock=serial_commit_lock,
                        _worker_delay_sec=_worker_delay_sec,
                        _worker_started_dir=str(_worker_started_dir) if _worker_started_dir else None,
                    )
                    results.append(res)
                    has_more = (job_idx + 1) < len(jobs)
                    guard.check(stage=f"after_{dt}_{sym}", halt_on_warning=has_more)
            except BaseException:
                guard.signal_stop()
                raise
        telemetry = guard.telemetry()
    else:
        # CR-01B / CR-01C: Windows spawn-safe cross-process stop event & commit_stop_lock
        with multiprocessing.Manager() as mp_manager:
            shared_stop_event = mp_manager.Event()
            commit_stop_lock = mp_manager.Lock()
            with ResourceGuard(
                max_process_tree_ram_gib=max_process_ram_gib,
                warning_rss_gib=warning_rss_gib,
                min_system_avail_ram_gib=min_system_avail_ram_gib,
                evidence_dir=parquet_is_root,
                label="build_is_parquet_cache",
                poll_interval_sec=poll_interval_sec,
                enforce_threads=True,
                shared_stop_event=shared_stop_event,
                commit_stop_lock=commit_stop_lock,
            ) as guard:
                pending: deque[Tuple[str, str, List[str]]] = deque(jobs)
                in_flight: Dict[Future[Dict[str, Any]], Tuple[str, str]] = {}

                with ProcessPoolExecutor(
                    max_workers=workers,
                    initializer=_worker_init,
                ) as executor:
                    try:
                        while pending or in_flight:
                            # Strictly cap in-flight jobs <= max_workers; check guard before EACH submit
                            while pending and len(in_flight) < workers:
                                dt_next, sym_next, paths_next = pending[0]
                                guard.check_can_submit(stage=f"submit_{dt_next}_{sym_next}")
                                pending.popleft()
                                fut = executor.submit(
                                    convert_symbol_dataset,
                                    data_type=dt_next,
                                    symbol=sym_next,
                                    input_files=paths_next,
                                    output_root=str(parquet_is_root),
                                    buffer_lines=buffer_lines,
                                    sample_verify_per_year=sample_verify_per_year,
                                    seed=seed,
                                    max_process_ram_gib=max_process_ram_gib,
                                    warning_rss_gib=warning_rss_gib,
                                    min_system_avail_ram_gib=min_system_avail_ram_gib,
                                    evidence_dir=str(parquet_is_root),
                                    strict_monotonic_input=strict_monotonic_input,
                                    shared_stop_event=shared_stop_event,
                                    commit_stop_lock=commit_stop_lock,
                                    _worker_delay_sec=_worker_delay_sec,
                                    _worker_started_dir=str(_worker_started_dir) if _worker_started_dir else None,
                                )
                                in_flight[fut] = (dt_next, sym_next)

                            if not in_flight:
                                break

                            done, _ = wait(
                                in_flight.keys(),
                                timeout=min(0.05, poll_interval_sec),
                                return_when=FIRST_COMPLETED,
                            )

                            # Immediately detect any background warning/breach/monitoring failure
                            guard.raise_if_breached()

                            for fut in done:
                                dt, sym = in_flight.pop(fut)
                                res = fut.result()
                                results.append(res)
                                print(
                                    f"[PASS] {dt}/{sym}: rows={res['final_rows']:,}, "
                                    f"total_csv={res['total_input_csv_gib']:.3f}GiB, "
                                    f"is_raw={res['is_raw_bytes_gib']:.3f}GiB -> pq={res['parquet_gib']:.3f}GiB "
                                    f"(is_csv_to_pq={res['pure_is_zstd_compression_ratio']:.2f}x), "
                                    f"elapsed={res['elapsed_sec']:.1f}s, "
                                    f"read_back={res['read_back_files_total_sec']:.3f}s, "
                                    f"oos_ts_seen={res['oos_4stage_proof']['measured_runtime_counters']['oos_boundary_timestamp_lines_seen']}, "
                                    f"oos_price_parse_attempted={res['oos_4stage_proof']['measured_runtime_counters']['oos_price_parse_attempted_count']}",
                                    flush=True,
                                )

                            # Re-check monitoring state BEFORE looping to submit any next pending job
                            if done:
                                guard.check(stage="after_job_complete", halt_on_warning=bool(pending))
                    except BaseException:
                        # CR-01C: Always serialize STOP issuance under commit_stop_lock via guard.signal_stop()
                        guard.signal_stop()
                        pending.clear()
                        for f_rem in list(in_flight.keys()):
                            f_rem.cancel()
                        # Wait cleanly for in-flight workers to observe shared_stop_event and clean .tmp
                        if in_flight:
                            wait(in_flight.keys(), timeout=15.0)
                        raise
            telemetry = guard.telemetry()

    staging_root = parquet_is_root / "_staging"
    if staging_root.exists():
        shutil.rmtree(staging_root, ignore_errors=True)

    results.sort(key=lambda r: (r["data_type"], r["symbol"]))
    total_elapsed = time.perf_counter() - t0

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

    global_monotonic = _build_monotonic_scope_fields(
        is_prefix_monotonic_verified=all(r["is_prefix_monotonic_verified"] for r in results),
        stopped_at_oos_boundary=any(r["stopped_at_oos_boundary"] for r in results),
    )

    manifest = {
        "schema_version": "1.3",
        "order_id": "GSR-INFRA-20261222-01R5",
        "parent_order_id": "GSR-INFRA-20261222-01R4",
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
            "dispatch_policy": "bounded_in_flight_le_max_workers_with_cross_process_stop_event_and_locked_atomic_commit",
            "commit_stop_serialization_contract": COMMIT_STOP_SERIALIZATION_CONTRACT,
        },
        "commit_stop_serialization_contract": COMMIT_STOP_SERIALIZATION_CONTRACT,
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
            **global_monotonic,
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
            "compression_ratio_note": COMPRESSION_RATIO_NOTE,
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
        self.assertIn("compression_ratio_note", manifest["summary"])

        # P1-1C: verify per-input-file OOS separation
        for ds in manifest["datasets"]:
            for inf in ds["input_files"]:
                self.assertIn("oos_4stage_proof", inf)
                self.assertIn("measured_runtime_counters", inf["oos_4stage_proof"])
                self.assertIn("structural_contract", inf["oos_4stage_proof"])

        t2015 = pq.read_table(self.out_pq / "ticks" / "AUDJPY" / "2015.parquet")
        t2021 = pq.read_table(self.out_pq / "ticks" / "AUDJPY" / "2021.parquet")
        self.assertEqual(int(t2015["timestamp_ms"][0].as_py()), 1420070400001)
        self.assertEqual(int(t2021["timestamp_ms"][0].as_py()), 1640995199999)

    def test_02_cr02_single_csv_identical_ticks_preserved(self) -> None:
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-SINGLE.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20190601 10:00:00.123,75.100,75.110,1.5",
                    "20190601 10:00:00.123,75.100,75.110,1.5",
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
        # No OOS boundary encountered -> full_file_monotonic_verified is True
        self.assertFalse(ds["stopped_at_oos_boundary"])
        self.assertTrue(ds["is_prefix_monotonic_verified"])
        self.assertTrue(ds["full_file_monotonic_verified"])
        self.assertEqual(ds["post_boundary_order_status"], "NO_OOS_BOUNDARY_ENCOUNTERED")

    def test_03_cr02_split_boundary_overlap_dedup_preserves_intra_csv_identical(self) -> None:
        tk_dir = self.raw_ticks / "EURUSD"
        tk_dir.mkdir(parents=True)

        (tk_dir / "2026.10.15EURUSD(2)-TICK-No Session.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20191230 00:00:00.100,1.12000,1.12010,1.0",
                    "20191230 00:00:00.100,1.12000,1.12010,1.0",
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",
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
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",
                    "20191231 23:59:59.100,1.12134,1.12145,1.5",
                    "20191231 23:59:59.500,1.12140,1.12151,3.25",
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
        self.assertEqual(ds["final_rows"], 7)
        self.assertEqual(ds["cross_file_overlap_dedup_removed"], 3)
        self.assertEqual(ds["intra_file_identical_ticks_preserved"], 2)
        self.assertTrue(ds["raw_sample_verification"]["passed"])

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
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-REVERSED.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20190601 10:00:05.000,75.100,75.110,1.0",
                    "20190601 10:00:01.000,75.090,75.100,1.0",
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

    def test_07_p1_1b_champ_is_oos_is_honest_monotonic_scope(self) -> None:
        """
        Champ P1-1B / P1-1C Counterexample Test (IS -> OOS -> IS synthetic CSV):
        Row 1 = 2021-01-01 (IS), Row 2 = 2022-01-01 (OOS poison price), Row 3 = 2021-01-02 (IS).
        Must halt at OOS boundary without parsing Row 2 price, AND honestly record:
          stopped_at_oos_boundary == True,
          is_prefix_monotonic_verified == True,
          full_file_monotonic_verified is None,
          post_boundary_order_status == "NOT_INSPECTED".
        """
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-IS-OOS-IS.csv").write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20210101 00:00:01.000,79.500,79.510,1.0",
                    "20220101 00:00:00.000,OOS_MUST_NOT_BE_PARSED,BAD,BAD",
                    "20210102 00:00:01.000,79.600,79.610,1.0",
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

        # Global, dataset, and individual input file must ALL accurately scope monotonicity
        for scope_obj in (
            manifest["oos_4stage_proof"],
            manifest["datasets"][0],
            manifest["datasets"][0]["input_files"][0],
        ):
            self.assertTrue(scope_obj["stopped_at_oos_boundary"])
            self.assertTrue(scope_obj["is_prefix_monotonic_verified"])
            self.assertIsNone(scope_obj["full_file_monotonic_verified"])
            self.assertEqual(scope_obj["post_boundary_order_status"], "NOT_INSPECTED")

        # Input file OOS proof strictly separates measured_runtime_counters vs structural_contract
        inf_oos = manifest["datasets"][0]["input_files"][0]["oos_4stage_proof"]
        self.assertEqual(inf_oos["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"], 1)
        self.assertEqual(inf_oos["measured_runtime_counters"]["oos_price_parse_attempted_count"], 0)
        self.assertEqual(inf_oos["measured_runtime_counters"]["oos_rows_aggregated"], 0)
        self.assertEqual(inf_oos["structural_contract"]["oos_rows_used_in_research"], 0)

    def test_08_cr01b_champ_windows_multiprocess_warning_halts_pending_job_c(self) -> None:
        """
        Champ CR-01B Windows Real Multiprocess Counterexample Test:
        - max_workers=2, 3 jobs (SYM_A, SYM_B, SYM_C), warning_rss_gib=22.0 GiB, hard=24.0 GiB.
        - While SYM_A & SYM_B are executing in real child processes, raise parent simulated RSS
          to 22.5 GiB (>= 22.0 GiB warning, < 24.0 GiB hard).
        Verify on real Windows ProcessPoolExecutor(max_workers=2):
          (1) ResourceWarningThresholdError is raised & Fail-Closed evidence JSON is saved,
          (2) Pending job SYM_C NEVER started (zero start marker),
          (3) Zero official Parquet files exist for SYM_C and zero .tmp files remain.
        """
        started_dir = self.root / "started_markers"
        for sym in ("SYM_A", "SYM_B", "SYM_C"):
            d = self.raw_ticks / sym
            d.mkdir(parents=True)
            (d / f"{sym}-TICK.csv").write_text(
                "\n".join(
                    [
                        "DateTime,Bid,Ask,Volume",
                        "20190601 10:00:00.100,100.100,100.110,1.0",
                        "20190601 10:00:00.200,100.105,100.115,2.0",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

        # Parent RSS simulator: 10.0 GiB while submitting A & B; spikes to 22.5 GiB once A & B are running!
        call_counter = {"n": 0}

        def fake_parent_rss(pid=None, *, strict_child_nosuchprocess=False):
            call_counter["n"] += 1
            # Calls 1..4 cover monitor_start, enter, submit_SYM_A, submit_SYM_B.
            # From call 5 onward (background poll / post-submit while A & B run), spike to 22.5 GiB!
            if call_counter["n"] <= 4:
                rss_bytes = int(10.0 * BYTES_PER_GIB)
            else:
                rss_bytes = int(22.5 * BYTES_PER_GIB)
            return rss_bytes, 3, [{"pid": os.getpid(), "role": "parent", "name": "python.exe", "rss_gib": round(rss_bytes / BYTES_PER_GIB, 4)}]

        with mock.patch("gsr_audit_core.resource_guard.get_process_tree_rss_bytes", side_effect=fake_parent_rss):
            with self.assertRaises(ResourceWarningThresholdError) as ctx:
                build_all_is_parquet_cache(
                    raw_m1_root=self.raw_m1,
                    raw_ticks_root=self.raw_ticks,
                    parquet_is_root=self.out_pq,
                    symbols=("SYM_A", "SYM_B", "SYM_C"),
                    data_types=("ticks",),
                    max_workers=2,
                    warning_rss_gib=22.0,
                    max_process_ram_gib=24.0,
                    min_system_avail_ram_gib=0.0,
                    poll_interval_sec=0.05,
                    _worker_delay_sec=0.60,
                    _worker_started_dir=started_dir,
                )

        # (1) Warning threshold halt triggered & evidence JSON saved
        self.assertEqual(ctx.exception.breach_kind, "WARNING_THRESHOLD_HALT")
        self.assertIsNotNone(ctx.exception.evidence_path)
        assert ctx.exception.evidence_path is not None
        self.assertTrue(ctx.exception.evidence_path.is_file())

        # (2) Pending job SYM_C NEVER started
        self.assertFalse((started_dir / "started_ticks_SYM_C.flag").exists())

        # (3) Zero official Parquet files created for SYM_C, and zero leftover .tmp files anywhere
        sym_c_parquets = list((self.out_pq / "ticks" / "SYM_C").rglob("*.parquet")) if (self.out_pq / "ticks" / "SYM_C").exists() else []
        self.assertEqual(sym_c_parquets, [])
        leftover_tmps = list(self.out_pq.rglob("*.tmp.*"))
        self.assertEqual(leftover_tmps, [])

    def test_09_cr01c_champ_toctou_stop_during_final_sample_blocks_os_replace(self) -> None:
        """
        Champ CR-01C TOCTOU Counterexample Test:
        While Worker is executing final ResourceGuard.sample() at stage='before_atomic_commit_...',
        another thread acquires commit_stop_lock and sets shared_stop_event (STOP issued mid-sample).
        Verify:
          (1) Worker does NOT execute os.replace and raises SharedStopRequestedError,
          (2) Official .parquet files == 0,
          (3) Leftover .tmp files == 0 (completely discarded).
        """
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        csv_path = tk_dir / "AUDJPY-TOCTOU.csv"
        csv_path.write_text(
            "\n".join(
                [
                    "DateTime,Bid,Ask,Volume",
                    "20210101 00:00:01.000,79.500,79.510,1.0",
                    "20210101 00:00:02.000,79.505,79.515,2.0",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        stop_evt = threading.Event()
        commit_lock = threading.Lock()
        orig_sample = ResourceGuard.sample
        stop_injected = {"done": False}
        os_replace_called = {"count": 0}
        orig_replace = os.replace

        def hooked_sample(rg_self: ResourceGuard, stage: str = "") -> Dict[str, Any]:
            snap = orig_sample(rg_self, stage=stage)
            if stage.startswith("before_atomic_commit_") and not stop_injected["done"]:
                stop_injected["done"] = True
                # Simulate concurrent parent thread issuing STOP under commit_stop_lock
                # right in the middle of final ResourceGuard.sample()!
                def _issue_stop() -> None:
                    with commit_lock:
                        stop_evt.set()

                t = threading.Thread(target=_issue_stop)
                t.start()
                t.join(timeout=5.0)
            return snap

        def spying_replace(src: Any, dst: Any) -> None:
            os_replace_called["count"] += 1
            orig_replace(src, dst)

        with mock.patch.object(ResourceGuard, "sample", new=hooked_sample):
            with mock.patch("tools.build_is_parquet_cache.os.replace", side_effect=spying_replace):
                with self.assertRaises(SharedStopRequestedError):
                    convert_symbol_dataset(
                        data_type="ticks",
                        symbol="AUDJPY",
                        input_files=[str(csv_path)],
                        output_root=str(self.out_pq),
                        shared_stop_event=stop_evt,
                        commit_stop_lock=commit_lock,
                    )

        self.assertTrue(stop_injected["done"])
        self.assertEqual(os_replace_called["count"], 0)
        official_parquets = list(self.out_pq.rglob("*.parquet"))
        leftover_tmps = list(self.out_pq.rglob("*.tmp.*"))
        self.assertEqual(official_parquets, [])
        self.assertEqual(leftover_tmps, [])

    def test_10_r5_measurement_scope_and_serialization_contract_in_manifest(self) -> None:
        tk_dir = self.raw_ticks / "AUDJPY"
        tk_dir.mkdir(parents=True)
        (tk_dir / "AUDJPY-SCOPE.csv").write_text(
            "DateTime,Bid,Ask,Volume\n20210101 00:00:01.000,79.500,79.510,1.0\n",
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
        self.assertEqual(manifest["schema_version"], "1.3")
        self.assertEqual(manifest["commit_stop_serialization_contract"], COMMIT_STOP_SERIALIZATION_CONTRACT)
        inf_oos = manifest["datasets"][0]["input_files"][0]["oos_4stage_proof"]
        self.assertEqual(inf_oos["measurement_scope"], "DATASET_OUTPUT_VERIFICATION")
        self.assertEqual(inf_oos["oos_rows_aggregated_measurement_scope"], "DATASET_OUTPUT_VERIFICATION")
        self.assertEqual(
            inf_oos["measured_runtime_counters"]["oos_rows_aggregated_measurement_scope"],
            "DATASET_OUTPUT_VERIFICATION",
        )

    def _run_cr01c_serial_case(
        self,
        *,
        case_name: str,
        max_workers: int,
        symbols: Tuple[str, ...],
    ) -> Dict[str, Any]:
        case_root = self.root / f"serial_case_{case_name}"
        raw_m1 = case_root / "raw_m1"
        raw_ticks = case_root / "ticks"
        out_pq = case_root / "parquet_is"
        started_dir = case_root / "started_markers"

        for sym in symbols:
            d = raw_ticks / sym
            d.mkdir(parents=True)
            (d / f"{sym}-TICK.csv").write_text(
                "\n".join(
                    [
                        "DateTime,Bid,Ask,Volume",
                        "20210101 00:00:01.000,79.500,79.510,1.0",
                        "20210101 00:00:02.000,79.505,79.515,2.0",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

        stop_evt = threading.Event()
        commit_lock = threading.Lock()
        in_final_sample = threading.Event()
        os_replace_called = {"count": 0}
        orig_sample = ResourceGuard.sample
        orig_replace = os.replace

        def fake_rss(pid=None, *, strict_child_nosuchprocess=False):
            # Parent background monitor thread observes 22.5 GiB spike while Worker is inside final sample()
            is_bg = threading.current_thread().name.startswith("ResourceGuard-")
            if is_bg and in_final_sample.is_set():
                rss_bytes = int(22.5 * BYTES_PER_GIB)
            else:
                rss_bytes = int(10.0 * BYTES_PER_GIB)
            return rss_bytes, 1, [
                {
                    "pid": os.getpid(),
                    "role": "parent",
                    "name": "python.exe",
                    "rss_gib": round(rss_bytes / BYTES_PER_GIB, 4),
                }
            ]

        def hooked_sample(rg_self: ResourceGuard, stage: str = "") -> Dict[str, Any]:
            snap = orig_sample(rg_self, stage=stage)
            if stage.startswith("before_atomic_commit_") and not in_final_sample.is_set():
                # Signal background monitor thread to see 22.5 GiB and wait for real WARNING_THRESHOLD_HALT
                # to acquire commit_stop_lock and set stop_evt while Worker is still inside final sample().
                in_final_sample.set()
                signaled = stop_evt.wait(timeout=3.0)
                self.assertTrue(
                    signaled,
                    f"[{case_name}] Parent background monitor failed to signal stop_evt within timeout.",
                )
            return snap

        def spying_replace(src: Any, dst: Any) -> None:
            os_replace_called["count"] += 1
            orig_replace(src, dst)

        with mock.patch("gsr_audit_core.resource_guard.get_process_tree_rss_bytes", side_effect=fake_rss):
            with mock.patch.object(ResourceGuard, "sample", new=hooked_sample):
                with mock.patch("tools.build_is_parquet_cache.os.replace", side_effect=spying_replace):
                    with self.assertRaises((ResourceWarningThresholdError, SharedStopRequestedError)) as ctx:
                        build_all_is_parquet_cache(
                            raw_m1_root=raw_m1,
                            raw_ticks_root=raw_ticks,
                            parquet_is_root=out_pq,
                            symbols=symbols,
                            data_types=("ticks",),
                            max_workers=max_workers,
                            warning_rss_gib=22.0,
                            max_process_ram_gib=24.0,
                            min_system_avail_ram_gib=0.0,
                            poll_interval_sec=0.02,
                            shared_stop_event=stop_evt,
                            commit_stop_lock=commit_lock,
                            _worker_started_dir=started_dir,
                        )

        official_parquets = list(out_pq.rglob("*.parquet"))
        leftover_tmps = list(out_pq.rglob("*.tmp.*"))
        evidence_files = list(out_pq.glob("fail_closed_ram_breach_*.json"))

        self.assertEqual(os_replace_called["count"], 0, f"[{case_name}] os.replace must be 0")
        self.assertEqual(official_parquets, [], f"[{case_name}] official parquets must be 0")
        self.assertEqual(leftover_tmps, [], f"[{case_name}] leftover .tmp must be 0")
        self.assertGreaterEqual(len(evidence_files), 1, f"[{case_name}] WARNING evidence JSON must exist")
        self.assertTrue(stop_evt.is_set())

        if len(symbols) >= 2:
            self.assertTrue((started_dir / f"started_ticks_{symbols[0]}.flag").exists())
            self.assertFalse(
                (started_dir / f"started_ticks_{symbols[1]}.flag").exists(),
                f"[{case_name}] Second job {symbols[1]} must never start after STOP.",
            )

        return {
            "case": case_name,
            "exception": type(ctx.exception).__name__,
            "os_replace_count": os_replace_called["count"],
            "official_parquets": len(official_parquets),
            "leftover_tmps": len(leftover_tmps),
            "evidence_files": len(evidence_files),
        }

    def test_11_cr01c_serial_champ_3_conditions_stop_blocks_os_replace(self) -> None:
        """
        Champ CR-01C-SERIAL 3-Condition Counterexample Test via build_all_is_parquet_cache():
          (a) workers=1, len(jobs)=1
          (b) workers=4, len(jobs)=1
          (c) workers=1, len(jobs)=2 (also verifies Job 2 never starts)
        """
        self._run_cr01c_serial_case(case_name="w1_j1", max_workers=1, symbols=("SYM_A",))
        self._run_cr01c_serial_case(case_name="w4_j1", max_workers=4, symbols=("SYM_A",))
        self._run_cr01c_serial_case(case_name="w1_j2", max_workers=1, symbols=("SYM_A", "SYM_B"))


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
        f"(is_csv_to_pq={manifest['summary']['pure_is_zstd_compression_ratio']:.2f}x) "
        f"elapsed={manifest['summary']['total_elapsed_sec']:.1f}s "
        f"peak_rss={manifest['resource_telemetry']['peak_process_tree_rss_gib']:.3f}GiB "
        f"min_avail={manifest['resource_telemetry']['min_system_avail_ram_gib']:.3f}GiB",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
