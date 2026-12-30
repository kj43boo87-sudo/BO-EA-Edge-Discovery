#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w09/build_xauusd_is_parquet_cache.py

Order GSR-2027W09-S1-XAUUSD-001 (Task W09_S1_1):
Independent IS-Only (2015-2021) float64 Zstd Parquet Cache Builder for Gold Spot (XAUUSD).
Directly reuses audited frozen conversion primitives from tools/build_is_parquet_cache.py
(0 bytes modified on tools/build_is_parquet_cache.py and C:\\GSR_EdgeDiscovery\\data\\parquet_is\\*)
and writes 14 annual flat-partitioned files under C:\\GSR_EdgeDiscovery\\data\\parquet_is_xauusd\\:
  - XAUUSD_raw_m1_2015.parquet .. XAUUSD_raw_m1_2021.parquet
  - XAUUSD_ticks_2015.parquet  .. XAUUSD_ticks_2021.parquet

ABSOLUTE INVARIANTS:
1. 4-STAGE OOS PHYSICAL ISOLATION:
   - Line-by-line streaming inspects timestamp prefix ONLY; immediately breaks at
     ts_ms >= 1640995200000 (2022-01-01T00:00:00Z) without parsing a single OOS price byte.
   - Asserts oos_price_parse_attempted_count == 0 and oos_rows_aggregated == 0.
2. CR-02 CROSS-FILE-ONLY TICK DEDUP:
   - Preserves all genuine intra-CSV identical ticks; removes ONLY cross-file boundary overlaps.
3. FULL 14-FILE READ-BACK & BIT-EXACT FLOAT64 VERIFICATION:
   - Reads back all 14 final flat Parquet files verifying schema (int64 + float64),
     monotonicity, zero NaN/Inf, strict IS bounds, and 30-row/year bit-exact raw CSV match.
4. RESOURCE GUARD COEXISTENCE:
   - Enforces single-thread internal pools, peak RSS <= 24.0 GiB (warn 22.0 GiB),
     min system available RAM >= 10.0 GiB.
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
import platform
import shutil
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import gsr_audit_core
from gsr_audit_core.contracts import (
    IS_START_MS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
)
from gsr_audit_core.integrity import compute_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env

from tools.build_is_parquet_cache import (
    COMPRESSION_RATIO_NOTE,
    IS_YEARS,
    M1_SCHEMA,
    OOS_AUDIT_POLICY_STATEMENT,
    TICKS_SCHEMA,
    convert_symbol_dataset,
)

enforce_single_thread_env(override=True)

ORDER_ID = "GSR-2027W09-S1-XAUUSD-001"
WEEK_ID = "GSR-2027W09"
CANDIDATE_ID = "GSR-XAUUSD-001"
SYMBOL = "XAUUSD"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))

DEFAULT_RAW_M1_FILES: Tuple[str, ...] = (
    r"C:\Users\koji Nakamura\通貨ペア管理\XAUUSD\Dukascopyデータ\M1\2026.12.14XAUUSD(3)-M1-No Session.csv",
)
DEFAULT_RAW_TICK_FILES: Tuple[str, ...] = (
    r"C:\Users\koji Nakamura\通貨ペア管理\XAUUSD\Dukascopyデータ\ティック\2026.12.14XAUUSD(2)-TICK-No Session.csv",
    r"C:\Users\koji Nakamura\通貨ペア管理\XAUUSD\Dukascopyデータ\ティック\2026.12.14XAUUSD-TICK-No Session.csv",
)

DEFAULT_OUTPUT_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_xauusd")
DEFAULT_MANIFEST_PATH = REPO_ROOT / "research" / "gsr_2027w09" / "xauusd_parquet_is_manifest.json"


def _verify_flat_parquet_file(path: Path, data_type: str) -> Dict[str, Any]:
    expected_schema = M1_SCHEMA if data_type == "raw_m1" else TICKS_SCHEMA
    float_cols = ["open", "high", "low", "close", "volume"] if data_type == "raw_m1" else ["bid", "ask", "volume"]

    t0 = time.perf_counter()
    tbl = pq.read_table(path)
    read_sec = round(time.perf_counter() - t0, 4)

    if tbl.schema != expected_schema:
        raise ValueError(f"[{path.name}] Schema mismatch: got {tbl.schema}, expected {expected_schema}")

    ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False)
    n_rows = int(len(ts))
    if n_rows == 0:
        raise ValueError(f"[{path.name}] Empty Parquet file!")
    assert_is_only(ts, allow_pre_is=False, context=f"readback:{path.name}")
    if int(ts[0]) < IS_START_MS or int(ts[-1]) >= OOS_START_MS:
        raise RuntimeError(f"[{path.name}] Boundary violation: min={ts[0]}, max={ts[-1]}")
    if n_rows > 1 and not bool(np.all(ts[:-1] <= ts[1:])):
        raise ValueError(f"[{path.name}] Non-monotonic timestamps on read-back!")

    for col in float_cols:
        arr = tbl[col].to_numpy(zero_copy_only=False)
        if not np.all(np.isfinite(arr)):
            raise ValueError(f"[{path.name}] Non-finite value in column {col}")

    del tbl, ts
    gc.collect()

    return {
        "file_name": path.name,
        "file_path": str(path),
        "data_type": data_type,
        "rows": n_rows,
        "size_bytes": int(path.stat().st_size),
        "sha256": compute_sha256(path),
        "read_back_sec": read_sec,
        "read_back_verified": True,
    }


def build_xauusd_is_parquet_cache(
    *,
    raw_m1_files: Sequence[str] = DEFAULT_RAW_M1_FILES,
    raw_tick_files: Sequence[str] = DEFAULT_RAW_TICK_FILES,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    manifest_path: Optional[Path] = DEFAULT_MANIFEST_PATH,
    require_all_14_years: bool = True,
    sample_verify_per_year: int = 30,
    seed: int = 20270901,
) -> Dict[str, Any]:
    t_total0 = time.perf_counter()
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    work_root = output_dir / "_build_work"
    if work_root.exists():
        shutil.rmtree(work_root)
    work_root.mkdir(parents=True, exist_ok=True)

    for fp in list(raw_m1_files) + list(raw_tick_files):
        if not Path(fp).is_file():
            raise FileNotFoundError(f"Missing raw XAUUSD CSV input: {fp}")

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=output_dir,
        label="w09_xauusd_is_parquet_builder",
        enforce_threads=True,
    )
    guard.check(stage="builder_start")

    datasets: Dict[str, Dict[str, Any]] = {}
    flat_files: List[Dict[str, Any]] = []

    try:
        for data_type, file_list in (("raw_m1", raw_m1_files), ("ticks", raw_tick_files)):
            guard.check(stage=f"before_{data_type}")
            print(f"[XAUUSD BUILDER] Starting {data_type} ({len(file_list)} CSV file(s))...", flush=True)
            ds_res = convert_symbol_dataset(
                data_type=data_type,
                symbol=SYMBOL,
                input_files=[str(f) for f in file_list],
                output_root=str(work_root),
                buffer_lines=500_000,
                sample_verify_per_year=sample_verify_per_year,
                seed=seed,
                evidence_dir=str(output_dir),
                strict_monotonic_input=True,
            )
            # Fail-Closed OOS 4-stage assertions
            mc = ds_res["oos_4stage_proof"]["measured_runtime_counters"]
            if mc["oos_price_parse_attempted_count"] != 0:
                raise RuntimeError(f"[{data_type}] OOS price parse attempted != 0: {mc}")
            if mc["oos_rows_aggregated"] != 0:
                raise RuntimeError(f"[{data_type}] OOS rows aggregated != 0: {mc}")
            if not ds_res["is_prefix_monotonic_verified"]:
                raise RuntimeError(f"[{data_type}] IS prefix monotonic verification failed!")
            if not ds_res["raw_sample_verification"]["passed"]:
                raise RuntimeError(f"[{data_type}] Raw sample bit-exact verification failed!")

            # Move verified yearly Parquets to flat naming XAUUSD_{data_type}_{year}.parquet
            updated_yearly: List[Dict[str, Any]] = []
            for yr_rec in ds_res["output_files"]:
                yr = int(yr_rec["year"])
                src_p = Path(yr_rec["file_path"])
                dst_p = output_dir / f"{SYMBOL}_{data_type}_{yr}.parquet"
                if dst_p.exists():
                    dst_p.unlink()
                os.replace(src_p, dst_p)

                rb_info = _verify_flat_parquet_file(dst_p, data_type)
                if rb_info["sha256"] != yr_rec["sha256"] or rb_info["rows"] != yr_rec["rows"]:
                    raise RuntimeError(f"[{dst_p.name}] Post-move read-back hash/row mismatch!")

                rec_merged = dict(yr_rec)
                rec_merged["file_name"] = dst_p.name
                rec_merged["file_path"] = str(dst_p)
                rec_merged["post_move_read_back_verified"] = True
                rec_merged["post_move_read_back_sec"] = rb_info["read_back_sec"]
                updated_yearly.append(rec_merged)
                flat_files.append(rec_merged)

            ds_res["output_files"] = updated_yearly
            datasets[data_type] = ds_res
            guard.check(stage=f"after_{data_type}")
            print(
                f"[XAUUSD BUILDER] Completed {data_type}: files={len(updated_yearly)}, "
                f"rows={ds_res['final_rows']:,}, cross_dedup={ds_res['cross_file_overlap_dedup_removed']:,}, "
                f"intra_preserved={ds_res['intra_file_identical_ticks_preserved']:,}, "
                f"oos_boundary_seen={mc['oos_boundary_timestamp_lines_seen']}, "
                f"oos_parsed={mc['oos_price_parse_attempted_count']}, elapsed={ds_res['elapsed_sec']}s",
                flush=True,
            )
    finally:
        shutil.rmtree(work_root, ignore_errors=True)

    guard.check(stage="builder_end")
    rg_tel = guard.telemetry()
    rg_tel["total_elapsed_sec"] = round(time.perf_counter() - t_total0, 3)

    if require_all_14_years and len(flat_files) != 14:
        raise RuntimeError(f"Expected 14 annual Parquet files (7 raw_m1 + 7 ticks), got {len(flat_files)}")

    total_oos_boundary_seen = sum(
        d["oos_4stage_proof"]["measured_runtime_counters"]["oos_boundary_timestamp_lines_seen"]
        for d in datasets.values()
    )
    total_oos_price_parsed = sum(
        d["oos_4stage_proof"]["measured_runtime_counters"]["oos_price_parse_attempted_count"]
        for d in datasets.values()
    )
    total_oos_aggregated = sum(
        d["oos_4stage_proof"]["measured_runtime_counters"]["oos_rows_aggregated"]
        for d in datasets.values()
    )
    all_stopped_at_oos = all(bool(d["stopped_at_oos_boundary"]) for d in datasets.values())
    all_monotonic_is = all(bool(d["is_prefix_monotonic_verified"]) for d in datasets.values())
    all_read_back_ok = all(bool(f["post_move_read_back_verified"]) for f in flat_files)

    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "symbol": SYMBOL,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "output_dir_local_ssd_only": str(output_dir),
        "is_window_utc": "2015-01-01T00:00:00Z .. 2021-12-31T23:59:59.999Z",
        "oos_start_ms": int(OOS_START_MS),
        "compression_ratio_note": COMPRESSION_RATIO_NOTE,
        "dedup_policy": {
            "raw_m1": "timestamp_ms",
            "ticks": "cross_file_overlap_only (preserve genuine intra-CSV identical ticks — CR-02 parity)",
        },
        "audit_proofs": {
            "oos_4stage_proof": {
                "oos_locked": True,
                "audit_policy_statement": OOS_AUDIT_POLICY_STATEMENT,
                "oos_boundary_timestamp_lines_seen": int(total_oos_boundary_seen),
                "oos_price_parse_attempted_count": int(total_oos_price_parsed),
                "oos_rows_aggregated": int(total_oos_aggregated),
                "stopped_at_oos_boundary": bool(all_stopped_at_oos),
            },
            "strict_monotonic_is_prefix_verified": bool(all_monotonic_is),
            "read_back_all_14_files_verified": bool(all_read_back_ok and len(flat_files) == 14),
            "total_parquet_files_built": int(len(flat_files)),
            "resource_guard_telemetry": rg_tel,
        },
        "datasets": datasets,
    }

    # Write local SSD manifest copy + repo manifest copy
    local_man_path = output_dir / "xauusd_parquet_is_manifest.json"
    write_strict_json(local_man_path, manifest, indent=2)
    if manifest_path is not None:
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        man_sha = write_strict_json(manifest_path, manifest, indent=2)
        print(f"[XAUUSD MANIFEST OK] {manifest_path} | sha256={man_sha}", flush=True)

    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Build independent IS-only float64 Parquet cache for XAUUSD.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--manifest-path", type=Path, default=DEFAULT_MANIFEST_PATH)
    args = parser.parse_args()
    build_xauusd_is_parquet_cache(output_dir=args.output_dir, manifest_path=args.manifest_path)


if __name__ == "__main__":
    main()
