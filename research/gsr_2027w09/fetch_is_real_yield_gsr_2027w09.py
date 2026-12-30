#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w09/fetch_is_real_yield_gsr_2027w09.py

Order GSR-2027W09-S1-XAUUSD-001 (Task W09_S1_1):
Fetch primary official daily US 10-Year Real Yield (Daily Treasury Real Yield Curve 10 YR,
2014-07-01..2021-12-31 warmup+IS, >= 2022-01-01 immediately discarded at parse time;
fallback FRED DFII10 CSV if Treasury endpoint unavailable; ZERO synthetic fallback),
combine with frozen read-only W08 IS macro cache (r_usd_2y_pct, vix_close, sp500_close),
write W09 IS macro Parquet strictly under local SSD
(C:\\GSR_EdgeDiscovery\\data\\macro_is\\gsr_2027w09\\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet),
and emit lightweight manifest (research/gsr_2027w09/macro_is_manifest_gsr_2027w09.json).

ABSOLUTE INVARIANTS:
- OOS PHYSICAL LOCK: >= 2022-01-01 immediately discarded at parse time (oos_macro_rows_saved == 0,
  max(available_at_ts_ms) < OOS_START_MS = 1640995200000).
- ZERO SYNTHETIC FALLBACK: Fails closed with RuntimeError if official HTTP fetch fails.
- READ-ONLY W08 MACRO CACHE: Never modifies C:\\GSR_EdgeDiscovery\\data\\macro_is\\gsr_2027w08\\*.
- PUBLICATION LAG: obs_date D -> available_at_utc = D 22:00:00Z -> strictly < D+1 02:00:00Z.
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
import csv
import io
import json
import platform
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import gsr_audit_core
from gsr_audit_core.contracts import OOS_START_MS
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import enforce_single_thread_env

from research.gsr_2027w08.fetch_is_macro_gsr_2027w08 import (
    IS_END_DATE,
    IS_START_DATE,
    OOS_START_DATE,
    WARMUP_START_DATE,
    _finalize_is_series,
    _write_pure_lf_csv,
    available_at_utc_for_daily_obs,
    http_get_verified,
)

enforce_single_thread_env(override=True)

ORDER_ID = "GSR-2027W09-S1-XAUUSD-001"
WEEK_ID = "GSR-2027W09"
CANDIDATE_ID = "GSR-XAUUSD-001"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))

DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
EXPECTED_W08_MACRO_PARQUET_SHA256 = (
    "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05"
)
REUSED_W08_SERIES: Tuple[str, ...] = ("r_usd_2y_pct", "vix_close", "sp500_close")
NEW_SERIES_COL = "r_usd_10y_real_pct"

DEFAULT_W09_MACRO_DIR = Path(r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09")
DEFAULT_W09_MANIFEST_PATH = REPO_ROOT / "research" / "gsr_2027w09" / "macro_is_manifest_gsr_2027w09.json"


def parse_us_treasury_real_10y_csvs(
    yearly_payloads: Dict[int, bytes],
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Parse US Department of the Treasury Daily Treasury Real Yield Curve Rates CSVs (2014..2021).
    Discards any obs_date >= 2022-01-01 immediately at parse time (zero OOS retention).
    """
    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for yr in sorted(yearly_payloads.keys()):
        text = yearly_payloads[yr].decode("utf-8-sig", errors="strict")
        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames or "Date" not in reader.fieldnames:
            raise RuntimeError(f"[us_10y_real_yield] Unexpected header for year {yr}: {reader.fieldnames}")
        # Treasury real yield column header is typically "10 YR" (occasionally "10 Yr")
        col_10y = None
        for fn in reader.fieldnames:
            norm = fn.strip().lower().replace(" ", "")
            if norm in ("10yr", "10year", "10y"):
                col_10y = fn
                break
        if col_10y is None:
            raise RuntimeError(f"[us_10y_real_yield] Could not find 10 YR column in {reader.fieldnames}")

        for row in reader:
            raw_scanned += 1
            d_str = (row.get("Date") or "").strip()
            v_str = (row.get(col_10y) or "").strip()
            if not d_str:
                continue
            d_obj = datetime.strptime(d_str, "%m/%d/%Y").date()
            if d_obj >= OOS_START_DATE:
                oos_discarded += 1
                continue
            if d_obj < WARMUP_START_DATE:
                pre_warmup += 1
                continue
            if v_str in ("", ".", "N/A", "ND", "-"):
                missing_win += 1
                continue
            records.append((d_obj, float(v_str)))

    return _finalize_is_series(
        series_key="us_10y_real_yield",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-5.0,
        max_value=10.0,
    )


def parse_fred_dfii10_csv(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Fallback official parser for FRED DFII10 CSV (strictly IS <= 2021-12-31, >=2022 discarded)."""
    text = payload.decode("utf-8-sig", errors="strict")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or len(reader.fieldnames) < 2:
        raise RuntimeError(f"[fred_dfii10] Unexpected header: {reader.fieldnames}")
    date_col = reader.fieldnames[0]
    val_col = reader.fieldnames[1]

    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for row in reader:
        raw_scanned += 1
        d_str = (row.get(date_col) or "").strip()
        v_str = (row.get(val_col) or "").strip()
        if not d_str:
            continue
        d_obj = date.fromisoformat(d_str)
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        if v_str in ("", ".", "N/A", "ND", "-"):
            missing_win += 1
            continue
        records.append((d_obj, float(v_str)))

    return _finalize_is_series(
        series_key="us_10y_real_yield_fred_dfii10",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-5.0,
        max_value=10.0,
    )


def fetch_and_build_w09_is_macro(
    *,
    w08_macro_parquet: Path = DEFAULT_W08_MACRO_PARQUET,
    verify_w08_sha256: Optional[str] = EXPECTED_W08_MACRO_PARQUET_SHA256,
    out_dir: Path = DEFAULT_W09_MACRO_DIR,
    manifest_path: Path = DEFAULT_W09_MANIFEST_PATH,
) -> Dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    if verify_w08_sha256 is not None:
        verify_sha256(w08_macro_parquet, verify_w08_sha256, raise_on_mismatch=True)

    # 1. Fetch primary official US 10Y Real Yield (Treasury first, FRED DFII10 fallback)
    source_used = "US_TREASURY_DAILY_REAL_YIELD_CURVE_10YR"
    source_urls: List[str] = []
    http_status: Any = {}
    try:
        yearly_payloads: Dict[int, bytes] = {}
        for yr in range(2014, 2022):
            url = (
                f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
                f"daily-treasury-rates.csv/{yr}/all?type=daily_treasury_real_yield_curve"
                f"&field_tdr_date_value={yr}&page&_format=csv"
            )
            code, body = http_get_verified(url, timeout_sec=30)
            source_urls.append(url)
            yearly_payloads[yr] = body
            http_status[str(yr)] = code
        df_real, st_real = parse_us_treasury_real_10y_csvs(yearly_payloads)
        provider_label = "US Department of the Treasury — Daily Treasury Real Yield Curve Rates (10 YR, Primary Official Source of FRED DFII10)"
    except Exception as exc_ust:
        fred_url = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=DFII10"
        code_f, body_f = http_get_verified(fred_url, timeout_sec=30)
        df_real, st_real = parse_fred_dfii10_csv(body_f)
        source_used = f"FRED_DFII10_FALLBACK (Treasury failed: {type(exc_ust).__name__})"
        source_urls = [fred_url]
        http_status = code_f
        provider_label = "Federal Reserve Bank of St. Louis FRED DFII10 (Fallback Official 10Y TIPS Real Yield)"

    real_csv_path = out_dir / "us_10y_real_yield_is.csv"
    real_csv_sha, real_csv_bytes = _write_pure_lf_csv(df_real, real_csv_path)

    # 2. Load read-only W08 IS macro Parquet and extract strictly the 3 reused series
    w08_df = pq.read_table(w08_macro_parquet).to_pandas()
    if int((w08_df["obs_date"].astype(str) >= "2022-01-01").sum()) != 0:
        raise RuntimeError("OOS contamination detected in W08 macro Parquet!")
    if int(w08_df["available_at_ts_ms"].max()) >= OOS_START_MS:
        raise RuntimeError("OOS timestamp detected in W08 macro Parquet!")

    long_frames: List[pd.DataFrame] = []
    series_entries: Dict[str, Dict[str, Any]] = {}

    df_real_l = df_real.copy()
    df_real_l.insert(0, "series_col", NEW_SERIES_COL)
    long_frames.append(df_real_l)
    series_entries[NEW_SERIES_COL] = {
        "series_key": "us_10y_real_yield",
        "origin": "NEW_W09_PRIMARY_OFFICIAL_FETCH",
        "source_mode": source_used,
        "provider": provider_label,
        "source_urls": source_urls,
        "http_status": http_status,
        "observation_frequency": "daily",
        "unit": "percent_per_annum",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(real_csv_path),
        "local_ssd_csv_bytes": real_csv_bytes,
        "local_ssd_csv_sha256": real_csv_sha,
        "stats": st_real,
    }

    for scol in REUSED_W08_SERIES:
        sub = w08_df[w08_df["series_col"] == scol][
            ["series_col", "obs_date", "value", "available_at_utc", "available_at_ts_ms"]
        ].sort_values("available_at_ts_ms", kind="mergesort").reset_index(drop=True)
        if len(sub) == 0:
            raise RuntimeError(f"Reused W08 series {scol} missing from {w08_macro_parquet}")
        ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
        if int(ts_arr.max()) >= OOS_START_MS:
            raise RuntimeError(f"OOS timestamp in reused W08 series {scol}")
        long_frames.append(sub)
        series_entries[scol] = {
            "series_key": scol,
            "origin": "REUSED_W08_FROZEN_IS_MACRO_CACHE",
            "reused_from_parquet": str(w08_macro_parquet),
            "reused_from_parquet_sha256": compute_sha256(w08_macro_parquet),
            "observation_frequency": "daily",
            "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
            "stats": {
                "oos_macro_rows_saved": 0,
                "is_total_rows_saved": int(len(sub)),
                "warmup_2014h2_rows": int((sub["obs_date"].astype(str) < "2015-01-01").sum()),
                "is_2015_2021_rows": int((sub["obs_date"].astype(str) >= "2015-01-01").sum()),
                "first_obs_date": str(sub["obs_date"].iloc[0]),
                "last_obs_date": str(sub["obs_date"].iloc[-1]),
                "max_available_at_ts_ms": int(ts_arr.max()),
                "value_min": float(sub["value"].min()),
                "value_p50": float(sub["value"].median()),
                "value_max": float(sub["value"].max()),
            },
        }

    # 3. Combine into W09 IS macro Parquet (local SSD only)
    combined_df = pd.concat(long_frames, ignore_index=True)
    combined_df["available_at_ts_ms"] = combined_df["available_at_ts_ms"].astype(np.int64)
    combined_df["value"] = combined_df["value"].astype(np.float64)
    if int((combined_df["obs_date"].astype(str) >= "2022-01-01").sum()) != 0:
        raise RuntimeError("OOS contamination blocked in combined W09 macro Parquet!")
    if int(combined_df["available_at_ts_ms"].max()) >= OOS_START_MS:
        raise RuntimeError("OOS available_at_ts_ms blocked in combined W09 macro Parquet!")

    pq_path = out_dir / "is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet"
    schema = pa.schema(
        [
            ("series_col", pa.string()),
            ("obs_date", pa.string()),
            ("value", pa.float64()),
            ("available_at_utc", pa.string()),
            ("available_at_ts_ms", pa.int64()),
        ]
    )
    tbl = pa.Table.from_pandas(combined_df, schema=schema, preserve_index=False)
    pq.write_table(tbl, pq_path, compression="zstd")
    pq_sha = compute_sha256(pq_path)
    pq_bytes = int(pq_path.stat().st_size)

    # Read back verification
    rb = pq.read_table(pq_path)
    assert rb.num_rows == len(combined_df)
    assert int(rb["available_at_ts_ms"].to_numpy(zero_copy_only=False).max()) < OOS_START_MS

    manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "oos_locked": True,
        "oos_macro_rows_saved": 0,
        "allow_synthetic_macro_fallback_in_production": False,
        "warmup_window": f"{WARMUP_START_DATE.isoformat()} .. {IS_END_DATE.isoformat()}",
        "is_window": f"{IS_START_DATE.isoformat()} .. {IS_END_DATE.isoformat()}",
        "max_available_at_ts_ms_global": int(combined_df["available_at_ts_ms"].max()),
        "oos_start_ms": int(OOS_START_MS),
        "local_ssd_macro_parquet_never_git_or_drive": {
            "path": str(pq_path),
            "size_bytes": pq_bytes,
            "sha256": pq_sha,
            "total_rows": int(len(combined_df)),
            "series_count": int(combined_df["series_col"].nunique()),
        },
        "series": series_entries,
    }
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    man_sha = write_strict_json(manifest_path, manifest, indent=2)
    print(
        f"[W09 MACRO IS OK] {NEW_SERIES_COL} ({source_used}, rows={st_real['is_total_rows_saved']}, "
        f"oos_discarded={st_real['oos_rows_discarded_ge_2022']}) + 3 W08 reused series -> "
        f"{pq_path.name} ({pq_bytes:,} B, {pq_sha[:16]}...) | manifest {man_sha[:16]}..."
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch US 10Y Real Yield IS & build W09 IS macro Parquet.")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_W09_MACRO_DIR)
    parser.add_argument("--manifest-path", type=Path, default=DEFAULT_W09_MANIFEST_PATH)
    args = parser.parse_args()
    fetch_and_build_w09_is_macro(out_dir=args.out_dir, manifest_path=args.manifest_path)


if __name__ == "__main__":
    main()
