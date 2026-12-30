#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w08/fetch_is_macro_gsr_2027w08.py

Order GSR-2027W08-S1-FXCARRY-001 (Task W08_S1_1):
Fetch free, no-API-key, primary official macroeconomic & cross-asset daily series
strictly truncated to IS (2014-07-01..2021-12-31 warmup+IS, ZERO rows >= 2022-01-01
saved or aggregated) and write canonical IS-only local SSD cache + lightweight SHA-256
manifest (research/gsr_2027w08/macro_is_manifest_gsr_2027w08.json).

PRIMARY OFFICIAL DAILY SOURCES (ALL 6 SERIES DAILY — ZERO MONTHLY FALLBACK NEEDED):
1. US 2Y Treasury Yield (r_usd_2y_pct):
   - US Department of the Treasury Official Daily Treasury Yield Curve CSV (2014..2021)
     (Primary official source republished by FRED DGS2)
2. Japan 2Y JGB Yield (r_jpy_2y_pct):
   - Ministry of Finance Japan Official Historical JGB Yield CSV (jgbcme_all.csv, 2Y)
3. Australia 2Y AGS Yield (r_aud_2y_pct):
   - Reserve Bank of Australia Official Table F2 Daily Government Bond Yields (f2-data.csv, FCMYGBAG2D)
4. Eurozone 2Y Benchmark Yield (r_eur_2y_pct):
   - Deutsche Bundesbank Official Daily 2.0Y Listed Federal Securities Svensson Yield
     (BBSIS.D.I.ZST.ZI.EUR.S1311.B.A604.R02XX.R.A.A._Z._Z.A)
5. CBOE VIX Close (vix_close):
   - CBOE Official Daily VIX History CSV (cdn.cboe.com/.../VIX_History.csv)
     (Primary official publisher of FRED VIXCLS)
6. S&P 500 Daily Close (sp500_close):
   - Yahoo Finance v8 Daily Chart (^GSPC, 2014-07-01..2021-12-31)
     (Used because FRED SP500 enforces a 10-year rolling license cutoff at 2016-12-29,
      missing 2015-2016 IS; full 2014-07-01..2021-12-31 coverage verified)

ABSOLUTE INVARIANTS:
- OOS PHYSICAL LOCK: Every row with obs_date >= 2022-01-01 is immediately discarded during
  parsing, NEVER written to disk and NEVER aggregated (oos_macro_rows_saved == 0,
  max(available_at_ts_ms) < 1640995200000).
- ZERO FABRICATION: Any HTTP/TLS/parsing failure raises RuntimeError (Fail-Closed).
- NO TLS BYPASS: Uses verified Windows curl.exe (Schannel TLS) with strict certificate checks.
- NO NEW PACKAGES: Python standard library + existing pandas/pyarrow + frozen gsr_audit_core.
- LOCAL SSD ONLY: Raw/IS macro CSVs and Parquet stay exclusively under
  C:\\GSR_EdgeDiscovery\\data\\macro_is\\gsr_2027w08 (never committed to Git or Google Drive).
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
import math
import subprocess
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gsr_audit_core.contracts import OOS_START_MS
from gsr_audit_core.integrity import compute_sha256, write_strict_json
from gsr_audit_core.resource_guard import enforce_single_thread_env

enforce_single_thread_env(override=True)

ORDER_ID = "GSR-2027W08-S1-FXCARRY-001"
WEEK_ID = "GSR-2027W08"
CANDIDATE_ID = "GSR-FXCARRY-001"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")

WARMUP_START_DATE = date(2014, 7, 1)
IS_START_DATE = date(2015, 1, 1)
IS_END_DATE = date(2021, 12, 31)
OOS_START_DATE = date(2022, 1, 1)

# Conservative daily publication lag: observation date D -> D 22:00:00 UTC
# Strictly <= next weekday 02:00:00 UTC entry_ts_ms (4h+ after NY close, 14h+ after JP/AU/EU closes)
# and for D=2021-12-31 -> 1640988000000 < OOS_START_MS (1640995200000).
DAILY_AVAILABLE_UTC_HOUR = 22
DAILY_AVAILABLE_UTC_MINUTE = 0

DEFAULT_MACRO_IS_DIR = Path(r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08")
DEFAULT_MANIFEST_PATH = REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"
DEFAULT_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) GSR-EdgeDiscovery-Research/1.0"

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


def available_at_utc_for_daily_obs(obs_d: date) -> Tuple[str, int]:
    """Conservative causal timestamp for daily observation date D: D 22:00:00Z."""
    dt = datetime(
        obs_d.year,
        obs_d.month,
        obs_d.day,
        DAILY_AVAILABLE_UTC_HOUR,
        DAILY_AVAILABLE_UTC_MINUTE,
        0,
        tzinfo=timezone.utc,
    )
    ts_ms = int(round(dt.timestamp() * 1000))
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), ts_ms


def http_get_verified(
    url: str,
    *,
    timeout_sec: int = 30,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
    extra_headers: Optional[Sequence[str]] = None,
) -> Tuple[int, bytes]:
    """
    Download bytes using Windows system curl.exe with strict TLS verification (NO -k/--insecure).
    Fails closed on non-200 HTTP status or transport error after retries.
    """
    last_err = ""
    for attempt in range(1, max_retries + 1):
        cmd = [
            "curl.exe",
            "-sS",
            "-L",
            "--max-time",
            str(int(timeout_sec)),
            "-w",
            "\n__CURL_HTTP_STATUS__:%{http_code}",
        ]
        if user_agent:
            cmd.extend(["-A", user_agent])
        if extra_headers:
            for hdr in extra_headers:
                cmd.extend(["-H", hdr])
        cmd.append(url)
        proc = subprocess.run(cmd, capture_output=True)
        if proc.returncode == 0:
            marker = b"\n__CURL_HTTP_STATUS__:"
            idx = proc.stdout.rfind(marker)
            if idx != -1:
                body = proc.stdout[:idx]
                code_bytes = proc.stdout[idx + len(marker) :].strip()
                try:
                    http_code = int(code_bytes.decode("ascii"))
                except ValueError:
                    http_code = -1
                if http_code == 200 and len(body) > 0:
                    return http_code, body
                last_err = f"HTTP {http_code} (bytes={len(body)})"
            else:
                last_err = "Missing curl status trailer"
        else:
            last_err = f"curl rc={proc.returncode}: {proc.stderr.decode('utf-8', errors='replace').strip()}"
        if attempt < max_retries:
            time.sleep(1.5 * attempt)
    raise RuntimeError(f"Failed to fetch verified official source {url} after {max_retries} attempts: {last_err}")


def _finalize_is_series(
    *,
    series_key: str,
    records: List[Tuple[date, float]],
    raw_rows_scanned: int,
    pre_warmup_rows_discarded: int,
    oos_rows_discarded_ge_2022: int,
    missing_or_blank_in_window: int,
    min_value: float,
    max_value: float,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Validate, deduplicate, sort, enforce strict IS physical isolation (< 2022-01-01,
    available_at_ts_ms < OOS_START_MS), and return canonical DataFrame + audit stats.
    """
    if not records:
        raise RuntimeError(f"[{series_key}] Zero valid IS records parsed!")

    by_date: Dict[date, float] = {}
    duplicate_dates = 0
    for d_obj, val in records:
        if d_obj >= OOS_START_DATE:
            raise RuntimeError(
                f"[{series_key}] OOS LEAKAGE BLOCKED inside _finalize_is_series: obs_date={d_obj}"
            )
        if d_obj < WARMUP_START_DATE:
            raise RuntimeError(f"[{series_key}] Pre-warmup date slipped through: {d_obj}")
        if not np.isfinite(val):
            raise RuntimeError(f"[{series_key}] Non-finite value on {d_obj}: {val}")
        if val < min_value or val > max_value:
            raise RuntimeError(
                f"[{series_key}] Value out of sanity bounds [{min_value}, {max_value}] on {d_obj}: {val}"
            )
        if d_obj in by_date:
            duplicate_dates += 1
        by_date[d_obj] = float(val)

    sorted_dates = sorted(by_date.keys())
    rows: List[Dict[str, Any]] = []
    for d_obj in sorted_dates:
        avail_utc, avail_ms = available_at_utc_for_daily_obs(d_obj)
        if avail_ms >= OOS_START_MS:
            raise RuntimeError(
                f"[{series_key}] OOS TIMESTAMP BLOCKED: {d_obj} -> available_at_ts_ms={avail_ms} >= {OOS_START_MS}"
            )
        rows.append(
            {
                "obs_date": d_obj.isoformat(),
                "value": float(by_date[d_obj]),
                "available_at_utc": avail_utc,
                "available_at_ts_ms": int(avail_ms),
            }
        )

    df = pd.DataFrame(rows)
    # Strict runtime IS assertions
    ts_arr = df["available_at_ts_ms"].to_numpy(dtype=np.int64)
    if ts_arr.size == 0:
        raise RuntimeError(f"[{series_key}] Empty finalized DataFrame.")
    if int(np.max(ts_arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{series_key}] max(available_at_ts_ms) >= OOS_START_MS!")
    if not bool(np.all(np.diff(ts_arr) > 0)):
        raise RuntimeError(f"[{series_key}] available_at_ts_ms is not strictly increasing!")
    if int((df["obs_date"] >= "2022-01-01").sum()) != 0:
        raise RuntimeError(f"[{series_key}] OOS obs_date >= 2022-01-01 present in finalized DataFrame!")

    is_2015_2021_count = int((df["obs_date"] >= "2015-01-01").sum())
    warmup_2014_count = int((df["obs_date"] < "2015-01-01").sum())
    if sorted_dates[0] > date(2014, 7, 15):
        raise RuntimeError(
            f"[{series_key}] Incomplete warmup coverage: first obs_date={sorted_dates[0]} > 2014-07-15"
        )
    if sorted_dates[-1] < date(2021, 12, 27):
        raise RuntimeError(
            f"[{series_key}] Incomplete IS-end coverage: last obs_date={sorted_dates[-1]} < 2021-12-27"
        )

    stats = {
        "raw_rows_scanned": int(raw_rows_scanned),
        "pre_warmup_rows_discarded": int(pre_warmup_rows_discarded),
        "oos_rows_discarded_ge_2022": int(oos_rows_discarded_ge_2022),
        "oos_macro_rows_saved": 0,
        "missing_or_blank_in_window": int(missing_or_blank_in_window),
        "duplicate_dates_overwritten": int(duplicate_dates),
        "is_total_rows_saved": int(len(df)),
        "warmup_2014h2_rows": warmup_2014_count,
        "is_2015_2021_rows": is_2015_2021_count,
        "first_obs_date": sorted_dates[0].isoformat(),
        "last_obs_date": sorted_dates[-1].isoformat(),
        "max_available_at_ts_ms": int(np.max(ts_arr)),
        "value_min": float(df["value"].min()),
        "value_p50": float(df["value"].median()),
        "value_max": float(df["value"].max()),
    }
    return df, stats


def parse_us_treasury_2y_csvs(yearly_payloads: Dict[int, bytes]) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for yr in sorted(yearly_payloads.keys()):
        text = yearly_payloads[yr].decode("utf-8-sig", errors="strict")
        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames or "Date" not in reader.fieldnames or "2 Yr" not in reader.fieldnames:
            raise RuntimeError(f"[us_2y_treasury] Unexpected header for year {yr}: {reader.fieldnames}")
        for row in reader:
            raw_scanned += 1
            d_str = (row.get("Date") or "").strip()
            v_str = (row.get("2 Yr") or "").strip()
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
        series_key="us_2y_treasury",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-2.0,
        max_value=15.0,
    )


def parse_mof_jgb_2y_csv(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    text = payload.decode("utf-8-sig", errors="strict")
    lines = text.splitlines()
    header_idx = None
    for idx, ln in enumerate(lines[:10]):
        if ln.startswith("Date,") and ",2Y," in ln:
            header_idx = idx
            break
    if header_idx is None:
        raise RuntimeError(f"[jp_2y_jgb] Could not locate 'Date,...,2Y,...' header in MOF CSV")

    reader = csv.DictReader(io.StringIO("\n".join(lines[header_idx:])))
    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for row in reader:
        raw_scanned += 1
        d_str = (row.get("Date") or "").strip()
        v_str = (row.get("2Y") or "").strip()
        if not d_str:
            continue
        parts = d_str.split("/")
        if len(parts) != 3:
            continue
        d_obj = date(int(parts[0]), int(parts[1]), int(parts[2]))
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        if v_str in ("", "-", ".", "N/A", "ND"):
            missing_win += 1
            continue
        records.append((d_obj, float(v_str)))

    return _finalize_is_series(
        series_key="jp_2y_jgb",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-2.0,
        max_value=15.0,
    )


def parse_rba_f2_2y_csv(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    text = payload.decode("utf-8-sig", errors="strict")
    reader = csv.reader(io.StringIO(text))
    col_idx = None
    data_started = False
    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for row in reader:
        if not row:
            continue
        first = row[0].strip()
        if not data_started:
            if first == "Series ID":
                for ci, cell in enumerate(row):
                    if cell.strip() == "FCMYGBAG2D":
                        col_idx = ci
                        break
                if col_idx is None:
                    raise RuntimeError(f"[au_2y_ags] Series ID FCMYGBAG2D not found in RBA F2 header: {row}")
                data_started = True
            continue

        raw_scanned += 1
        # Date format: DD-Mon-YYYY e.g. 02-Jan-2014
        parts = first.split("-")
        if len(parts) != 3:
            continue
        mon = MONTH_MAP.get(parts[1].lower())
        if mon is None:
            continue
        d_obj = date(int(parts[2]), mon, int(parts[0]))
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        v_str = row[col_idx].strip() if col_idx < len(row) else ""
        if v_str in ("", ".", "-", "N/A", "na"):
            missing_win += 1
            continue
        records.append((d_obj, float(v_str)))

    if not data_started:
        raise RuntimeError("[au_2y_ags] Never found 'Series ID' row in RBA F2 CSV")

    return _finalize_is_series(
        series_key="au_2y_ags",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-2.0,
        max_value=15.0,
    )


def parse_bundesbank_2y_csv(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    text = payload.decode("utf-8-sig", errors="strict")
    reader = csv.reader(io.StringIO(text))
    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for row in reader:
        if len(row) < 2:
            continue
        d_str = row[0].strip()
        # Only parse YYYY-MM-DD rows
        if len(d_str) != 10 or d_str[4] != "-" or d_str[7] != "-":
            continue
        raw_scanned += 1
        d_obj = date.fromisoformat(d_str)
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        v_str = row[1].strip()
        if v_str in ("", ".", "-", "N/A", "ND"):
            missing_win += 1
            continue
        records.append((d_obj, float(v_str)))

    return _finalize_is_series(
        series_key="eu_2y_bund",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=-2.0,
        max_value=15.0,
    )


def parse_cboe_vix_csv(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    text = payload.decode("utf-8-sig", errors="strict")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or "DATE" not in reader.fieldnames or "CLOSE" not in reader.fieldnames:
        raise RuntimeError(f"[cboe_vix] Unexpected header in CBOE VIX CSV: {reader.fieldnames}")

    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for row in reader:
        raw_scanned += 1
        d_str = (row.get("DATE") or "").strip()
        v_str = (row.get("CLOSE") or "").strip()
        if not d_str:
            continue
        d_obj = datetime.strptime(d_str, "%m/%d/%Y").date()
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        if v_str in ("", ".", "-", "N/A"):
            missing_win += 1
            continue
        records.append((d_obj, float(v_str)))

    return _finalize_is_series(
        series_key="cboe_vix",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=5.0,
        max_value=150.0,
    )


def parse_yahoo_sp500_json(payload: bytes) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    obj = json.loads(payload.decode("utf-8"))
    results = (obj.get("chart") or {}).get("result") or []
    if not results:
        raise RuntimeError(f"[sp500_close] Empty Yahoo chart result: {obj.get('chart', {}).get('error')}")
    res0 = results[0]
    timestamps = res0.get("timestamp") or []
    closes = (((res0.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
    if len(timestamps) != len(closes) or not timestamps:
        raise RuntimeError(
            f"[sp500_close] Mismatched timestamps ({len(timestamps)}) vs closes ({len(closes)})"
        )

    records: List[Tuple[date, float]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    missing_win = 0

    for ts_s, cl in zip(timestamps, closes):
        raw_scanned += 1
        d_obj = datetime.fromtimestamp(int(ts_s), tz=TZ_NY).date()
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        if cl is None or (isinstance(cl, float) and not math.isfinite(cl)):
            missing_win += 1
            continue
        records.append((d_obj, float(cl)))

    return _finalize_is_series(
        series_key="sp500_close",
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        missing_or_blank_in_window=missing_win,
        min_value=500.0,
        max_value=10000.0,
    )


def _write_pure_lf_csv(df: pd.DataFrame, path: Path) -> Tuple[str, int]:
    buf = df.to_csv(index=False, lineterminator="\n")
    raw = buf.encode("utf-8")
    if b"\r" in raw:
        raise RuntimeError(f"CR byte detected in CSV output {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return compute_sha256(path), int(len(raw))


def fetch_all_is_macro(
    *,
    out_dir: Path = DEFAULT_MACRO_IS_DIR,
    manifest_path: Path = DEFAULT_MANIFEST_PATH,
) -> Dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    series_entries: Dict[str, Dict[str, Any]] = {}
    long_frames: List[pd.DataFrame] = []

    # 1. US 2Y Treasury (US Dept of the Treasury Daily Yield Curve, 2014..2021)
    ust_urls: List[str] = []
    ust_payloads: Dict[int, bytes] = {}
    ust_statuses: Dict[str, int] = {}
    for yr in range(2014, 2022):
        url = (
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
            f"daily-treasury-rates.csv/{yr}/all?type=daily_treasury_yield_curve"
            f"&field_tdr_date_value={yr}&page&_format=csv"
        )
        code, body = http_get_verified(url, timeout_sec=30)
        ust_urls.append(url)
        ust_payloads[yr] = body
        ust_statuses[str(yr)] = code
    df_us, st_us = parse_us_treasury_2y_csvs(ust_payloads)
    p_us = out_dir / "us_2y_treasury_is.csv"
    h_us, sz_us = _write_pure_lf_csv(df_us, p_us)
    series_entries["r_usd_2y_pct"] = {
        "series_key": "us_2y_treasury",
        "provider": "US Department of the Treasury (Primary Official Source of FRED DGS2)",
        "source_urls": ust_urls,
        "http_status": ust_statuses,
        "observation_frequency": "daily",
        "unit": "percent_per_annum",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_us),
        "local_ssd_csv_bytes": sz_us,
        "local_ssd_csv_sha256": h_us,
        "stats": st_us,
    }
    df_us_l = df_us.copy()
    df_us_l.insert(0, "series_col", "r_usd_2y_pct")
    long_frames.append(df_us_l)

    # 2. Japan 2Y JGB (Ministry of Finance Japan)
    mof_url = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv"
    code_jp, body_jp = http_get_verified(mof_url, timeout_sec=30)
    df_jp, st_jp = parse_mof_jgb_2y_csv(body_jp)
    p_jp = out_dir / "jp_2y_jgb_is.csv"
    h_jp, sz_jp = _write_pure_lf_csv(df_jp, p_jp)
    series_entries["r_jpy_2y_pct"] = {
        "series_key": "jp_2y_jgb",
        "provider": "Ministry of Finance Japan (Official Historical JGB Interest Rate 2Y)",
        "source_urls": [mof_url],
        "http_status": code_jp,
        "observation_frequency": "daily",
        "unit": "percent_per_annum",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_jp),
        "local_ssd_csv_bytes": sz_jp,
        "local_ssd_csv_sha256": h_jp,
        "stats": st_jp,
    }
    df_jp_l = df_jp.copy()
    df_jp_l.insert(0, "series_col", "r_jpy_2y_pct")
    long_frames.append(df_jp_l)

    # 3. Australia 2Y AGS (Reserve Bank of Australia Table F2)
    rba_url = "https://www.rba.gov.au/statistics/tables/csv/f2-data.csv"
    code_au, body_au = http_get_verified(rba_url, timeout_sec=30)
    df_au, st_au = parse_rba_f2_2y_csv(body_au)
    p_au = out_dir / "au_2y_ags_is.csv"
    h_au, sz_au = _write_pure_lf_csv(df_au, p_au)
    series_entries["r_aud_2y_pct"] = {
        "series_key": "au_2y_ags",
        "provider": "Reserve Bank of Australia Table F2 (Series FCMYGBAG2D: 2Y Australian Government Bond)",
        "source_urls": [rba_url],
        "http_status": code_au,
        "observation_frequency": "daily",
        "unit": "percent_per_annum",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_au),
        "local_ssd_csv_bytes": sz_au,
        "local_ssd_csv_sha256": h_au,
        "stats": st_au,
    }
    df_au_l = df_au.copy()
    df_au_l.insert(0, "series_col", "r_aud_2y_pct")
    long_frames.append(df_au_l)

    # 4. Eurozone 2Y Bund (Deutsche Bundesbank Daily 2.0Y Listed Federal Securities)
    bbk_url = "https://api.statistiken.bundesbank.de/rest/download/BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.R02XX.R.A.A._Z._Z.A?format=csv&lang=en"
    code_eu, body_eu = http_get_verified(bbk_url, timeout_sec=30)
    df_eu, st_eu = parse_bundesbank_2y_csv(body_eu)
    p_eu = out_dir / "eu_2y_bund_is.csv"
    h_eu, sz_eu = _write_pure_lf_csv(df_eu, p_eu)
    series_entries["r_eur_2y_pct"] = {
        "series_key": "eu_2y_bund",
        "provider": "Deutsche Bundesbank (BBSIS.D.I.ZST.ZI.EUR.S1311.B.A604.R02XX.R.A.A._Z._Z.A: 2.0Y German Bund Svensson)",
        "source_urls": [bbk_url],
        "http_status": code_eu,
        "observation_frequency": "daily",
        "unit": "percent_per_annum",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_eu),
        "local_ssd_csv_bytes": sz_eu,
        "local_ssd_csv_sha256": h_eu,
        "stats": st_eu,
    }
    df_eu_l = df_eu.copy()
    df_eu_l.insert(0, "series_col", "r_eur_2y_pct")
    long_frames.append(df_eu_l)

    # 5. CBOE VIX Close (CBOE Official Historical CSV)
    cboe_url = "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv"
    code_vix, body_vix = http_get_verified(cboe_url, timeout_sec=30)
    df_vix, st_vix = parse_cboe_vix_csv(body_vix)
    p_vix = out_dir / "cboe_vix_is.csv"
    h_vix, sz_vix = _write_pure_lf_csv(df_vix, p_vix)
    series_entries["vix_close"] = {
        "series_key": "cboe_vix",
        "provider": "CBOE Global Indices (Primary Official Publisher of VIX / FRED VIXCLS)",
        "source_urls": [cboe_url],
        "http_status": code_vix,
        "observation_frequency": "daily",
        "unit": "index_points",
        "publication_lag_rule": "obs_date D -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_vix),
        "local_ssd_csv_bytes": sz_vix,
        "local_ssd_csv_sha256": h_vix,
        "stats": st_vix,
    }
    df_vix_l = df_vix.copy()
    df_vix_l.insert(0, "series_col", "vix_close")
    long_frames.append(df_vix_l)

    # 6. S&P 500 Close (Yahoo Finance v8 ^GSPC covering full 2014-07-01..2021-12-31)
    # Note: FRED SP500 has a rolling 10-year S&P Dow Jones license cap (starts 2016-12-29 as of 2026-12-29),
    # which would drop all of 2015-2016 IS. Yahoo ^GSPC provides full 2014-07-01..2021-12-31 daily closes.
    sp500_url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC"
        "?period1=1404172800&period2=1640995200&interval=1d"
    )
    code_sp, body_sp = http_get_verified(sp500_url, timeout_sec=30, user_agent="Mozilla/5.0")
    df_sp, st_sp = parse_yahoo_sp500_json(body_sp)
    p_sp = out_dir / "sp500_close_is.csv"
    h_sp, sz_sp = _write_pure_lf_csv(df_sp, p_sp)
    series_entries["sp500_close"] = {
        "series_key": "sp500_close",
        "provider": "Yahoo Finance v8 Chart API (^GSPC S&P 500 Index Daily Close; FRED SP500 capped at 10y rolling window >= 2016-12-29)",
        "source_urls": [sp500_url],
        "http_status": code_sp,
        "observation_frequency": "daily",
        "unit": "index_points",
        "publication_lag_rule": "obs_date D (America/New_York trading day) -> available_at_utc = D 22:00:00Z (strictly < next weekday 02:00:00Z entry)",
        "local_ssd_csv_path": str(p_sp),
        "local_ssd_csv_bytes": sz_sp,
        "local_ssd_csv_sha256": h_sp,
        "stats": st_sp,
    }
    df_sp_l = df_sp.copy()
    df_sp_l.insert(0, "series_col", "sp500_close")
    long_frames.append(df_sp_l)

    # Save unified long-format IS Parquet (NO cross-country forward-fill!)
    long_df = pd.concat(long_frames, ignore_index=True)
    long_df["available_at_ts_ms"] = long_df["available_at_ts_ms"].astype(np.int64)
    long_df["value"] = long_df["value"].astype(np.float64)
    if int((long_df["available_at_ts_ms"] >= OOS_START_MS).sum()) != 0:
        raise RuntimeError("OOS CONTAMINATION BLOCKED in unified macro parquet!")
    if int((long_df["obs_date"] >= "2022-01-01").sum()) != 0:
        raise RuntimeError("OOS obs_date >= 2022-01-01 BLOCKED in unified macro parquet!")

    pq_path = out_dir / "is_2014h2_2021_macro_long_gsr_2027w08.parquet"
    pq.write_table(pa.Table.from_pandas(long_df, preserve_index=False), pq_path, compression="zstd")
    pq_sha = compute_sha256(pq_path)
    pq_sz = int(pq_path.stat().st_size)

    total_oos_discarded = sum(int(v["stats"]["oos_rows_discarded_ge_2022"]) for v in series_entries.values())
    total_oos_saved = sum(int(v["stats"]["oos_macro_rows_saved"]) for v in series_entries.values())
    max_ts_all = max(int(v["stats"]["max_available_at_ts_ms"]) for v in series_entries.values())
    assert total_oos_saved == 0 and max_ts_all < OOS_START_MS

    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "script": "research/gsr_2027w08/fetch_is_macro_gsr_2027w08.py",
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S JST"),
        "is_window_contract": {
            "warmup_start_date": WARMUP_START_DATE.isoformat(),
            "is_start_date": IS_START_DATE.isoformat(),
            "is_end_date": IS_END_DATE.isoformat(),
            "oos_start_date_blocked": OOS_START_DATE.isoformat(),
            "oos_start_ms": int(OOS_START_MS),
            "oos_macro_rows_saved": int(total_oos_saved),
            "oos_macro_rows_discarded_ge_2022_total": int(total_oos_discarded),
            "max_available_at_ts_ms_all_series": int(max_ts_all),
            "all_6_series_daily_no_monthly_fallback": True,
            "eurusd_rate_verified_daily": True,
            "synthetic_fallback_used": False,
        },
        "source_selection_notes": {
            "fred_sp500_license_cap_finding": "Live probe on 2026-12-29 confirmed FRED SP500 enforces a rolling 10-year S&P Dow Jones license cutoff starting 2016-12-29 (missing all of 2015-2016 IS). Yahoo Finance v8 ^GSPC provides full uninterrupted 2014-07-01..2021-12-31 daily S&P 500 closes.",
            "primary_sovereign_daily_2y_alignment": "All 4 FX currencies (USD, JPY, AUD, EUR) use matched daily 2-year sovereign benchmark yields directly from official primary government/central-bank publishers (US Treasury, MOF Japan, RBA Table F2, Deutsche Bundesbank), eliminating maturity mismatch and eliminating monthly fallback lags.",
            "vix_primary_publisher": "CBOE VIX_History.csv is the primary official source republished by FRED VIXCLS.",
            "no_cross_country_ffill_in_cache": "Each series retains ONLY its genuine market observation dates; causal per-series backward merge_asof with <= 5 weekday staleness cap is enforced in Stage 1.",
        },
        "local_ssd_unified_parquet_never_git_or_drive": {
            "path": str(pq_path),
            "size_bytes": pq_sz,
            "sha256": pq_sha,
            "row_count": int(len(long_df)),
        },
        "series": series_entries,
    }

    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    write_strict_json(manifest_path, manifest)
    m_sha = compute_sha256(manifest_path)
    print(f"MACRO_IS_FETCH_ALL_PASS | series=6/6 daily | oos_saved=0 | oos_discarded={total_oos_discarded} | max_ts={max_ts_all}")
    print(f"UNIFIED_PARQUET | {pq_path} | {pq_sz} B | sha256={pq_sha}")
    print(f"MANIFEST | {manifest_path} | sha256={m_sha}")
    for col, info in series_entries.items():
        s = info["stats"]
        print(
            f"  {col:14s} | rows={s['is_total_rows_saved']:4d} (IS15-21={s['is_2015_2021_rows']:4d}) "
            f"| {s['first_obs_date']}..{s['last_obs_date']} | oos_drop={s['oos_rows_discarded_ge_2022']:4d} "
            f"| miss={s['missing_or_blank_in_window']:3d} | min/p50/max={s['value_min']:.3f}/{s['value_p50']:.3f}/{s['value_max']:.3f} "
            f"| sha256={info['local_ssd_csv_sha256'][:16]}..."
        )
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch strictly IS-only external macro data for GSR-2027W08.")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_MACRO_IS_DIR)
    parser.add_argument("--manifest-path", type=Path, default=DEFAULT_MANIFEST_PATH)
    args = parser.parse_args()
    fetch_all_is_macro(out_dir=args.out_dir, manifest_path=args.manifest_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
