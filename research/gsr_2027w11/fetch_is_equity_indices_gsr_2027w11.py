#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w11/fetch_is_equity_indices_gsr_2027w11.py

Order GSR-2027W11-S1-EQIDX-001 (Task W11_S1_1):
Fetch free, primary daily OHLC market data for Equity Indices US500 (S&P 500 ^GSPC)
and JP225 (Nikkei 225 ^N225) strictly for the IS window:
  - 2014-01-01..2014-12-31: Warmup ONLY (for causal SMA200 starting 2015-01-01)
  - 2015-01-01..2021-12-31: Official IS Analysis Window
  - >= 2022-01-01: IMMEDIATELY DISCARDED during parsing (oos_rows_saved == 0!)

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL BARRIER:
   - Any row with trade_date >= '2022-01-01' is immediately dropped during parsing,
     never saved, never aggregated.
   - Asserts oos_rows_saved == 0 and max(close_ts_ms) < OOS_START_MS (1640995200000)
     via gsr_audit_core.contracts.assert_is_only.
2. ZERO SYNTHETIC FABRICATION (FAIL-CLOSED):
   - Primary source: Yahoo Finance v8 Chart API (^GSPC / ^N225) via Python stdlib urllib.request
     with explicit User-Agent, timeout, and strict TLS verification.
   - Fallback source (only if Yahoo Finance fails): Stooq daily CSV (^spx / ^nkx).
   - If both fail, raise RuntimeError immediately with HTTP status, URLs, and manual CSV
     placement instructions. Never fabricate or synthesize prices.
3. LOCAL SSD ONLY FOR PARQUET:
   - Writes float64 Zstd Parquet strictly under C:\\GSR_EdgeDiscovery\\data\\parquet_is_indices\\
     (never in Git or Google Drive).
   - Writes lightweight SHA-256 manifest to research/gsr_2027w11/indices_parquet_is_manifest.json.
4. W08 SP500_CLOSE CROSS-CHECK:
   - Reconciles US500 (^GSPC) Close on 2014-07-01..2021-12-31 against W08 frozen sp500_close
     in C:\\GSR_EdgeDiscovery\\data\\macro_is\\gsr_2027w08\\is_2014h2_2021_macro_long_gsr_2027w08.parquet.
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
import re
import ssl
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gsr_audit_core.contracts import OOS_START_MS, assert_is_only
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import enforce_single_thread_env

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants
# =============================================================================
ORDER_ID = "GSR-2027W11-S1-EQIDX-001"
WEEK_ID = "GSR-2027W11"
CANDIDATE_ID = "GSR-EQIDX-001"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
WARMUP_START_DATE = date(2014, 1, 1)
IS_START_DATE = date(2015, 1, 1)
IS_END_DATE = date(2021, 12, 31)
OOS_START_DATE = date(2022, 1, 1)

DEFAULT_OUT_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_MANIFEST_PATH = REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"
DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
W08_MACRO_PARQUET_SHA256 = "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05"

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) GSR-EdgeDiscovery-Research/1.0"
)

SERIES_SPECS: Dict[str, Dict[str, Any]] = {
    "US500": {
        "symbol": "US500",
        "yahoo_ticker": "^GSPC",
        "stooq_ticker": "^spx",
        "primary_url": (
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC"
            "?period1=1388534400&period2=1640995200&interval=1d"
        ),
        "fallback_url": "https://stooq.com/q/d/l/?s=^spx&d1=20140101&d2=20211231&i=d",
        "currency": "USD",
        "session_tz": "America/New_York",
        "cash_open_local": "09:30",
        "cash_close_local": "16:00",
        "min_price": 500.0,
        "max_price": 10000.0,
        "parquet_filename": "US500_d1_is_2014_2021.parquet",
    },
    "JP225": {
        "symbol": "JP225",
        "yahoo_ticker": "^N225",
        "stooq_ticker": "^nkx",
        "primary_url": (
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EN225"
            "?period1=1388534400&period2=1640995200&interval=1d"
        ),
        "fallback_url": "https://stooq.com/q/d/l/?s=^nkx&d1=20140101&d2=20211231&i=d",
        "currency": "JPY",
        "session_tz": "Asia/Tokyo",
        "cash_open_local": "09:00",
        "cash_close_local": "15:00",
        "min_price": 5000.0,
        "max_price": 60000.0,
        "parquet_filename": "JP225_d1_is_2014_2021.parquet",
    },
}

OHLC_TOL = 1e-6


# =============================================================================
# 2. Local Inventory Scan (Informational Audit)
# =============================================================================
def scan_local_index_inventory(
    roots: Sequence[str] = (
        r"C:\GSR_EdgeDiscovery\data",
        r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery",
        r"G:\その他のパソコン",
    ),
) -> Dict[str, Any]:
    """
    Scan local SSD & Google Drive project folders for any pre-existing raw US500/JP225
    M1 or Tick CSVs. Records exact paths and sizes without reading or modifying any files.
    """
    pattern = re.compile(r"(us500|jp225|sp500|spx|gspc|n225|nikkei|nkx)", re.IGNORECASE)
    exts = {".csv", ".parquet", ".gz", ".zip"}
    scanned_roots: List[Dict[str, Any]] = []
    raw_intraday_matches: List[Dict[str, Any]] = []
    known_daily_cache_matches: List[Dict[str, Any]] = []

    for root_str in roots:
        root_p = Path(root_str)
        exists = root_p.exists()
        files_checked = 0
        if exists:
            for dirpath, _dirnames, filenames in os.walk(root_p):
                for fn in filenames:
                    files_checked += 1
                    p = Path(dirpath) / fn
                    if p.suffix.lower() not in exts:
                        continue
                    if not pattern.search(fn):
                        continue
                    try:
                        sz = int(p.stat().st_size)
                    except OSError:
                        sz = -1
                    entry = {"path": str(p), "size_bytes": sz}
                    # Distinguish W08 daily close cache / newly generated W11 daily parquet from raw M1/Tick CSVs
                    if "macro_is" in str(p).lower() or "parquet_is_indices" in str(p).lower():
                        known_daily_cache_matches.append(entry)
                    else:
                        raw_intraday_matches.append(entry)
        scanned_roots.append(
            {
                "root": root_str,
                "exists": exists,
                "files_checked": files_checked,
            }
        )

    return {
        "scanned_roots": scanned_roots,
        "raw_us500_jp225_intraday_csv_count": len(raw_intraday_matches),
        "raw_us500_jp225_intraday_matches": raw_intraday_matches,
        "known_daily_cache_matches": known_daily_cache_matches,
    }


# =============================================================================
# 3. Verified HTTP Download (Python stdlib urllib.request, Strict TLS)
# =============================================================================
def http_get_urllib(
    url: str,
    *,
    timeout_sec: int = 30,
    max_retries: int = 3,
    user_agent: str = DEFAULT_USER_AGENT,
) -> Tuple[int, bytes]:
    """
    Fetch URL via Python stdlib urllib.request with explicit User-Agent, timeout,
    and default strict TLS verification. Raises RuntimeError on non-200 or network error.
    """
    ctx = ssl.create_default_context()
    last_err = ""
    for attempt in range(1, max_retries + 1):
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": user_agent,
                "Accept": "application/json,text/csv,*/*",
            },
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec, context=ctx) as resp:
                status = int(getattr(resp, "status", 200))
                body = resp.read()
                if status == 200 and len(body) > 0:
                    return status, body
                last_err = f"HTTP {status} (bytes={len(body)})"
        except urllib.error.HTTPError as exc:
            last_err = f"HTTPError {exc.code}: {exc.reason}"
        except Exception as exc:  # noqa: BLE001
            last_err = f"{type(exc).__name__}: {exc}"
        if attempt < max_retries:
            time.sleep(1.5 * attempt)
    raise RuntimeError(f"HTTP fetch failed for {url} after {max_retries} attempts: {last_err}")


# =============================================================================
# 4. Strict Timestamp & OHLC Integrity Validation (OOS Physical Barrier)
# =============================================================================
def compute_session_timestamps(
    trade_d: date,
    session_tz_name: str,
    open_hm: str,
    close_hm: str,
) -> Tuple[int, str, int, str]:
    """
    Compute exact DST-aware UTC open_ts_ms and close_ts_ms for a local trading date.
    """
    tz = ZoneInfo(session_tz_name)
    oh, om = (int(x) for x in open_hm.split(":"))
    ch, cm = (int(x) for x in close_hm.split(":"))
    dt_open_local = datetime(trade_d.year, trade_d.month, trade_d.day, oh, om, 0, tzinfo=tz)
    dt_close_local = datetime(trade_d.year, trade_d.month, trade_d.day, ch, cm, 0, tzinfo=tz)
    dt_open_utc = dt_open_local.astimezone(timezone.utc)
    dt_close_utc = dt_close_local.astimezone(timezone.utc)
    open_ms = int(round(dt_open_utc.timestamp() * 1000))
    close_ms = int(round(dt_close_utc.timestamp() * 1000))
    if open_ms >= close_ms:
        raise RuntimeError(
            f"Invalid session timestamps on {trade_d} ({session_tz_name}): "
            f"open_ms={open_ms} >= close_ms={close_ms}"
        )
    return (
        open_ms,
        dt_open_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        close_ms,
        dt_close_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )


def validate_and_finalize_index_ohlc(
    *,
    symbol: str,
    spec: Dict[str, Any],
    records: List[Dict[str, Any]],
    raw_rows_scanned: int,
    pre_warmup_rows_discarded: int,
    oos_rows_discarded_ge_2022: int,
    null_ohlc_rows_dropped: List[str],
    allow_short_test_span: bool = False,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Validate strictly increasing unique trading dates, finite positive float64 OHLC,
    high >= max(open, close), low <= min(open, close), high >= low, and hard OOS
    barrier (< 2022-01-01 & max(close_ts_ms) < OOS_START_MS).
    Fail-Closed with RuntimeError on ANY integrity or OOS violation.
    """
    if not records:
        raise RuntimeError(f"[{symbol}] Zero valid IS OHLC records parsed (Fail-Closed).")

    min_p = float(spec["min_price"])
    max_p = float(spec["max_price"])
    session_tz = str(spec["session_tz"])
    open_hm = str(spec["cash_open_local"])
    close_hm = str(spec["cash_close_local"])

    seen_dates: set[date] = set()
    final_rows: List[Dict[str, Any]] = []
    ohlc_anomalies: List[Dict[str, Any]] = []

    for rec in records:
        d_obj: date = rec["trade_date"]
        if d_obj >= OOS_START_DATE:
            raise RuntimeError(
                f"[{symbol}] OOS CONTAMINATION BLOCKED inside finalize: trade_date={d_obj}"
            )
        if d_obj < WARMUP_START_DATE:
            raise RuntimeError(
                f"[{symbol}] Pre-warmup date slipped through: trade_date={d_obj}"
            )
        if d_obj in seen_dates:
            raise RuntimeError(f"[{symbol}] Duplicate trading date detected: {d_obj}")
        seen_dates.add(d_obj)

        o = float(rec["open"])
        h = float(rec["high"])
        l = float(rec["low"])
        c = float(rec["close"])
        v = float(rec.get("volume", 0.0))

        for fname, fval in (("open", o), ("high", h), ("low", l), ("close", c)):
            if (not math.isfinite(fval)) or fval <= 0.0:
                raise RuntimeError(
                    f"[{symbol}] Non-finite or non-positive {fname}={fval} on {d_obj} (Fail-Closed)."
                )
            if fval < min_p or fval > max_p:
                raise RuntimeError(
                    f"[{symbol}] Price {fname}={fval} outside sanity bounds [{min_p}, {max_p}] on {d_obj}."
                )
        if not math.isfinite(v) or v < 0.0:
            v = 0.0

        if h + OHLC_TOL < l:
            raise RuntimeError(
                f"[{symbol}] OHLC integrity failure on {d_obj}: high={h} < low={l} (Fail-Closed)."
            )
        oc_max = max(o, c)
        oc_min = min(o, c)
        if h + OHLC_TOL < oc_max or l - OHLC_TOL > oc_min:
            anom = {
                "trade_date": d_obj.isoformat(),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "reason": "high < max(open,close) or low > min(open,close)",
            }
            ohlc_anomalies.append(anom)
            raise RuntimeError(
                f"[{symbol}] OHLC envelope integrity failure on {d_obj}: "
                f"O={o}, H={h}, L={l}, C={c} (Fail-Closed)."
            )

        open_ms, open_utc, close_ms, close_utc = compute_session_timestamps(
            d_obj, session_tz, open_hm, close_hm
        )
        if close_ms >= OOS_START_MS or open_ms >= OOS_START_MS:
            raise RuntimeError(
                f"[{symbol}] OOS TIMESTAMP BLOCKED on {d_obj}: "
                f"open_ms={open_ms}, close_ms={close_ms} >= {OOS_START_MS}"
            )

        final_rows.append(
            {
                "symbol": symbol,
                "trade_date": d_obj.isoformat(),
                "open_utc": open_utc,
                "close_utc": close_utc,
                "open_ts_ms": int(open_ms),
                "close_ts_ms": int(close_ms),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": v,
            }
        )

    df = pd.DataFrame(final_rows).sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    # Strict monotonic timestamp and OOS barrier assertions
    open_arr = df["open_ts_ms"].to_numpy(dtype=np.int64)
    close_arr = df["close_ts_ms"].to_numpy(dtype=np.int64)
    assert_is_only(open_arr, allow_pre_is=True, context=f"indices_open:{symbol}")
    assert_is_only(close_arr, allow_pre_is=True, context=f"indices_close:{symbol}")
    if int(np.max(close_arr)) >= OOS_START_MS:
        raise RuntimeError(f"[{symbol}] max(close_ts_ms) >= OOS_START_MS!")
    if open_arr.size >= 2 and not bool(np.all(np.diff(open_arr) > 0)):
        raise RuntimeError(f"[{symbol}] open_ts_ms not strictly increasing!")
    if close_arr.size >= 2 and not bool(np.all(np.diff(close_arr) > 0)):
        raise RuntimeError(f"[{symbol}] close_ts_ms not strictly increasing!")
    if int((df["trade_date"] >= "2022-01-01").sum()) != 0:
        raise RuntimeError(f"[{symbol}] OOS trade_date >= 2022-01-01 present in finalized DataFrame!")

    warmup_2014_rows = int((df["trade_date"] < "2015-01-01").sum())
    is_2015_2021_rows = int((df["trade_date"] >= "2015-01-01").sum())
    if not allow_short_test_span:
        if warmup_2014_rows < 220:
            raise RuntimeError(
                f"[{symbol}] Insufficient 2014 warmup bars for SMA200: {warmup_2014_rows} < 220"
            )
        if is_2015_2021_rows < 1650:
            raise RuntimeError(
                f"[{symbol}] Insufficient 2015-2021 IS bars: {is_2015_2021_rows} < 1650"
            )

    closes = df["close"].to_numpy(dtype=np.float64)
    stats = {
        "raw_rows_scanned": int(raw_rows_scanned),
        "pre_warmup_rows_discarded": int(pre_warmup_rows_discarded),
        "oos_rows_discarded_ge_2022": int(oos_rows_discarded_ge_2022),
        "oos_rows_saved": 0,
        "null_ohlc_rows_dropped_count": int(len(null_ohlc_rows_dropped)),
        "null_ohlc_rows_dropped_dates": list(null_ohlc_rows_dropped),
        "ohlc_envelope_anomalies_count": int(len(ohlc_anomalies)),
        "total_rows_saved": int(len(df)),
        "warmup_2014_rows": int(warmup_2014_rows),
        "is_2015_2021_rows": int(is_2015_2021_rows),
        "first_trade_date": str(df["trade_date"].iloc[0]),
        "last_trade_date": str(df["trade_date"].iloc[-1]),
        "min_open_ts_ms": int(open_arr[0]),
        "max_close_ts_ms": int(close_arr[-1]),
        "close_min": round(float(np.min(closes)), 4),
        "close_p50": round(float(np.median(closes)), 4),
        "close_max": round(float(np.max(closes)), 4),
    }
    return df, stats


def parse_yahoo_daily_ohlc_json(
    payload: bytes,
    *,
    symbol: str,
    spec: Optional[Dict[str, Any]] = None,
    allow_short_test_span: bool = False,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Parse Yahoo Finance v8 chart JSON into strict IS-only float64 OHLC DataFrame.
    Drops any row >= 2022-01-01 immediately during parsing (zero OOS retention).
    """
    if spec is None:
        spec = SERIES_SPECS[symbol]
    obj = json.loads(payload.decode("utf-8"))
    chart = obj.get("chart") or {}
    results = chart.get("result") or []
    if not results:
        raise RuntimeError(f"[{symbol}] Empty Yahoo v8 chart result: {chart.get('error')}")
    res0 = results[0]
    timestamps = res0.get("timestamp") or []
    quote_list = (res0.get("indicators") or {}).get("quote") or []
    if not quote_list or not timestamps:
        raise RuntimeError(f"[{symbol}] Missing timestamp or quote payload in Yahoo v8 JSON.")
    q0 = quote_list[0]
    opens = q0.get("open") or []
    highs = q0.get("high") or []
    lows = q0.get("low") or []
    closes = q0.get("close") or []
    volumes = q0.get("volume") or [0.0] * len(timestamps)

    n = len(timestamps)
    if not (len(opens) == len(highs) == len(lows) == len(closes) == n):
        raise RuntimeError(
            f"[{symbol}] Mismatched Yahoo OHLC array lengths: "
            f"ts={n}, O={len(opens)}, H={len(highs)}, L={len(lows)}, C={len(closes)}"
        )

    tz = ZoneInfo(str(spec["session_tz"]))
    records: List[Dict[str, Any]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    null_dates: List[str] = []

    for idx in range(n):
        raw_scanned += 1
        d_obj = datetime.fromtimestamp(int(timestamps[idx]), tz=tz).date()
        # OOS PHYSICAL BARRIER FIRST — before inspecting or retaining OHLC
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue

        o_val, h_val, l_val, c_val = opens[idx], highs[idx], lows[idx], closes[idx]
        if o_val is None and h_val is None and l_val is None and c_val is None:
            null_dates.append(d_obj.isoformat())
            continue
        if o_val is None or h_val is None or l_val is None or c_val is None:
            raise RuntimeError(
                f"[{symbol}] Partial null OHLC on {d_obj}: "
                f"O={o_val}, H={h_val}, L={l_val}, C={c_val} (Fail-Closed)."
            )
        v_val = volumes[idx] if idx < len(volumes) and volumes[idx] is not None else 0.0
        records.append(
            {
                "trade_date": d_obj,
                "open": float(o_val),
                "high": float(h_val),
                "low": float(l_val),
                "close": float(c_val),
                "volume": float(v_val),
            }
        )

    return validate_and_finalize_index_ohlc(
        symbol=symbol,
        spec=spec,
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        null_ohlc_rows_dropped=null_dates,
        allow_short_test_span=allow_short_test_span,
    )


def parse_stooq_daily_ohlc_csv(
    payload: bytes,
    *,
    symbol: str,
    spec: Optional[Dict[str, Any]] = None,
    allow_short_test_span: bool = False,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Fallback parser for Stooq daily OHLC CSV (Date,Open,High,Low,Close[,Volume]).
    Enforces identical >= 2022-01-01 immediate discard and Fail-Closed OHLC checks.
    """
    if spec is None:
        spec = SERIES_SPECS[symbol]
    text = payload.decode("utf-8-sig", errors="strict")
    reader = csv.DictReader(io.StringIO(text))
    required_cols = {"Date", "Open", "High", "Low", "Close"}
    if not reader.fieldnames or not required_cols.issubset(set(reader.fieldnames)):
        raise RuntimeError(f"[{symbol}] Unexpected Stooq CSV header: {reader.fieldnames}")

    records: List[Dict[str, Any]] = []
    raw_scanned = 0
    pre_warmup = 0
    oos_discarded = 0
    null_dates: List[str] = []

    for row in reader:
        raw_scanned += 1
        d_str = (row.get("Date") or "").strip()
        if not d_str:
            continue
        d_obj = date.fromisoformat(d_str)
        if d_obj >= OOS_START_DATE:
            oos_discarded += 1
            continue
        if d_obj < WARMUP_START_DATE:
            pre_warmup += 1
            continue
        vals = [(row.get(k) or "").strip() for k in ("Open", "High", "Low", "Close")]
        if all(v == "" for v in vals):
            null_dates.append(d_obj.isoformat())
            continue
        if any(v == "" for v in vals):
            raise RuntimeError(f"[{symbol}] Partial blank OHLC in Stooq CSV on {d_obj}: {vals}")
        v_str = (row.get("Volume") or "").strip()
        v_val = float(v_str) if v_str != "" else 0.0
        records.append(
            {
                "trade_date": d_obj,
                "open": float(vals[0]),
                "high": float(vals[1]),
                "low": float(vals[2]),
                "close": float(vals[3]),
                "volume": v_val,
            }
        )

    return validate_and_finalize_index_ohlc(
        symbol=symbol,
        spec=spec,
        records=records,
        raw_rows_scanned=raw_scanned,
        pre_warmup_rows_discarded=pre_warmup,
        oos_rows_discarded_ge_2022=oos_discarded,
        null_ohlc_rows_dropped=null_dates,
        allow_short_test_span=allow_short_test_span,
    )


# =============================================================================
# 5. W08 Frozen sp500_close Cross-Check
# =============================================================================
def cross_check_us500_against_w08_sp500(
    us500_df: pd.DataFrame,
    w08_macro_parquet: Path = DEFAULT_W08_MACRO_PARQUET,
    *,
    verify_hash: bool = True,
) -> Dict[str, Any]:
    """
    Reconcile newly fetched US500 (^GSPC) Close on 2014-07-01..2021-12-31 against
    W08 frozen sp500_close series in is_2014h2_2021_macro_long_gsr_2027w08.parquet.
    """
    if verify_hash:
        verify_sha256(w08_macro_parquet, W08_MACRO_PARQUET_SHA256, raise_on_mismatch=True)
    w08_df = pd.read_parquet(w08_macro_parquet)
    sp = w08_df[w08_df["series_col"] == "sp500_close"][["obs_date", "value"]].copy()
    sp["obs_date"] = sp["obs_date"].astype(str)
    sp["value"] = sp["value"].astype(np.float64)

    sub_new = us500_df[us500_df["trade_date"] >= "2014-07-01"][["trade_date", "close"]].copy()
    merged = pd.merge(
        sp,
        sub_new,
        left_on="obs_date",
        right_on="trade_date",
        how="outer",
        indicator=True,
    )
    both = merged[merged["_merge"] == "both"].copy()
    w08_only = sorted(merged[merged["_merge"] == "left_only"]["obs_date"].dropna().astype(str).tolist())
    new_only = sorted(merged[merged["_merge"] == "right_only"]["trade_date"].dropna().astype(str).tolist())

    if len(both) == 0:
        raise RuntimeError("Zero overlapping dates between US500 and W08 sp500_close!")
    diffs = np.abs(both["value"].to_numpy(dtype=np.float64) - both["close"].to_numpy(dtype=np.float64))
    max_diff = float(np.max(diffs))
    p99_diff = float(np.percentile(diffs, 99))
    exact_1e6 = int(np.sum(diffs <= 1e-6))

    return {
        "w08_parquet_path": str(w08_macro_parquet),
        "w08_parquet_sha256": compute_sha256(w08_macro_parquet),
        "window_compared": "2014-07-01..2021-12-31",
        "w08_row_count": int(len(sp)),
        "new_us500_2014h2_2021_row_count": int(len(sub_new)),
        "matched_date_count": int(len(both)),
        "w08_only_dates": w08_only,
        "new_only_dates": new_only,
        "exact_match_within_1e6_count": exact_1e6,
        "max_abs_diff": round(max_diff, 8),
        "p99_abs_diff": round(p99_diff, 8),
        "parity_pass_1e4": bool(max_diff <= 1e-4 and len(w08_only) == 0 and len(new_only) == 0),
    }


# =============================================================================
# 6. Orchestrator: Fetch Both Indices, Save Zstd Parquet, Write Manifest
# =============================================================================
def fetch_all_is_equity_indices(
    *,
    out_dir: Path = DEFAULT_OUT_DIR,
    manifest_path: Path = DEFAULT_MANIFEST_PATH,
    w08_macro_parquet: Path = DEFAULT_W08_MACRO_PARQUET,
    scan_inventory: bool = True,
) -> Dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    inventory = scan_local_index_inventory() if scan_inventory else {"skipped": True}

    series_manifest: Dict[str, Any] = {}
    dfs: Dict[str, pd.DataFrame] = {}

    for sym, spec in SERIES_SPECS.items():
        primary_url = str(spec["primary_url"])
        fallback_url = str(spec["fallback_url"])
        source_used = ""
        url_used = ""
        http_status = -1
        primary_error: Optional[str] = None

        try:
            http_status, body = http_get_urllib(primary_url, timeout_sec=30, max_retries=3)
            df_sym, st_sym = parse_yahoo_daily_ohlc_json(body, symbol=sym, spec=spec)
            source_used = "YAHOO_FINANCE_V8_PRIMARY"
            url_used = primary_url
        except Exception as exc_primary:  # noqa: BLE001
            primary_error = f"{type(exc_primary).__name__}: {exc_primary}"
            try:
                http_status, body = http_get_urllib(fallback_url, timeout_sec=30, max_retries=3)
                df_sym, st_sym = parse_stooq_daily_ohlc_csv(body, symbol=sym, spec=spec)
                source_used = "STOOQ_CSV_FALLBACK"
                url_used = fallback_url
            except Exception as exc_fb:  # noqa: BLE001
                raise RuntimeError(
                    f"[{sym}] FAIL-CLOSED: Both primary ({primary_url}) and fallback ({fallback_url}) "
                    f"failed. primary_error={primary_error} | fallback_error={type(exc_fb).__name__}: {exc_fb}. "
                    f"Synthetic fallback is strictly forbidden. Place verified manual daily OHLC CSV "
                    f"(2014-01-01..2021-12-31) under {out_dir} and re-run with explicit Director approval."
                ) from exc_fb

        pq_path = out_dir / str(spec["parquet_filename"])
        table = pa.Table.from_pandas(df_sym, preserve_index=False)
        pq.write_table(table, pq_path, compression="zstd")

        pq_sha = compute_sha256(pq_path)
        pq_bytes = int(pq_path.stat().st_size)
        dfs[sym] = df_sym

        series_manifest[sym] = {
            "symbol": sym,
            "yahoo_ticker": spec["yahoo_ticker"],
            "stooq_ticker": spec["stooq_ticker"],
            "currency": spec["currency"],
            "session_tz": spec["session_tz"],
            "cash_open_local": spec["cash_open_local"],
            "cash_close_local": spec["cash_close_local"],
            "source_used": source_used,
            "source_url_used": url_used,
            "http_status": int(http_status),
            "primary_error_if_fallback": primary_error,
            "local_ssd_parquet_path": str(pq_path),
            "local_ssd_parquet_bytes": pq_bytes,
            "local_ssd_parquet_sha256": pq_sha,
            "compression": "zstd",
            "dtype_contract": "float64_ohlc_int64_epoch_ms",
            "stats": st_sym,
        }

    w08_cross_check = cross_check_us500_against_w08_sp500(
        dfs["US500"], w08_macro_parquet=w08_macro_parquet, verify_hash=True
    )

    max_close_all = max(
        int(series_manifest[s]["stats"]["max_close_ts_ms"]) for s in SERIES_SPECS
    )
    total_oos_discarded = sum(
        int(series_manifest[s]["stats"]["oos_rows_discarded_ge_2022"]) for s in SERIES_SPECS
    )
    if max_close_all >= OOS_START_MS:
        raise RuntimeError(f"Global OOS barrier breach: max_close_ts_ms={max_close_all} >= {OOS_START_MS}")

    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "script": "research/gsr_2027w11/fetch_is_equity_indices_gsr_2027w11.py",
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "is_window_contract": {
            "warmup_start_date": WARMUP_START_DATE.isoformat(),
            "is_start_date": IS_START_DATE.isoformat(),
            "is_end_date": IS_END_DATE.isoformat(),
            "oos_start_date_blocked": OOS_START_DATE.isoformat(),
            "oos_start_ms": int(OOS_START_MS),
            "oos_rows_saved": 0,
            "oos_rows_discarded_ge_2022_total": int(total_oos_discarded),
            "max_close_ts_ms_all_series": int(max_close_all),
            "synthetic_fallback_used": False,
        },
        "local_inventory_audit": inventory,
        "w08_sp500_close_cross_check": w08_cross_check,
        "series": series_manifest,
    }

    write_strict_json(manifest_path, manifest)
    # Verify pure LF on manifest
    raw_b = manifest_path.read_bytes()
    if b"\r" in raw_b:
        manifest_path.write_bytes(raw_b.replace(b"\r\n", b"\n"))
    return manifest


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Fetch IS-only US500 & JP225 daily OHLC Parquet + manifest.")
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    p.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST_PATH)
    p.add_argument("--w08-macro", type=Path, default=DEFAULT_W08_MACRO_PARQUET)
    p.add_argument("--skip-inventory-scan", action="store_true")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    m = fetch_all_is_equity_indices(
        out_dir=args.out_dir,
        manifest_path=args.manifest,
        w08_macro_parquet=args.w08_macro,
        scan_inventory=(not args.skip_inventory_scan),
    )
    print(
        f"[OK] {ORDER_ID} IS Equity Indices Parquet built | "
        f"US500={m['series']['US500']['stats']['total_rows_saved']} rows "
        f"(2014={m['series']['US500']['stats']['warmup_2014_rows']}, "
        f"IS={m['series']['US500']['stats']['is_2015_2021_rows']}) | "
        f"JP225={m['series']['JP225']['stats']['total_rows_saved']} rows "
        f"(2014={m['series']['JP225']['stats']['warmup_2014_rows']}, "
        f"IS={m['series']['JP225']['stats']['is_2015_2021_rows']}) | "
        f"W08_SP500_parity_max_diff={m['w08_sp500_close_cross_check']['max_abs_diff']} | "
        f"oos_rows_saved={m['is_window_contract']['oos_rows_saved']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
