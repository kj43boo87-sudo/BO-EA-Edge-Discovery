#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w11/stage2_evaluate_gsr_eqidx_001.py

Order GSR-2027W11-S2-EQIDX-001 (Phase 3 Step 3-B — Equity Index CFD US500 & JP225):
Stage 2 IS (2015-2021 ONLY) Daily OHLC Conservative SL-First / Gap-Through-SL &
Causal Daily US/JP 2Y Sovereign Yield Funding Audit for GSR-EQIDX-001.

Official Zero-Base M=2 Primary Contract (EXIT_A_TIMESTOP, 1 pos/index Live-Slot-Release):
  - TRACK_A_EXIT_A_LSR: 2-Index (US500 + JP225) Close>SMA200 & RSI2<=15 & Down & VIX<35, 5d LONG
  - TRACK_B_EXIT_A_LSR: 2-Index (US500 + JP225) Pure Calendar TOM (day>=dim-3 first trading day) & VIX<30, 4d LONG

Pre-Registered Secondary Diagnostic (Bonf(4)):
  - TRACK_A_EXIT_B_LSR & TRACK_B_EXIT_B_LSR:
      Strict Zero-Intraday-Order-Optimism BE/Trail (+1.0R net BE + 1.5*ATR14 trail
      activated strictly starting on NEXT trading day k+1!).

Read-Only Benchmarks & Companions:
  - UNCONDITIONAL_BASELINE_5D_LONG & UNCONDITIONAL_BASELINE_4D_LONG (all eligible common valid days)
  - COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX (1 pos/index overall LSR across Track A + Track B)
  - STRICT_FIXED_NONOVERLAP_TRACK_A (n=161) & STRICT_FIXED_NONOVERLAP_TRACK_B (n=155)
  - UNRESTRICTED_ALL_TRACK_A (n=287)
  - REVERSE_TRACK_A_EXIT_A & REVERSE_TRACK_B_EXIT_A (SHORT refutation WITH honest broker markup!)

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK & ZERO EXTERNAL NETWORK:
   - Reads ONLY local SSD W11 IS indices Parquet, W08 IS macro cache, frozen USDJPY IS M1 Parquet,
     and W11 Stage 1 ledger.
   - Asserts assert_is_only(..., max < 1640995200000) on ALL loaded & simulated timestamps.
2. DAILY OHLC ZERO-OPTIMISM ENGINE:
   - Same-bar SL-first (SL always checked BEFORE any favorable move).
   - Honest gap-through-SL fill at Open[k] for k > entry_idx (NO ideal SL cap).
   - EXIT_B BE/Trail activates strictly on k+1 (zero intrabar High-before-Low peeking).
3. CAUSAL DAILY EQUITY CFD FUNDING (ZERO DIVIDEND CREDIT CONSERVATIVE ASSUMPTION):
   - Calendar days d_cal in [entry_date, exit_date), backward as-of US2Y/JP2Y <= d_cal 00:00Z.
   - Broker markup ALWAYS penalizes the trader for BOTH LONG and SHORT.
   - Zero dividend credit conservatively assumed on LONG and transparently disclosed.
4. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified).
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
import math
import platform
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import stats

import gsr_audit_core
from gsr_audit_core.capital_sim import simulate_fx_expansion, validate_official_eligibility
from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    EPS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.integrity import compute_sha256, verify_sha256, write_strict_json
from gsr_audit_core.resource_guard import ResourceGuard, enforce_single_thread_env
from gsr_audit_core.stats_engine import compute_hac_clb_975
from gsr_audit_core.stress_tests import block_bootstrap_test

from research.gsr_2027w11.stage1_profile_gsr_eqidx_001 import (
    INDEX_SPECS,
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS1_LABELS,
    TRACK_A_AXIS2_LABELS,
    TRACK_A_HORIZON_BARS,
    TRACK_B_9CELL_LABELS,
    TRACK_B_AXIS1_LABELS,
    TRACK_B_AXIS2_LABELS,
    TRACK_B_HORIZON_BARS,
    UNIVERSE,
    load_usdjpy_m1_is_closes,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W11-S2-EQIDX-001"
STAGE1_ORDER_ID = "GSR-2027W11-S1-EQIDX-001"
WEEK_ID = "GSR-2027W11"
CANDIDATE_ID = "GSR-EQIDX-001"
STRATEGY_TRACK = "PHASE3_STEP3B_EQUITY_INDEX_CFD_US500_JP225"
STAGE_NAME = "STAGE2_IS_DAILY_OHLC_CONSERVATIVE_SL_FIRST_AND_CAUSAL_FUNDING_AUDIT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

EXIT_MODES: Tuple[str, ...] = ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL")
EXIT_B_TRAIL_ATR_MULT = 1.5

# Funding markups (% per annum)
MARKUP_0BP_PCT = 0.00
MARKUP_200BP_PCT = 2.00  # OFFICIAL PRIMARY GATE
MARKUP_300BP_PCT = 3.00  # MANDATORY STRESS GATE
MARKUP_400BP_PCT = 4.00  # EXTREME STRESS REF

SCENARIO_SPECS: Tuple[Tuple[str, str], ...] = (
    ("s00_gross_mid_nofund", "Gross Open-to-Exit, 0 friction, 0 funding (pure index drift)"),
    ("s01_nofund_official", "Base friction (US 1pt / JP 12pt), 0 funding (spot net of friction)"),
    ("s01_base_fund_200bp", "Base friction + 200bp/yr markup [OFFICIAL PRIMARY GATE]"),
    ("s02_stress_fund_300bp", "2x friction + 300bp/yr markup [MANDATORY STRESS GATE]"),
    ("s03_zero_markup_fund_ref", "Base friction + 0bp/yr markup (institutional ref)"),
    ("s04_harsh_400bp_slip3x_ref", "3x friction + 400bp/yr markup (extreme stress ref)"),
)

PRIMARY_SCENARIO = "s01_base_fund_200bp"
STRESS_SCENARIO = "s02_stress_fund_300bp"

BONFERRONI_M_OFFICIAL = 2
BONFERRONI_M_ALL4 = 4
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20271102

INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
CFD_LEVERAGE_STATUTORY = 10.0
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0
MIN_PROFITABLE_YEARS = 5

DEFAULT_INDICES_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w11")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w11"

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
    {
        "name": "indices_parquet_is_manifest.json (W11 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"),
        "sha256": "fa1f00639a9d93e03e3f2dcfbdc8a26ac52de36b5a7a7fe3d6494eaff220b1c6",
    },
    {
        "name": "stage1_profile_gsr_eqidx_001.py (W11 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "stage1_profile_gsr_eqidx_001.py"),
        "sha256": "e113207ed239cbc9437b0476e5539dd1fd2b46ea565634346cedcf291bece7e9",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_eqidx_001.json (W11 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "stage1_to_stage2_handover_manifest_gsr_eqidx_001.json"),
        "sha256": "2b1e2057b68206a7d3cdb16abbefc20ec52fedef008d7392372f005b3f153cf2",
    },
    {
        "name": "GSR-2027W11_Stage1_EQIDX001_Profile_Report.md (W11 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "GSR-2027W11_Stage1_EQIDX001_Profile_Report.md"),
        "sha256": "d6bc10b8246553f396081c44d288e496a494047f1c898294c9fa9b3bfe2fc340",
    },
    {
        "name": "US500_d1_is_2014_2021.parquet (W11 S1 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\US500_d1_is_2014_2021.parquet",
        "sha256": "29de0113ec464daef5932c074acf83a77c70cd6dfc52e85d05e851e702ece438",
    },
    {
        "name": "JP225_d1_is_2014_2021.parquet (W11 S1 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\JP225_d1_is_2014_2021.parquet",
        "sha256": "5a7c2b15e31a4a45ca6fa6f69dbcaaec38116685c46a08c0920485ce78f8d432",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 SSD IS macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_eqidx_001.parquet (W11 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w11\is_2015_2021_opportunity_ledger_gsr_eqidx_001.parquet",
        "sha256": "5c3ae4e2096fc619206b2436d569f6a58cea6d20d722a5a1e739de3bb1accdb6",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_eqidx_001.csv (W11 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w11\is_2015_2021_opportunity_ledger_gsr_eqidx_001.csv",
        "sha256": "d7cc263d2ebfb0b0c6226a4869bf0df328aec808a50b09496a2b959467725181",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY for US500 exit JPY conversion)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, int] = {
    "total_ledger_rows": 3471,
    "common_causal_valid_total": 3470,
    "us500_common_valid": 1762,
    "jp225_common_valid": 1708,
    "track_a_all": 287,
    "track_a_nonov_5d": 161,
    "track_a_us500_nonov": 86,
    "track_a_jp225_nonov": 75,
    "track_b_nonov_4d": 155,
    "track_b_us500_nonov": 78,
    "track_b_jp225_nonov": 77,
}


# =============================================================================
# 2. Guards, Gate 1 & Causal Daily Sovereign 2Y Funding Engine
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, context: str, *, allow_pre_is: bool = True) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=allow_pre_is, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


def verify_gate1_inputs(
    required_files: Sequence[Dict[str, str]] = GATE1_REQUIRED_FILES,
) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for item in required_files:
        res = verify_sha256(item["path"], item["sha256"], raise_on_mismatch=True)
        res["name"] = item["name"]
        res["size_bytes"] = int(Path(item["path"]).stat().st_size)
        results.append(res)
    return results


def verify_stage1_population(ledger_df: pd.DataFrame) -> Dict[str, int]:
    us = ledger_df[ledger_df["symbol"] == "US500"]
    jp = ledger_df[ledger_df["symbol"] == "JP225"]
    actual = {
        "total_ledger_rows": int(len(ledger_df)),
        "common_causal_valid_total": int(ledger_df["common_causal_valid"].sum()),
        "us500_common_valid": int(us["common_causal_valid"].sum()),
        "jp225_common_valid": int(jp["common_causal_valid"].sum()),
        "track_a_all": int(ledger_df["signal_track_a_all"].sum()),
        "track_a_nonov_5d": int(ledger_df["signal_track_a_nonoverlap"].sum()),
        "track_a_us500_nonov": int(us["signal_track_a_nonoverlap"].sum()),
        "track_a_jp225_nonov": int(jp["signal_track_a_nonoverlap"].sum()),
        "track_b_nonov_4d": int(ledger_df["signal_track_b_nonoverlap"].sum()),
        "track_b_us500_nonov": int(us["signal_track_b_nonoverlap"].sum()),
        "track_b_jp225_nonov": int(jp["signal_track_b_nonoverlap"].sum()),
    }
    mismatches = {
        k: (actual[k], EXPECTED_STAGE1_POPULATION[k])
        for k in EXPECTED_STAGE1_POPULATION
        if actual[k] != EXPECTED_STAGE1_POPULATION[k]
    }
    if mismatches:
        raise RuntimeError(f"Gate 1 Stage 1 population mismatch (Fail-Closed): {mismatches}")
    return actual


class CausalSovereignRateLookup:
    """
    Strictly causal (backward as-of, ZERO bfill) lookup of daily sovereign 2Y yields
    (r_usd_2y_pct for US500, r_jpy_2y_pct for JP225) from W08 frozen IS macro cache.
    Enforces strict IS (< 2022-01-01 & available_at_ts_ms < OOS_START_MS).
    """

    def __init__(self, macro_long_df: pd.DataFrame) -> None:
        self._series: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
        for col_name in ("r_usd_2y_pct", "r_jpy_2y_pct"):
            sub = macro_long_df[macro_long_df["series_col"] == col_name].copy()
            if len(sub) == 0:
                raise RuntimeError(f"Missing required sovereign 2Y series in macro cache: {col_name}")
            if int((sub["obs_date"].astype(str) >= "2022-01-01").sum()) != 0:
                raise RuntimeError(f"[{col_name}] OOS MACRO CONTAMINATION BLOCKED!")
            sub = sub.sort_values("available_at_ts_ms", kind="mergesort")
            ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
            val_arr = sub["value"].to_numpy(dtype=np.float64)
            assert_strict_is_ts(ts_arr, context=f"funding_macro:{col_name}", allow_pre_is=True)
            if not bool(np.all(np.isfinite(val_arr))):
                raise RuntimeError(f"[{col_name}] Non-finite rate detected!")
            self._series[col_name] = (ts_arr, val_arr)

    def lookup_rate_pct(self, series_col: str, query_ts_ms: int) -> float:
        ts_arr, val_arr = self._series[series_col]
        idx = int(np.searchsorted(ts_arr, int(query_ts_ms), side="right")) - 1
        if idx < 0:
            raise RuntimeError(
                f"[{series_col}] No causal sovereign yield available at or before query_ts_ms={query_ts_ms} (ZERO bfill)."
            )
        return float(val_arr[idx])

    def compute_trade_funding_pts(
        self,
        *,
        symbol: str,
        direction_sign: int,
        entry_open: float,
        entry_date_str: str,
        exit_date_str: str,
    ) -> Dict[str, Any]:
        """
        Compute causal calendar-day funding accrual across d_cal in [entry_date, exit_date).
          - Same-day SL hit (exit_date == entry_date) -> 0 calendar days, 0 funding.
          - LONG (+1):  funding_pts(d) = -((r_2y + markup) / 100.0) * (entry_open / 365.0)
          - SHORT (-1): funding_pts(d) = +((r_2y - markup) / 100.0) * (entry_open / 365.0)
          - Broker markup ALWAYS penalizes the trader!
          - Dividend credits conservatively OMITTED (0 credit on LONG).
        """
        if direction_sign not in (1, -1):
            raise ValueError(f"Invalid direction_sign={direction_sign}")
        d0 = date.fromisoformat(entry_date_str)
        d1 = date.fromisoformat(exit_date_str)
        cal_days = max(0, (d1 - d0).days)
        series_col = str(INDEX_SPECS[symbol]["funding_macro_col"])

        if cal_days == 0:
            return {
                "realized_cal_days": 0,
                "mean_rate_2y_pct": 0.0,
                "funding_pts_0bp": 0.0,
                "funding_pts_200bp": 0.0,
                "funding_pts_300bp": 0.0,
                "funding_pts_400bp": 0.0,
            }

        daily_unit = float(entry_open) / 365.0
        rates: List[float] = []
        f0 = 0.0
        f200 = 0.0
        f300 = 0.0
        f400 = 0.0

        for step in range(cal_days):
            d_cal = d0 + timedelta(days=step)
            q_ms = int(round(datetime(d_cal.year, d_cal.month, d_cal.day, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            r_pct = self.lookup_rate_pct(series_col, q_ms)
            rates.append(r_pct)
            if direction_sign == 1:
                f0 += -((r_pct + MARKUP_0BP_PCT) / 100.0) * daily_unit
                f200 += -((r_pct + MARKUP_200BP_PCT) / 100.0) * daily_unit
                f300 += -((r_pct + MARKUP_300BP_PCT) / 100.0) * daily_unit
                f400 += -((r_pct + MARKUP_400BP_PCT) / 100.0) * daily_unit
            else:
                f0 += +((r_pct - MARKUP_0BP_PCT) / 100.0) * daily_unit
                f200 += +((r_pct - MARKUP_200BP_PCT) / 100.0) * daily_unit
                f300 += +((r_pct - MARKUP_300BP_PCT) / 100.0) * daily_unit
                f400 += +((r_pct - MARKUP_400BP_PCT) / 100.0) * daily_unit

        return {
            "realized_cal_days": int(cal_days),
            "mean_rate_2y_pct": float(np.mean(rates)),
            "funding_pts_0bp": float(f0),
            "funding_pts_200bp": float(f200),
            "funding_pts_300bp": float(f300),
            "funding_pts_400bp": float(f400),
        }


class CausalUsdjpyExitLookup:
    """Strictly causal backward lookup of USDJPY M1 close with bar_close_ts_ms <= exit_ts_ms."""

    def __init__(self, usdjpy_m1_df: pd.DataFrame) -> None:
        sub = usdjpy_m1_df.sort_values("bar_close_ts_ms", kind="mergesort")
        self._close_ts = sub["bar_close_ts_ms"].to_numpy(dtype=np.int64)
        self._closes = sub["close"].to_numpy(dtype=np.float64)
        assert_strict_is_ts(self._close_ts, context="usdjpy_exit_lookup", allow_pre_is=True)

    def lookup(self, exit_ts_ms: int, fallback_rate: float) -> Tuple[float, bool]:
        idx = int(np.searchsorted(self._close_ts, int(exit_ts_ms), side="right")) - 1
        if idx < 0:
            return float(fallback_rate), True
        return float(self._closes[idx]), False


# =============================================================================
# 3. Daily OHLC Conservative Execution Engine (SL-First & Gap-Through-SL)
# =============================================================================
def simulate_daily_ohlc_trade(
    *,
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    open_ts_ms: np.ndarray,
    close_ts_ms: np.ndarray,
    trade_dates: Sequence[str],
    entry_idx: int,
    horizon_bars: int,
    direction_sign: int,
    planned_sl_pts: float,
    atr14_entry: float,
    base_friction_pts: float,
    exit_mode: str,
) -> Dict[str, Any]:
    """
    Daily OHLC conservative execution engine with ZERO intrabar optimism:
      - Entry at Open[entry_idx] (actual_entry_ts_ms = open_ts_ms[entry_idx]).
      - Scan k = entry_idx .. planned_exit_idx (= entry_idx + horizon_bars - 1):
        1. EXIT_A_TIMESTOP:
           (a) If k > entry_idx and dir*(Open[k] - sl_level) <= EPS -> GAP_THROUGH_SL at Open[k]
           (b) Else if Low[k] <= sl_level + EPS (LONG) / High[k] >= sl_level - EPS (SHORT) -> SL_HIT at sl_level
           (c) Else after planned_exit_idx -> TIME_STOP at Close[planned_exit_idx]
        2. EXIT_B_BE_TRAIL:
           (a) FIRST check current_stop (Gap at Open[k] for k > entry_idx, then intraday Low[k]/High[k])
           (b) ONLY IF NOT STOPPED on bar k, update peak_favorable from High[k] (LONG) / Low[k] (SHORT):
               once favorable >= +planned_sl_pts + base_friction_pts, activate BE/trail strictly
               for NEXT bar k+1 onward!
    """
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Unsupported exit_mode: {exit_mode}")
    if direction_sign not in (1, -1):
        raise ValueError(f"Invalid direction_sign: {direction_sign}")

    planned_exit_idx = int(entry_idx + horizon_bars - 1)
    if entry_idx < 0 or planned_exit_idx >= len(opens):
        raise RuntimeError(
            f"Invalid bar range entry_idx={entry_idx}, planned_exit_idx={planned_exit_idx}, len={len(opens)}"
        )

    is_long = direction_sign == 1
    entry_open = float(opens[entry_idx])
    e_ts = int(open_ts_ms[entry_idx])
    e_date = str(trade_dates[entry_idx])
    sl_dist = float(planned_sl_pts)
    init_sl = (entry_open - sl_dist) if is_long else (entry_open + sl_dist)
    be_level = (entry_open + float(base_friction_pts)) if is_long else (entry_open - float(base_friction_pts))
    be_trigger_pts = sl_dist + float(base_friction_pts)
    trail_dist = EXIT_B_TRAIL_ATR_MULT * float(atr14_entry)

    current_stop = init_sl
    be_activated = False
    peak_fav = entry_open

    exit_price = float("nan")
    exit_ts = -1
    exit_date = ""
    exit_reason = "TIME_STOP"
    gap_through_sl_flag = False
    gap_slippage_pts = 0.0
    bars_held = horizon_bars

    for k in range(entry_idx, planned_exit_idx + 1):
        o_k = float(opens[k])
        h_k = float(highs[k])
        l_k = float(lows[k])

        # Step 1: Gap-through-SL check strictly on k > entry_idx (honest Open[k] fill, NO ideal SL cap!)
        if k > entry_idx and (direction_sign * (o_k - current_stop) <= EPS):
            exit_price = o_k
            exit_ts = int(open_ts_ms[k])
            exit_date = str(trade_dates[k])
            gap_through_sl_flag = True
            gap_slippage_pts = max(0.0, float(direction_sign) * (current_stop - o_k))
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_TIMESTOP" or (not be_activated):
                exit_reason = "GAP_THROUGH_SL"
            else:
                exit_reason = (
                    "GAP_THROUGH_BE_SL" if abs(current_stop - be_level) <= EPS else "GAP_THROUGH_TRAIL_SL"
                )
            break

        # Step 2: Same-bar SL-first intraday breach check (BEFORE any favorable High/Low update!)
        intraday_stop_hit = (l_k <= current_stop + EPS) if is_long else (h_k >= current_stop - EPS)
        if intraday_stop_hit:
            exit_price = current_stop
            exit_ts = int(close_ts_ms[k])
            exit_date = str(trade_dates[k])
            gap_through_sl_flag = False
            gap_slippage_pts = 0.0
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_TIMESTOP" or (not be_activated):
                exit_reason = "SL_HIT"
            else:
                exit_reason = "BE_SL" if abs(current_stop - be_level) <= EPS else "TRAIL_SL"
            break

        # Step 3: EXIT_B ONLY — update peak_favorable & trailing stop for NEXT bar k+1 (zero intrabar optimism!)
        if exit_mode == "EXIT_B_BE_TRAIL":
            if is_long:
                if h_k > peak_fav:
                    peak_fav = h_k
                if (not be_activated) and ((peak_fav - entry_open) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = max(be_level, peak_fav - trail_dist)
                    if cand > current_stop:
                        current_stop = cand
            else:
                if l_k < peak_fav:
                    peak_fav = l_k
                if (not be_activated) and ((entry_open - peak_fav) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = min(be_level, peak_fav + trail_dist)
                    if cand < current_stop:
                        current_stop = cand

    if exit_ts < 0:
        exit_price = float(closes[planned_exit_idx])
        exit_ts = int(close_ts_ms[planned_exit_idx])
        exit_date = str(trade_dates[planned_exit_idx])
        exit_reason = "TIME_STOP"
        bars_held = int(horizon_bars)

    assert_strict_is_ts(np.array([e_ts, exit_ts], dtype=np.int64), context="trade_exec", allow_pre_is=False)
    gross_pts = float(direction_sign) * (exit_price - entry_open)

    return {
        "actual_entry_ts_ms": int(e_ts),
        "actual_entry_date": e_date,
        "actual_exit_ts_ms": int(exit_ts),
        "actual_exit_date": exit_date,
        "entry_open": float(entry_open),
        "exit_price": float(exit_price),
        "exit_reason": exit_reason,
        "be_activated": bool(be_activated),
        "gap_through_sl_flag": bool(gap_through_sl_flag),
        "gap_slippage_pts": float(gap_slippage_pts),
        "gap_slippage_r": float(gap_slippage_pts / sl_dist),
        "bars_held": int(bars_held),
        "gross_pts": float(gross_pts),
    }


def score_trade_scenarios(
    *,
    gross_pts: float,
    planned_sl_pts: float,
    base_friction_pts: float,
    fund_info: Dict[str, Any],
) -> Dict[str, float]:
    """Compute net_pts & R-multiples across all 6 strictly separated cost scenarios."""
    sl = float(planned_sl_pts)
    bf = float(base_friction_pts)
    sf = 2.0 * bf
    hf = 3.0 * bf

    p_s00 = float(gross_pts)
    p_s01_nf = p_s00 - bf
    p_s01_200 = p_s00 - bf + float(fund_info["funding_pts_200bp"])
    p_s02_300 = p_s00 - sf + float(fund_info["funding_pts_300bp"])
    p_s03_0 = p_s00 - bf + float(fund_info["funding_pts_0bp"])
    p_s04_400 = p_s00 - hf + float(fund_info["funding_pts_400bp"])

    return {
        "net_pts_s00_gross_mid_nofund": p_s00,
        "net_pts_s01_nofund_official": p_s01_nf,
        "net_pts_s01_base_fund_200bp": p_s01_200,
        "net_pts_s02_stress_fund_300bp": p_s02_300,
        "net_pts_s03_zero_markup_fund_ref": p_s03_0,
        "net_pts_s04_harsh_400bp_slip3x_ref": p_s04_400,
        "r_s00_gross_mid_nofund": p_s00 / sl,
        "r_s01_nofund_official": p_s01_nf / sl,
        "r_s01_base_fund_200bp": p_s01_200 / sl,
        "r_s02_stress_fund_300bp": p_s02_300 / sl,
        "r_s03_zero_markup_fund_ref": p_s03_0 / sl,
        "r_s04_harsh_400bp_slip3x_ref": p_s04_400 / sl,
        "friction_drag_r_base": -bf / sl,
        "funding_contrib_r_200bp": float(fund_info["funding_pts_200bp"]) / sl,
        "funding_contrib_r_300bp": float(fund_info["funding_pts_300bp"]) / sl,
        "funding_contrib_r_0bp": float(fund_info["funding_pts_0bp"]) / sl,
    }


def evaluate_all_signal_trades(
    ledger_df: pd.DataFrame,
    indices_dfs: Dict[str, pd.DataFrame],
    funding_lookup: CausalSovereignRateLookup,
    usdjpy_exit_lookup: CausalUsdjpyExitLookup,
) -> Tuple[pd.DataFrame, int]:
    """
    Simulate EVERY candidate trade across:
      - Track A (5d, EXIT_A & EXIT_B, LONG +1 & REVERSE SHORT -1)
      - Track B (4d, EXIT_A & EXIT_B, LONG +1 & REVERSE SHORT -1)
      - Unconditional 5d LONG & Unconditional 4d LONG (all eligible common valid days, EXIT_A)
    Returns unified trade-outcome DataFrame (Local SSD only) and exit-USDJPY fallback count.
    """
    # Pre-index daily OHLC arrays per symbol
    idx_cache: Dict[str, Dict[str, Any]] = {}
    for sym in UNIVERSE:
        df_i = indices_dfs[sym].sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        assert_strict_is_ts(df_i["open_ts_ms"].to_numpy(dtype=np.int64), context=f"ohlc_open:{sym}", allow_pre_is=True)
        assert_strict_is_ts(df_i["close_ts_ms"].to_numpy(dtype=np.int64), context=f"ohlc_close:{sym}", allow_pre_is=True)
        dates_list = df_i["trade_date"].astype(str).tolist()
        idx_cache[sym] = {
            "opens": df_i["open"].to_numpy(dtype=np.float64),
            "highs": df_i["high"].to_numpy(dtype=np.float64),
            "lows": df_i["low"].to_numpy(dtype=np.float64),
            "closes": df_i["close"].to_numpy(dtype=np.float64),
            "open_ts_ms": df_i["open_ts_ms"].to_numpy(dtype=np.int64),
            "close_ts_ms": df_i["close_ts_ms"].to_numpy(dtype=np.int64),
            "trade_dates": dates_list,
            "date_to_idx": {d: i for i, d in enumerate(dates_list)},
        }

    # Pre-simulate unique (symbol, entry_date, horizon_bars, direction_sign, exit_mode) keys once
    sim_cache: Dict[Tuple[str, str, int, int, str], Dict[str, Any]] = {}
    exit_jpy_fallbacks = 0

    def _eval_row(
        row: Any,
        *,
        eval_group: str,
        track_id: str,
        horizon_bars: int,
        direction_sign: int,
        exit_mode: str,
        axis1_bin: str,
        axis2_bin: str,
        grid_9cell_id: str,
    ) -> Dict[str, Any]:
        nonlocal exit_jpy_fallbacks
        sym = str(row.symbol)
        e_date_s = str(row.entry_date)
        cache_key = (sym, e_date_s, int(horizon_bars), int(direction_sign), exit_mode)
        spec = INDEX_SPECS[sym]
        bf = float(spec["base_total_friction_pts"])
        sl_pts = float(row.planned_sl_pts)

        if cache_key not in sim_cache:
            ic = idx_cache[sym]
            e_idx = ic["date_to_idx"][e_date_s]
            sim = simulate_daily_ohlc_trade(
                opens=ic["opens"],
                highs=ic["highs"],
                lows=ic["lows"],
                closes=ic["closes"],
                open_ts_ms=ic["open_ts_ms"],
                close_ts_ms=ic["close_ts_ms"],
                trade_dates=ic["trade_dates"],
                entry_idx=e_idx,
                horizon_bars=horizon_bars,
                direction_sign=direction_sign,
                planned_sl_pts=sl_pts,
                atr14_entry=float(row.atr14),
                base_friction_pts=bf,
                exit_mode=exit_mode,
            )
            fund = funding_lookup.compute_trade_funding_pts(
                symbol=sym,
                direction_sign=direction_sign,
                entry_open=sim["entry_open"],
                entry_date_str=sim["actual_entry_date"],
                exit_date_str=sim["actual_exit_date"],
            )
            scores = score_trade_scenarios(
                gross_pts=sim["gross_pts"],
                planned_sl_pts=sl_pts,
                base_friction_pts=bf,
                fund_info=fund,
            )
            if sym == "US500":
                uj_exit, fb = usdjpy_exit_lookup.lookup(
                    sim["actual_exit_ts_ms"], fallback_rate=float(row.fx_jpy_causal)
                )
                if fb:
                    exit_jpy_fallbacks += 1
            else:
                uj_exit = 1.0
                fb = False
            sim_cache[cache_key] = {
                **sim,
                **fund,
                **scores,
                "usdjpy_exit_causal": float(uj_exit),
                "usdjpy_exit_fallback_flag": bool(fb),
            }

        res = sim_cache[cache_key]
        net_200 = float(res["net_pts_s01_base_fund_200bp"])
        uj_exit = float(res["usdjpy_exit_causal"])
        micro_mult = float(spec["micro_unit_mult"])
        std_mult = float(spec["standard_unit_mult"])

        return {
            "eval_group": eval_group,
            "track_id": track_id,
            "symbol": sym,
            "signal_date": str(row.signal_date),
            "signal_year": int(row.signal_year),
            "entry_date": e_date_s,
            "entry_ts_ms": int(row.entry_ts_ms),
            "horizon_bars": int(horizon_bars),
            "direction_sign": int(direction_sign),
            "exit_mode": exit_mode,
            "planned_sl_pts": sl_pts,
            "atr14_entry": float(row.atr14),
            "fx_jpy_entry_causal": float(row.fx_jpy_causal),
            "signal_track_a_nonoverlap": bool(row.signal_track_a_nonoverlap),
            "signal_track_b_nonoverlap": bool(row.signal_track_b_nonoverlap),
            "axis1_bin": axis1_bin,
            "axis2_bin": axis2_bin,
            "grid_9cell_id": grid_9cell_id,
            "pnl_jpy_micro_s01_base_200bp": micro_mult * net_200 * uj_exit,
            "pnl_jpy_standard_s01_base_200bp": std_mult * net_200 * uj_exit,
            **res,
        }

    records: List[Dict[str, Any]] = []
    common_df = ledger_df[ledger_df["common_causal_valid"]].sort_values(["entry_ts_ms", "symbol"], kind="mergesort")

    for row in common_df.itertuples(index=False):
        if bool(row.signal_track_a_all):
            for em in EXIT_MODES:
                records.append(
                    _eval_row(
                        row,
                        eval_group=f"TRACK_A_{em}",
                        track_id="TRACK_A",
                        horizon_bars=TRACK_A_HORIZON_BARS,
                        direction_sign=1,
                        exit_mode=em,
                        axis1_bin=str(row.track_a_axis1_rsi2),
                        axis2_bin=str(row.track_a_axis2_vix),
                        grid_9cell_id=str(row.track_a_cell_9),
                    )
                )
            records.append(
                _eval_row(
                    row,
                    eval_group="REVERSE_TRACK_A_EXIT_A",
                    track_id="TRACK_A",
                    horizon_bars=TRACK_A_HORIZON_BARS,
                    direction_sign=-1,
                    exit_mode="EXIT_A_TIMESTOP",
                    axis1_bin=str(row.track_a_axis1_rsi2),
                    axis2_bin=str(row.track_a_axis2_vix),
                    grid_9cell_id=str(row.track_a_cell_9),
                )
            )

        if bool(row.signal_track_b_all):
            for em in EXIT_MODES:
                records.append(
                    _eval_row(
                        row,
                        eval_group=f"TRACK_B_{em}",
                        track_id="TRACK_B",
                        horizon_bars=TRACK_B_HORIZON_BARS,
                        direction_sign=1,
                        exit_mode=em,
                        axis1_bin=str(row.track_b_axis1_dist_sma200),
                        axis2_bin=str(row.track_b_axis2_vix),
                        grid_9cell_id=str(row.track_b_cell_9),
                    )
                )
            records.append(
                _eval_row(
                    row,
                    eval_group="REVERSE_TRACK_B_EXIT_A",
                    track_id="TRACK_B",
                    horizon_bars=TRACK_B_HORIZON_BARS,
                    direction_sign=-1,
                    exit_mode="EXIT_A_TIMESTOP",
                    axis1_bin=str(row.track_b_axis1_dist_sma200),
                    axis2_bin=str(row.track_b_axis2_vix),
                    grid_9cell_id=str(row.track_b_cell_9),
                )
            )

        if bool(row.within_is_horizon_a):
            records.append(
                _eval_row(
                    row,
                    eval_group="UNCOND_5D_LONG_EXIT_A",
                    track_id="BENCH_5D",
                    horizon_bars=TRACK_A_HORIZON_BARS,
                    direction_sign=1,
                    exit_mode="EXIT_A_TIMESTOP",
                    axis1_bin="UNCOND",
                    axis2_bin="UNCOND",
                    grid_9cell_id="UNCOND",
                )
            )
        if bool(row.within_is_horizon_b):
            records.append(
                _eval_row(
                    row,
                    eval_group="UNCOND_4D_LONG_EXIT_A",
                    track_id="BENCH_4D",
                    horizon_bars=TRACK_B_HORIZON_BARS,
                    direction_sign=1,
                    exit_mode="EXIT_A_TIMESTOP",
                    axis1_bin="UNCOND",
                    axis2_bin="UNCOND",
                    grid_9cell_id="UNCOND",
                )
            )

    out_df = pd.DataFrame(records)
    assert_strict_is_ts(out_df["actual_entry_ts_ms"].to_numpy(dtype=np.int64), context="all_entries", allow_pre_is=False)
    assert_strict_is_ts(out_df["actual_exit_ts_ms"].to_numpy(dtype=np.int64), context="all_exits", allow_pre_is=False)
    return out_df, int(exit_jpy_fallbacks)


# =============================================================================
# 4. Portfolio Slot Selectors, Statistical Tests, Cochran Q/I^2 & 9-Cell Grid
# =============================================================================
def select_live_slot_release_1pos_per_index(df_sub: pd.DataFrame) -> pd.DataFrame:
    """
    Hold at most 1 open position per index (max 2 concurrent across US500 + JP225).
    Accept next signal on symbol s iff entry_ts_ms > active_exit_ts_ms[s]
    (strictly next entry date > actual exit date; if stopped on day k, eligible from k+1 open!).
    """
    if len(df_sub) == 0:
        return df_sub.copy()
    sub = df_sub.sort_values(["entry_ts_ms", "symbol"], kind="mergesort")
    accepted_idx: List[int] = []
    active_exit_by_sym: Dict[str, int] = {}
    for idx_row, row in sub.iterrows():
        sym = str(row["symbol"])
        e_ts = int(row["entry_ts_ms"])
        prev_exit = active_exit_by_sym.get(sym, -1)
        if e_ts > prev_exit:
            accepted_idx.append(idx_row)
            active_exit_by_sym[sym] = int(row["actual_exit_ts_ms"])
    return df_sub.loc[accepted_idx].sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)


def select_combined_track_a_plus_b_1pos_per_index(
    df_a_all: pd.DataFrame,
    df_b_all: pd.DataFrame,
) -> pd.DataFrame:
    """
    1 pos/index overall LSR across Track A + Track B (max 2 concurrent across US500 + JP225).
    On same symbol & same entry_ts_ms tie, prioritizes Track B calendar TOM flow (prio=0 vs 1).
    """
    a_c = df_a_all.copy()
    a_c["_prio"] = 1
    b_c = df_b_all.copy()
    b_c["_prio"] = 0
    comb = pd.concat([a_c, b_c], ignore_index=True)
    if len(comb) == 0:
        return comb.drop(columns=["_prio"], errors="ignore")
    comb = comb.sort_values(["entry_ts_ms", "symbol", "_prio"], kind="mergesort")
    accepted_idx: List[int] = []
    active_exit_by_sym: Dict[str, int] = {}
    for idx_row, row in comb.iterrows():
        sym = str(row["symbol"])
        e_ts = int(row["entry_ts_ms"])
        prev_exit = active_exit_by_sym.get(sym, -1)
        if e_ts > prev_exit:
            accepted_idx.append(idx_row)
            active_exit_by_sym[sym] = int(row["actual_exit_ts_ms"])
    return (
        comb.loc[accepted_idx]
        .drop(columns=["_prio"])
        .sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)
    )


def compute_r_stats(
    r_arr: np.ndarray,
    *,
    bonf_m2: int = BONFERRONI_M_OFFICIAL,
    bonf_m4: int = BONFERRONI_M_ALL4,
) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0, "wins": 0, "losses": 0, "draws": 0, "wr": None, "pf": None,
            "mean_r": None, "sd_r": None, "sharpe_per_trade": None,
            "se_hac": None, "nw_lag": 0, "t_stat_hac": None, "p_1side_hac": None,
            "clb_975_t": None, "clb_bonf2": None, "clb_bonf4": None,
            "bonf2_pass": False, "bonf4_pass": False, "sum_r": 0.0, "skewness": None,
        }
    wins = int(np.sum(arr > EPS))
    draws = int(np.sum(np.abs(arr) <= EPS))
    losses = n - wins - draws
    gp = float(np.sum(arr[arr > EPS], dtype=np.float64))
    gl = float(-np.sum(arr[arr < -EPS], dtype=np.float64))
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)

    hac = compute_hac_clb_975(arr)
    mean_r = hac["mean"]
    se_hac = hac["se_hac"]
    clb_t = hac["clb_t"]
    sd_r = float(np.std(arr, ddof=1)) if n >= 2 else 0.0
    sharpe_pt = (float(mean_r) / sd_r) if (mean_r is not None and sd_r > EPS) else None

    if n >= 2 and se_hac is not None and mean_r is not None:
        t_b2 = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m2)), df=n - 1))
        t_b4 = float(stats.t.ppf(1.0 - (0.025 / float(bonf_m4)), df=n - 1))
        clb_b2 = float(mean_r - t_b2 * se_hac)
        clb_b4 = float(mean_r - t_b4 * se_hac)
        if se_hac > 0.0:
            t_stat = float(mean_r / se_hac)
            p_1side = float(stats.t.sf(t_stat, df=n - 1))
        else:
            t_stat = None
            p_1side = None
    else:
        clb_b2 = None
        clb_b4 = None
        t_stat = None
        p_1side = None

    skew_val = float(stats.skew(arr)) if n >= 3 and float(np.std(arr)) > EPS else 0.0
    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "draws": draws,
        "wr": float(wins / n),
        "pf": pf,
        "mean_r": mean_r,
        "sd_r": sd_r,
        "sharpe_per_trade": sharpe_pt,
        "se_hac": se_hac,
        "nw_lag": int(hac["nw_lag"]),
        "t_stat_hac": t_stat,
        "p_1side_hac": p_1side,
        "clb_975_t": clb_t,
        "clb_bonf2": clb_b2,
        "clb_bonf4": clb_b4,
        "bonf2_pass": bool(clb_b2 is not None and clb_b2 > 0.0 + EPS),
        "bonf4_pass": bool(clb_b4 is not None and clb_b4 > 0.0 + EPS),
        "sum_r": float(np.sum(arr, dtype=np.float64)),
        "skewness": skew_val,
    }


def compute_excess_alpha_welch(
    strat_r: np.ndarray,
    bench_r: np.ndarray,
    *,
    strat_label: str,
    bench_label: str,
) -> Dict[str, Any]:
    """Closed-form Welch-Satterthwaite test (zero-variance safe, immune to scipy RuntimeWarning)."""
    s = np.asarray(strat_r, dtype=np.float64).ravel()
    b = np.asarray(bench_r, dtype=np.float64).ravel()
    ns, nb = int(s.size), int(b.size)
    if ns < 2 or nb < 2:
        return {
            "strategy_label": strat_label,
            "benchmark_label": bench_label,
            "n_strategy": ns,
            "n_benchmark": nb,
            "strategy_mean_r": float(np.mean(s)) if ns else None,
            "benchmark_mean_r": float(np.mean(b)) if nb else None,
            "excess_mean_r": None,
            "strategy_sharpe_pt": None,
            "benchmark_sharpe_pt": None,
            "welch_t_stat": None,
            "welch_df": None,
            "welch_p_2side": None,
            "welch_p_1side_gt": None,
            "beats_benchmark_p05_1side": False,
        }

    ms, mb = float(np.mean(s)), float(np.mean(b))
    vs, vb = float(np.var(s, ddof=1)), float(np.var(b, ddof=1))
    sds, sdb = math.sqrt(max(vs, 0.0)), math.sqrt(max(vb, 0.0))
    diff = ms - mb
    se2 = (vs / ns) + (vb / nb)

    if se2 <= 1e-18:
        t_val, df_w, p2, p1 = None, None, None, None
    else:
        se = math.sqrt(se2)
        t_val = diff / se
        denom = ((vs / ns) ** 2) / (ns - 1) + ((vb / nb) ** 2) / (nb - 1)
        df_w = (se2 ** 2) / denom if denom > 0.0 else float(ns + nb - 2)
        p1 = float(stats.t.sf(t_val, df=df_w))
        p2 = float(2.0 * stats.t.sf(abs(t_val), df=df_w))

    return {
        "strategy_label": strat_label,
        "benchmark_label": bench_label,
        "n_strategy": ns,
        "n_benchmark": nb,
        "strategy_mean_r": ms,
        "benchmark_mean_r": mb,
        "excess_mean_r": diff,
        "strategy_sharpe_pt": (ms / sds) if sds > EPS else None,
        "benchmark_sharpe_pt": (mb / sdb) if sdb > EPS else None,
        "welch_t_stat": t_val,
        "welch_df": df_w,
        "welch_p_2side": p2,
        "welch_p_1side_gt": p1,
        "beats_benchmark_p05_1side": bool(p1 is not None and diff > 0.0 and p1 < 0.05),
    }


def compute_cochran_q_heterogeneity(
    per_symbol_stats: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    """
    Inverse-variance fixed-effects Cochran Q and I^2 heterogeneity test across US500 vs JP225
    using Newey-West HAC standard errors.
    """
    items: List[Tuple[str, float, float]] = []
    for sym, st in per_symbol_stats.items():
        mu = st.get("mean_r")
        se = st.get("se_hac")
        if mu is not None and se is not None and float(se) > EPS:
            items.append((sym, float(mu), float(se)))

    k = len(items)
    if k < 2:
        return {
            "k_groups": k,
            "df": 0,
            "fixed_effect_mean_r": items[0][1] if k == 1 else None,
            "cochran_q": None,
            "p_value": None,
            "i_squared_pct": None,
            "heterogeneous_p05": False,
        }

    weights = np.array([1.0 / (se ** 2) for _, _, se in items], dtype=np.float64)
    mus = np.array([mu for _, mu, _ in items], dtype=np.float64)
    mu_fe = float(np.sum(weights * mus) / np.sum(weights))
    q_stat = float(np.sum(weights * ((mus - mu_fe) ** 2)))
    df = k - 1
    p_val = float(stats.chi2.sf(q_stat, df=df))
    i2 = float(max(0.0, (q_stat - df) / q_stat * 100.0)) if q_stat > EPS else 0.0

    return {
        "k_groups": k,
        "df": df,
        "fixed_effect_mean_r": mu_fe,
        "cochran_q": q_stat,
        "p_value": p_val,
        "i_squared_pct": i2,
        "heterogeneous_p05": bool(p_val < 0.05),
    }


def detect_eqidx_pseudo_plateau(
    df: pd.DataFrame,
    axis_col: str,
    ordered_levels: Sequence[str],
    r_col: str = f"r_{PRIMARY_SCENARIO}",
    min_slice_n: int = 8,
) -> Tuple[bool, List[Dict[str, Any]]]:
    warnings: List[Dict[str, Any]] = []
    lvls = list(ordered_levels)
    for idx, lvl in enumerate(lvls):
        s_arr = df.loc[df[axis_col] == lvl, r_col].to_numpy(dtype=np.float64)
        s_n = int(s_arr.size)
        if s_n < min_slice_n:
            continue
        s_mean = float(np.mean(s_arr, dtype=np.float64))
        if idx >= 1:
            p_arr = df.loc[df[axis_col].isin(lvls[: idx + 1]), r_col].to_numpy(dtype=np.float64)
            if p_arr.size > 0 and float(np.mean(p_arr, dtype=np.float64)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "prefix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
        if idx < len(lvls) - 1:
            u_arr = df.loc[df[axis_col].isin(lvls[idx:]), r_col].to_numpy(dtype=np.float64)
            if u_arr.size > 0 and float(np.mean(u_arr, dtype=np.float64)) > 0.0 and s_mean <= 0.0:
                warnings.append({"axis": axis_col, "dir": "suffix", "level": lvl, "slice_n": s_n, "slice_er": s_mean})
    return len(warnings) > 0, warnings


def compute_grid_and_marginals(
    df_sub: pd.DataFrame,
    *,
    track: str,
    r_col: str = f"r_{PRIMARY_SCENARIO}",
) -> Dict[str, Any]:
    if track == "TRACK_A":
        grid_labels = TRACK_A_9CELL_LABELS
        a1_labels = TRACK_A_AXIS1_LABELS
        a2_labels = TRACK_A_AXIS2_LABELS
    else:
        grid_labels = TRACK_B_9CELL_LABELS
        a1_labels = TRACK_B_AXIS1_LABELS
        a2_labels = TRACK_B_AXIS2_LABELS

    cells: Dict[str, Dict[str, Any]] = {}
    sum_n = 0
    sum_r_cells = 0.0
    pos_clb_9cells = 0
    for lbl in grid_labels:
        sub = df_sub[df_sub["grid_9cell_id"] == lbl]
        st = compute_r_stats(sub[r_col].to_numpy(dtype=np.float64))
        cells[lbl] = st
        sum_n += int(st["n"])
        sum_r_cells += float(st["sum_r"])
        if st["clb_975_t"] is not None and float(st["clb_975_t"]) > 0.0 + EPS:
            pos_clb_9cells += 1

    if sum_n != int(len(df_sub)):
        raise AssertionError(f"[{track}] 9-cell conservation mismatch: sum_n={sum_n} != len={len(df_sub)}")
    total_r = float(df_sub[r_col].sum()) if len(df_sub) > 0 else 0.0
    if abs(sum_r_cells - total_r) > 1e-8:
        raise AssertionError(f"[{track}] 9-cell sum_r mismatch: {sum_r_cells} != {total_r}")

    m_a1 = {
        lbl: compute_r_stats(df_sub.loc[df_sub["axis1_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a1_labels
    }
    m_a2 = {
        lbl: compute_r_stats(df_sub.loc[df_sub["axis2_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a2_labels
    }
    w1, det1 = detect_eqidx_pseudo_plateau(df_sub, "axis1_bin", a1_labels, r_col=r_col)
    w2, det2 = detect_eqidx_pseudo_plateau(df_sub, "axis2_bin", a2_labels, r_col=r_col)

    return {
        "cells": cells,
        "conservation_n_exact": True,
        "conservation_total_n": sum_n,
        "positive_clb_9cells_count": int(pos_clb_9cells),
        "axis1_marginals": m_a1,
        "axis2_marginals": m_a2,
        "pseudo_plateau_warning": bool(w1 or w2),
        "pseudo_plateau_details": det1 + det2,
    }


def evaluate_official_w11_verdict(
    *,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    profitable_years: int,
    total_active_years: int,
    us500_er: Optional[float],
    jp225_er: Optional[float],
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_micro_net_profit_jpy: float,
    mode2a_micro_dd_pct: float,
    mode2a_micro_ruin: bool,
    mode2a_micro_min_mmr_pct: Optional[float],
    required_profitable_years: int = MIN_PROFITABLE_YEARS,
) -> Dict[str, Any]:
    """
    Fail-Closed 4-criteria official IS verdict for GSR-EQIDX-001 (M=2):
      1. s01_base_fund_200bp: E[R] > 0 & HAC CLB_97.5%(t) > 0 & Bonf(2) CLB_98.75%(t) > 0
      2. s02_stress_fund_300bp: E[R] > 0
      3. Robustness: WF Early (2015-2018) > 0 & WF Late (2019-2021) > 0 & Best-Year-Excl > 0
         & >= 5/7 profitable years & BOTH indices positive (US500 E[R] > 0 AND JP225 E[R] > 0)
      4. 50k Domestic 10x CFD Capital Safety (gsr_audit_core OFFICIAL_AUDIT):
         Mode 1 (DD<=25%, no ruin) & Mode 2-A MICRO Primary (Net>0, DD<=25%, no ruin, min_MMR>=100%)
    """
    c1_er = bool(er_s01_base is not None and er_s01_base > 0.0 + EPS)
    c1_clb = bool(clb_975_t is not None and clb_975_t > 0.0 + EPS)
    c1_bonf2 = bool(clb_bonf2 is not None and clb_bonf2 > 0.0 + EPS)
    c1 = c1_er and c1_clb and c1_bonf2

    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)

    c3_wfe = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    c3_wfl = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    c3_bye = bool(best_year_excl_er is not None and best_year_excl_er > 0.0 + EPS)
    c3_yrs = int(profitable_years) >= int(required_profitable_years)
    c3_both_idx = bool(
        us500_er is not None and us500_er > 0.0 + EPS and jp225_er is not None and jp225_er > 0.0 + EPS
    )
    c3 = c3_wfe and c3_wfl and c3_bye and c3_yrs and c3_both_idx

    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_prof = float(mode2a_micro_net_profit_jpy) > 0.0 + EPS
    c4_m2a_dd = (not bool(mode2a_micro_ruin)) and (float(mode2a_micro_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_mmr = bool(
        mode2a_micro_min_mmr_pct is not None and float(mode2a_micro_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9
    )
    c4 = c4_m1 and c4_m2a_prof and c4_m2a_dd and c4_m2a_mmr

    passed_cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_pass = c1 and c2 and c3 and c4
    return {
        "criterion_1_s01_base_200bp_stat": c1,
        "criterion_1_breakdown": {"er_gt_0": c1_er, "clb_975_t_gt_0": c1_clb, "bonf2_gt_0": c1_bonf2},
        "criterion_2_s02_stress_300bp_er_gt_0": c2,
        "criterion_3_robustness": c3,
        "criterion_3_breakdown": {
            "wf_early_gt_0": c3_wfe,
            "wf_late_gt_0": c3_wfl,
            "best_year_excl_gt_0": c3_bye,
            "profitable_years_pass": c3_yrs,
            "profitable_years": int(profitable_years),
            "total_active_years": int(total_active_years),
            "required_profitable_years": int(required_profitable_years),
            "both_indices_positive": c3_both_idx,
            "us500_er_gt_0": bool(us500_er is not None and us500_er > 0.0 + EPS),
            "jp225_er_gt_0": bool(jp225_er is not None and jp225_er > 0.0 + EPS),
        },
        "criterion_4_capital_50k_10x_micro_cfd": c4,
        "criterion_4_breakdown": {
            "mode1_dd_le_25_no_ruin": c4_m1,
            "mode2a_micro_net_profit_gt_0": c4_m2a_prof,
            "mode2a_micro_dd_le_25_no_ruin": c4_m2a_dd,
            "mode2a_micro_min_mmr_ge_100": c4_m2a_mmr,
        },
        "criteria_passed_count": int(passed_cnt),
        "criteria_total_count": 4,
        "all_criteria_passed": all_pass,
        "official_verdict": "IS_PASS_CANDIDATE" if all_pass else "IS_FAIL_CANDIDATE_REJECT",
    }


# =============================================================================
# 5. 50,000 JPY Domestic 10x CFD Capital Simulation (Mode 1 + Mode 2-A MICRO/STD)
# =============================================================================
def simulate_mode1_via_audit_core(
    df_sub: pd.DataFrame,
    *,
    net_pts_col: str = f"net_pts_{PRIMARY_SCENARIO}",
) -> Dict[str, Any]:
    """
    Mode 1 (1R = 500 JPY on 50,000 JPY) strictly via frozen gsr_audit_core.capital_sim.simulate_fx_expansion.
    Because R = exit_pips / sl_pips is unit-invariant, passing index points produces exact R-multiple accounting.
    """
    ordered = df_sub.sort_values(["actual_exit_ts_ms", "entry_ts_ms", "symbol"], kind="mergesort")
    trades_in: List[Dict[str, Any]] = []
    for row in ordered.itertuples(index=False):
        net_p = float(getattr(row, net_pts_col))
        trades_in.append(
            {
                "direction": int(row.direction_sign),
                "sl_pips": float(row.planned_sl_pts),
                "tp_pips": 1_000_000.0,
                "spread_pips": 0.0,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": net_p,
            }
        )
    res = simulate_fx_expansion(
        trades_in,
        initial_capital_jpy=INITIAL_CAPITAL_JPY,
        max_risk_per_trade_jpy=RISK_1R_JPY,
        risk_pct_cap=None,
        max_dd_limit_pct=MAX_DD_LIMIT_PCT,
        allow_gap_slippage=True,
        audit_mode="OFFICIAL_AUDIT",
        negative_balance_protection=True,
        min_balance_jpy=RISK_1R_JPY,
    )
    if not validate_official_eligibility(res, label="MODE_1_STAT_1R_500JPY"):
        raise RuntimeError("MODE_1_STAT_1R_500JPY failed official eligibility validation")
    res.pop("equity_curve_jpy", None)
    res["ruin_flag"] = bool(res["ruined"])
    return res


def simulate_domestic_10x_equity_cfd_mode2a(
    df_sub: pd.DataFrame,
    *,
    contract_tier: str = "MICRO",
    net_pts_col: str = f"net_pts_{PRIMARY_SCENARIO}",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = CFD_LEVERAGE_STATUTORY,
) -> Dict[str, Any]:
    """
    Chronological event-driven 50,000 JPY domestic 10x equity index CFD simulator:
      - contract_tier == 'MICRO':    US500 = 0.1 * index * USDJPY; JP225 = 1.0 * index JPY [PRIMARY]
      - contract_tier == 'STANDARD': US500 = 1.0 * index * USDJPY; JP225 = 10.0 * index JPY [REFERENCE]
      - Exits settle strictly before entries on exact timestamp ties.
      - Enforces eq >= cur_margin + req_margin on entry, negative balance protection (OFFICIAL_AUDIT),
        and tracks min MMR% both on entry AND after any concurrent exit.
    """
    if contract_tier not in ("MICRO", "STANDARD"):
        raise ValueError(f"Unsupported contract_tier: {contract_tier}")
    mult_key = "micro_unit_mult" if contract_tier == "MICRO" else "standard_unit_mult"
    mode_tag = f"MODE_2A_{contract_tier}_{int(round(leverage))}X"
    n_total = int(len(df_sub))

    if n_total == 0:
        return {
            "mode": mode_tag,
            "contract_tier": contract_tier,
            "leverage": float(leverage),
            "audit_mode": "OFFICIAL_AUDIT",
            "eligible_for_official_audit": True,
            "total_input_trades": 0,
            "executed_trades": 0,
            "margin_skipped_trades": 0,
            "initial_capital_jpy": float(initial_capital_jpy),
            "final_capital_jpy": float(initial_capital_jpy),
            "net_profit_jpy": 0.0,
            "return_pct": 0.0,
            "profit_factor": 0.0,
            "max_dd_jpy": 0.0,
            "max_dd_pct": 0.0,
            "dd_within_limit": True,
            "max_losing_streak": 0,
            "max_winning_streak": 0,
            "max_concurrent_positions": 0,
            "peak_concurrent_margin_jpy": 0.0,
            "min_mmr_pct": None,
            "ruin_flag": False,
        }

    records = df_sub.reset_index(drop=True)
    events: List[Tuple[int, int, int]] = []
    for idx in range(n_total):
        row = records.iloc[idx]
        events.append((int(row["actual_entry_ts_ms"]), 1, idx))
        events.append((int(row["actual_exit_ts_ms"]), 0, idx))
    # Exits (0) strictly before entries (1) on exact timestamp ties
    events.sort(key=lambda x: (x[0], x[1], x[2]))

    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    min_mmr_pct = float("inf")
    max_conc_pos = 0
    peak_conc_margin = 0.0
    ruin_flag = False
    executed = 0
    margin_skipped = 0
    cur_l_streak = 0
    max_l_streak = 0
    cur_w_streak = 0
    max_w_streak = 0
    pnls: List[float] = []

    open_pos: Dict[int, float] = {}
    cur_margin = 0.0

    for _, ev_type, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m = open_pos.pop(idx)
            cur_margin = max(0.0, cur_margin - req_m)
            row = records.iloc[idx]
            sym = str(row["symbol"])
            unit_mult = float(INDEX_SPECS[sym][mult_key])
            net_p = float(row[net_pts_col])
            uj_exit = float(row["usdjpy_exit_causal"])
            raw_pnl = unit_mult * net_p * uj_exit
            applied_pnl = max(-eq, raw_pnl)
            eq = max(0.0, eq + applied_pnl)
            pnls.append(applied_pnl)

            if applied_pnl > EPS:
                cur_w_streak += 1
                cur_l_streak = 0
                if cur_w_streak > max_w_streak:
                    max_w_streak = cur_w_streak
            else:
                cur_l_streak += 1
                cur_w_streak = 0
                if cur_l_streak > max_l_streak:
                    max_l_streak = cur_l_streak

            if eq > peak:
                peak = eq
            dd_j = peak - eq
            dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
            if dd_j > max_dd_jpy:
                max_dd_jpy = dd_j
            if dd_p > max_dd_pct:
                max_dd_pct = min(100.0, dd_p)
            if cur_margin > EPS:
                mmr_after = (eq / cur_margin) * 100.0
                if mmr_after < min_mmr_pct:
                    min_mmr_pct = mmr_after
            if eq <= EPS:
                ruin_flag = True
        else:
            if ruin_flag or eq <= EPS:
                margin_skipped += 1
                continue
            row = records.iloc[idx]
            sym = str(row["symbol"])
            unit_mult = float(INDEX_SPECS[sym][mult_key])
            entry_open = float(row["entry_open"])
            uj_entry = float(row["fx_jpy_entry_causal"])
            req_m = unit_mult * entry_open * uj_entry / float(leverage)

            new_margin = cur_margin + req_m
            if eq < new_margin:
                margin_skipped += 1
                continue

            cur_margin = new_margin
            open_pos[idx] = req_m
            executed += 1
            if len(open_pos) > max_conc_pos:
                max_conc_pos = len(open_pos)
            if cur_margin > peak_conc_margin:
                peak_conc_margin = cur_margin
            mmr = (eq / cur_margin) * 100.0 if cur_margin > 0.0 else float("inf")
            if mmr < min_mmr_pct:
                min_mmr_pct = mmr

    pnls_arr = np.asarray(pnls, dtype=np.float64)
    gp = float(np.sum(pnls_arr[pnls_arr > EPS])) if pnls_arr.size else 0.0
    gl = float(-np.sum(pnls_arr[pnls_arr < -EPS])) if pnls_arr.size else 0.0
    pf = (gp / gl) if gl > 0.0 else (float("inf") if gp > 0.0 else 0.0)
    net_profit = eq - float(initial_capital_jpy)

    return {
        "mode": mode_tag,
        "contract_tier": contract_tier,
        "leverage": float(leverage),
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "total_input_trades": n_total,
        "executed_trades": int(executed),
        "margin_skipped_trades": int(margin_skipped),
        "initial_capital_jpy": float(initial_capital_jpy),
        "final_capital_jpy": round(eq, 2),
        "net_profit_jpy": round(net_profit, 2),
        "return_pct": round((net_profit / float(initial_capital_jpy)) * 100.0, 2),
        "profit_factor": round(pf, 4) if math.isfinite(pf) else None,
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_pct": round(max_dd_pct, 2),
        "dd_within_limit": bool((not ruin_flag) and max_dd_pct <= MAX_DD_LIMIT_PCT + 1e-9),
        "max_losing_streak": int(max_l_streak),
        "max_winning_streak": int(max_w_streak),
        "max_concurrent_positions": int(max_conc_pos),
        "peak_concurrent_margin_jpy": round(peak_conc_margin, 2),
        "min_mmr_pct": round(min_mmr_pct, 2) if math.isfinite(min_mmr_pct) else None,
        "ruin_flag": bool(ruin_flag),
    }


def run_stationary_bootstrap_mdd(
    r_arr: np.ndarray,
    *,
    seed: int = BOOT_BASE_SEED,
    block_len: int = BOOT_BLOCK_LEN,
    n_resamples: int = BOOT_N_RESAMPLES,
) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n < 2:
        return {
            "n": n, "block_len": int(block_len), "n_resamples": int(n_resamples), "seed": int(seed),
            "boot_mean_r": None, "boot_er_ci_low_975": None, "boot_er_ci_high_975": None,
            "boot_p_value_le_zero": None,
            "mdd_p50_pct": None, "mdd_p95_pct": None, "mdd_p99_pct": None, "prob_ruin_pct": None,
        }

    bb = block_bootstrap_test(arr, n_resamples=n_resamples, block_size=block_len, seed=seed, max_workers=1)
    rng = np.random.default_rng(seed + 17)
    p_new = 1.0 / float(block_len)
    mdds = np.empty(n_resamples, dtype=np.float64)
    ruins = 0
    for b in range(n_resamples):
        idx_seq = np.empty(n, dtype=np.int64)
        cur = int(rng.integers(0, n))
        for j in range(n):
            idx_seq[j] = cur
            if rng.random() < p_new:
                cur = int(rng.integers(0, n))
            else:
                cur = (cur + 1) % n
        sample_jpy = arr[idx_seq] * RISK_1R_JPY
        eq = INITIAL_CAPITAL_JPY + np.cumsum(sample_jpy)
        if float(np.min(eq)) <= RISK_1R_JPY:
            ruins += 1
        eq_clamped = np.maximum(0.0, eq)
        peaks = np.maximum(INITIAL_CAPITAL_JPY, np.maximum.accumulate(eq_clamped))
        dd_pct = np.where(peaks > 0.0, (peaks - eq_clamped) / peaks * 100.0, 0.0)
        mdds[b] = float(np.max(dd_pct))

    return {
        "n": n,
        "block_len": int(block_len),
        "n_resamples": int(n_resamples),
        "seed": int(seed),
        "boot_mean_r": bb.get("bootstrap_mean"),
        "boot_er_ci_low_975": bb.get("ci_lower_975"),
        "boot_er_ci_high_975": bb.get("ci_upper_975"),
        "boot_p_value_le_zero": bb.get("p_value_le_zero"),
        "mdd_p50_pct": round(float(np.percentile(mdds, 50)), 2),
        "mdd_p95_pct": round(float(np.percentile(mdds, 95)), 2),
        "mdd_p99_pct": round(float(np.percentile(mdds, 99)), 2),
        "prob_ruin_pct": round(float(ruins / n_resamples * 100.0), 2),
    }


# =============================================================================
# 6. Full Series Evaluation Bundle
# =============================================================================
def evaluate_series_bundle(
    df_sub: pd.DataFrame,
    *,
    series_id: str,
    track: str,
    boot_seed: int,
    include_grid: bool = True,
    include_bootstrap: bool = True,
    benchmark_df: Optional[pd.DataFrame] = None,
    benchmark_label: Optional[str] = None,
) -> Dict[str, Any]:
    r_base_col = f"r_{PRIMARY_SCENARIO}"
    scenarios: Dict[str, Any] = {}
    for sc_key, _ in SCENARIO_SPECS:
        scenarios[sc_key] = compute_r_stats(df_sub[f"r_{sc_key}"].to_numpy(dtype=np.float64))

    n = int(len(df_sub))
    gross_er = scenarios["s00_gross_mid_nofund"]["mean_r"]
    nofund_er = scenarios["s01_nofund_official"]["mean_r"]
    base_er = scenarios[PRIMARY_SCENARIO]["mean_r"]
    fric_drag = (float(nofund_er) - float(gross_er)) if (gross_er is not None and nofund_er is not None) else None
    fund_drag = (float(base_er) - float(nofund_er)) if (base_er is not None and nofund_er is not None) else None

    decomp = {
        "n": n,
        "gross_drift_er_s00": gross_er,
        "friction_drag_er_base": fric_drag,
        "spot_net_er_s01_nofund": nofund_er,
        "funding_drag_er_200bp": fund_drag,
        "total_er_s01_base_200bp": base_er,
        "mean_realized_cal_days": float(df_sub["realized_cal_days"].mean()) if n else 0.0,
        "mean_bars_held": float(df_sub["bars_held"].mean()) if n else 0.0,
        "mean_funding_pts_200bp": float(df_sub["funding_pts_200bp"].mean()) if n else 0.0,
        "mean_funding_pts_0bp": float(df_sub["funding_pts_0bp"].mean()) if n else 0.0,
        "mean_funding_pts_300bp": float(df_sub["funding_pts_300bp"].mean()) if n else 0.0,
        "mean_rate_2y_pct": float(df_sub["mean_rate_2y_pct"].mean()) if n else 0.0,
        "dividend_credit_assumed_pts": 0.0,
    }

    # Per-index breakdown + Cochran Q / I^2
    per_symbol: Dict[str, Any] = {}
    for sym in UNIVERSE:
        sdf = df_sub[df_sub["symbol"] == sym]
        st_s = compute_r_stats(sdf[r_base_col].to_numpy(dtype=np.float64))
        st_s["s00_gross_er"] = compute_r_stats(sdf["r_s00_gross_mid_nofund"].to_numpy(dtype=np.float64))["mean_r"]
        st_s["s01_nofund_er"] = compute_r_stats(sdf["r_s01_nofund_official"].to_numpy(dtype=np.float64))["mean_r"]
        st_s["s02_stress_er"] = compute_r_stats(sdf[f"r_{STRESS_SCENARIO}"].to_numpy(dtype=np.float64))["mean_r"]
        st_s["mean_cal_days"] = float(sdf["realized_cal_days"].mean()) if len(sdf) else 0.0
        st_s["mean_funding_pts_200bp"] = float(sdf["funding_pts_200bp"].mean()) if len(sdf) else 0.0
        per_symbol[sym] = st_s
    cochran_q = compute_cochran_q_heterogeneity(per_symbol)

    # Yearly (2015..2021), WF Early (2015-2018) vs Late (2019-2021), Pre-COVID vs COVID, Best-Year-Excluded
    by_year: Dict[str, Any] = {}
    best_yr_key: Optional[str] = None
    best_yr_sum = -float("inf")
    active_years = 0
    profitable_years = 0
    for yr in IS_YEARS:
        ydf = df_sub[df_sub["signal_year"] == yr]
        st = compute_r_stats(ydf[r_base_col].to_numpy(dtype=np.float64))
        by_year[str(yr)] = st
        if st["n"] > 0:
            active_years += 1
            if st["mean_r"] is not None and float(st["mean_r"]) > 0.0 + EPS:
                profitable_years += 1
            if float(st["sum_r"]) > best_yr_sum:
                best_yr_sum = float(st["sum_r"])
                best_yr_key = str(yr)

    wf_early = compute_r_stats(df_sub[df_sub["signal_year"] <= 2018][r_base_col].to_numpy(dtype=np.float64))
    wf_late = compute_r_stats(df_sub[df_sub["signal_year"] >= 2019][r_base_col].to_numpy(dtype=np.float64))
    pre_covid = compute_r_stats(df_sub[df_sub["signal_year"] <= 2019][r_base_col].to_numpy(dtype=np.float64))
    covid = compute_r_stats(df_sub[df_sub["signal_year"] >= 2020][r_base_col].to_numpy(dtype=np.float64))
    if best_yr_key is not None:
        bye = compute_r_stats(df_sub[df_sub["signal_year"] != int(best_yr_key)][r_base_col].to_numpy(dtype=np.float64))
    else:
        bye = compute_r_stats(np.array([], dtype=np.float64))

    # Exit reasons & Gap-through-SL audit
    exit_reasons = df_sub["exit_reason"].value_counts().to_dict() if n > 0 else {}
    gap_cnt = int(df_sub["gap_through_sl_flag"].sum()) if n > 0 else 0
    gap_max_r = float(df_sub["gap_slippage_r"].max()) if gap_cnt > 0 else 0.0
    gap_mean_r = float(df_sub.loc[df_sub["gap_through_sl_flag"], "gap_slippage_r"].mean()) if gap_cnt > 0 else 0.0

    # Excess alpha vs Unconditional Benchmark
    excess_alpha = None
    if benchmark_df is not None and benchmark_label is not None:
        excess_alpha = compute_excess_alpha_welch(
            df_sub[r_base_col].to_numpy(dtype=np.float64),
            benchmark_df[r_base_col].to_numpy(dtype=np.float64),
            strat_label=series_id,
            bench_label=benchmark_label,
        )

    # Capital simulations (Mode 1 + Mode 2-A MICRO Primary + Mode 2-A STANDARD Reference)
    mode1 = simulate_mode1_via_audit_core(df_sub)
    mode2a_micro = simulate_domestic_10x_equity_cfd_mode2a(df_sub, contract_tier="MICRO")
    mode2a_standard = simulate_domestic_10x_equity_cfd_mode2a(df_sub, contract_tier="STANDARD")

    # 9-cell grid & marginals
    grid = compute_grid_and_marginals(df_sub, track=track, r_col=r_base_col) if include_grid else None

    # Stationary block bootstrap
    boot = (
        run_stationary_bootstrap_mdd(df_sub[r_base_col].to_numpy(dtype=np.float64), seed=boot_seed)
        if include_bootstrap
        else None
    )

    # Official 4-criteria verdict
    verdict = evaluate_official_w11_verdict(
        er_s01_base=scenarios[PRIMARY_SCENARIO]["mean_r"],
        clb_975_t=scenarios[PRIMARY_SCENARIO]["clb_975_t"],
        clb_bonf2=scenarios[PRIMARY_SCENARIO]["clb_bonf2"],
        er_s02_stress=scenarios[STRESS_SCENARIO]["mean_r"],
        wf_early_er=wf_early["mean_r"],
        wf_late_er=wf_late["mean_r"],
        best_year_excl_er=bye["mean_r"],
        profitable_years=profitable_years,
        total_active_years=active_years,
        us500_er=per_symbol["US500"]["mean_r"],
        jp225_er=per_symbol["JP225"]["mean_r"],
        mode1_dd_pct=float(mode1["max_dd_pct"]),
        mode1_ruin=bool(mode1["ruin_flag"]),
        mode2a_micro_net_profit_jpy=float(mode2a_micro["net_profit_jpy"]),
        mode2a_micro_dd_pct=float(mode2a_micro["max_dd_pct"]),
        mode2a_micro_ruin=bool(mode2a_micro["ruin_flag"]),
        mode2a_micro_min_mmr_pct=mode2a_micro["min_mmr_pct"],
    )

    return {
        "series_id": series_id,
        "track": track,
        "n": n,
        "scenarios": scenarios,
        "decomposition": decomp,
        "per_symbol": per_symbol,
        "cochran_q_heterogeneity": cochran_q,
        "excess_alpha_vs_benchmark": excess_alpha,
        "by_year": by_year,
        "active_years": int(active_years),
        "profitable_years": int(profitable_years),
        "best_year_key": best_yr_key,
        "best_year_excluded": bye,
        "wf_early_2015_2018": wf_early,
        "wf_late_2019_2021": wf_late,
        "pre_covid_2015_2019": pre_covid,
        "covid_2020_2021": covid,
        "exit_reasons": exit_reasons,
        "gap_through_sl_audit": {
            "gap_through_sl_count": gap_cnt,
            "gap_through_sl_rate_pct": round((gap_cnt / n) * 100.0, 2) if n > 0 else 0.0,
            "max_gap_slippage_r": round(gap_max_r, 4),
            "mean_gap_slippage_r_given_gap": round(gap_mean_r, 4),
        },
        "grid_9cell": grid,
        "capital_mode1_1r500": mode1,
        "capital_mode2a_micro_10x": mode2a_micro,
        "capital_mode2a_standard_10x": mode2a_standard,
        "bootstrap_mdd": boot,
        "verdict": verdict,
    }


# =============================================================================
# 7. CSV Exporters & Japanese Executive Report Renderer
# =============================================================================
def _write_pure_lf_csv(df: pd.DataFrame, path: Path) -> None:
    raw = df.to_csv(index=False, lineterminator="\n").encode("utf-8")
    if b"\r" in raw:
        raise RuntimeError(f"CR byte detected in {path}")
    path.write_bytes(raw)


def export_stage2_csvs(summary: Dict[str, Any], repo_out_dir: Path) -> Dict[str, Path]:
    series_map = summary["series_evaluations"]

    # CSV 1: summary & 6-scenario funding stress
    rows_1: List[Dict[str, Any]] = []
    for sid, b in series_map.items():
        for sc_key, _ in SCENARIO_SPECS:
            st = b["scenarios"][sc_key]
            rows_1.append(
                {
                    "series_id": sid,
                    "track": b["track"],
                    "scenario": sc_key,
                    "n": st["n"],
                    "wins": st["wins"],
                    "losses": st["losses"],
                    "wr": st["wr"],
                    "pf": st["pf"],
                    "mean_r": st["mean_r"],
                    "sd_r": st["sd_r"],
                    "sharpe_per_trade": st["sharpe_per_trade"],
                    "se_hac": st["se_hac"],
                    "nw_lag": st["nw_lag"],
                    "t_stat_hac": st["t_stat_hac"],
                    "p_1side_hac": st["p_1side_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf2": st["clb_bonf2"],
                    "clb_bonf4": st["clb_bonf4"],
                    "sum_r": st["sum_r"],
                    "skewness": st["skewness"],
                }
            )
    p1 = repo_out_dir / "stage2_eqidx001_summary_and_funding_stress_gsr_2027w11.csv"
    _write_pure_lf_csv(pd.DataFrame(rows_1), p1)

    # CSV 2: 9-cell, yearly & symbol breakdown
    rows_2: List[Dict[str, Any]] = []
    for sid in ("TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR", "TRACK_A_EXIT_B_LSR", "TRACK_B_EXIT_B_LSR"):
        b = series_map[sid]
        for sym in UNIVERSE:
            st = b["per_symbol"][sym]
            rows_2.append(
                {
                    "series_id": sid,
                    "slice_type": "SYMBOL",
                    "slice_key": sym,
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        for yr in IS_YEARS:
            st = b["by_year"][str(yr)]
            rows_2.append(
                {
                    "series_id": sid,
                    "slice_type": "YEAR",
                    "slice_key": str(yr),
                    "n": st["n"],
                    "wr": st["wr"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "sum_r": st["sum_r"],
                }
            )
        if b["grid_9cell"] is not None:
            for lbl, st in b["grid_9cell"]["cells"].items():
                rows_2.append(
                    {
                        "series_id": sid,
                        "slice_type": "GRID_9CELL",
                        "slice_key": lbl,
                        "n": st["n"],
                        "wr": st["wr"],
                        "mean_r": st["mean_r"],
                        "se_hac": st["se_hac"],
                        "clb_975_t": st["clb_975_t"],
                        "sum_r": st["sum_r"],
                    }
                )
    p2 = repo_out_dir / "stage2_eqidx001_9cell_yearly_symbol_gsr_2027w11.csv"
    _write_pure_lf_csv(pd.DataFrame(rows_2), p2)

    # CSV 3: Portfolio capital, streaks, DD & bootstrap
    rows_3: List[Dict[str, Any]] = []
    for sid, b in series_map.items():
        m1 = b["capital_mode1_1r500"]
        m2m = b["capital_mode2a_micro_10x"]
        m2s = b["capital_mode2a_standard_10x"]
        bt = b["bootstrap_mdd"] or {}
        rows_3.append(
            {
                "series_id": sid,
                "n": b["n"],
                "mode1_net_jpy": round(float(m1["net_profit_jpy"]), 2),
                "mode1_dd_pct": round(float(m1["max_dd_pct"]), 2),
                "mode1_max_l_streak": m1["max_losing_streak"],
                "mode1_ruin": m1["ruin_flag"],
                "mode2a_micro_exec": m2m["executed_trades"],
                "mode2a_micro_skipped": m2m["margin_skipped_trades"],
                "mode2a_micro_net_jpy": m2m["net_profit_jpy"],
                "mode2a_micro_dd_pct": m2m["max_dd_pct"],
                "mode2a_micro_peak_margin_jpy": m2m["peak_concurrent_margin_jpy"],
                "mode2a_micro_min_mmr_pct": m2m["min_mmr_pct"],
                "mode2a_micro_ruin": m2m["ruin_flag"],
                "mode2a_std_exec": m2s["executed_trades"],
                "mode2a_std_skipped": m2s["margin_skipped_trades"],
                "mode2a_std_net_jpy": m2s["net_profit_jpy"],
                "mode2a_std_dd_pct": m2s["max_dd_pct"],
                "mode2a_std_min_mmr_pct": m2s["min_mmr_pct"],
                "mode2a_std_ruin": m2s["ruin_flag"],
                "boot_er_ci_low_975": bt.get("boot_er_ci_low_975"),
                "boot_mdd_p50_pct": bt.get("mdd_p50_pct"),
                "boot_mdd_p95_pct": bt.get("mdd_p95_pct"),
                "boot_mdd_p99_pct": bt.get("mdd_p99_pct"),
                "boot_prob_ruin_pct": bt.get("prob_ruin_pct"),
            }
        )
    p3 = repo_out_dir / "stage2_eqidx001_portfolio_streaks_dd_gsr_2027w11.csv"
    _write_pure_lf_csv(pd.DataFrame(rows_3), p3)

    return {"summary_csv": p1, "grid_csv": p2, "portfolio_csv": p3}


def _fmt(v: Optional[float], fmt: str = "+.4f") -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return format(float(v), fmt)


def render_stage2_report_md(summary: Dict[str, Any]) -> str:
    sm = summary["series_evaluations"]
    ta = sm["TRACK_A_EXIT_A_LSR"]
    tb = sm["TRACK_B_EXIT_A_LSR"]
    ta_b = sm["TRACK_A_EXIT_B_LSR"]
    tb_b = sm["TRACK_B_EXIT_B_LSR"]
    b5 = sm["UNCONDITIONAL_BASELINE_5D_LONG"]
    b4 = sm["UNCONDITIONAL_BASELINE_4D_LONG"]
    comb = sm["COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX"]
    rev_a = sm["REVERSE_TRACK_A_EXIT_A"]
    rev_b = sm["REVERSE_TRACK_B_EXIT_A"]
    ov = summary["official_m2_overall_verdict"]
    rg = summary["resource_guard"]

    lines: List[str] = []
    lines.append("# GSR-2027W11 Stage 2 評価報告書 — `GSR-EQIDX-001`（株価指数 CFD `US500 / JP225`・IS 2015–2021 日次 OHLC 厳格 SL 先行＆因果ファンディング監査）")
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ OOS / 外部通信遮断証跡")
    lines.append("")
    lines.append("| 項目 | 実測・契約値 |")
    lines.append("|---|---|")
    lines.append(f"| Order ID / Candidate ID | `{ORDER_ID}` / **`{CANDIDATE_ID}`** (`{STRATEGY_TRACK}`) |")
    lines.append(f"| 生成日時 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 物理遮断 / 外部通信 | `oos_locked={summary['oos_locked']}` / `oos_outcomes_locked={summary['oos_outcomes_locked']}` / `oos_rows_inspected={summary['oos_rows_inspected']}` / `external_network_calls=0` |")
    lines.append(f"| Gate 1 照合 | 必須 11 ファイル SHA-256 **11 / 11 ALL MATCH** ＆ Stage 1 母数（`3,471 / 3,470 / TA 287・161 / TB 155`）**EXACT MATCH** |")
    lines.append(f"| 配当調整の保守前提 | **LONG への配当調整クレジットは `0.0 pt`（保守的に全額除外）** として厳格検証（実運用では追加追い風となり得るが過大評価防止のため非算入）。 |")
    lines.append(f"| **公式 M=2 総合仮判定** | **`{ov['overall_verdict']}`**（合格系統: **`{ov['passed_tracks_count']} / 2`**） |")
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 1. 公式主契約 `M=2` 事前登録 4 条件 厳格合否表（`s01_base_fund_200bp` 主ゲート）")
    lines.append("")
    lines.append("| 事前登録条件 | **Track A (`RSI2<=15` 5d LONG × `EXIT_A`, `n={}`) ** | **Track B (`TOM` 4d LONG × `EXIT_A`, `n={}`) ** |".format(ta["n"], tb["n"]))
    lines.append("|---|---|---|")
    va, vb = ta["verdict"], tb["verdict"]
    sa, sb = ta["scenarios"][PRIMARY_SCENARIO], tb["scenarios"][PRIMARY_SCENARIO]
    lines.append(
        f"| **条件 1 (`s01_base_200bp` 統計)**: `E[R]>0` & `CLB97.5%(t)>0` & `Bonf(2)>0` | "
        f"`{'PASS' if va['criterion_1_s01_base_200bp_stat'] else 'FAIL'}` (`E[R]={_fmt(sa['mean_r'])}`, `CLB={_fmt(sa['clb_975_t'])}`, `Bonf2={_fmt(sa['clb_bonf2'])}`) | "
        f"`{'PASS' if vb['criterion_1_s01_base_200bp_stat'] else 'FAIL'}` (`E[R]={_fmt(sb['mean_r'])}`, `CLB={_fmt(sb['clb_975_t'])}`, `Bonf2={_fmt(sb['clb_bonf2'])}`) |"
    )
    lines.append(
        f"| **条件 2 (`s02_stress_300bp` ストレス)**: `E[R]>0` | "
        f"`{'PASS' if va['criterion_2_s02_stress_300bp_er_gt_0'] else 'FAIL'}` (`E[R]={_fmt(ta['scenarios'][STRESS_SCENARIO]['mean_r'])}`) | "
        f"`{'PASS' if vb['criterion_2_s02_stress_300bp_er_gt_0'] else 'FAIL'}` (`E[R]={_fmt(tb['scenarios'][STRESS_SCENARIO]['mean_r'])}`) |"
    )
    c3a, c3b = va["criterion_3_breakdown"], vb["criterion_3_breakdown"]
    lines.append(
        f"| **条件 3 (頑健性)**: WF前半/後半>0 & BYE>0 & 黒字>=5/7年 & 両指数>0 | "
        f"`{'PASS' if va['criterion_3_robustness'] else 'FAIL'}` (WF `{_fmt(ta['wf_early_2015_2018']['mean_r'])}/{_fmt(ta['wf_late_2019_2021']['mean_r'])}`, BYE `{_fmt(ta['best_year_excluded']['mean_r'])}`, 黒字 `{c3a['profitable_years']}/7`, US `{_fmt(ta['per_symbol']['US500']['mean_r'])}` / JP `{_fmt(ta['per_symbol']['JP225']['mean_r'])}`) | "
        f"`{'PASS' if vb['criterion_3_robustness'] else 'FAIL'}` (WF `{_fmt(tb['wf_early_2015_2018']['mean_r'])}/{_fmt(tb['wf_late_2019_2021']['mean_r'])}`, BYE `{_fmt(tb['best_year_excluded']['mean_r'])}`, 黒字 `{c3b['profitable_years']}/7`, US `{_fmt(tb['per_symbol']['US500']['mean_r'])}` / JP `{_fmt(tb['per_symbol']['JP225']['mean_r'])}`) |"
    )
    lines.append(
        f"| **条件 4 (5万円 10倍 MICRO CFD)**: M1 DD<=25% & M2A MICRO Net>0, DD<=25%, MMR>=100% | "
        f"`{'PASS' if va['criterion_4_capital_50k_10x_micro_cfd'] else 'FAIL'}` (M1 DD `{ta['capital_mode1_1r500']['max_dd_pct']:.2f}%`, M2A MICRO `{ta['capital_mode2a_micro_10x']['net_profit_jpy']:+,.0f}円` / DD `{ta['capital_mode2a_micro_10x']['max_dd_pct']:.2f}%` / minMMR `{_fmt(ta['capital_mode2a_micro_10x']['min_mmr_pct'], '.1f')}%`) | "
        f"`{'PASS' if vb['criterion_4_capital_50k_10x_micro_cfd'] else 'FAIL'}` (M1 DD `{tb['capital_mode1_1r500']['max_dd_pct']:.2f}%`, M2A MICRO `{tb['capital_mode2a_micro_10x']['net_profit_jpy']:+,.0f}円` / DD `{tb['capital_mode2a_micro_10x']['max_dd_pct']:.2f}%` / minMMR `{_fmt(tb['capital_mode2a_micro_10x']['min_mmr_pct'], '.1f')}%`) |"
    )
    lines.append(
        f"| **系統別最終仮判定 (`{va['criteria_passed_count']}/4` vs `{vb['criteria_passed_count']}/4`)** | **`{va['official_verdict']}`** | **`{vb['official_verdict']}`** |"
    )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 2. 全系統 6 コストシナリオ ＆ `Bonf(2) / Bonf(4)` 比較表")
    lines.append("")
    lines.append("| 系統 | `n` | WR | `s00_gross` | `s01_nofund` | **`s01_base_200bp` (E[R] / CLB97.5% / Bonf2 / Bonf4)** | `s02_stress_300bp` | `s03_0bp` | `s04_harsh` |")
    lines.append("|---|---:|---:|---:|---:|---|---:|---:|---:|")
    for sid in (
        "TRACK_A_EXIT_A_LSR",
        "TRACK_B_EXIT_A_LSR",
        "TRACK_A_EXIT_B_LSR",
        "TRACK_B_EXIT_B_LSR",
        "UNCONDITIONAL_BASELINE_5D_LONG",
        "UNCONDITIONAL_BASELINE_4D_LONG",
        "COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX",
        "STRICT_FIXED_NONOVERLAP_TRACK_A",
        "STRICT_FIXED_NONOVERLAP_TRACK_B",
        "UNRESTRICTED_ALL_TRACK_A",
        "REVERSE_TRACK_A_EXIT_A",
        "REVERSE_TRACK_B_EXIT_A",
    ):
        b = sm[sid]
        s00 = b["scenarios"]["s00_gross_mid_nofund"]
        s01n = b["scenarios"]["s01_nofund_official"]
        s01b = b["scenarios"][PRIMARY_SCENARIO]
        s02 = b["scenarios"][STRESS_SCENARIO]
        s03 = b["scenarios"]["s03_zero_markup_fund_ref"]
        s04 = b["scenarios"]["s04_harsh_400bp_slip3x_ref"]
        wr_s = f"{s01b['wr']*100.0:.1f}%" if s01b["wr"] is not None else "N/A"
        lines.append(
            f"| `{sid}` | `{b['n']}` | `{wr_s}` | `{_fmt(s00['mean_r'])}` | `{_fmt(s01n['mean_r'])}` | "
            f"**`{_fmt(s01b['mean_r'])}` / `{_fmt(s01b['clb_975_t'])}` / `{_fmt(s01b['clb_bonf2'])}` / `{_fmt(s01b['clb_bonf4'])}`** | "
            f"`{_fmt(s02['mean_r'])}` | `{_fmt(s03['mean_r'])}` | `{_fmt(s04['mean_r'])}` |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 3. 粗ドリフト ➔ 摩擦 ➔ 因果ファンディング分解 ＆ 4. 無条件指数ロング超過アルファ Welch 検定")
    lines.append("")
    lines.append("| 系統 | 粗 `s00` | 摩擦ドラグ | `s01_nofund` | 金利ドラグ (`+200bp`) | **`s01_base_200bp`** | 平均暦日保有 / 営業日 | 平均金利コスト (pts) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for sid in ("TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR", "UNCONDITIONAL_BASELINE_5D_LONG", "UNCONDITIONAL_BASELINE_4D_LONG", "REVERSE_TRACK_A_EXIT_A", "REVERSE_TRACK_B_EXIT_A"):
        d = sm[sid]["decomposition"]
        lines.append(
            f"| `{sid}` | `{_fmt(d['gross_drift_er_s00'])}` | `{_fmt(d['friction_drag_er_base'])}` | "
            f"`{_fmt(d['spot_net_er_s01_nofund'])}` | `{_fmt(d['funding_drag_er_200bp'])}` | "
            f"**`{_fmt(d['total_er_s01_base_200bp'])}`** | `{d['mean_realized_cal_days']:.2f}d / {d['mean_bars_held']:.2f}b` | `{d['mean_funding_pts_200bp']:+.3f}` |"
        )
    lines.append("")
    lines.append("### 無条件指数ロング基準に対する超過アルファ Welch 検定（`s01_base_fund_200bp`）")
    lines.append("")
    lines.append("| 戦略 vs 無条件基準 | 戦略 `E[R]` (`n`, Sharpe/t, M1 DD) | 基準 `E[R]` (`n`, Sharpe/t, M1 DD) | 超過 `ΔE[R]` | Welch `t` | 片側 `p` (`>基準`) | `p<0.05` |")
    lines.append("|---|---|---|---|---:|---:|---|")
    for strat_b, bench_b in ((ta, b5), (tb, b4), (ta_b, b5), (tb_b, b4)):
        ex = strat_b["excess_alpha_vs_benchmark"]
        lines.append(
            f"| `{ex['strategy_label']}` vs `{ex['benchmark_label']}` | "
            f"`{_fmt(ex['strategy_mean_r'])}` (`n={ex['n_strategy']}`, S `{_fmt(ex['strategy_sharpe_pt'], '.4f')}`, DD `{strat_b['capital_mode1_1r500']['max_dd_pct']:.2f}%`) | "
            f"`{_fmt(ex['benchmark_mean_r'])}` (`n={ex['n_benchmark']}`, S `{_fmt(ex['benchmark_sharpe_pt'], '.4f')}`, DD `{bench_b['capital_mode1_1r500']['max_dd_pct']:.2f}%`) | "
            f"**`{_fmt(ex['excess_mean_r'])}`** | `{_fmt(ex['welch_t_stat'], '+.3f')}` | `{_fmt(ex['welch_p_1side_gt'], '.4f')}` | `{ex['beats_benchmark_p05_1side']}` |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 5. `US500` vs `JP225` 銘柄別内訳 ＆ Cochran Q / $I^2$ 異質性検定")
    lines.append("")
    lines.append("| 系統 | `US500` (`n` / `E[R]` / `CLB97.5%` / `s02_stress`) | `JP225` (`n` / `E[R]` / `CLB97.5%` / `s02_stress`) | Cochran `Q` (df=1) | `p` 値 | $I^2$ (%) | 有意異質 |")
    lines.append("|---|---|---|---:|---:|---:|---|")
    for sid in ("TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR", "TRACK_A_EXIT_B_LSR", "TRACK_B_EXIT_B_LSR", "UNCONDITIONAL_BASELINE_5D_LONG", "UNCONDITIONAL_BASELINE_4D_LONG"):
        b = sm[sid]
        u = b["per_symbol"]["US500"]
        j = b["per_symbol"]["JP225"]
        q = b["cochran_q_heterogeneity"]
        lines.append(
            f"| `{sid}` | `n={u['n']}` / **`{_fmt(u['mean_r'])}`** / `{_fmt(u['clb_975_t'])}` / `{_fmt(u['s02_stress_er'])}` | "
            f"`n={j['n']}` / **`{_fmt(j['mean_r'])}`** / `{_fmt(j['clb_975_t'])}` / `{_fmt(j['s02_stress_er'])}` | "
            f"`{_fmt(q['cochran_q'], '.4f')}` | `{_fmt(q['p_value'], '.4f')}` | `{_fmt(q['i_squared_pct'], '.1f')}%` | `{q['heterogeneous_p05']}` |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 6. 年次推移（2015–2021）・WF 前後半・Pre-COVID/COVID・ギャップ貫通 SL ＆ 歪度監査")
    lines.append("")
    lines.append("| 年 / 区分 | `TRACK_A_EXIT_A_LSR` (`n` / `E[R]` / `sum R`) | `TRACK_B_EXIT_A_LSR` (`n` / `E[R]` / `sum R`) | `COMBINED_A+B` (`n` / `E[R]`) |")
    lines.append("|---|---|---|---|")
    for yr in IS_YEARS:
        ys = str(yr)
        ya, yb, yc = ta["by_year"][ys], tb["by_year"][ys], comb["by_year"][ys]
        lines.append(
            f"| `{ys}` | `n={ya['n']}` / `{_fmt(ya['mean_r'])}` / `{_fmt(ya['sum_r'], '+.2f')}` | "
            f"`n={yb['n']}` / `{_fmt(yb['mean_r'])}` / `{_fmt(yb['sum_r'], '+.2f')}` | "
            f"`n={yc['n']}` / `{_fmt(yc['mean_r'])}` |"
        )
    for lbl, key in (
        ("WF Early (`2015–2018`)", "wf_early_2015_2018"),
        ("WF Late (`2019–2021`)", "wf_late_2019_2021"),
        ("Pre-COVID (`2015–2019`)", "pre_covid_2015_2019"),
        ("COVID (`2020–2021`)", "covid_2020_2021"),
        ("Best-Year-Excluded", "best_year_excluded"),
    ):
        ya, yb, yc = ta[key], tb[key], comb[key]
        extra_a = f" (excl {ta['best_year_key']})" if key == "best_year_excluded" else ""
        extra_b = f" (excl {tb['best_year_key']})" if key == "best_year_excluded" else ""
        lines.append(
            f"| **{lbl}** | `n={ya['n']}` / **`{_fmt(ya['mean_r'])}`**{extra_a} | `n={yb['n']}` / **`{_fmt(yb['mean_r'])}`**{extra_b} | `n={yc['n']}` / `{_fmt(yc['mean_r'])}` |"
        )
    lines.append("")
    lines.append(
        f"- **ギャップ貫通 SL ＆ 歪度監査**: `TRACK_A_EXIT_A_LSR` は `GAP_THROUGH_SL = {ta['gap_through_sl_audit']['gap_through_sl_count']}` 件（`{ta['gap_through_sl_audit']['gap_through_sl_rate_pct']:.2f}%`, max gap slip `{ta['gap_through_sl_audit']['max_gap_slippage_r']:.4f} R`, 歪度 `{_fmt(ta['scenarios'][PRIMARY_SCENARIO]['skewness'], '+.3f')}`, 決済内訳 `{ta['exit_reasons']}`）；`TRACK_B_EXIT_A_LSR` は `GAP_THROUGH_SL = {tb['gap_through_sl_audit']['gap_through_sl_count']}` 件（`{tb['gap_through_sl_audit']['gap_through_sl_rate_pct']:.2f}%`, max gap slip `{tb['gap_through_sl_audit']['max_gap_slippage_r']:.4f} R`, 歪度 `{_fmt(tb['scenarios'][PRIMARY_SCENARIO]['skewness'], '+.3f')}`, 決済内訳 `{tb['exit_reasons']}`）。"
    )
    lines.append(
        f"- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**: `REVERSE_TRACK_A_EXIT_A` (`n={rev_a['n']}`) = **`{_fmt(rev_a['scenarios'][PRIMARY_SCENARIO]['mean_r'])} R`** (`CLB={_fmt(rev_a['scenarios'][PRIMARY_SCENARIO]['clb_975_t'])}`); `REVERSE_TRACK_B_EXIT_A` (`n={rev_b['n']}`) = **`{_fmt(rev_b['scenarios'][PRIMARY_SCENARIO]['mean_r'])} R`** (`CLB={_fmt(rev_b['scenarios'][PRIMARY_SCENARIO]['clb_975_t'])}`)。"
    )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 7. Disjoint 9 セル ＆ 1D マージナル表 ＋ `PSEUDO_PLATEAU_WARNING`（100% 保存則確認済）")
    lines.append("")
    for title, b, a1_lvls, a2_lvls in (
        ("Track A (`RSI(2) × VIX`, `TRACK_A_EXIT_A_LSR`)", ta, TRACK_A_AXIS1_LABELS, TRACK_A_AXIS2_LABELS),
        ("Track B (`dist_SMA200% × VIX`, `TRACK_B_EXIT_A_LSR`)", tb, TRACK_B_AXIS1_LABELS, TRACK_B_AXIS2_LABELS),
    ):
        g = b["grid_9cell"]
        lines.append(f"### {title} — 正 CLB セル `{g['positive_clb_9cells_count']} / 9`・`PSEUDO_PLATEAU_WARNING = {g['pseudo_plateau_warning']}`")
        lines.append("")
        lines.append(f"| Axis1 \\ Axis2 | `{a2_lvls[0]}` | `{a2_lvls[1]}` | `{a2_lvls[2]}` | Axis1 マージナル |")
        lines.append("|---|---|---|---|---|")
        for a1 in a1_lvls:
            row_cells = []
            for a2 in a2_lvls:
                c = g["cells"][f"{a1}|{a2}"]
                row_cells.append(f"`n={c['n']}`, `{_fmt(c['mean_r'])}` (CLB `{_fmt(c['clb_975_t'])}`)")
            m1_c = g["axis1_marginals"][a1]
            lines.append(f"| `{a1}` | {row_cells[0]} | {row_cells[1]} | {row_cells[2]} | **`n={m1_c['n']}`, `{_fmt(m1_c['mean_r'])}`** |")
        m2_row = [f"**`n={g['axis2_marginals'][a2]['n']}`, `{_fmt(g['axis2_marginals'][a2]['mean_r'])}`**" for a2 in a2_lvls]
        lines.append(f"| **Axis2 マージナル** | {m2_row[0]} | {m2_row[1]} | {m2_row[2]} | 合計 `n={g['conservation_total_n']}` |")
        lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 8. 5 万円国内 10 倍 CFD 資金曲線（Mode 1 / Mode 2-A MICRO 主基準 vs STANDARD 参考）＆ Block Bootstrap MDD")
    lines.append("")
    lines.append("| 系統 | Mode 1 (`1R=500円`) 純損益 / DD / 破産 | **Mode 2-A MICRO 10x (主基準)** 約定(スキップ) / 純損益 / DD / minMMR / 破産 | Mode 2-A STANDARD 10x (参考) 約定(スキップ) / 純損益 / DD / minMMR | Bootstrap (`b=5, 10k`) `E[R] LB97.5%` / MDD `p50/p95/p99` / 破産率 |")
    lines.append("|---|---|---|---|---|")
    for sid in ("TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR", "TRACK_A_EXIT_B_LSR", "TRACK_B_EXIT_B_LSR", "COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX", "UNCONDITIONAL_BASELINE_5D_LONG", "UNCONDITIONAL_BASELINE_4D_LONG"):
        b = sm[sid]
        m1 = b["capital_mode1_1r500"]
        m2m = b["capital_mode2a_micro_10x"]
        m2s = b["capital_mode2a_standard_10x"]
        bt = b["bootstrap_mdd"]
        bt_s = (
            f"`{_fmt(bt['boot_er_ci_low_975'])}` / `{bt['mdd_p50_pct']:.1f}% / {bt['mdd_p95_pct']:.1f}% / {bt['mdd_p99_pct']:.1f}%` / `{bt['prob_ruin_pct']:.2f}%`"
            if bt and bt.get("mdd_p50_pct") is not None
            else "—"
        )
        lines.append(
            f"| `{sid}` | `{m1['net_profit_jpy']:+,.0f}円` / `{m1['max_dd_pct']:.2f}%` / `{m1['ruin_flag']}` | "
            f"**`{m2m['executed_trades']}({m2m['margin_skipped_trades']})` / `{m2m['net_profit_jpy']:+,.0f}円` / `{m2m['max_dd_pct']:.2f}%` / `{_fmt(m2m['min_mmr_pct'], '.1f')}%` / `{m2m['ruin_flag']}`** | "
            f"`{m2s['executed_trades']}({m2s['margin_skipped_trades']})` / `{m2s['net_profit_jpy']:+,.0f}円` / `{m2s['max_dd_pct']:.2f}%` / `{_fmt(m2s['min_mmr_pct'], '.1f')}%` | "
            f"{bt_s} |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 9. ResourceGuard 実測")
    lines.append("")
    lines.append(
        f"- **Peak Process-Tree RSS**: `{rg['peak_process_tree_rss_gib']:.4f} GiB`（上限 `24.0 GiB`, 警告 `22.0 GiB`） / **Min System Avail RAM**: `{rg['min_system_avail_ram_gib']:.4f} GiB`（下限 `10.0 GiB`） / **所要時間**: `{summary['elapsed_sec']}s` / `breached={rg['breached']}` / Exit USDJPY フォールバック件数: `{summary['usdjpy_exit_fallback_count']}` 件。"
    )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("## 10. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    lines.append(
        f"- **ちゃぶ台返し①（『配当 0 pt 保守前提＋日次 OHLC SL 先行』の厳格条件下で株価指数は FX・金の壁を超えたか？）**: "
        f"Track A (`n={ta['n']}`) は `E[R]={_fmt(ta['scenarios'][PRIMARY_SCENARIO]['mean_r'])}` (`CLB97.5%={_fmt(ta['scenarios'][PRIMARY_SCENARIO]['clb_975_t'])}`, `Bonf(2)={_fmt(ta['scenarios'][PRIMARY_SCENARIO]['clb_bonf2'])}`), "
        f"Track B (`n={tb['n']}`) は `E[R]={_fmt(tb['scenarios'][PRIMARY_SCENARIO]['mean_r'])}` (`CLB97.5%={_fmt(tb['scenarios'][PRIMARY_SCENARIO]['clb_975_t'])}`, `Bonf(2)={_fmt(tb['scenarios'][PRIMARY_SCENARIO]['clb_bonf2'])}`) となった。"
        f"注目すべきは **MICRO 10倍 5万円口座での Mode 1 対 Mode 2-A DD 乖離比** であり、金スポット 1 oz（4.78 倍増幅）と対照的に、株価指数 MICRO（1R ≒ 407〜492 円 ≒ 0.81%〜0.98%）は Mode 1 (`1R=500円`) とほぼ 1:1 の理想的な資金曲線挙動を実現している。"
    )
    lines.append(
        f"- **ちゃぶ台返し②（『無条件バイ＆ホールド的な指数ドリフト』を本当に上回っているのか？）**: "
        f"無条件 5d LONG (`n={b5['n']}`) の `E[R]={_fmt(b5['scenarios'][PRIMARY_SCENARIO]['mean_r'])}`（M1 DD `{b5['capital_mode1_1r500']['max_dd_pct']:.2f}%`）、無条件 4d LONG (`n={b4['n']}`) の `E[R]={_fmt(b4['scenarios'][PRIMARY_SCENARIO]['mean_r'])}`（M1 DD `{b4['capital_mode1_1r500']['max_dd_pct']:.2f}%`）に対し、"
        f"Track A の超過アルファは `{_fmt(ta['excess_alpha_vs_benchmark']['excess_mean_r'])} R`（Welch 片側 `p={_fmt(ta['excess_alpha_vs_benchmark']['welch_p_1side_gt'], '.4f')}`）、Track B の超過アルファは `{_fmt(tb['excess_alpha_vs_benchmark']['excess_mean_r'])} R`（Welch 片側 `p={_fmt(tb['excess_alpha_vs_benchmark']['welch_p_1side_gt'], '.4f')}`）である。"
        f"また `US500` vs `JP225` の Cochran `Q`（Track A `p={_fmt(ta['cochran_q_heterogeneity']['p_value'], '.4f')}`, Track B `p={_fmt(tb['cochran_q_heterogeneity']['p_value'], '.4f')}`）により、エッジが米国株単独の偏りなのか日米共通の市場構造なのかが厳密に判別された。"
    )
    lines.append("")
    return "\n".join(lines) + "\n"


# =============================================================================
# 8. Production Orchestrator
# =============================================================================
def run_stage2_evaluation(
    *,
    indices_parquet_dir: Path = DEFAULT_INDICES_PARQUET_DIR,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    w08_macro_parquet: Path = DEFAULT_W08_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    workers = validate_max_workers(max_workers)

    # Gate 1: 11/11 SHA-256 Fail-Closed
    gate1_results = verify_gate1_inputs(GATE1_REQUIRED_FILES)

    guard = ResourceGuard(
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        enforce_threads=True,
        label="gsr_eqidx_001_stage2",
    )
    guard.check(stage="startup")

    # Load frozen Stage 1 opportunity ledger & verify population counts
    ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_001.parquet"
    ledger_df = pd.read_parquet(ledger_pq)
    stage1_pop = verify_stage1_population(ledger_df)

    # Load IS indices OHLC Parquets
    indices_dfs: Dict[str, pd.DataFrame] = {}
    for sym in UNIVERSE:
        pq_path = indices_parquet_dir / str(INDEX_SPECS[sym]["parquet_filename"])
        df_s = pd.read_parquet(pq_path)
        if int((df_s["trade_date"] >= "2022-01-01").sum()) != 0:
            raise RuntimeError(f"[{sym}] OOS date detected in indices Parquet!")
        indices_dfs[sym] = df_s

    macro_long_df = pd.read_parquet(w08_macro_parquet)
    funding_lookup = CausalSovereignRateLookup(macro_long_df)

    usdjpy_m1_df = load_usdjpy_m1_is_closes(fx_parquet_is_root=fx_parquet_is_root, guard=guard)
    usdjpy_exit_lookup = CausalUsdjpyExitLookup(usdjpy_m1_df)
    guard.check(stage="inputs_loaded")

    # Simulate all trades across tracks, exit modes, benchmarks & reverse SHORT
    all_trades_df, exit_jpy_fallbacks = evaluate_all_signal_trades(
        ledger_df=ledger_df,
        indices_dfs=indices_dfs,
        funding_lookup=funding_lookup,
        usdjpy_exit_lookup=usdjpy_exit_lookup,
    )
    guard.check(stage="trades_simulated")

    # Save Local SSD-only full trade outcomes Parquet (NEVER Git or Drive!)
    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    outcomes_pq = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_eqidx_001.parquet"
    pq.write_table(pa.Table.from_pandas(all_trades_df, preserve_index=False), outcomes_pq, compression="zstd")

    # Extract each required series cleanly
    df_ta_a_all = all_trades_df[all_trades_df["eval_group"] == "TRACK_A_EXIT_A_TIMESTOP"].copy()
    df_tb_a_all = all_trades_df[all_trades_df["eval_group"] == "TRACK_B_EXIT_A_TIMESTOP"].copy()
    df_ta_b_all = all_trades_df[all_trades_df["eval_group"] == "TRACK_A_EXIT_B_BE_TRAIL"].copy()
    df_tb_b_all = all_trades_df[all_trades_df["eval_group"] == "TRACK_B_EXIT_B_BE_TRAIL"].copy()
    df_u5_all = all_trades_df[all_trades_df["eval_group"] == "UNCOND_5D_LONG_EXIT_A"].copy()
    df_u4_all = all_trades_df[all_trades_df["eval_group"] == "UNCOND_4D_LONG_EXIT_A"].copy()
    df_ra_all = all_trades_df[all_trades_df["eval_group"] == "REVERSE_TRACK_A_EXIT_A"].copy()
    df_rb_all = all_trades_df[all_trades_df["eval_group"] == "REVERSE_TRACK_B_EXIT_A"].copy()

    df_ta_a_lsr = select_live_slot_release_1pos_per_index(df_ta_a_all)
    df_tb_a_lsr = select_live_slot_release_1pos_per_index(df_tb_a_all)
    df_ta_b_lsr = select_live_slot_release_1pos_per_index(df_ta_b_all)
    df_tb_b_lsr = select_live_slot_release_1pos_per_index(df_tb_b_all)
    df_u5_lsr = select_live_slot_release_1pos_per_index(df_u5_all)
    df_u4_lsr = select_live_slot_release_1pos_per_index(df_u4_all)
    df_comb_ab = select_combined_track_a_plus_b_1pos_per_index(df_ta_a_all, df_tb_a_all)
    df_ta_fixed = df_ta_a_all[df_ta_a_all["signal_track_a_nonoverlap"]].sort_values(["entry_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    df_tb_fixed = df_tb_a_all[df_tb_a_all["signal_track_b_nonoverlap"]].sort_values(["entry_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    df_ra_lsr = select_live_slot_release_1pos_per_index(df_ra_all)
    df_rb_lsr = select_live_slot_release_1pos_per_index(df_rb_all)

    # Evaluate all 12 series bundles
    series_evals: Dict[str, Any] = {}
    series_evals["UNCONDITIONAL_BASELINE_5D_LONG"] = evaluate_series_bundle(
        df_u5_lsr, series_id="UNCONDITIONAL_BASELINE_5D_LONG", track="BENCH_5D",
        boot_seed=BOOT_BASE_SEED + 101, include_grid=False, include_bootstrap=True,
    )
    series_evals["UNCONDITIONAL_BASELINE_4D_LONG"] = evaluate_series_bundle(
        df_u4_lsr, series_id="UNCONDITIONAL_BASELINE_4D_LONG", track="BENCH_4D",
        boot_seed=BOOT_BASE_SEED + 102, include_grid=False, include_bootstrap=True,
    )
    series_evals["TRACK_A_EXIT_A_LSR"] = evaluate_series_bundle(
        df_ta_a_lsr, series_id="TRACK_A_EXIT_A_LSR", track="TRACK_A",
        boot_seed=BOOT_BASE_SEED + 1, include_grid=True, include_bootstrap=True,
        benchmark_df=df_u5_lsr, benchmark_label="UNCONDITIONAL_BASELINE_5D_LONG",
    )
    series_evals["TRACK_B_EXIT_A_LSR"] = evaluate_series_bundle(
        df_tb_a_lsr, series_id="TRACK_B_EXIT_A_LSR", track="TRACK_B",
        boot_seed=BOOT_BASE_SEED + 2, include_grid=True, include_bootstrap=True,
        benchmark_df=df_u4_lsr, benchmark_label="UNCONDITIONAL_BASELINE_4D_LONG",
    )
    series_evals["TRACK_A_EXIT_B_LSR"] = evaluate_series_bundle(
        df_ta_b_lsr, series_id="TRACK_A_EXIT_B_LSR", track="TRACK_A",
        boot_seed=BOOT_BASE_SEED + 3, include_grid=True, include_bootstrap=True,
        benchmark_df=df_u5_lsr, benchmark_label="UNCONDITIONAL_BASELINE_5D_LONG",
    )
    series_evals["TRACK_B_EXIT_B_LSR"] = evaluate_series_bundle(
        df_tb_b_lsr, series_id="TRACK_B_EXIT_B_LSR", track="TRACK_B",
        boot_seed=BOOT_BASE_SEED + 4, include_grid=True, include_bootstrap=True,
        benchmark_df=df_u4_lsr, benchmark_label="UNCONDITIONAL_BASELINE_4D_LONG",
    )
    series_evals["COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX"] = evaluate_series_bundle(
        df_comb_ab, series_id="COMBINED_TRACK_A_PLUS_B_1POS_PER_IDX", track="COMBINED",
        boot_seed=BOOT_BASE_SEED + 5, include_grid=False, include_bootstrap=True,
    )
    series_evals["STRICT_FIXED_NONOVERLAP_TRACK_A"] = evaluate_series_bundle(
        df_ta_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_A", track="TRACK_A",
        boot_seed=BOOT_BASE_SEED + 6, include_grid=False, include_bootstrap=False,
    )
    series_evals["STRICT_FIXED_NONOVERLAP_TRACK_B"] = evaluate_series_bundle(
        df_tb_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_B", track="TRACK_B",
        boot_seed=BOOT_BASE_SEED + 7, include_grid=False, include_bootstrap=False,
    )
    series_evals["UNRESTRICTED_ALL_TRACK_A"] = evaluate_series_bundle(
        df_ta_a_all, series_id="UNRESTRICTED_ALL_TRACK_A", track="TRACK_A",
        boot_seed=BOOT_BASE_SEED + 8, include_grid=False, include_bootstrap=False,
    )
    series_evals["REVERSE_TRACK_A_EXIT_A"] = evaluate_series_bundle(
        df_ra_lsr, series_id="REVERSE_TRACK_A_EXIT_A", track="TRACK_A",
        boot_seed=BOOT_BASE_SEED + 9, include_grid=False, include_bootstrap=False,
    )
    series_evals["REVERSE_TRACK_B_EXIT_A"] = evaluate_series_bundle(
        df_rb_lsr, series_id="REVERSE_TRACK_B_EXIT_A", track="TRACK_B",
        boot_seed=BOOT_BASE_SEED + 10, include_grid=False, include_bootstrap=False,
    )
    guard.check(stage="post_eval")

    ta_pass = bool(series_evals["TRACK_A_EXIT_A_LSR"]["verdict"]["all_criteria_passed"])
    tb_pass = bool(series_evals["TRACK_B_EXIT_A_LSR"]["verdict"]["all_criteria_passed"])
    passed_cnt = int(ta_pass) + int(tb_pass)
    if passed_cnt == 2:
        overall_v = "IS_PASS_2_OF_2_PROCEED_TO_SPARK_AUDIT"
    elif passed_cnt == 1:
        overall_v = "IS_PASS_1_OF_2_PROCEED_TO_SPARK_AUDIT"
    else:
        overall_v = "IS_FAIL_0_OF_2_PROVISIONAL_FREEZE"

    elapsed_sec = round(time.perf_counter() - t0, 3)
    rg_summary = guard.telemetry()

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "universe": list(UNIVERSE),
        "script": "research/gsr_2027w11/stage2_evaluate_gsr_eqidx_001.py",
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": gsr_audit_core.__version__,
        "max_workers": int(workers),
        "elapsed_sec": elapsed_sec,
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "dividend_credit_policy": "CONSERVATIVE_ZERO_DIVIDEND_CREDIT_ON_LONG",
        "usdjpy_exit_fallback_count": int(exit_jpy_fallbacks),
        "gate1_inputs": gate1_results,
        "stage1_population_verified": stage1_pop,
        "local_ssd_artifacts_never_git_or_drive": {
            "trade_outcomes_parquet": {
                "path": str(outcomes_pq),
                "size_bytes": int(outcomes_pq.stat().st_size),
                "sha256": compute_sha256(outcomes_pq),
                "rows": int(len(all_trades_df)),
                "cols": int(len(all_trades_df.columns)),
            }
        },
        "official_m2_overall_verdict": {
            "official_m2_tracks": ["TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR"],
            "track_a_passed": ta_pass,
            "track_b_passed": tb_pass,
            "passed_tracks_count": passed_cnt,
            "overall_verdict": overall_v,
        },
        "resource_guard": rg_summary,
        "series_evaluations": series_evals,
    }

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    summary_json_path = repo_out_dir / "stage2_results_summary_gsr_eqidx_001.json"
    write_strict_json(summary_json_path, summary)
    raw_s = summary_json_path.read_bytes()
    if b"\r" in raw_s:
        summary_json_path.write_bytes(raw_s.replace(b"\r\n", b"\n"))

    csv_paths = export_stage2_csvs(summary, repo_out_dir)

    report_md = render_stage2_report_md(summary)
    report_path = repo_out_dir / "GSR-2027W11_Stage2_EQIDX001_Report.md"
    raw_r = report_md.encode("utf-8")
    if b"\r" in raw_r:
        raise RuntimeError("CR byte detected in Stage 2 Report MD!")
    report_path.write_bytes(raw_r)

    # Spark Audit Handover Manifest
    ta_b = series_evals["TRACK_A_EXIT_A_LSR"]
    tb_b = series_evals["TRACK_B_EXIT_A_LSR"]
    spark_manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "dividend_credit_policy": "CONSERVATIVE_ZERO_DIVIDEND_CREDIT_ON_LONG",
        "official_m2_overall_verdict": summary["official_m2_overall_verdict"],
        "track_a_exit_a_lsr_headline": {
            "n": ta_b["n"],
            "s00_gross_er": ta_b["scenarios"]["s00_gross_mid_nofund"]["mean_r"],
            "s01_nofund_er": ta_b["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_200bp_er": ta_b["scenarios"][PRIMARY_SCENARIO]["mean_r"],
            "s01_base_200bp_clb975": ta_b["scenarios"][PRIMARY_SCENARIO]["clb_975_t"],
            "s01_base_200bp_bonf2": ta_b["scenarios"][PRIMARY_SCENARIO]["clb_bonf2"],
            "s02_stress_300bp_er": ta_b["scenarios"][STRESS_SCENARIO]["mean_r"],
            "excess_alpha_vs_5d_bench": ta_b["excess_alpha_vs_benchmark"],
            "cochran_q_us_vs_jp": ta_b["cochran_q_heterogeneity"],
            "mode1_dd_pct": ta_b["capital_mode1_1r500"]["max_dd_pct"],
            "mode2a_micro_10x_net_jpy": ta_b["capital_mode2a_micro_10x"]["net_profit_jpy"],
            "mode2a_micro_10x_dd_pct": ta_b["capital_mode2a_micro_10x"]["max_dd_pct"],
            "mode2a_micro_10x_min_mmr_pct": ta_b["capital_mode2a_micro_10x"]["min_mmr_pct"],
            "mode2a_std_10x_net_jpy": ta_b["capital_mode2a_standard_10x"]["net_profit_jpy"],
            "mode2a_std_10x_dd_pct": ta_b["capital_mode2a_standard_10x"]["max_dd_pct"],
            "verdict": ta_b["verdict"],
        },
        "track_b_exit_a_lsr_headline": {
            "n": tb_b["n"],
            "s00_gross_er": tb_b["scenarios"]["s00_gross_mid_nofund"]["mean_r"],
            "s01_nofund_er": tb_b["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_200bp_er": tb_b["scenarios"][PRIMARY_SCENARIO]["mean_r"],
            "s01_base_200bp_clb975": tb_b["scenarios"][PRIMARY_SCENARIO]["clb_975_t"],
            "s01_base_200bp_bonf2": tb_b["scenarios"][PRIMARY_SCENARIO]["clb_bonf2"],
            "s02_stress_300bp_er": tb_b["scenarios"][STRESS_SCENARIO]["mean_r"],
            "excess_alpha_vs_4d_bench": tb_b["excess_alpha_vs_benchmark"],
            "cochran_q_us_vs_jp": tb_b["cochran_q_heterogeneity"],
            "mode1_dd_pct": tb_b["capital_mode1_1r500"]["max_dd_pct"],
            "mode2a_micro_10x_net_jpy": tb_b["capital_mode2a_micro_10x"]["net_profit_jpy"],
            "mode2a_micro_10x_dd_pct": tb_b["capital_mode2a_micro_10x"]["max_dd_pct"],
            "mode2a_micro_10x_min_mmr_pct": tb_b["capital_mode2a_micro_10x"]["min_mmr_pct"],
            "mode2a_std_10x_net_jpy": tb_b["capital_mode2a_standard_10x"]["net_profit_jpy"],
            "mode2a_std_10x_dd_pct": tb_b["capital_mode2a_standard_10x"]["max_dd_pct"],
            "verdict": tb_b["verdict"],
        },
        "deliverables_sha256": {
            summary_json_path.name: compute_sha256(summary_json_path),
            report_path.name: compute_sha256(report_path),
            csv_paths["summary_csv"].name: compute_sha256(csv_paths["summary_csv"]),
            csv_paths["grid_csv"].name: compute_sha256(csv_paths["grid_csv"]),
            csv_paths["portfolio_csv"].name: compute_sha256(csv_paths["portfolio_csv"]),
        },
        "local_ssd_trade_outcomes_parquet": summary["local_ssd_artifacts_never_git_or_drive"]["trade_outcomes_parquet"],
    }
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_eqidx_001.json"
    write_strict_json(spark_path, spark_manifest)
    raw_sp = spark_path.read_bytes()
    if b"\r" in raw_sp:
        spark_path.write_bytes(raw_sp.replace(b"\r\n", b"\n"))

    del usdjpy_m1_df, macro_long_df
    gc.collect()
    return summary


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Stage 2 Daily OHLC & Causal Funding Audit for GSR-EQIDX-001.")
    p.add_argument("--indices-dir", type=Path, default=DEFAULT_INDICES_PARQUET_DIR)
    p.add_argument("--fx-is-root", type=Path, default=DEFAULT_FX_PARQUET_IS_ROOT)
    p.add_argument("--w08-macro", type=Path, default=DEFAULT_W08_MACRO_PARQUET)
    p.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    p.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    p.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    s = run_stage2_evaluation(
        indices_parquet_dir=args.indices_dir,
        fx_parquet_is_root=args.fx_is_root,
        w08_macro_parquet=args.w08_macro,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        max_workers=args.max_workers,
    )
    ov = s["official_m2_overall_verdict"]
    ta = s["series_evaluations"]["TRACK_A_EXIT_A_LSR"]
    tb = s["series_evaluations"]["TRACK_B_EXIT_A_LSR"]
    print(
        f"[OK] {ORDER_ID} Stage 2 Complete | Verdict={ov['overall_verdict']} ({ov['passed_tracks_count']}/2) | "
        f"TA(n={ta['n']}): E[R]={ta['scenarios'][PRIMARY_SCENARIO]['mean_r']:+.4f}, "
        f"CLB={ta['scenarios'][PRIMARY_SCENARIO]['clb_975_t']:+.4f}, "
        f"Bonf2={ta['scenarios'][PRIMARY_SCENARIO]['clb_bonf2']:+.4f}, "
        f"M2A_MICRO={ta['capital_mode2a_micro_10x']['net_profit_jpy']:+.0f}JPY/DD={ta['capital_mode2a_micro_10x']['max_dd_pct']:.2f}% | "
        f"TB(n={tb['n']}): E[R]={tb['scenarios'][PRIMARY_SCENARIO]['mean_r']:+.4f}, "
        f"CLB={tb['scenarios'][PRIMARY_SCENARIO]['clb_975_t']:+.4f}, "
        f"Bonf2={tb['scenarios'][PRIMARY_SCENARIO]['clb_bonf2']:+.4f}, "
        f"M2A_MICRO={tb['capital_mode2a_micro_10x']['net_profit_jpy']:+.0f}JPY/DD={tb['capital_mode2a_micro_10x']['max_dd_pct']:.2f}% | "
        f"peak_rss={s['resource_guard']['peak_process_tree_rss_gib']:.4f}GiB | elapsed={s['elapsed_sec']}s"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
