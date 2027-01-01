#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w12/stage2_evaluate_gsr_eqidx_002.py

Order GSR-2027W12-S2-EQIDX-002 (Phase 3 Step 3-B Equity Index CFD Round 2 Final Gate):
Stage 2 IS 2015-2021 Conservative Daily OHLC SL-First / Gap-Through & Causal US2Y/JP2Y Funding Audit
for GSR-EQIDX-002 (US500 ^GSPC + JP225 ^N225).

Official Zero-Base M=2 Primary Contract (LONG ONLY, s01_base_fund_200bp, 0 Dividend Credit):
  1. TRACK_A_OVERNIGHT_LONG:
       Enter Close[d] -> Exit Open[d+1] unconditionally (n=2,405: US500 1,386 + JP225 1,019).
       Full overnight gap absorbed honestly at Open[d+1]; 0 intraday exposure.
  2. TRACK_B_20D_EXIT_A_LSR:
       Enter Open[d+1] -> Exit Close[d+20] or SL (planned_sl_pts_b, same-bar SL-first, honest
       gap-through Open[k] fill), 1 position per index Live-Slot-Release (LSR).

Secondary & Diagnostic Companions:
  - TRACK_B_20D_EXIT_B_LSR (Bonf(4): +1.0R net -> next-day k+1 BE + monotonic 2.0*ATR14 trail)
  - UNCONDITIONAL_OVERNIGHT_LONG (n=3,470) vs UNCONDITIONAL_INTRADAY_LONG (n=3,470)
  - TRACK_A_WEEKDAY_1CALDAY vs TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY (exact partition = 2,405)
  - TRACK_A_SENS_VIX20 / TRACK_A_SENS_VIX30
  - UNCONDITIONAL_20D_LONG_LSR (benchmark for Track B Welch excess-alpha)
  - STRICT_FIXED_NONOVERLAP_TRACK_B (n=112 Stage 1 parity)
  - TRACK_B_SENS_RV16_LSR / TRACK_B_SENS_RV25_LSR
  - COMBINED_TRACK_A_PLUS_B_PORTFOLIO (Read-Only MICRO 10x 50k JPY combined portfolio)
  - REVERSE_TRACK_A_OVERNIGHT_SHORT & REVERSE_TRACK_B_20D_SHORT (honest short markup)

ABSOLUTE INVARIANTS:
  - OOS PHYSICAL LOCK & ZERO EXTERNAL NETWORK: max(ts_ms) < 1640995200000 asserted everywhere.
  - CONSERVATIVE_ZERO_DIVIDEND_CREDIT_ON_LONG.
  - FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified).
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
import gc
import json
import math
import platform
import shutil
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

from research.gsr_2027w12.stage1_profile_gsr_eqidx_002 import (
    INDEX_SPECS,
    IS_YEARS,
    MS_PER_MIN,
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS1_LABELS,
    TRACK_A_AXIS2_LABELS,
    TRACK_B_9CELL_LABELS,
    TRACK_B_AXIS1_LABELS,
    TRACK_B_AXIS2_LABELS,
    TRACK_B_HORIZON_BARS,
    UNIVERSE,
    load_usdjpy_m1_is_closes,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Contracts
# =============================================================================
ORDER_ID = "GSR-2027W12-S2-EQIDX-002"
STAGE1_ORDER_ID = "GSR-2027W12-S1-EQIDX-002"
WEEK_ID = "GSR-2027W12"
CANDIDATE_ID = "GSR-EQIDX-002"
STRATEGY_TRACK = "PHASE3_STEP3B_EQUITY_INDEX_CFD_ROUND2_FINAL_GRADUATION_GATE"
STAGE_NAME = "STAGE2_IS_OVERNIGHT_AND_20D_TREND_CONSERVATIVE_SL_FIRST_AND_CAUSAL_FUNDING_AUDIT"
DIVIDEND_CREDIT_POLICY = "CONSERVATIVE_ZERO_DIVIDEND_CREDIT_ON_LONG"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
EXIT_B_TRAIL_ATR_MULT = 2.0  # Frozen W12 Track B EXIT_B spec (2.0 * ATR14)

PRIMARY_SCENARIO = "s01_base_fund_200bp"
STRESS_SCENARIO = "s02_stress_fund_300bp"

COST_SCENARIOS: Dict[str, Dict[str, Any]] = {
    "s00_gross_mid_nofund": {"US500": 0.0, "JP225": 0.0, "funding": False, "markup_pct": 0.00},
    "s01_nofund_official": {"US500": 0.7, "JP225": 12.0, "funding": False, "markup_pct": 0.00},
    "s01_base_fund_200bp": {"US500": 0.7, "JP225": 12.0, "funding": True, "markup_pct": 2.00},
    "s02_stress_fund_300bp": {"US500": 1.0, "JP225": 18.0, "funding": True, "markup_pct": 3.00},
    "s03_zero_markup_fund_ref": {"US500": 0.7, "JP225": 12.0, "funding": True, "markup_pct": 0.00},
    "s04_harsh_400bp_slip3x_ref": {"US500": 1.3, "JP225": 24.0, "funding": True, "markup_pct": 4.00},
}
SCENARIO_ORDER: Tuple[str, ...] = tuple(COST_SCENARIOS.keys())

BONF_M2 = 2
BONF_M4 = 4
MIN_PROFITABLE_YEARS = 5
INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
CFD_LEVERAGE_STATUTORY = 10.0
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0
BOOT_N_RESAMPLES = 10_000
BOOT_BLOCK_SIZE = 5
BOOT_SEED = 20270101

DEFAULT_INDICES_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_indices")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W08_MACRO_PARQUET = Path(
    r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet"
)
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w12")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w12"
DEFAULT_DRIVE_STAGE2_DIR = Path(
    r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証"
)

GATE1_REQUIRED_FILES: Tuple[Dict[str, str], ...] = (
    {
        "name": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "path": str(REPO_ROOT / "00_Project_Control" / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"),
        "sha256": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    },
    {
        "name": "indices_parquet_is_manifest.json (W11 frozen)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w11" / "indices_parquet_is_manifest.json"),
        "sha256": "fa1f00639a9d93e03e3f2dcfbdc8a26ac52de36b5a7a7fe3d6494eaff220b1c6",
    },
    {
        "name": "stage1_profile_gsr_eqidx_002.py (W12 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w12" / "stage1_profile_gsr_eqidx_002.py"),
        "sha256": "3137067610a0b8fc3bae3d696e0301b1c57c1e5ac1d4daa8efbcb0b6250992c0",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_eqidx_002.json (W12 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w12" / "stage1_to_stage2_handover_manifest_gsr_eqidx_002.json"),
        "sha256": "5d0ca89f0ea9a75eda5931bdbeec0d7228e0a82ad424c8d4a372cda58e49e0df",
    },
    {
        "name": "GSR-2027W12_Stage1_EQIDX002_Profile_Report.md (W12 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w12" / "GSR-2027W12_Stage1_EQIDX002_Profile_Report.md"),
        "sha256": "4bb8153a1ecd9956768abc3c3aed3df69484a010ae387aef6b7d8c6cdcfbd4a9",
    },
    {
        "name": "US500_d1_is_2014_2021.parquet (W11 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\US500_d1_is_2014_2021.parquet",
        "sha256": "29de0113ec464daef5932c074acf83a77c70cd6dfc52e85d05e851e702ece438",
    },
    {
        "name": "JP225_d1_is_2014_2021.parquet (W11 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is_indices\JP225_d1_is_2014_2021.parquet",
        "sha256": "5a7c2b15e31a4a45ca6fa6f69dbcaaec38116685c46a08c0920485ce78f8d432",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 SSD)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — USDJPY M1 exit JPY conversion)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_eqidx_002.parquet (W12 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w12\is_2015_2021_opportunity_ledger_gsr_eqidx_002.parquet",
        "sha256": "bc903c648b3459961fc60428633c0f93652aed2ec1387895a2379e4745fc4d67",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_eqidx_002.csv (W12 S1 SSD ledger CSV)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w12\is_2015_2021_opportunity_ledger_gsr_eqidx_002.csv",
        "sha256": "912426d694e56ebfbb35899011702a880a79bd4eac3bf44726b8f0f86ca7091e",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, int] = {
    "total_ledger_rows": 3473,
    "track_a_uncond_total": 3470,
    "track_a_vix25_total": 2405,
    "track_a_vix25_us500": 1386,
    "track_a_vix25_jp225": 1019,
    "track_b_uncond_total": 3432,
    "track_b_rv20_nonov_total": 112,
    "track_b_rv20_nonov_us500": 64,
    "track_b_rv20_nonov_jp225": 48,
}


# =============================================================================
# 2. Fail-Closed Guards & Causal Rate / USDJPY Lookups
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, *, context: str, allow_pre_is: bool = False) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64).ravel()
    if arr.size == 0:
        return
    if int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max_ts_ms={int(np.max(arr))} >= {OOS_START_MS}"
        )
    assert_is_only(arr, context=context, allow_pre_is=allow_pre_is)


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
        "track_a_uncond_total": int(ledger_df["track_a_uncond_eligible"].sum()),
        "track_a_vix25_total": int(ledger_df["track_a_vix_lt_25_official_flag"].sum()),
        "track_a_vix25_us500": int(us["track_a_vix_lt_25_official_flag"].sum()),
        "track_a_vix25_jp225": int(jp["track_a_vix_lt_25_official_flag"].sum()),
        "track_b_uncond_total": int(ledger_df["track_b_uncond_20d_eligible"].sum()),
        "track_b_rv20_nonov_total": int(ledger_df["track_b_rv_lt_20_official_nonoverlap"].sum()),
        "track_b_rv20_nonov_us500": int(us["track_b_rv_lt_20_official_nonoverlap"].sum()),
        "track_b_rv20_nonov_jp225": int(jp["track_b_rv_lt_20_official_nonoverlap"].sum()),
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
    """Strictly causal backward as-of lookup of daily 2Y sovereign yields (r_usd_2y_pct, r_jpy_2y_pct)."""

    def __init__(self, macro_long_df: pd.DataFrame) -> None:
        self._series: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
        for col_name in ("r_usd_2y_pct", "r_jpy_2y_pct"):
            sub = macro_long_df[macro_long_df["series_col"] == col_name].copy()
            if len(sub) == 0:
                raise RuntimeError(f"Missing required sovereign 2Y series: {col_name}")
            if int((sub["obs_date"].astype(str) >= "2022-01-01").sum()) != 0:
                raise RuntimeError(f"[{col_name}] OOS MACRO CONTAMINATION BLOCKED!")
            sub = sub.sort_values("available_at_ts_ms", kind="mergesort")
            ts_arr = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
            val_arr = sub["value"].to_numpy(dtype=np.float64)
            assert_strict_is_ts(ts_arr, context=f"funding_macro:{col_name}", allow_pre_is=True)
            if not bool(np.all(np.isfinite(val_arr))):
                raise RuntimeError(f"[{col_name}] Non-finite rate value detected!")
            self._series[col_name] = (ts_arr, val_arr)

    def lookup_rate_pct(self, series_col: str, query_ts_ms: int) -> float:
        ts_arr, val_arr = self._series[series_col]
        idx = int(np.searchsorted(ts_arr, int(query_ts_ms), side="right")) - 1
        if idx < 0:
            raise RuntimeError(f"[{series_col}] No causal rate <= query_ts_ms={query_ts_ms} (ZERO bfill)")
        return float(val_arr[idx])

    def compute_daily_range_funding_pts(
        self,
        *,
        symbol: str,
        direction_sign: int,
        entry_price: float,
        entry_date_str: str,
        exit_date_str: str,
    ) -> Dict[str, Any]:
        """Accumulate causal daily funding across [entry_date, exit_date) for 0/200/300/400 bp markups."""
        if direction_sign not in (1, -1):
            raise ValueError(f"Invalid direction_sign={direction_sign}")
        d0 = date.fromisoformat(entry_date_str)
        d1 = date.fromisoformat(exit_date_str)
        cal_days = max(0, (d1 - d0).days)
        series_col = str(INDEX_SPECS[symbol]["funding_macro_col"])
        if cal_days == 0:
            return {
                "realized_cal_days": 0,
                "funding_0bp": 0.0,
                "funding_200bp": 0.0,
                "funding_300bp": 0.0,
                "funding_400bp": 0.0,
            }
        daily_unit = float(entry_price) / 365.0
        f0 = f200 = f300 = f400 = 0.0
        for step in range(cal_days):
            d_cal = d0 + timedelta(days=step)
            q_ms = int(round(datetime(d_cal.year, d_cal.month, d_cal.day, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000))
            r_pct = self.lookup_rate_pct(series_col, q_ms)
            if direction_sign == 1:
                f0 += -((r_pct + 0.0) / 100.0) * daily_unit
                f200 += -((r_pct + 2.0) / 100.0) * daily_unit
                f300 += -((r_pct + 3.0) / 100.0) * daily_unit
                f400 += -((r_pct + 4.0) / 100.0) * daily_unit
            else:
                f0 += +((r_pct - 0.0) / 100.0) * daily_unit
                f200 += +((r_pct - 2.0) / 100.0) * daily_unit
                f300 += +((r_pct - 3.0) / 100.0) * daily_unit
                f400 += +((r_pct - 4.0) / 100.0) * daily_unit
        return {
            "realized_cal_days": int(cal_days),
            "funding_0bp": float(f0),
            "funding_200bp": float(f200),
            "funding_300bp": float(f300),
            "funding_400bp": float(f400),
        }


def compute_overnight_funding_pts(
    *,
    direction_sign: int,
    entry_close: float,
    cal_days: int,
    r_2y_causal_pct: float,
) -> Dict[str, Any]:
    """
    Causal overnight funding for Track A (Close[d] -> Open[d+1]):
      LONG (+1):  -cal_days * ((r_2y + markup)/100) * (Close[d] / 365)
      SHORT (-1): +cal_days * ((r_2y - markup)/100) * (Close[d] / 365)
    Markup ALWAYS penalizes the trader on both LONG and SHORT!
    """
    if direction_sign not in (1, -1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")
    unit = float(cal_days) * float(entry_close) / 365.0
    if direction_sign == 1:
        return {
            "realized_cal_days": int(cal_days),
            "funding_0bp": -((r_2y_causal_pct + 0.0) / 100.0) * unit,
            "funding_200bp": -((r_2y_causal_pct + 2.0) / 100.0) * unit,
            "funding_300bp": -((r_2y_causal_pct + 3.0) / 100.0) * unit,
            "funding_400bp": -((r_2y_causal_pct + 4.0) / 100.0) * unit,
        }
    return {
        "realized_cal_days": int(cal_days),
        "funding_0bp": +((r_2y_causal_pct - 0.0) / 100.0) * unit,
        "funding_200bp": +((r_2y_causal_pct - 2.0) / 100.0) * unit,
        "funding_300bp": +((r_2y_causal_pct - 3.0) / 100.0) * unit,
        "funding_400bp": +((r_2y_causal_pct - 4.0) / 100.0) * unit,
    }


class CausalUsdjpyExitLookup:
    """Strictly causal backward lookup of USDJPY M1 close with bar_close_ts_ms <= exit_ts_ms."""

    def __init__(self, usdjpy_m1_df: pd.DataFrame) -> None:
        sub = usdjpy_m1_df.sort_values("bar_close_ts_ms", kind="mergesort")
        self._ts = sub["bar_close_ts_ms"].to_numpy(dtype=np.int64)
        self._c = sub["close"].to_numpy(dtype=np.float64)
        assert_strict_is_ts(self._ts, context="usdjpy_exit_lookup", allow_pre_is=True)

    def lookup(self, exit_ts_ms: int, fallback: float) -> float:
        idx = int(np.searchsorted(self._ts, int(exit_ts_ms), side="right")) - 1
        if idx < 0:
            return float(fallback)
        return float(self._c[idx])


# =============================================================================
# 3. Execution Engines (Track A Overnight/Intraday & Track B 20d OHLC)
# =============================================================================
def simulate_track_b_20d_trade(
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
    Conservative Daily OHLC execution for Track B (20d):
      - EXIT_A_TIMESTOP: Same-bar SL-first + Gap-through-SL honest Open[k] + Time-Stop at Close[d+20].
      - EXIT_B_BE_TRAIL: Upon reaching +1.0R net (+base_friction_pts), activate net BE + monotonic
        2.0 * ATR14 trailing strictly from NEXT trading day k+1 onward (zero intrabar optimism!).
    """
    if exit_mode not in ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL"):
        raise ValueError(f"Unsupported exit_mode: {exit_mode}")
    if direction_sign not in (1, -1):
        raise ValueError(f"Invalid direction_sign: {direction_sign}")

    planned_exit_idx = int(entry_idx + horizon_bars - 1)
    if entry_idx < 0 or planned_exit_idx >= len(opens):
        raise RuntimeError(f"Invalid bar range: entry_idx={entry_idx}, planned_exit_idx={planned_exit_idx}")

    is_long = direction_sign == 1
    entry_open = float(opens[entry_idx])
    e_ts = int(open_ts_ms[entry_idx])
    e_date = str(trade_dates[entry_idx])

    sl_dist = float(planned_sl_pts)
    init_sl = (entry_open - sl_dist) if is_long else (entry_open + sl_dist)
    be_level = (entry_open + float(base_friction_pts)) if is_long else (entry_open - float(base_friction_pts))
    be_trigger_pts = sl_dist + float(base_friction_pts)
    trail_dist = EXIT_B_TRAIL_ATR_MULT * float(atr14_entry)

    cur_stop = init_sl
    be_activated = False
    peak_fav = entry_open

    exit_price = float("nan")
    exit_ts = -1
    exit_date = ""
    exit_reason = "TIME_STOP"
    gap_through_sl = False
    gap_slip_pts = 0.0
    bars_held = horizon_bars

    for k in range(entry_idx, planned_exit_idx + 1):
        o_k = float(opens[k])
        h_k = float(highs[k])
        l_k = float(lows[k])

        # Step 1: Gap-through-SL strictly on k > entry_idx (honest Open[k] fill)
        if k > entry_idx and (direction_sign * (o_k - cur_stop) <= EPS):
            exit_price = o_k
            exit_ts = int(open_ts_ms[k])
            exit_date = str(trade_dates[k])
            gap_through_sl = True
            gap_slip_pts = max(0.0, float(direction_sign) * (cur_stop - o_k))
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_TIMESTOP" or (not be_activated):
                exit_reason = "GAP_THROUGH_SL"
            else:
                exit_reason = "GAP_THROUGH_BE_SL" if abs(cur_stop - be_level) <= EPS else "GAP_THROUGH_TRAIL_SL"
            break

        # Step 2: Same-bar SL-first intraday breach (strictly BEFORE favorable update)
        hit_stop = (l_k <= cur_stop + EPS) if is_long else (h_k >= cur_stop - EPS)
        if hit_stop:
            exit_price = cur_stop
            exit_ts = int(close_ts_ms[k])
            exit_date = str(trade_dates[k])
            bars_held = int(k - entry_idx + 1)
            if exit_mode == "EXIT_A_TIMESTOP" or (not be_activated):
                exit_reason = "SL_HIT"
            else:
                exit_reason = "BE_SL" if abs(cur_stop - be_level) <= EPS else "TRAIL_SL"
            break

        # Step 3: EXIT_B ONLY — update peak_fav & 2.0*ATR14 trail strictly for NEXT bar k+1
        if exit_mode == "EXIT_B_BE_TRAIL":
            if is_long:
                if h_k > peak_fav:
                    peak_fav = h_k
                if (not be_activated) and ((peak_fav - entry_open) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = max(be_level, peak_fav - trail_dist)
                    if cand > cur_stop:
                        cur_stop = cand
            else:
                if l_k < peak_fav:
                    peak_fav = l_k
                if (not be_activated) and ((entry_open - peak_fav) >= be_trigger_pts - EPS):
                    be_activated = True
                if be_activated:
                    cand = min(be_level, peak_fav + trail_dist)
                    if cand < cur_stop:
                        cur_stop = cand

    if exit_ts < 0:
        exit_price = float(closes[planned_exit_idx])
        exit_ts = int(close_ts_ms[planned_exit_idx])
        exit_date = str(trade_dates[planned_exit_idx])
        exit_reason = "TIME_STOP"
        bars_held = int(horizon_bars)

    assert_strict_is_ts(np.array([e_ts, exit_ts], dtype=np.int64), context="track_b_trade", allow_pre_is=False)
    gross_pts = float(direction_sign) * (exit_price - entry_open)
    return {
        "actual_entry_ts_ms": int(e_ts),
        "actual_entry_date": e_date,
        "actual_exit_ts_ms": int(exit_ts),
        "actual_exit_date": exit_date,
        "entry_price": float(entry_open),
        "exit_price": float(exit_price),
        "exit_reason": exit_reason,
        "be_activated": bool(be_activated),
        "gap_through_sl": bool(gap_through_sl),
        "gap_slippage_pts": float(gap_slip_pts),
        "bars_held": int(bars_held),
        "gross_pts": float(gross_pts),
    }


def score_6_scenarios(
    *,
    symbol: str,
    gross_pts: float,
    r_unit_pts: float,
    fund_info: Dict[str, Any],
) -> Dict[str, float]:
    out: Dict[str, float] = {}
    ru = float(r_unit_pts)
    g = float(gross_pts)
    f_map = {
        0.0: float(fund_info["funding_0bp"]),
        2.0: float(fund_info["funding_200bp"]),
        3.0: float(fund_info["funding_300bp"]),
        4.0: float(fund_info["funding_400bp"]),
    }
    for sc_name, sc in COST_SCENARIOS.items():
        fric = float(sc[symbol])
        f_pts = f_map[float(sc["markup_pct"])] if sc["funding"] else 0.0
        net_p = g - fric + f_pts
        out[f"net_pts_{sc_name}"] = net_p
        out[f"r_{sc_name}"] = net_p / ru
    out["friction_drag_r_base"] = -float(COST_SCENARIOS[PRIMARY_SCENARIO][symbol]) / ru
    out["funding_contrib_r_200bp"] = f_map[2.0] / ru
    return out


# =============================================================================
# 4. Statistical Engines, Cochran Q, Welch Excess-Alpha, Capital Sims & Verdict
# =============================================================================
def select_lsr_1pos_per_symbol(df_sub: pd.DataFrame) -> pd.DataFrame:
    if len(df_sub) == 0:
        return df_sub.copy()
    ordered = df_sub.sort_values(["actual_entry_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    last_exit: Dict[str, int] = {}
    keep: List[int] = []
    for idx, row in enumerate(ordered.itertuples(index=False)):
        sym = str(row.symbol)
        e_ts = int(row.actual_entry_ts_ms)
        if e_ts > last_exit.get(sym, -1):
            keep.append(idx)
            last_exit[sym] = int(row.actual_exit_ts_ms)
    return ordered.iloc[keep].reset_index(drop=True)


def compute_r_stats(r_vals: np.ndarray) -> Dict[str, Any]:
    arr = np.asarray(r_vals, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0, "wins": 0, "losses": 0, "wr": None, "pf": None,
            "mean_r": None, "sd_r": None, "se_hac": None, "nw_lag": 0,
            "clb_975_t": None, "clb_bonf2": None, "clb_bonf4": None, "sum_r": 0.0,
        }
    wins = int(np.sum(arr > EPS))
    losses = int(n - wins)
    gp = float(np.sum(arr[arr > EPS], dtype=np.float64))
    gl = float(-np.sum(arr[arr < -EPS], dtype=np.float64))
    pf: Optional[float] = (gp / gl) if gl > 0.0 else (None if gp > 0.0 else 0.0)
    hac = compute_hac_clb_975(arr)
    mean_r = hac["mean"]
    se_hac = hac["se_hac"]
    clb_t = hac["clb_t"]
    sd_r = float(np.std(arr, ddof=1)) if n >= 2 else 0.0
    if n >= 2 and se_hac is not None and mean_r is not None:
        t_b2 = float(stats.t.ppf(1.0 - (0.025 / float(BONF_M2)), df=n - 1))
        t_b4 = float(stats.t.ppf(1.0 - (0.025 / float(BONF_M4)), df=n - 1))
        clb_b2: Optional[float] = float(mean_r - t_b2 * se_hac)
        clb_b4: Optional[float] = float(mean_r - t_b4 * se_hac)
    else:
        clb_b2 = None
        clb_b4 = None
    return {
        "n": n, "wins": wins, "losses": losses, "wr": float(wins / n), "pf": pf,
        "mean_r": mean_r, "sd_r": sd_r, "se_hac": se_hac, "nw_lag": int(hac["nw_lag"]),
        "clb_975_t": clb_t, "clb_bonf2": clb_b2, "clb_bonf4": clb_b4,
        "sum_r": float(np.sum(arr, dtype=np.float64)),
    }


def compute_welch_excess_alpha(strat_r: np.ndarray, bench_r: np.ndarray) -> Dict[str, Any]:
    s = np.asarray(strat_r, dtype=np.float64).ravel()
    b = np.asarray(bench_r, dtype=np.float64).ravel()
    ns, nb = int(s.size), int(b.size)
    if ns < 2 or nb < 2:
        return {
            "n_strategy": ns, "n_benchmark": nb,
            "strategy_mean_r": float(np.mean(s)) if ns else None,
            "benchmark_mean_r": float(np.mean(b)) if nb else None,
            "excess_mean_r": None, "welch_t": None, "welch_df": None,
            "welch_p_1side_gt": None, "beats_benchmark_p05": False,
        }
    ms, mb = float(np.mean(s)), float(np.mean(b))
    vs, vb = float(np.var(s, ddof=1)), float(np.var(b, ddof=1))
    diff = ms - mb
    se2 = (vs / ns) + (vb / nb)
    if se2 <= 1e-18:
        t_val = df_w = p1 = None
    else:
        t_val = diff / math.sqrt(se2)
        denom = ((vs / ns) ** 2) / (ns - 1) + ((vb / nb) ** 2) / (nb - 1)
        df_w = (se2 ** 2) / denom if denom > 0.0 else float(ns + nb - 2)
        p1 = float(stats.t.sf(t_val, df=df_w))
    return {
        "n_strategy": ns, "n_benchmark": nb,
        "strategy_mean_r": ms, "benchmark_mean_r": mb,
        "excess_mean_r": diff, "welch_t": t_val, "welch_df": df_w,
        "welch_p_1side_gt": p1,
        "beats_benchmark_p05": bool(p1 is not None and diff > 0.0 and p1 < 0.05),
    }


def compute_cochran_q_i2(per_symbol_stats: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    items = []
    for sym, st in per_symbol_stats.items():
        mu, se = st.get("mean_r"), st.get("se_hac")
        if mu is not None and se is not None and float(se) > EPS:
            items.append((sym, float(mu), float(se)))
    k = len(items)
    if k < 2:
        return {"k": k, "cochran_q": None, "p_value": None, "i_squared_pct": None, "heterogeneous_p05": False}
    w = np.array([1.0 / (se ** 2) for _, _, se in items], dtype=np.float64)
    mus = np.array([mu for _, mu, _ in items], dtype=np.float64)
    mu_fe = float(np.sum(w * mus) / np.sum(w))
    q_stat = float(np.sum(w * ((mus - mu_fe) ** 2)))
    df = k - 1
    p_val = float(stats.chi2.sf(q_stat, df=df))
    i2 = float(max(0.0, (q_stat - df) / q_stat * 100.0)) if q_stat > EPS else 0.0
    return {
        "k": k, "fixed_effect_mean_r": mu_fe, "cochran_q": q_stat,
        "p_value": p_val, "i_squared_pct": i2, "heterogeneous_p05": bool(p_val < 0.05),
    }


def simulate_mode1_50k(df_sub: pd.DataFrame, *, net_pts_col: str = f"net_pts_{PRIMARY_SCENARIO}") -> Dict[str, Any]:
    ordered = df_sub.sort_values(["actual_exit_ts_ms", "actual_entry_ts_ms", "symbol"], kind="mergesort")
    trades_in = [
        {
            "direction": int(r.direction_sign),
            "sl_pips": float(r.r_unit_pts),
            "tp_pips": 1_000_000.0,
            "spread_pips": 0.0,
            "hit_sl": False,
            "hit_tp": False,
            "exit_pips": float(getattr(r, net_pts_col)),
        }
        for r in ordered.itertuples(index=False)
    ]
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
        raise RuntimeError("Mode 1 failed official eligibility validation")
    res.pop("equity_curve_jpy", None)
    res["ruin_flag"] = bool(res["ruined"])
    return res


def simulate_mode2a_micro10x(
    df_sub: pd.DataFrame,
    *,
    net_pts_col: str = f"net_pts_{PRIMARY_SCENARIO}",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
) -> Dict[str, Any]:
    """Chronological event-driven 50k JPY domestic 10x MICRO CFD simulator (US500=0.1x, JP225=1.0x)."""
    n_total = int(len(df_sub))
    if n_total == 0:
        return {
            "mode": "MODE_2A_MICRO_10X", "audit_mode": "OFFICIAL_AUDIT", "eligible_for_official_audit": True,
            "total_input_trades": 0, "executed_trades": 0, "margin_skipped_trades": 0,
            "initial_capital_jpy": float(initial_capital_jpy), "final_capital_jpy": float(initial_capital_jpy),
            "net_profit_jpy": 0.0, "return_pct": 0.0, "max_dd_jpy": 0.0, "max_dd_pct": 0.0,
            "max_losing_streak": 0, "max_winning_streak": 0, "max_concurrent_positions": 0,
            "peak_concurrent_margin_jpy": 0.0, "min_mmr_pct": None, "ruin_flag": False,
        }
    records = df_sub.reset_index(drop=True)
    events: List[Tuple[int, int, int]] = []
    for idx in range(n_total):
        r = records.iloc[idx]
        events.append((int(r["actual_entry_ts_ms"]), 1, idx))
        events.append((int(r["actual_exit_ts_ms"]), 0, idx))
    # Exits (0) strictly before entries (1) on exact timestamp ties
    events.sort(key=lambda x: (x[0], x[1], x[2]))

    eq = float(initial_capital_jpy)
    peak = eq
    max_dd_j = max_dd_p = 0.0
    min_mmr = float("inf")
    max_conc = 0
    peak_m = 0.0
    ruin_flag = False
    executed = margin_skipped = 0
    cur_l = max_l = cur_w = max_w = 0
    open_pos: Dict[int, float] = {}
    cur_m = 0.0

    for _, ev_type, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m = open_pos.pop(idx)
            cur_m = max(0.0, cur_m - req_m)
            r = records.iloc[idx]
            sym = str(r["symbol"])
            mult = float(INDEX_SPECS[sym]["micro_unit_mult"])
            uj_exit = float(r["usdjpy_exit_causal"]) if sym == "US500" else 1.0
            raw_pnl = mult * float(r[net_pts_col]) * uj_exit
            applied = max(-eq, raw_pnl)
            eq = max(0.0, eq + applied)
            if applied > EPS:
                cur_w += 1
                cur_l = 0
                max_w = max(max_w, cur_w)
            else:
                cur_l += 1
                cur_w = 0
                max_l = max(max_l, cur_l)
            if eq > peak:
                peak = eq
            dd_j = peak - eq
            dd_p = (dd_j / peak) * 100.0 if peak > 0.0 else 0.0
            max_dd_j = max(max_dd_j, dd_j)
            max_dd_p = min(100.0, max(max_dd_p, dd_p))
            if cur_m > EPS:
                min_mmr = min(min_mmr, (eq / cur_m) * 100.0)
            if eq <= EPS:
                ruin_flag = True
        else:
            if ruin_flag or eq <= EPS:
                margin_skipped += 1
                continue
            r = records.iloc[idx]
            sym = str(r["symbol"])
            mult = float(INDEX_SPECS[sym]["micro_unit_mult"])
            uj_entry = float(r["usdjpy_entry_causal"]) if sym == "US500" else 1.0
            req_m = (mult * float(r["entry_price"]) * uj_entry) / CFD_LEVERAGE_STATUTORY
            if eq < cur_m + req_m:
                margin_skipped += 1
                continue
            cur_m += req_m
            open_pos[idx] = req_m
            executed += 1
            max_conc = max(max_conc, len(open_pos))
            peak_m = max(peak_m, cur_m)
            if cur_m > EPS:
                min_mmr = min(min_mmr, (eq / cur_m) * 100.0)

    net_prof = eq - float(initial_capital_jpy)
    return {
        "mode": "MODE_2A_MICRO_10X", "audit_mode": "OFFICIAL_AUDIT", "eligible_for_official_audit": True,
        "total_input_trades": n_total, "executed_trades": executed, "margin_skipped_trades": margin_skipped,
        "initial_capital_jpy": float(initial_capital_jpy), "final_capital_jpy": float(eq),
        "net_profit_jpy": float(net_prof), "return_pct": float((net_prof / float(initial_capital_jpy)) * 100.0),
        "max_dd_jpy": float(max_dd_j), "max_dd_pct": float(max_dd_p),
        "max_losing_streak": int(max_l), "max_winning_streak": int(max_w),
        "max_concurrent_positions": int(max_conc), "peak_concurrent_margin_jpy": float(peak_m),
        "min_mmr_pct": None if (not math.isfinite(min_mmr)) else float(min_mmr),
        "ruin_flag": bool(ruin_flag),
    }


def evaluate_w12_4criteria_verdict(
    *,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    bye_er: Optional[float],
    profitable_years: int,
    us500_er: Optional[float],
    jp225_er: Optional[float],
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_net_jpy: float,
    mode2a_dd_pct: float,
    mode2a_ruin: bool,
    mode2a_min_mmr_pct: Optional[float],
) -> Dict[str, Any]:
    c1 = bool(
        er_s01_base is not None and er_s01_base > 0.0 + EPS
        and clb_975_t is not None and clb_975_t > 0.0 + EPS
        and clb_bonf is not None and clb_bonf > 0.0 + EPS
    )
    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)
    c3 = bool(
        wf_early_er is not None and wf_early_er > 0.0 + EPS
        and wf_late_er is not None and wf_late_er > 0.0 + EPS
        and bye_er is not None and bye_er > 0.0 + EPS
        and int(profitable_years) >= MIN_PROFITABLE_YEARS
        and us500_er is not None and us500_er > 0.0 + EPS
        and jp225_er is not None and jp225_er > 0.0 + EPS
    )
    c4 = bool(
        (not bool(mode1_ruin)) and float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9
        and float(mode2a_net_jpy) > 0.0 + EPS
        and (not bool(mode2a_ruin)) and float(mode2a_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9
        and mode2a_min_mmr_pct is not None and float(mode2a_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9
    )
    cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_p = c1 and c2 and c3 and c4
    return {
        "c1_stat": c1,
        "c2_stress": c2,
        "c3_robustness": c3,
        "c4_capital_50k_micro10x": c4,
        "criteria_passed": int(cnt),
        "all_criteria_passed": bool(all_p),
        "series_verdict": "IS_PASS_CANDIDATE" if all_p else "IS_FAIL_CANDIDATE_REJECT",
    }


def determine_w12_graduation_verdict(ta_passed: bool, tb_passed: bool) -> Dict[str, Any]:
    passed_cnt = int(bool(ta_passed)) + int(bool(tb_passed))
    if passed_cnt == 0:
        return {
            "official_m2_passed_count": 0,
            "trigger_equity_index_graduation_to_btcusd": True,
            "overall_verdict": "IS_FAIL_0_OF_2_PROVISIONAL_FREEZE_TRIGGER_EQUITY_INDEX_GRADUATION_TO_BTCUSD",
        }
    return {
        "official_m2_passed_count": passed_cnt,
        "trigger_equity_index_graduation_to_btcusd": False,
        "overall_verdict": f"IS_PASS_{passed_cnt}_OF_2_ELIGIBLE_FOR_SPARK_INDEPENDENT_AUDIT",
    }


def audit_series_complete(
    df_sub: pd.DataFrame,
    *,
    series_id: str,
    bonf_mode: str = "M2",
    grid_labels: Optional[Sequence[str]] = None,
    grid_col: Optional[str] = None,
    bench_r: Optional[np.ndarray] = None,
    run_bootstrap: bool = False,
    boot_seed: int = BOOT_SEED,
    guard: Optional[ResourceGuard] = None,
) -> Dict[str, Any]:
    ordered = df_sub.sort_values(["actual_entry_ts_ms", "symbol"], kind="mergesort").reset_index(drop=True)
    scenarios = {sc: compute_r_stats(ordered[f"r_{sc}"].to_numpy(dtype=np.float64)) for sc in SCENARIO_ORDER}
    base_st = scenarios[PRIMARY_SCENARIO]
    stress_st = scenarios[STRESS_SCENARIO]

    # WF Early (2015-2018) / WF Late (2019-2021)
    early_arr = ordered.loc[ordered["year_utc"] <= 2018, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
    late_arr = ordered.loc[ordered["year_utc"] >= 2019, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
    wf_early = float(np.mean(early_arr)) if early_arr.size else None
    wf_late = float(np.mean(late_arr)) if late_arr.size else None

    # Yearly breakdown & Best-Year-Excl
    yearly: Dict[str, Dict[str, Any]] = {}
    yr_sums: Dict[int, float] = {}
    prof_yrs = 0
    for yr in IS_YEARS:
        yr_arr = ordered.loc[ordered["year_utc"] == yr, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
        yst = compute_r_stats(yr_arr)
        yearly[str(yr)] = yst
        if yr_arr.size > 0:
            yr_sums[yr] = float(np.sum(yr_arr))
            if float(yst["mean_r"]) > 0.0 + EPS:
                prof_yrs += 1
    if len(yr_sums) >= 2:
        best_yr = max(yr_sums.items(), key=lambda kv: kv[1])[0]
        bye_arr = ordered.loc[ordered["year_utc"] != best_yr, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
        bye_er: Optional[float] = float(np.mean(bye_arr)) if bye_arr.size else None
    else:
        best_yr = None
        bye_er = None

    # Per-symbol & Cochran Q/I2
    by_sym: Dict[str, Dict[str, Any]] = {}
    for sym in UNIVERSE:
        sr = ordered.loc[ordered["symbol"] == sym, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
        by_sym[sym] = compute_r_stats(sr)
    cochran = compute_cochran_q_i2(by_sym)

    # 9-cell conservation if requested
    grid_res: Optional[Dict[str, Any]] = None
    if grid_labels is not None and grid_col is not None:
        cells: Dict[str, Dict[str, Any]] = {}
        sum_n = 0
        sum_r_c = 0.0
        for lbl in grid_labels:
            cr = ordered.loc[ordered[grid_col] == lbl, f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
            cst = compute_r_stats(cr)
            cells[lbl] = cst
            sum_n += int(cst["n"])
            sum_r_c += float(cst["sum_r"])
        if sum_n != int(len(ordered)):
            raise AssertionError(f"[{series_id}] 9-cell n conservation mismatch: {sum_n} != {len(ordered)}")
        tot_r = float(ordered[f"r_{PRIMARY_SCENARIO}"].sum()) if len(ordered) else 0.0
        if abs(sum_r_c - tot_r) > 1e-8:
            raise AssertionError(f"[{series_id}] 9-cell sum_r conservation mismatch: {sum_r_c} != {tot_r}")
        grid_res = {"cells": cells, "conservation_n_exact": True, "total_n": sum_n}

    welch = compute_welch_excess_alpha(ordered[f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64), bench_r) if bench_r is not None else None
    cap_m1 = simulate_mode1_50k(ordered)
    cap_m2a = simulate_mode2a_micro10x(ordered)

    boot_res: Optional[Dict[str, Any]] = None
    if run_bootstrap and len(ordered) >= 2:
        r_arr = ordered[f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
        b_out = block_bootstrap_test(
            r_arr,
            n_resamples=BOOT_N_RESAMPLES,
            block_size=BOOT_BLOCK_SIZE,
            seed=boot_seed,
            max_workers=DEFAULT_WORKERS,
            guard=guard,
        )
        boot_res = {k: v for k, v in b_out.items() if not isinstance(v, np.ndarray)}

    clb_bonf_used = base_st["clb_bonf2"] if bonf_mode == "M2" else base_st["clb_bonf4"]
    verdict = evaluate_w12_4criteria_verdict(
        er_s01_base=base_st["mean_r"],
        clb_975_t=base_st["clb_975_t"],
        clb_bonf=clb_bonf_used,
        er_s02_stress=stress_st["mean_r"],
        wf_early_er=wf_early,
        wf_late_er=wf_late,
        bye_er=bye_er,
        profitable_years=prof_yrs,
        us500_er=by_sym["US500"]["mean_r"],
        jp225_er=by_sym["JP225"]["mean_r"],
        mode1_dd_pct=float(cap_m1["max_dd_pct"]),
        mode1_ruin=bool(cap_m1["ruin_flag"]),
        mode2a_net_jpy=float(cap_m2a["net_profit_jpy"]),
        mode2a_dd_pct=float(cap_m2a["max_dd_pct"]),
        mode2a_ruin=bool(cap_m2a["ruin_flag"]),
        mode2a_min_mmr_pct=cap_m2a["min_mmr_pct"],
    )

    mean_fric_r = float(ordered["friction_drag_r_base"].mean()) if len(ordered) else 0.0
    mean_fund_r = float(ordered["funding_contrib_r_200bp"].mean()) if len(ordered) else 0.0
    gap_cnt = int(ordered["gap_through_sl"].sum()) if "gap_through_sl" in ordered.columns and len(ordered) else 0

    return {
        "series_id": series_id,
        "bonf_mode": bonf_mode,
        "n": int(base_st["n"]),
        "scenarios": scenarios,
        "mean_friction_drag_r_base": mean_fric_r,
        "mean_funding_contrib_r_200bp": mean_fund_r,
        "wf_early_er": wf_early,
        "wf_late_er": wf_late,
        "best_year": best_yr,
        "bye_er": bye_er,
        "profitable_years": int(prof_yrs),
        "by_year": yearly,
        "by_symbol": by_sym,
        "cochran_q_i2": cochran,
        "welch_excess_alpha": welch,
        "grid_9cell": grid_res,
        "capital_mode1": cap_m1,
        "capital_mode2a_micro10x": cap_m2a,
        "bootstrap_10k": boot_res,
        "gap_through_sl_count": gap_cnt,
        "verdict": verdict,
    }


# =============================================================================
# 5. Main Stage 2 Evaluation Pipeline
# =============================================================================
def _fmt(v: Optional[float], d: int = 4, signed: bool = False) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:+.{d}f}" if signed else f"{v:.{d}f}"


def _fmt_pct(v: Optional[float], d: int = 1) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v * 100.0:.{d}f}%"


def _fmt_jpy(v: Optional[float]) -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return f"{v:+,.0f}"


def write_csv_lf(path: Path, fieldnames: Sequence[str], rows: Sequence[Dict[str, Any]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return compute_sha256(path)


def build_stage2_markdown_report(summary: Dict[str, Any]) -> str:
    grad = summary["graduation_verdict"]
    ser = summary["series_audits"]
    ta = ser["TRACK_A_OVERNIGHT_LONG"]
    tb = ser["TRACK_B_20D_EXIT_A_LSR"]
    tb_b = ser["TRACK_B_20D_EXIT_B_LSR"]
    u_ovn = ser["UNCONDITIONAL_OVERNIGHT_LONG"]
    u_int = ser["UNCONDITIONAL_INTRADAY_LONG"]
    ta_wkd = ser["TRACK_A_WEEKDAY_1CALDAY"]
    ta_wke = ser["TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY"]
    comb = ser["COMBINED_TRACK_A_PLUS_B_PORTFOLIO"]
    rev_a = ser["REVERSE_TRACK_A_OVERNIGHT_SHORT"]
    rev_b = ser["REVERSE_TRACK_B_20D_SHORT"]

    lines: List[str] = [
        "# GSR-2027W12 Stage 2 — GSR-EQIDX-002 Round 2 最終決戦 IS 監査レポート（US500 / JP225）",
        "",
        f"- **Order ID**: `{ORDER_ID}` | **Candidate**: `{CANDIDATE_ID}` | **Week**: `{WEEK_ID}`",
        f"- **Generated At (JST)**: `{summary['generated_at_jst']}` | **Dividend Policy**: `{DIVIDEND_CREDIT_POLICY}`",
        f"- **Overall Stage 2 Verdict**: **`{grad['overall_verdict']}`** (`{grad['official_m2_passed_count']} / 2` official M=2 passed | `trigger_equity_index_graduation_to_btcusd={grad['trigger_equity_index_graduation_to_btcusd']}`)",
        "- **Absolute Guardrails**: `oos_locked=True` | `oos_outcomes_locked=True` | `oos_rows_inspected=0` | `external_network_calls=0` | `US500 & JP225 2022–2026 OOS 100% UNTOUCHED_LOCKED`",
        "",
        "---",
        "",
        "## 1. 公式 M=2 ＆ 全 16 系列 統合審判サマリー（`s01_base_fund_200bp` 主軸）",
        "",
        "| Series ID | n | WR | PF | Gross s00 | NoFund s01 | Base 200bp | CLB97.5% | Bonf(2) | Bonf(4) | Stress 300bp | WF (E / L) | BYE | PosYrs | US500 / JP225 | Q / I² | M2A Net JPY (DD% / minMMR%) | Pass(4) | Verdict |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---:|---|---|---|---:|---|",
    ]
    for sid, s in ser.items():
        sc = s["scenarios"]
        b = sc[PRIMARY_SCENARIO]
        m2 = s["capital_mode2a_micro10x"]
        v = s["verdict"]
        cq = s["cochran_q_i2"]
        lines.append(
            f"| `{sid}` | {b['n']} | {_fmt_pct(b['wr'],1)} | {_fmt(b['pf'],2)} | "
            f"{_fmt(sc['s00_gross_mid_nofund']['mean_r'],4,True)} | {_fmt(sc['s01_nofund_official']['mean_r'],4,True)} | "
            f"{_fmt(b['mean_r'],4,True)} | {_fmt(b['clb_975_t'],4,True)} | {_fmt(b['clb_bonf2'],4,True)} | {_fmt(b['clb_bonf4'],4,True)} | "
            f"{_fmt(sc[STRESS_SCENARIO]['mean_r'],4,True)} | {_fmt(s['wf_early_er'],3,True)} / {_fmt(s['wf_late_er'],3,True)} | "
            f"{_fmt(s['bye_er'],3,True)} | {s['profitable_years']}/7 | "
            f"{_fmt(s['by_symbol']['US500']['mean_r'],3,True)} / {_fmt(s['by_symbol']['JP225']['mean_r'],3,True)} | "
            f"{_fmt(cq['cochran_q'],2)} / {_fmt(cq['i_squared_pct'],1)}% | "
            f"{_fmt_jpy(m2['net_profit_jpy'])} ({_fmt(m2['max_dd_pct'],1)}% / {_fmt(m2['min_mmr_pct'],0)}%) | "
            f"{v['criteria_passed']}/4 | `{v['series_verdict']}` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 2. オーバーナイト vs ザラ場 完全分離 ＆ 平日 vs 週末跨ぎ分離診断",
        "",
        "| Segment | n | Gross s00 E[R] | NoFund s01 E[R] | Base 200bp E[R] | CLB97.5% | US500 Base | JP225 Base | M2A MICRO Net JPY |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sid in ("UNCONDITIONAL_OVERNIGHT_LONG", "UNCONDITIONAL_INTRADAY_LONG", "TRACK_A_OVERNIGHT_LONG", "TRACK_A_WEEKDAY_1CALDAY", "TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY"):
        s = ser[sid]
        sc = s["scenarios"]
        b = sc[PRIMARY_SCENARIO]
        lines.append(
            f"| `{sid}` | {b['n']} | {_fmt(sc['s00_gross_mid_nofund']['mean_r'],4,True)} | {_fmt(sc['s01_nofund_official']['mean_r'],4,True)} | "
            f"{_fmt(b['mean_r'],4,True)} | {_fmt(b['clb_975_t'],4,True)} | "
            f"{_fmt(s['by_symbol']['US500']['mean_r'],4,True)} | {_fmt(s['by_symbol']['JP225']['mean_r'],4,True)} | "
            f"{_fmt_jpy(s['capital_mode2a_micro10x']['net_profit_jpy'])} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 3. 無条件基準比 超過アルファ Welch 1側検定",
        "",
        "| Strategy Series | Benchmark | Strat E[R] (n) | Bench E[R] (n) | Excess E[R] | Welch t | Welch p (1-side) | Beats p<0.05 |",
        "|---|---|---|---|---:|---:|---:|---|",
    ]
    for sid, bench_lbl in (
        ("TRACK_A_OVERNIGHT_LONG", "UNCONDITIONAL_OVERNIGHT_LONG"),
        ("TRACK_B_20D_EXIT_A_LSR", "UNCONDITIONAL_20D_LONG_LSR"),
        ("TRACK_B_20D_EXIT_B_LSR", "UNCONDITIONAL_20D_LONG_LSR"),
    ):
        w = ser[sid]["welch_excess_alpha"]
        lines.append(
            f"| `{sid}` | `{bench_lbl}` | {_fmt(w['strategy_mean_r'],4,True)} ({w['n_strategy']}) | "
            f"{_fmt(w['benchmark_mean_r'],4,True)} ({w['n_benchmark']}) | {_fmt(w['excess_mean_r'],4,True)} | "
            f"{_fmt(w['welch_t'],3,True)} | {_fmt(w['welch_p_1side_gt'],4)} | `{w['beats_benchmark_p05']}` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 4. 6 コストシナリオ感応度（粗 → 摩擦のみ → +200bp → +300bp → 0bp → +400bp/3x）",
        "",
        "| Series ID | s00 Gross | s01 NoFund | s01 Base 200bp | s02 Stress 300bp | s03 ZeroMarkup | s04 Harsh 400bp | Mean Fric R | Mean Fund200 R |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sid in ("TRACK_A_OVERNIGHT_LONG", "TRACK_B_20D_EXIT_A_LSR", "TRACK_B_20D_EXIT_B_LSR", "COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "REVERSE_TRACK_A_OVERNIGHT_SHORT", "REVERSE_TRACK_B_20D_SHORT"):
        s = ser[sid]
        sc = s["scenarios"]
        lines.append(
            f"| `{sid}` | {_fmt(sc['s00_gross_mid_nofund']['mean_r'],4,True)} | {_fmt(sc['s01_nofund_official']['mean_r'],4,True)} | "
            f"{_fmt(sc['s01_base_fund_200bp']['mean_r'],4,True)} | {_fmt(sc['s02_stress_fund_300bp']['mean_r'],4,True)} | "
            f"{_fmt(sc['s03_zero_markup_fund_ref']['mean_r'],4,True)} | {_fmt(sc['s04_harsh_400bp_slip3x_ref']['mean_r'],4,True)} | "
            f"{_fmt(s['mean_friction_drag_r_base'],4,True)} | {_fmt(s['mean_funding_contrib_r_200bp'],4,True)} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 5. 50,000 円国内 10 倍 MICRO CFD 口座安全監査 & Block Bootstrap (10,000回, b=5)",
        "",
        "| Series ID | M1 Net JPY | M1 DD% | M2A MICRO Net JPY | M2A DD% | M2A Peak Margin JPY | M2A minMMR% | Max Loss Streak | Boot Mean | Boot CI 2.5% | Boot P(>0) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sid in ("TRACK_A_OVERNIGHT_LONG", "TRACK_B_20D_EXIT_A_LSR", "TRACK_B_20D_EXIT_B_LSR", "UNCONDITIONAL_OVERNIGHT_LONG", "UNCONDITIONAL_20D_LONG_LSR", "COMBINED_TRACK_A_PLUS_B_PORTFOLIO"):
        s = ser[sid]
        m1 = s["capital_mode1"]
        m2 = s["capital_mode2a_micro10x"]
        bt = s["bootstrap_10k"] or {}
        p_pos = (1.0 - float(bt["p_value_le_zero"])) if bt.get("p_value_le_zero") is not None else None
        lines.append(
            f"| `{sid}` | {_fmt_jpy(m1['net_profit_jpy'])} | {_fmt(m1['max_dd_pct'],2)}% | "
            f"{_fmt_jpy(m2['net_profit_jpy'])} | {_fmt(m2['max_dd_pct'],2)}% | {_fmt(m2['peak_concurrent_margin_jpy'],0)} | "
            f"{_fmt(m2['min_mmr_pct'],1)}% | {m2['max_losing_streak']} | "
            f"{_fmt(bt.get('bootstrap_mean'),4,True)} | {_fmt(bt.get('ci_lower_975'),4,True)} | {_fmt_pct(p_pos,1)} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 6. 【🧪 数理ちゃぶ台返し＆好奇心枠（v1.2）】",
        "",
        f"- **オーバーナイト vs ザラ場の残酷な実測**: 無条件オーバーナイト（`n={u_ovn['n']}`）は粗 `{_fmt(u_ovn['scenarios']['s00_gross_mid_nofund']['mean_r'],4,True)}R` ➔ 純（`s01_base_fund_200bp`）`{_fmt(u_ovn['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`（CLB `{_fmt(u_ovn['scenarios'][PRIMARY_SCENARIO]['clb_975_t'],4,True)}`）、対する無条件ザラ場（`n={u_int['n']}`）は粗 `{_fmt(u_int['scenarios']['s00_gross_mid_nofund']['mean_r'],4,True)}R` ➔ 純 `{_fmt(u_int['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`。Track A（`n={ta['n']}`）は粗 `{_fmt(ta['scenarios']['s00_gross_mid_nofund']['mean_r'],4,True)}R` から毎晩摩擦 `{_fmt(ta['mean_friction_drag_r_base'],4,True)}R`＋ファンディング `{_fmt(ta['mean_funding_contrib_r_200bp'],4,True)}R` を引かれた純 `{_fmt(ta['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`（`Bonf(2)={_fmt(ta['scenarios'][PRIMARY_SCENARIO]['clb_bonf2'],4,True)}`・`{ta['verdict']['criteria_passed']}/4`）となり、平日（`n={ta_wkd['n']}`, `{_fmt(ta_wkd['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`）vs 週末跨ぎ（`n={ta_wke['n']}`, `{_fmt(ta_wke['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`）の構造差も明確に可視化された。",
        f"- **低回転 20d トレンド（Track B）の実測**: `TRACK_B_20D_EXIT_A_LSR`（`n={tb['n']}`）は粗 `{_fmt(tb['scenarios']['s00_gross_mid_nofund']['mean_r'],4,True)}R` ➔ 摩擦 `{_fmt(tb['mean_friction_drag_r_base'],4,True)}R`＋ファンディング `{_fmt(tb['mean_funding_contrib_r_200bp'],4,True)}R` ➔ 純 `{_fmt(tb['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`（`Bonf(2)={_fmt(tb['scenarios'][PRIMARY_SCENARIO]['clb_bonf2'],4,True)}`・`{tb['verdict']['criteria_passed']}/4`）、`EXIT_B_BE_TRAIL` は `{_fmt(tb_b['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`（`Bonf(4)={_fmt(tb_b['scenarios'][PRIMARY_SCENARIO]['clb_bonf4'],4,True)}`）。逆方向 SHORT 反証は Track A `{_fmt(rev_a['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`・Track B `{_fmt(rev_b['scenarios'][PRIMARY_SCENARIO]['mean_r'],4,True)}R`。",
        f"- **卒業ゲート判定**: 総合裁定＝**`{grad['overall_verdict']}`**（合成 A+B MICRO 10x: `{_fmt_jpy(comb['capital_mode2a_micro10x']['net_profit_jpy'])} JPY`, DD `{_fmt(comb['capital_mode2a_micro10x']['max_dd_pct'],2)}%`）。US500 / JP225 2022–2026 OOS は 100% 未開封のまま完全保全されている。",
        "",
    ]
    return "\n".join(lines)


def run_stage2_audit(
    *,
    indices_parquet_dir: Path = DEFAULT_INDICES_PARQUET_DIR,
    fx_parquet_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    macro_parquet_path: Path = DEFAULT_W08_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    validate_max_workers(DEFAULT_WORKERS)
    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        label="gsr_2027w12_s2_eqidx002",
    )
    guard.sample("startup")

    gate1_results = [] if skip_gate1 else verify_gate1_inputs(GATE1_REQUIRED_FILES)

    ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_eqidx_002.parquet"
    ledger_df = pq.read_table(ledger_pq).to_pandas()
    pop_verified = verify_stage1_population(ledger_df)

    macro_df = pq.read_table(macro_parquet_path).to_pandas()
    rate_lookup = CausalSovereignRateLookup(macro_df)

    usdjpy_m1_df = load_usdjpy_m1_is_closes(fx_parquet_root)
    usdjpy_exit_lookup = CausalUsdjpyExitLookup(usdjpy_m1_df)
    del usdjpy_m1_df
    gc.collect()
    guard.sample("inputs_loaded")

    # Load frozen W11 daily OHLC arrays per index
    idx_cache: Dict[str, Dict[str, Any]] = {}
    for sym in UNIVERSE:
        df_i = pq.read_table(indices_parquet_dir / INDEX_SPECS[sym]["parquet_filename"]).to_pandas()
        df_i = df_i.sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        assert_strict_is_ts(df_i["open_ts_ms"].to_numpy(dtype=np.int64), context=f"ohlc_open:{sym}", allow_pre_is=True)
        assert_strict_is_ts(df_i["close_ts_ms"].to_numpy(dtype=np.int64), context=f"ohlc_close:{sym}", allow_pre_is=True)
        tdates = df_i["trade_date"].astype(str).tolist()
        idx_cache[sym] = {
            "opens": df_i["open"].to_numpy(dtype=np.float64),
            "highs": df_i["high"].to_numpy(dtype=np.float64),
            "lows": df_i["low"].to_numpy(dtype=np.float64),
            "closes": df_i["close"].to_numpy(dtype=np.float64),
            "open_ts_ms": df_i["open_ts_ms"].to_numpy(dtype=np.int64),
            "close_ts_ms": df_i["close_ts_ms"].to_numpy(dtype=np.int64),
            "trade_dates": tdates,
            "date_to_idx": {d: i for i, d in enumerate(tdates)},
        }

    # Precompute Track A (Unconditional Overnight + Intraday + Reverse Short) & Track B (all eligible 20d)
    ta_rows_long: List[Dict[str, Any]] = []
    ta_rows_intraday: List[Dict[str, Any]] = []
    ta_rows_rev_short: List[Dict[str, Any]] = []
    tb_rows_exit_a: List[Dict[str, Any]] = []
    tb_rows_exit_b: List[Dict[str, Any]] = []
    tb_rows_rev_short: List[Dict[str, Any]] = []

    for row in ledger_df.itertuples(index=False):
        sym = str(row.symbol)
        ic = idx_cache[sym]
        d_str = str(row.trade_date)
        d_idx = ic["date_to_idx"][d_str]
        fund_col = str(INDEX_SPECS[sym]["funding_macro_col"])
        bf = float(INDEX_SPECS[sym]["base_total_friction_pts"])

        # Track A eligible (n=3,470 total across US500+JP225)
        if bool(row.track_a_uncond_eligible):
            next_idx = d_idx + 1
            entry_close = float(ic["closes"][d_idx])
            next_open = float(ic["opens"][next_idx])
            next_close = float(ic["closes"][next_idx])
            e_ts = int(ic["close_ts_ms"][d_idx])
            x_ts_ovn = int(ic["open_ts_ms"][next_idx])
            x_ts_int = int(ic["close_ts_ms"][next_idx])
            r_u_a = float(row.planned_r_pts_a)
            cal_d = int(row.calendar_days_to_next_open)
            r_2y_a = float(getattr(row, f"{fund_col}_a"))
            uj_e_a = float(row.fx_jpy_causal_a) if sym == "US500" else 1.0
            uj_x_ovn = usdjpy_exit_lookup.lookup(x_ts_ovn, uj_e_a) if sym == "US500" else 1.0
            uj_x_int = usdjpy_exit_lookup.lookup(x_ts_int, uj_e_a) if sym == "US500" else 1.0

            base_meta_a = {
                "symbol": sym,
                "trade_date": d_str,
                "year_utc": int(row.year_utc),
                "is_weekend_or_holiday_hold": bool(row.is_weekend_or_holiday_hold),
                "track_a_vix_lt_20_flag": bool(row.track_a_vix_lt_20_flag),
                "track_a_vix_lt_25_official_flag": bool(row.track_a_vix_lt_25_official_flag),
                "track_a_vix_lt_30_flag": bool(row.track_a_vix_lt_30_flag),
                "track_a_grid_9cell": str(row.track_a_grid_9cell),
                "r_unit_pts": r_u_a,
                "gap_through_sl": False,
                "usdjpy_entry_causal": uj_e_a,
            }

            # Overnight LONG
            f_ovn_l = compute_overnight_funding_pts(direction_sign=1, entry_close=entry_close, cal_days=cal_d, r_2y_causal_pct=r_2y_a)
            sc_ovn_l = score_6_scenarios(symbol=sym, gross_pts=(next_open - entry_close), r_unit_pts=r_u_a, fund_info=f_ovn_l)
            ta_rows_long.append(
                {
                    **base_meta_a,
                    "eval_group": "TRACK_A_OVERNIGHT_LONG",
                    "direction_sign": 1,
                    "actual_entry_ts_ms": e_ts,
                    "actual_exit_ts_ms": x_ts_ovn,
                    "entry_price": entry_close,
                    "exit_price": next_open,
                    "exit_reason": "NEXT_OPEN",
                    "realized_cal_days": cal_d,
                    "usdjpy_exit_causal": uj_x_ovn,
                    **sc_ovn_l,
                }
            )

            # Unconditional Intraday LONG (Open[d+1] -> Close[d+1], 0 overnight funding)
            f_zero = {"realized_cal_days": 0, "funding_0bp": 0.0, "funding_200bp": 0.0, "funding_300bp": 0.0, "funding_400bp": 0.0}
            sc_int_l = score_6_scenarios(symbol=sym, gross_pts=(next_close - next_open), r_unit_pts=r_u_a, fund_info=f_zero)
            ta_rows_intraday.append(
                {
                    **base_meta_a,
                    "eval_group": "UNCONDITIONAL_INTRADAY_LONG",
                    "direction_sign": 1,
                    "actual_entry_ts_ms": x_ts_ovn,
                    "actual_exit_ts_ms": x_ts_int,
                    "entry_price": next_open,
                    "exit_price": next_close,
                    "exit_reason": "SAME_DAY_CLOSE",
                    "realized_cal_days": 0,
                    "usdjpy_exit_causal": uj_x_int,
                    **sc_int_l,
                }
            )

            # Reverse Track A SHORT (official signal only, honest short markup)
            if bool(row.track_a_vix_lt_25_official_flag):
                f_ovn_s = compute_overnight_funding_pts(direction_sign=-1, entry_close=entry_close, cal_days=cal_d, r_2y_causal_pct=r_2y_a)
                sc_ovn_s = score_6_scenarios(symbol=sym, gross_pts=-(next_open - entry_close), r_unit_pts=r_u_a, fund_info=f_ovn_s)
                ta_rows_rev_short.append(
                    {
                        **base_meta_a,
                        "eval_group": "REVERSE_TRACK_A_OVERNIGHT_SHORT",
                        "direction_sign": -1,
                        "actual_entry_ts_ms": e_ts,
                        "actual_exit_ts_ms": x_ts_ovn,
                        "entry_price": entry_close,
                        "exit_price": next_open,
                        "exit_reason": "NEXT_OPEN",
                        "realized_cal_days": cal_d,
                        "usdjpy_exit_causal": uj_x_ovn,
                        **sc_ovn_s,
                    }
                )

        # Track B eligible (n=3,432 total across US500+JP225)
        if bool(row.track_b_uncond_20d_eligible):
            entry_idx = d_idx + 1
            sl_b = float(row.planned_sl_pts_b)
            atr14 = float(row.atr14_d)
            uj_e_b = float(row.fx_jpy_causal_b) if sym == "US500" else 1.0
            base_meta_b = {
                "symbol": sym,
                "trade_date": d_str,
                "year_utc": int(row.year_utc),
                "track_b_rv_lt_16_flag": bool(row.track_b_rv_lt_16_flag),
                "track_b_rv_lt_20_official_flag": bool(row.track_b_rv_lt_20_official_flag),
                "track_b_rv_lt_25_flag": bool(row.track_b_rv_lt_25_flag),
                "track_b_rv_lt_20_official_nonoverlap": bool(row.track_b_rv_lt_20_official_nonoverlap),
                "track_b_grid_9cell": str(row.track_b_grid_9cell),
                "r_unit_pts": sl_b,
                "usdjpy_entry_causal": uj_e_b,
            }

            # EXIT_A_TIMESTOP LONG (all 3,432 eligible days -> used for Uncond 20d LSR + Official + Sens!)
            sim_a = simulate_track_b_20d_trade(
                opens=ic["opens"], highs=ic["highs"], lows=ic["lows"], closes=ic["closes"],
                open_ts_ms=ic["open_ts_ms"], close_ts_ms=ic["close_ts_ms"], trade_dates=ic["trade_dates"],
                entry_idx=entry_idx, horizon_bars=TRACK_B_HORIZON_BARS, direction_sign=1,
                planned_sl_pts=sl_b, atr14_entry=atr14, base_friction_pts=bf, exit_mode="EXIT_A_TIMESTOP",
            )
            f_a = rate_lookup.compute_daily_range_funding_pts(
                symbol=sym, direction_sign=1, entry_price=sim_a["entry_price"],
                entry_date_str=sim_a["actual_entry_date"], exit_date_str=sim_a["actual_exit_date"],
            )
            sc_a = score_6_scenarios(symbol=sym, gross_pts=sim_a["gross_pts"], r_unit_pts=sl_b, fund_info=f_a)
            uj_x_a = usdjpy_exit_lookup.lookup(sim_a["actual_exit_ts_ms"], uj_e_b) if sym == "US500" else 1.0
            tb_rows_exit_a.append(
                {
                    **base_meta_b,
                    "eval_group": "TRACK_B_20D_EXIT_A",
                    "direction_sign": 1,
                    "actual_entry_ts_ms": sim_a["actual_entry_ts_ms"],
                    "actual_exit_ts_ms": sim_a["actual_exit_ts_ms"],
                    "entry_price": sim_a["entry_price"],
                    "exit_price": sim_a["exit_price"],
                    "exit_reason": sim_a["exit_reason"],
                    "gap_through_sl": sim_a["gap_through_sl"],
                    "realized_cal_days": f_a["realized_cal_days"],
                    "usdjpy_exit_causal": uj_x_a,
                    **sc_a,
                }
            )

            # EXIT_B_BE_TRAIL LONG & REVERSE SHORT only on official Track B candidate bars
            if bool(row.track_b_rv_lt_20_official_flag):
                sim_b = simulate_track_b_20d_trade(
                    opens=ic["opens"], highs=ic["highs"], lows=ic["lows"], closes=ic["closes"],
                    open_ts_ms=ic["open_ts_ms"], close_ts_ms=ic["close_ts_ms"], trade_dates=ic["trade_dates"],
                    entry_idx=entry_idx, horizon_bars=TRACK_B_HORIZON_BARS, direction_sign=1,
                    planned_sl_pts=sl_b, atr14_entry=atr14, base_friction_pts=bf, exit_mode="EXIT_B_BE_TRAIL",
                )
                f_b = rate_lookup.compute_daily_range_funding_pts(
                    symbol=sym, direction_sign=1, entry_price=sim_b["entry_price"],
                    entry_date_str=sim_b["actual_entry_date"], exit_date_str=sim_b["actual_exit_date"],
                )
                sc_b = score_6_scenarios(symbol=sym, gross_pts=sim_b["gross_pts"], r_unit_pts=sl_b, fund_info=f_b)
                uj_x_b = usdjpy_exit_lookup.lookup(sim_b["actual_exit_ts_ms"], uj_e_b) if sym == "US500" else 1.0
                tb_rows_exit_b.append(
                    {
                        **base_meta_b,
                        "eval_group": "TRACK_B_20D_EXIT_B",
                        "direction_sign": 1,
                        "actual_entry_ts_ms": sim_b["actual_entry_ts_ms"],
                        "actual_exit_ts_ms": sim_b["actual_exit_ts_ms"],
                        "entry_price": sim_b["entry_price"],
                        "exit_price": sim_b["exit_price"],
                        "exit_reason": sim_b["exit_reason"],
                        "gap_through_sl": sim_b["gap_through_sl"],
                        "realized_cal_days": f_b["realized_cal_days"],
                        "usdjpy_exit_causal": uj_x_b,
                        **sc_b,
                    }
                )

                sim_s = simulate_track_b_20d_trade(
                    opens=ic["opens"], highs=ic["highs"], lows=ic["lows"], closes=ic["closes"],
                    open_ts_ms=ic["open_ts_ms"], close_ts_ms=ic["close_ts_ms"], trade_dates=ic["trade_dates"],
                    entry_idx=entry_idx, horizon_bars=TRACK_B_HORIZON_BARS, direction_sign=-1,
                    planned_sl_pts=sl_b, atr14_entry=atr14, base_friction_pts=bf, exit_mode="EXIT_A_TIMESTOP",
                )
                f_s = rate_lookup.compute_daily_range_funding_pts(
                    symbol=sym, direction_sign=-1, entry_price=sim_s["entry_price"],
                    entry_date_str=sim_s["actual_entry_date"], exit_date_str=sim_s["actual_exit_date"],
                )
                sc_s = score_6_scenarios(symbol=sym, gross_pts=sim_s["gross_pts"], r_unit_pts=sl_b, fund_info=f_s)
                uj_x_s = usdjpy_exit_lookup.lookup(sim_s["actual_exit_ts_ms"], uj_e_b) if sym == "US500" else 1.0
                tb_rows_rev_short.append(
                    {
                        **base_meta_b,
                        "eval_group": "REVERSE_TRACK_B_20D_SHORT",
                        "direction_sign": -1,
                        "actual_entry_ts_ms": sim_s["actual_entry_ts_ms"],
                        "actual_exit_ts_ms": sim_s["actual_exit_ts_ms"],
                        "entry_price": sim_s["entry_price"],
                        "exit_price": sim_s["exit_price"],
                        "exit_reason": sim_s["exit_reason"],
                        "gap_through_sl": sim_s["gap_through_sl"],
                        "realized_cal_days": f_s["realized_cal_days"],
                        "usdjpy_exit_causal": uj_x_s,
                        **sc_s,
                    }
                )

    df_ta_all = pd.DataFrame(ta_rows_long)
    df_intraday_all = pd.DataFrame(ta_rows_intraday)
    df_ta_rev = pd.DataFrame(ta_rows_rev_short)
    df_tb_a_all = pd.DataFrame(tb_rows_exit_a)
    df_tb_b_all = pd.DataFrame(tb_rows_exit_b)
    df_tb_rev_all = pd.DataFrame(tb_rows_rev_short)

    # Construct all 15 series DataFrames
    df_ta_official = df_ta_all[df_ta_all["track_a_vix_lt_25_official_flag"]].reset_index(drop=True)
    df_ta_weekday = df_ta_official[~df_ta_official["is_weekend_or_holiday_hold"]].reset_index(drop=True)
    df_ta_weekend = df_ta_official[df_ta_official["is_weekend_or_holiday_hold"]].reset_index(drop=True)
    assert len(df_ta_weekday) + len(df_ta_weekend) == len(df_ta_official) == 2405

    df_ta_vix20 = df_ta_all[df_ta_all["track_a_vix_lt_20_flag"]].reset_index(drop=True)
    df_ta_vix30 = df_ta_all[df_ta_all["track_a_vix_lt_30_flag"]].reset_index(drop=True)

    df_tb_uncond_lsr = select_lsr_1pos_per_symbol(df_tb_a_all)
    df_tb_a_lsr = select_lsr_1pos_per_symbol(df_tb_a_all[df_tb_a_all["track_b_rv_lt_20_official_flag"]])
    df_tb_b_lsr = select_lsr_1pos_per_symbol(df_tb_b_all)
    df_tb_strict_nonov = df_tb_a_all[df_tb_a_all["track_b_rv_lt_20_official_nonoverlap"]].reset_index(drop=True)
    assert len(df_tb_strict_nonov) == 112

    df_tb_rv16_lsr = select_lsr_1pos_per_symbol(df_tb_a_all[df_tb_a_all["track_b_rv_lt_16_flag"]])
    df_tb_rv25_lsr = select_lsr_1pos_per_symbol(df_tb_a_all[df_tb_a_all["track_b_rv_lt_25_flag"]])
    df_tb_rev_lsr = select_lsr_1pos_per_symbol(df_tb_rev_all)

    # Combined A+B Read-Only portfolio (both sleeves running independently on 50k MICRO 10x account)
    common_cols = [
        "eval_group", "symbol", "trade_date", "year_utc", "direction_sign",
        "actual_entry_ts_ms", "actual_exit_ts_ms", "entry_price", "exit_price", "exit_reason",
        "r_unit_pts", "gap_through_sl", "realized_cal_days", "usdjpy_entry_causal", "usdjpy_exit_causal",
        "friction_drag_r_base", "funding_contrib_r_200bp",
        *[f"net_pts_{sc}" for sc in SCENARIO_ORDER],
        *[f"r_{sc}" for sc in SCENARIO_ORDER],
    ]
    df_combined = pd.concat([df_ta_official[common_cols], df_tb_a_lsr[common_cols]], ignore_index=True)

    # Save Local SSD ONLY trade outcomes Parquet
    local_outcomes_pq = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_eqidx_002.parquet"
    all_ssd_df = pd.concat(
        [
            df_ta_all[common_cols],
            df_intraday_all[common_cols],
            df_ta_rev[common_cols],
            df_tb_a_all[common_cols],
            df_tb_b_all[common_cols],
            df_tb_rev_all[common_cols],
        ],
        ignore_index=True,
    )
    pq.write_table(pa.Table.from_pandas(all_ssd_df, preserve_index=False), local_outcomes_pq, compression="snappy")
    outcomes_pq_sha = compute_sha256(local_outcomes_pq)
    guard.sample("simulations_saved")

    # Audit all 15 series
    bench_ovn_r = df_ta_all[f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)
    bench_20d_r = df_tb_uncond_lsr[f"r_{PRIMARY_SCENARIO}"].to_numpy(dtype=np.float64)

    series_audits: Dict[str, Dict[str, Any]] = {
        "TRACK_A_OVERNIGHT_LONG": audit_series_complete(
            df_ta_official, series_id="TRACK_A_OVERNIGHT_LONG", bonf_mode="M2",
            grid_labels=TRACK_A_9CELL_LABELS, grid_col="track_a_grid_9cell",
            bench_r=bench_ovn_r, run_bootstrap=True, boot_seed=BOOT_SEED, guard=guard,
        ),
        "TRACK_B_20D_EXIT_A_LSR": audit_series_complete(
            df_tb_a_lsr, series_id="TRACK_B_20D_EXIT_A_LSR", bonf_mode="M2",
            grid_labels=None, grid_col=None,
            bench_r=bench_20d_r, run_bootstrap=True, boot_seed=BOOT_SEED + 1, guard=guard,
        ),
        "TRACK_B_20D_EXIT_B_LSR": audit_series_complete(
            df_tb_b_lsr, series_id="TRACK_B_20D_EXIT_B_LSR", bonf_mode="M4",
            bench_r=bench_20d_r, run_bootstrap=True, boot_seed=BOOT_SEED + 2, guard=guard,
        ),
        "UNCONDITIONAL_OVERNIGHT_LONG": audit_series_complete(
            df_ta_all, series_id="UNCONDITIONAL_OVERNIGHT_LONG", bonf_mode="M2",
            run_bootstrap=True, boot_seed=BOOT_SEED + 3, guard=guard,
        ),
        "UNCONDITIONAL_INTRADAY_LONG": audit_series_complete(
            df_intraday_all, series_id="UNCONDITIONAL_INTRADAY_LONG", bonf_mode="M2",
        ),
        "TRACK_A_WEEKDAY_1CALDAY": audit_series_complete(
            df_ta_weekday, series_id="TRACK_A_WEEKDAY_1CALDAY", bonf_mode="M2",
        ),
        "TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY": audit_series_complete(
            df_ta_weekend, series_id="TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY", bonf_mode="M2",
        ),
        "TRACK_A_SENS_VIX20": audit_series_complete(df_ta_vix20, series_id="TRACK_A_SENS_VIX20", bonf_mode="M2"),
        "TRACK_A_SENS_VIX30": audit_series_complete(df_ta_vix30, series_id="TRACK_A_SENS_VIX30", bonf_mode="M2"),
        "UNCONDITIONAL_20D_LONG_LSR": audit_series_complete(
            df_tb_uncond_lsr, series_id="UNCONDITIONAL_20D_LONG_LSR", bonf_mode="M2",
            run_bootstrap=True, boot_seed=BOOT_SEED + 4, guard=guard,
        ),
        "STRICT_FIXED_NONOVERLAP_TRACK_B": audit_series_complete(
            df_tb_strict_nonov, series_id="STRICT_FIXED_NONOVERLAP_TRACK_B", bonf_mode="M2",
            grid_labels=TRACK_B_9CELL_LABELS, grid_col="track_b_grid_9cell",
        ),
        "TRACK_B_SENS_RV16_LSR": audit_series_complete(df_tb_rv16_lsr, series_id="TRACK_B_SENS_RV16_LSR", bonf_mode="M2"),
        "TRACK_B_SENS_RV25_LSR": audit_series_complete(df_tb_rv25_lsr, series_id="TRACK_B_SENS_RV25_LSR", bonf_mode="M2"),
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO": audit_series_complete(
            df_combined, series_id="COMBINED_TRACK_A_PLUS_B_PORTFOLIO", bonf_mode="M2",
            run_bootstrap=True, boot_seed=BOOT_SEED + 5, guard=guard,
        ),
        "REVERSE_TRACK_A_OVERNIGHT_SHORT": audit_series_complete(
            df_ta_rev, series_id="REVERSE_TRACK_A_OVERNIGHT_SHORT", bonf_mode="M2",
        ),
        "REVERSE_TRACK_B_20D_SHORT": audit_series_complete(
            df_tb_rev_lsr, series_id="REVERSE_TRACK_B_20D_SHORT", bonf_mode="M2",
        ),
    }

    ta_pass = bool(series_audits["TRACK_A_OVERNIGHT_LONG"]["verdict"]["all_criteria_passed"])
    tb_pass = bool(series_audits["TRACK_B_20D_EXIT_A_LSR"]["verdict"]["all_criteria_passed"])
    grad_verdict = determine_w12_graduation_verdict(ta_pass, tb_pass)

    elapsed_s = time.perf_counter() - t0
    telem = guard.telemetry()

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "dividend_credit_policy": DIVIDEND_CREDIT_POLICY,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(timespec="seconds"),
        "machine": f"{platform.node()} (Minisforum M1 Pro)",
        "python_version": platform.python_version(),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "elapsed_seconds": round(elapsed_s, 2),
        "resource_telemetry": telem,
        "gate1_verified_count": len(gate1_results),
        "gate1_results": gate1_results,
        "stage1_population_verified": pop_verified,
        "graduation_verdict": grad_verdict,
        "local_ssd_outcomes_parquet": {
            "path": str(local_outcomes_pq),
            "rows": int(len(all_ssd_df)),
            "size_bytes": int(local_outcomes_pq.stat().st_size),
            "sha256": outcomes_pq_sha,
            "storage_scope": "LOCAL_SSD_ONLY_NEVER_GIT_OR_DRIVE",
        },
        "series_audits": series_audits,
    }

    # Write 6 Repo deliverables (Pure LF, No-BOM)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    # 1. CSV: Summary & 6-scenario funding stress
    csv1_path = repo_out_dir / "stage2_eqidx002_summary_and_funding_stress_gsr_2027w12.csv"
    csv1_fields = [
        "series_id", "scenario", "n", "wr", "pf", "mean_r", "se_hac", "clb_975_t", "clb_bonf2", "clb_bonf4",
        "wf_early_er", "wf_late_er", "bye_er", "profitable_years", "us500_er", "jp225_er", "cochran_q", "i_squared_pct",
        "criteria_passed", "series_verdict",
    ]
    csv1_rows = []
    for sid, s in series_audits.items():
        for sc_name in SCENARIO_ORDER:
            st = s["scenarios"][sc_name]
            csv1_rows.append(
                {
                    "series_id": sid, "scenario": sc_name,
                    "n": st["n"], "wr": st["wr"], "pf": st["pf"], "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "clb_bonf2": st["clb_bonf2"], "clb_bonf4": st["clb_bonf4"],
                    "wf_early_er": s["wf_early_er"] if sc_name == PRIMARY_SCENARIO else None,
                    "wf_late_er": s["wf_late_er"] if sc_name == PRIMARY_SCENARIO else None,
                    "bye_er": s["bye_er"] if sc_name == PRIMARY_SCENARIO else None,
                    "profitable_years": s["profitable_years"] if sc_name == PRIMARY_SCENARIO else None,
                    "us500_er": s["by_symbol"]["US500"]["mean_r"] if sc_name == PRIMARY_SCENARIO else None,
                    "jp225_er": s["by_symbol"]["JP225"]["mean_r"] if sc_name == PRIMARY_SCENARIO else None,
                    "cochran_q": s["cochran_q_i2"]["cochran_q"] if sc_name == PRIMARY_SCENARIO else None,
                    "i_squared_pct": s["cochran_q_i2"]["i_squared_pct"] if sc_name == PRIMARY_SCENARIO else None,
                    "criteria_passed": s["verdict"]["criteria_passed"] if sc_name == PRIMARY_SCENARIO else None,
                    "series_verdict": s["verdict"]["series_verdict"] if sc_name == PRIMARY_SCENARIO else None,
                }
            )
    sha_csv1 = write_csv_lf(csv1_path, csv1_fields, csv1_rows)

    # 2. CSV: 9-cell, yearly & symbol slices
    csv2_path = repo_out_dir / "stage2_eqidx002_9cell_yearly_symbol_gsr_2027w12.csv"
    csv2_fields = ["series_id", "slice_type", "slice_label", "n", "wr", "mean_r", "se_hac", "clb_975_t", "sum_r"]
    csv2_rows = []
    for sid, s in series_audits.items():
        for sym, st in s["by_symbol"].items():
            csv2_rows.append({"series_id": sid, "slice_type": "SYMBOL", "slice_label": sym, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for yr, st in s["by_year"].items():
            csv2_rows.append({"series_id": sid, "slice_type": "YEAR", "slice_label": yr, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        if s["grid_9cell"] is not None:
            for lbl, st in s["grid_9cell"]["cells"].items():
                csv2_rows.append({"series_id": sid, "slice_type": "GRID_9CELL", "slice_label": lbl, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
    sha_csv2 = write_csv_lf(csv2_path, csv2_fields, csv2_rows)

    # 3. CSV: Portfolio streaks, DD, MMR & bootstrap
    csv3_path = repo_out_dir / "stage2_eqidx002_portfolio_streaks_dd_gsr_2027w12.csv"
    csv3_fields = [
        "series_id", "n", "m1_net_jpy", "m1_dd_pct", "m1_ruin",
        "m2a_executed", "m2a_skipped", "m2a_net_jpy", "m2a_dd_pct", "m2a_peak_margin_jpy", "m2a_min_mmr_pct",
        "m2a_max_loss_streak", "m2a_max_win_streak", "m2a_ruin",
        "boot_mean", "boot_ci_lower_95", "boot_prob_positive", "gap_through_sl_count",
    ]
    csv3_rows = []
    for sid, s in series_audits.items():
        m1 = s["capital_mode1"]
        m2 = s["capital_mode2a_micro10x"]
        bt = s["bootstrap_10k"] or {}
        csv3_rows.append(
            {
                "series_id": sid, "n": s["n"],
                "m1_net_jpy": m1["net_profit_jpy"], "m1_dd_pct": m1["max_dd_pct"], "m1_ruin": m1["ruin_flag"],
                "m2a_executed": m2["executed_trades"], "m2a_skipped": m2["margin_skipped_trades"],
                "m2a_net_jpy": m2["net_profit_jpy"], "m2a_dd_pct": m2["max_dd_pct"],
                "m2a_peak_margin_jpy": m2["peak_concurrent_margin_jpy"], "m2a_min_mmr_pct": m2["min_mmr_pct"],
                "m2a_max_loss_streak": m2["max_losing_streak"], "m2a_max_win_streak": m2["max_winning_streak"],
                "m2a_ruin": m2["ruin_flag"],
                "boot_mean": bt.get("bootstrap_mean"),
                "boot_ci_lower_95": bt.get("ci_lower_975"),
                "boot_prob_positive": (1.0 - float(bt["p_value_le_zero"])) if bt.get("p_value_le_zero") is not None else None,
                "gap_through_sl_count": s["gap_through_sl_count"],
            }
        )
    sha_csv3 = write_csv_lf(csv3_path, csv3_fields, csv3_rows)

    # 4. Report Markdown
    md_path = repo_out_dir / "GSR-2027W12_Stage2_EQIDX002_Report.md"
    md_path.write_bytes(build_stage2_markdown_report(summary).encode("utf-8"))
    sha_md = compute_sha256(md_path)

    # 5. Summary JSON
    json_path = repo_out_dir / "stage2_results_summary_gsr_eqidx_002.json"
    summary["deliverables_sha256"] = {
        md_path.name: sha_md,
        csv1_path.name: sha_csv1,
        csv2_path.name: sha_csv2,
        csv3_path.name: sha_csv3,
    }
    sha_json = write_strict_json(json_path, summary)

    # 6. Spark Audit Handover Manifest JSON
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_eqidx_002.json"
    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "generated_at_jst": summary["generated_at_jst"],
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "external_network_calls": 0,
        "dividend_credit_policy": DIVIDEND_CREDIT_POLICY,
        "graduation_verdict": grad_verdict,
        "official_m2_summary": {
            "TRACK_A_OVERNIGHT_LONG": {
                "n": series_audits["TRACK_A_OVERNIGHT_LONG"]["n"],
                "mean_r_s01_base": series_audits["TRACK_A_OVERNIGHT_LONG"]["scenarios"][PRIMARY_SCENARIO]["mean_r"],
                "clb_975_t": series_audits["TRACK_A_OVERNIGHT_LONG"]["scenarios"][PRIMARY_SCENARIO]["clb_975_t"],
                "clb_bonf2": series_audits["TRACK_A_OVERNIGHT_LONG"]["scenarios"][PRIMARY_SCENARIO]["clb_bonf2"],
                "verdict": series_audits["TRACK_A_OVERNIGHT_LONG"]["verdict"],
            },
            "TRACK_B_20D_EXIT_A_LSR": {
                "n": series_audits["TRACK_B_20D_EXIT_A_LSR"]["n"],
                "mean_r_s01_base": series_audits["TRACK_B_20D_EXIT_A_LSR"]["scenarios"][PRIMARY_SCENARIO]["mean_r"],
                "clb_975_t": series_audits["TRACK_B_20D_EXIT_A_LSR"]["scenarios"][PRIMARY_SCENARIO]["clb_975_t"],
                "clb_bonf2": series_audits["TRACK_B_20D_EXIT_A_LSR"]["scenarios"][PRIMARY_SCENARIO]["clb_bonf2"],
                "verdict": series_audits["TRACK_B_20D_EXIT_A_LSR"]["verdict"],
            },
        },
        "deliverables_sha256": {
            md_path.name: sha_md,
            json_path.name: sha_json,
            csv1_path.name: sha_csv1,
            csv2_path.name: sha_csv2,
            csv3_path.name: sha_csv3,
            local_outcomes_pq.name: outcomes_pq_sha,
        },
    }
    sha_spark = write_strict_json(spark_path, spark_manifest)

    # Byte-identical sync of 6 lightweight deliverables to Drive Stage 2
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src in (md_path, json_path, spark_path, csv1_path, csv2_path, csv3_path):
            dst = drive_stage2_dir / src.name
            shutil.copy2(src, dst)
            if compute_sha256(src) != compute_sha256(dst):
                raise RuntimeError(f"Drive Stage 2 sync mismatch: {src.name}")

    print(
        f"[W12 STAGE2 EQIDX-002 DONE] verdict={grad_verdict['overall_verdict']} | "
        f"passed={grad_verdict['official_m2_passed_count']}/2 | elapsed={elapsed_s:.2f}s | "
        f"summary_sha256={sha_json} | spark_sha256={sha_spark}"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GSR-EQIDX-002 Stage 2 IS Audit")
    parser.add_argument("--no-drive-sync", action="store_true", help="Skip Drive Stage 2 sync")
    args = parser.parse_args()
    run_stage2_audit(drive_stage2_dir=None if args.no_drive_sync else DEFAULT_DRIVE_STAGE2_DIR)


if __name__ == "__main__":
    main()
