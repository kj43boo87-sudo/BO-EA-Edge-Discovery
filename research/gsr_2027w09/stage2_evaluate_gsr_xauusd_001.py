#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w09/stage2_evaluate_gsr_xauusd_001.py

Order GSR-2027W09-S2-XAUUSD-001:
Phase 3 Step 3-A Stage 2 IS (2015-2021 ONLY) Full-Tick Strict Bid/Ask &
Causal Daily US 2Y Long-Funding Cost Audit for GSR-XAUUSD-001 (Gold Spot XAUUSD).

Zero-Base M=2 Official Primary Contract (EXIT_A_TIMESTOP, Live-Slot-Release 1 pos):
  - Track A: 10d Real-Yield Drop x Gold 20d Uptrend (LONG ONLY, EXIT_A)
  - Track B: 5d Safe-Haven Risk-Off Flow (VIX / S&P500, LONG ONLY, EXIT_A)
Pre-Registered Secondary Diagnostic (Bonf(4)):
  - EXIT_B_BE_TRAIL (Initial SL -> Net BE at +1.0R net -> monotonic 1.5*ATR14_D1 trail -> Time-Stop)
Read-Only Benchmarks & Companions:
  - UNCONDITIONAL_BASELINE_10D_LONG / UNCONDITIONAL_BASELINE_5D_LONG (all CORE n=1,747 LSR)
  - COMBINED_TRACK_A_PLUS_B_PORTFOLIO (1 pos overall, leverages 92.93% mutual exclusivity)
  - STRICT_FIXED_NONOVERLAP (Stage 1 fixed 10d/5d cooldown: Track A n=61, Track B n=76)
  - UNRESTRICTED_CORE (Track A n=361, Track B n=227)
  - REVERSE_TRACK_A_EXIT_A & REVERSE_TRACK_B_EXIT_A (SHORT refutation WITH honest broker markup!)

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (XAUUSD + USDJPY + MACRO):
   - Reads ONLY IS-2015..2021 Parquets (7 XAUUSD tick files, 7 USDJPY tick files, W09 IS macro cache).
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on every price array.
2. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified).
3. CAUSAL DAILY GOLD FUNDING MODEL (ZERO FUTURE RATE LEAKAGE):
   - NY 17:00 America/New_York rollovers strictly in (actual_entry_ts_ms, actual_exit_ts_ms), Wed=3x.
   - Backward as-of r_usd_2y_pct(tau) with available_at_ts_ms <= tau (zero bfill).
   - LONG (+1):  funding_usd = -mult * ((r + markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
   - SHORT (-1): funding_usd = +mult * ((r - markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
   - Broker markup ALWAYS penalizes trader!
4. STRICT BID/ASK & HONEST GAP-THROUGH-SL:
   - LONG enters Ask / exits Bid; SHORT enters Bid / exits Ask; same-tick SL-first; honest gap fills.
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
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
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

from research.gsr_2027w09.stage1_profile_gsr_xauusd_001 import (
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS1_LABELS,
    TRACK_A_AXIS2_LABELS,
    TRACK_B_9CELL_LABELS,
    TRACK_B_ALL_GRID_LABELS,
    TRACK_B_AXIS1_LABELS,
    TRACK_B_AXIS2_LABELS,
    TRACK_B_SP500_OUTSIDE_GRID_BUCKET,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W09-S2-XAUUSD-001"
STAGE1_ORDER_ID = "GSR-2027W09-S1-XAUUSD-001"
WEEK_ID = "GSR-2027W09"
CANDIDATE_ID = "GSR-XAUUSD-001"
STRATEGY_TRACK = "PHASE3_STEP3A_GOLD_SPOT_XAUUSD_NON_FX_EXPANSION"
STAGE_NAME = "STAGE2_IS_XAUUSD_FULL_TICK_BIDASK_AND_CAUSAL_LONG_FUNDING_AUDIT"
SYMBOL = "XAUUSD"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

EXIT_MODES: Tuple[str, ...] = ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL")

# Slippage in USD/oz (base $0.05/side = $0.10 RT, stress $0.10/side = $0.20 RT)
SLIP_BASE_SIDE_USD = 0.05
SLIP_BASE_RT_USD = 0.10
SLIP_STRESS_SIDE_USD = 0.10
SLIP_STRESS_RT_USD = 0.20

EXIT_B_BE_SLIP_BUFFER_USD = SLIP_BASE_RT_USD  # $0.10/oz net breakeven buffer
EXIT_B_TRAIL_ATR_D1_MULT = 1.5                # 1.5 * atr14_d1_usd monotonic trailing stop

# Gold CFD funding markup (% per annum above/below US 2Y)
MARKUP_ZERO_PCT = 0.00
MARKUP_BASE_PCT = 1.50    # +150 bp/yr retail CFD markup [OFFICIAL PRIMARY]
MARKUP_STRESS_PCT = 2.50  # +250 bp/yr harsh CFD markup [STRESS GATE]

# 6 Strictly Separated Cost Scenarios
SCENARIO_SPECS: Tuple[Tuple[str, str], ...] = (
    ("s00_gross_mid_nofund", "Mid-to-Mid, $0.00/oz slip, no funding (pure mid drift)"),
    ("s00_raw_tick_nofund", "Exact Tick Bid/Ask, $0.00/oz slip, no funding"),
    ("s01_nofund_official", "Exact Tick Bid/Ask, $0.10/oz RT slip, no funding (pure Gold spot drift)"),
    ("s01_base_fund_150bp", "Exact Tick Bid/Ask, $0.10/oz RT slip, +150bp/yr markup [OFFICIAL PRIMARY]"),
    ("s02_stress_fund_250bp", "Exact Tick Bid/Ask, $0.20/oz RT slip, +250bp/yr markup [STRESS GATE]"),
    ("s03_zero_markup_fund_ref", "Exact Tick Bid/Ask, $0.10/oz RT slip, 0bp markup (institutional ref)"),
)

BONFERRONI_M_OFFICIAL = 2
BONFERRONI_M_ALL4 = 4
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270902

INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
CFD_LEVERAGE_PRIMARY = 20.0   # Japan FSA statutory commodity CFD max leverage (PRIMARY)
CFD_LEVERAGE_REF = 25.0       # Reference leverage
LOT_1OZ_UNITS = 1.0           # 0.01 lot = 1 troy oz
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0
MIN_PROFITABLE_ACTIVE_YEARS = 4

MS_PER_5M = 300_000
MS_PER_DAY = 86_400_000
JAN_OVERLAP_DAYS = 25

DEFAULT_XAUUSD_PARQUET_DIR = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is_xauusd")
DEFAULT_FX_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_W09_MACRO_PARQUET = Path(r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w09"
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
        "name": "xauusd_parquet_is_manifest.json (W09 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "xauusd_parquet_is_manifest.json"),
        "sha256": "c9e1268191913318c9312fb1c332d56f83ff49c5b90e3771e3b73f36a4185033",
    },
    {
        "name": "macro_is_manifest_gsr_2027w09.json (W09 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "macro_is_manifest_gsr_2027w09.json"),
        "sha256": "eff81ce2fab8897b2cf7578d71446b4bf02f51f216c9734362359269bffdd987",
    },
    {
        "name": "stage1_profile_gsr_xauusd_001.py (W09 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "stage1_profile_gsr_xauusd_001.py"),
        "sha256": "7fd7afdf7a24a1148e9c032e8a0fec46c126540232bb6cd1f69bae3427de534b",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_xauusd_001.json (W09 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "stage1_to_stage2_handover_manifest_gsr_xauusd_001.json"),
        "sha256": "d29843d6ef5b9d6212da5c7fb7f8be6d77acb1246ea09a55b9cfa1b65b750e2d",
    },
    {
        "name": "GSR-2027W09_Stage1_XAUUSD001_Profile_Report.md (W09 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w09" / "GSR-2027W09_Stage1_XAUUSD001_Profile_Report.md"),
        "sha256": "8289d9f1f0168fdb27be8503bbe314e45b40d521398d0cde480154d555f5c134",
    },
    {
        "name": "is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet (W09 S1 SSD macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w09\is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet",
        "sha256": "b96770d711be0083a2c97081c44dcd0cd55911f008843e212681cc6db72b3a08",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_xauusd_001.parquet (W09 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09\is_2015_2021_opportunity_ledger_gsr_xauusd_001.parquet",
        "sha256": "5dc3871719fed8b7fe701de3c41a9f17378654d43e4ff18dbd6a0d9921366de3",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_xauusd_001.csv (W09 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w09\is_2015_2021_opportunity_ledger_gsr_xauusd_001.csv",
        "sha256": "2f861df2940cf0640cca4770424c998b5e2b3a7c14ce125a700747ade71e1ec1",
    },
    {
        "name": "parquet_is_manifest.json (v1.3 frozen — read-only USDJPY ticks for JPY PnL)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, int] = {
    "common_baseline_rows": 1756,
    "core_pass_days": 1747,
    "track_a_all": 362,
    "track_a_core": 361,
    "track_a_nonoverlap_10d": 61,
    "track_b_all": 229,
    "track_b_core": 227,
    "track_b_nonoverlap_5d": 76,
}


# =============================================================================
# 2. Guards, Gate 1 & Causal Daily US 2Y Gold Funding Engine
# =============================================================================
def assert_strict_is_ts(ts_ms: np.ndarray, context: str, *, allow_pre_is: bool = False) -> None:
    arr = np.asarray(ts_ms, dtype=np.int64)
    assert_is_only(arr, allow_pre_is=allow_pre_is, context=context)
    if arr.size > 0 and int(np.max(arr)) >= OOS_START_MS:
        raise RuntimeError(
            f"[{context}] OOS CONTAMINATION BLOCKED: max(ts_ms)={int(np.max(arr))} >= {OOS_START_MS}"
        )


def read_is_tick_parquet_checked(path: Path, context: str) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    if not path.is_file():
        raise FileNotFoundError(f"[{context}] Missing IS Tick Parquet: {path}")
    tbl = pq.read_table(path, columns=["timestamp_ms", "bid", "ask"])
    ts = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
    assert_strict_is_ts(ts, context=context, allow_pre_is=False)
    bid = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    ask = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    return ts, bid, ask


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


def _ny_1700_utc_ms(d_year: int, d_month: int, d_day: int) -> int:
    dt_ny = datetime(d_year, d_month, d_day, 17, 0, 0, tzinfo=TZ_NY)
    return int(round(dt_ny.astimezone(timezone.utc).timestamp() * 1000))


def list_ny_rollovers_in_open_interval(
    actual_entry_ts_ms: int,
    actual_exit_ts_ms: int,
) -> Tuple[List[Tuple[int, int]], int]:
    """
    Return (rollovers, weekend_crossings) strictly inside (actual_entry_ts_ms, actual_exit_ts_ms):
      - rollovers: list of (tau_ms, mult) where tau_ms is NY 17:00 UTC ms on Mon..Fri,
        mult == 3 on Wednesday (weekday==2), mult == 1 on Mon/Tue/Thu/Fri.
      - weekend_crossings: count of Friday 17:00 NY -> Sunday 17:00 NY closures spanned.
    """
    if actual_exit_ts_ms <= actual_entry_ts_ms:
        return [], 0

    start_d = datetime.fromtimestamp(actual_entry_ts_ms / 1000.0, tz=timezone.utc).date() - timedelta(days=1)
    end_d = datetime.fromtimestamp(actual_exit_ts_ms / 1000.0, tz=timezone.utc).date() + timedelta(days=1)

    rollovers: List[Tuple[int, int]] = []
    weekends = 0
    cur = start_d
    while cur <= end_d:
        wd = cur.weekday()
        if wd < 5:
            t_roll = _ny_1700_utc_ms(cur.year, cur.month, cur.day)
            if actual_entry_ts_ms < t_roll < actual_exit_ts_ms:
                rollovers.append((t_roll, 3 if wd == 2 else 1))
            if wd == 4:
                sun_d = cur + timedelta(days=2)
                t_sun = _ny_1700_utc_ms(sun_d.year, sun_d.month, sun_d.day)
                if actual_entry_ts_ms < t_roll and t_sun < actual_exit_ts_ms:
                    weekends += 1
        cur += timedelta(days=1)
    return rollovers, int(weekends)


class CausalUsd2yLookup:
    """
    Strictly causal (backward as-of, ZERO bfill) lookup of daily US 2Y yield (r_usd_2y_pct)
    from W09 IS macro cache (<= 2021-12-31).
    """

    def __init__(self, macro_long_df: pd.DataFrame) -> None:
        sub = macro_long_df[macro_long_df["series_col"] == "r_usd_2y_pct"].copy()
        if len(sub) == 0:
            raise RuntimeError("Missing r_usd_2y_pct in W09 IS macro cache!")
        sub = sub.sort_values("available_at_ts_ms", kind="mergesort")
        ts = sub["available_at_ts_ms"].to_numpy(dtype=np.int64)
        val = sub["value"].to_numpy(dtype=np.float64)
        assert_strict_is_ts(ts, context="causal_usd2y_lookup", allow_pre_is=True)
        if ts.size >= 2 and not bool(np.all(np.diff(ts) > 0)):
            raise RuntimeError("[causal_usd2y_lookup] Non-monotonic available_at_ts_ms!")
        if not bool(np.all(np.isfinite(val))):
            raise RuntimeError("[causal_usd2y_lookup] Non-finite r_usd_2y_pct values!")
        self._ts = ts
        self._val = val

    def get_rate_as_of(self, tau_ms: int) -> float:
        idx = int(np.searchsorted(self._ts, int(tau_ms), side="right")) - 1
        if idx < 0:
            raise RuntimeError(
                f"[causal_usd2y_lookup] No causal r_usd_2y_pct available <= tau_ms={tau_ms} (ZERO bfill!)"
            )
        if int(self._ts[idx]) > int(tau_ms):
            raise RuntimeError("[causal_usd2y_lookup] Causality violation!")
        return float(self._val[idx])


def compute_causal_gold_funding_usd(
    *,
    direction_sign: int,
    actual_entry_ts_ms: int,
    actual_exit_ts_ms: int,
    entry_ref_mid_usd: float,
    rate_lookup: CausalUsd2yLookup,
) -> Dict[str, Any]:
    """
    Exact causal daily Gold CFD funding model (USD per 1 troy oz):
      - LONG (+1):  funding_usd(tau) = -mult * ((r_usd_2y_pct(tau) + markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
      - SHORT (-1): funding_usd(tau) = +mult * ((r_usd_2y_pct(tau) - markup_pct) / 100.0) * (entry_ref_mid_usd / 365.0)
    Broker markup ALWAYS penalizes the trader (if r_usd_2y_pct < markup_pct, SHORT also pays negative funding!).
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"direction_sign must be -1 or +1, got {direction_sign}")
    rollovers, weekends = list_ny_rollovers_in_open_interval(actual_entry_ts_ms, actual_exit_ts_ms)
    scale = float(entry_ref_mid_usd) / 365.0

    fund_0bp = 0.0
    fund_150bp = 0.0
    fund_250bp = 0.0
    realized_swap_days = 0
    wed_cnt = 0
    weighted_rate_sum = 0.0

    for tau_ms, mult in rollovers:
        r_pct = rate_lookup.get_rate_as_of(tau_ms)
        if direction_sign == 1:
            fund_0bp += -float(mult) * ((r_pct + MARKUP_ZERO_PCT) / 100.0) * scale
            fund_150bp += -float(mult) * ((r_pct + MARKUP_BASE_PCT) / 100.0) * scale
            fund_250bp += -float(mult) * ((r_pct + MARKUP_STRESS_PCT) / 100.0) * scale
        else:
            fund_0bp += float(mult) * ((r_pct - MARKUP_ZERO_PCT) / 100.0) * scale
            fund_150bp += float(mult) * ((r_pct - MARKUP_BASE_PCT) / 100.0) * scale
            fund_250bp += float(mult) * ((r_pct - MARKUP_STRESS_PCT) / 100.0) * scale
        realized_swap_days += int(mult)
        if mult == 3:
            wed_cnt += 1
        weighted_rate_sum += float(mult) * r_pct

    mean_rate = (weighted_rate_sum / float(realized_swap_days)) if realized_swap_days > 0 else 0.0
    return {
        "realized_rollover_crossings": int(len(rollovers)),
        "realized_wed_triple_swaps": int(wed_cnt),
        "realized_swap_days": int(realized_swap_days),
        "realized_weekend_crossings": int(weekends),
        "mean_us2y_rate_pct": float(mean_rate),
        "funding_usd_0bp": float(fund_0bp),
        "funding_usd_150bp": float(fund_150bp),
        "funding_usd_250bp": float(fund_250bp),
    }


# =============================================================================
# 3. Full-Tick Strict Bid/Ask Multi-Day Gold Trade Execution Engine
# =============================================================================
def _find_time_stop_exit_tick(
    forced_close_ts_ms: int,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    entry_tick_idx: int,
) -> Tuple[int, float, float, bool]:
    fc_lo = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="left"))
    fc_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms + MS_PER_5M, side="right"))
    if fc_hi > fc_lo:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), False
    if fc_lo < tick_ts.size and int(tick_ts[fc_lo]) < OOS_START_MS:
        idx = fc_lo
        return int(tick_ts[idx]), float(tick_bid[idx]), float(tick_ask[idx]), True
    fb_idx = max(entry_tick_idx, fc_lo - 1)
    return int(tick_ts[fb_idx]), float(tick_bid[fb_idx]), float(tick_ask[fb_idx]), True


def simulate_single_xauusd_trade_ticks(
    *,
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    planned_sl_usd: float,
    atr14_d1_usd: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    be_slip_buffer_usd: float = EXIT_B_BE_SLIP_BUFFER_USD,
    trail_atr_mult: float = EXIT_B_TRAIL_ATR_D1_MULT,
    reference_loop: bool = False,
) -> Dict[str, Any]:
    """
    Strictly chronological tick-by-tick Bid/Ask execution engine for one multi-day XAUUSD trade (USD/oz):
      - LONG (+1): enter Ask, exit/SL Bid.
      - SHORT (-1): enter Bid, exit/SL Ask.
      - Same-tick SL-first strictly BEFORE BE/Trail updates.
      - Honest gap-through-SL (fills at actual market Bid/Ask).
      - EXIT_B_BE_TRAIL: Net BE (+be_slip_buffer_usd) at +1.0R net + monotonic 1.5*ATR14_D1 trail + Time-Stop.
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Invalid exit_mode={exit_mode}")
    if planned_sl_usd <= 0.0 or not math.isfinite(planned_sl_usd):
        raise ValueError(f"Invalid planned_sl_usd={planned_sl_usd}")

    is_long = direction_sign == 1

    e_lo = int(np.searchsorted(tick_ts, entry_ts_ms, side="left"))
    if e_lo >= tick_ts.size or int(tick_ts[e_lo]) >= forced_close_ts_ms or int(tick_ts[e_lo]) >= OOS_START_MS:
        return {"entry_missing": True}

    e_idx = e_lo
    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_long else e_bid
    entry_mid = 0.5 * (e_bid + e_ask)

    sl_dist = float(planned_sl_usd)
    be_buf = float(be_slip_buffer_usd)
    trail_dist = float(trail_atr_mult) * float(atr14_d1_usd)
    init_sl = (entry_exec - sl_dist) if is_long else (entry_exec + sl_dist)
    be_sl_level = (entry_exec + be_buf) if is_long else (entry_exec - be_buf)
    be_trigger_dist = sl_dist + be_buf  # +1.0R net of base slip

    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="right"))

    exit_ts = -1
    exit_prev_ts = e_ts
    exit_exec = float("nan")
    exit_mid = float("nan")
    exit_reason = "TIME_STOP"
    gap_through_sl_flag = False
    gap_slippage_usd = 0.0
    be_activated = False
    holiday_fc_fallback = False

    if h_hi > h_lo:
        h_ts = tick_ts[h_lo:h_hi]
        h_bid = tick_bid[h_lo:h_hi]
        h_ask = tick_ask[h_lo:h_hi]
        exit_side = h_bid if is_long else h_ask

        if exit_mode == "EXIT_A_TIMESTOP":
            hit_mask = (exit_side <= init_sl + EPS) if is_long else (exit_side >= init_sl - EPS)
            if bool(np.any(hit_mask)):
                k = int(np.argmax(hit_mask))
                px = float(exit_side[k])
                exit_ts = int(h_ts[k])
                exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_long:
                    if px < init_sl - EPS:
                        gap_through_sl_flag = True
                        gap_slippage_usd = init_sl - px
                        exit_exec = px
                    else:
                        exit_exec = min(init_sl, px)
                else:
                    if px > init_sl + EPS:
                        gap_through_sl_flag = True
                        gap_slippage_usd = px - init_sl
                        exit_exec = px
                    else:
                        exit_exec = max(init_sl, px)
        else:
            if reference_loop:
                cur_sl = init_sl
                t_peak = entry_exec
                for k in range(h_ts.size):
                    px = float(exit_side[k])
                    hit_sl = (px <= cur_sl + EPS) if is_long else (px >= cur_sl - EPS)
                    if hit_sl:
                        exit_ts = int(h_ts[k])
                        exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                        exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                        if be_activated:
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                        else:
                            exit_reason = "SL"
                        if is_long:
                            if px < cur_sl - EPS:
                                gap_through_sl_flag = True
                                gap_slippage_usd = cur_sl - px
                                exit_exec = px
                            else:
                                exit_exec = min(cur_sl, px)
                        else:
                            if px > cur_sl + EPS:
                                gap_through_sl_flag = True
                                gap_slippage_usd = px - cur_sl
                                exit_exec = px
                            else:
                                exit_exec = max(cur_sl, px)
                        break

                    if is_long:
                        if px > t_peak:
                            t_peak = px
                        if (not be_activated) and (px - entry_exec >= be_trigger_dist - EPS):
                            be_activated = True
                            if be_sl_level > cur_sl:
                                cur_sl = be_sl_level
                        if be_activated:
                            cand_sl = t_peak - trail_dist
                            if cand_sl > cur_sl:
                                cur_sl = cand_sl
                    else:
                        if px < t_peak:
                            t_peak = px
                        if (not be_activated) and (entry_exec - px >= be_trigger_dist - EPS):
                            be_activated = True
                            if be_sl_level < cur_sl:
                                cur_sl = be_sl_level
                        if be_activated:
                            cand_sl = t_peak + trail_dist
                            if cand_sl < cur_sl:
                                cur_sl = cand_sl
            else:
                if is_long:
                    sl0_mask = exit_side <= init_sl + EPS
                    be_mask = (exit_side - entry_exec) >= (be_trigger_dist - EPS)
                else:
                    sl0_mask = exit_side >= init_sl - EPS
                    be_mask = (entry_exec - exit_side) >= (be_trigger_dist - EPS)

                has_sl0 = bool(np.any(sl0_mask))
                has_be = bool(np.any(be_mask))
                idx_sl0 = int(np.argmax(sl0_mask)) if has_sl0 else h_ts.size
                idx_be = int(np.argmax(be_mask)) if has_be else h_ts.size

                if has_sl0 and idx_sl0 <= idx_be:
                    k = idx_sl0
                    px = float(exit_side[k])
                    exit_ts = int(h_ts[k])
                    exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                    exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                    exit_reason = "SL"
                    if is_long:
                        if px < init_sl - EPS:
                            gap_through_sl_flag = True
                            gap_slippage_usd = init_sl - px
                            exit_exec = px
                        else:
                            exit_exec = min(init_sl, px)
                    else:
                        if px > init_sl + EPS:
                            gap_through_sl_flag = True
                            gap_slippage_usd = px - init_sl
                            exit_exec = px
                        else:
                            exit_exec = max(init_sl, px)
                elif has_be:
                    be_activated = True
                    if is_long:
                        peak_before_be = float(max(entry_exec, float(np.max(exit_side[: idx_be + 1]))))
                    else:
                        peak_before_be = float(min(entry_exec, float(np.min(exit_side[: idx_be + 1]))))
                    post_start = idx_be + 1
                    if post_start < h_ts.size:
                        post_px = exit_side[post_start:]
                        if is_long:
                            run_peak = np.maximum.accumulate(np.concatenate(([peak_before_be], post_px)))[:-1]
                            sl_path = np.maximum(be_sl_level, run_peak - trail_dist)
                            sl_path = np.maximum.accumulate(sl_path)
                            hit_post = post_px <= sl_path + EPS
                        else:
                            run_peak = np.minimum.accumulate(np.concatenate(([peak_before_be], post_px)))[:-1]
                            sl_path = np.minimum(be_sl_level, run_peak + trail_dist)
                            sl_path = np.minimum.accumulate(sl_path)
                            hit_post = post_px >= sl_path - EPS

                        if bool(np.any(hit_post)):
                            j = int(np.argmax(hit_post))
                            k = post_start + j
                            cur_sl = float(sl_path[j])
                            px = float(exit_side[k])
                            exit_ts = int(h_ts[k])
                            exit_prev_ts = int(h_ts[k - 1])
                            exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                            if is_long:
                                if px < cur_sl - EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_usd = cur_sl - px
                                    exit_exec = px
                                else:
                                    exit_exec = min(cur_sl, px)
                            else:
                                if px > cur_sl + EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_usd = px - cur_sl
                                    exit_exec = px
                                else:
                                    exit_exec = max(cur_sl, px)

    if exit_ts < 0:
        exit_ts, x_bid, x_ask, holiday_fc_fallback = _find_time_stop_exit_tick(
            forced_close_ts_ms, tick_ts, tick_bid, tick_ask, e_idx
        )
        exit_exec = x_bid if is_long else x_ask
        exit_mid = 0.5 * (x_bid + x_ask)
        exit_reason = "TIME_STOP"
        if h_hi > h_lo:
            exit_prev_ts = int(tick_ts[min(h_hi - 1, tick_ts.size - 1)])

    weekend_gap_exit_flag = bool(
        gap_through_sl_flag and ((exit_ts - exit_prev_ts) >= 12 * 3_600_000)
    )

    gross_mid_usd = float(direction_sign) * (exit_mid - entry_mid)
    raw_tick_usd = float(direction_sign) * (exit_exec - entry_exec)

    return {
        "entry_missing": False,
        "actual_entry_ts_ms": int(e_ts),
        "actual_exit_ts_ms": int(exit_ts),
        "entry_exec": float(entry_exec),
        "entry_mid": float(entry_mid),
        "exit_exec": float(exit_exec),
        "exit_mid": float(exit_mid),
        "exit_reason": exit_reason,
        "be_activated": bool(be_activated),
        "gap_through_sl_flag": bool(gap_through_sl_flag),
        "gap_slippage_usd": float(gap_slippage_usd),
        "gap_slippage_r": float(gap_slippage_usd / sl_dist),
        "weekend_gap_exit_flag": bool(weekend_gap_exit_flag),
        "holiday_fc_fallback": bool(holiday_fc_fallback),
        "gross_mid_usd": float(gross_mid_usd),
        "raw_tick_usd": float(raw_tick_usd),
        "realized_holding_days": float((exit_ts - e_ts) / float(MS_PER_DAY)),
    }


def score_xauusd_trade_scenarios(
    sim: Dict[str, Any],
    fund_info: Dict[str, Any],
    planned_sl_usd: float,
) -> Dict[str, float]:
    """Attach exact net_usd (per 1 troy oz) and R-multiples for all 6 scenarios."""
    gm = float(sim["gross_mid_usd"])
    raw = float(sim["raw_tick_usd"])
    sl = float(planned_sl_usd)

    u_s00_mid = gm
    u_s00_raw = raw
    u_s01_nofund = raw - SLIP_BASE_RT_USD
    u_s01_base = raw - SLIP_BASE_RT_USD + float(fund_info["funding_usd_150bp"])
    u_s02_stress = raw - SLIP_STRESS_RT_USD + float(fund_info["funding_usd_250bp"])
    u_s03_0bp = raw - SLIP_BASE_RT_USD + float(fund_info["funding_usd_0bp"])

    return {
        "net_usd_s00_gross_mid_nofund": u_s00_mid,
        "net_usd_s00_raw_tick_nofund": u_s00_raw,
        "net_usd_s01_nofund_official": u_s01_nofund,
        "net_usd_s01_base_fund_150bp": u_s01_base,
        "net_usd_s02_stress_fund_250bp": u_s02_stress,
        "net_usd_s03_zero_markup_fund_ref": u_s03_0bp,
        "r_s00_gross_mid_nofund": u_s00_mid / sl,
        "r_s00_raw_tick_nofund": u_s00_raw / sl,
        "r_s01_nofund_official": u_s01_nofund / sl,
        "r_s01_base_fund_150bp": u_s01_base / sl,
        "r_s02_stress_fund_250bp": u_s02_stress / sl,
        "r_s03_zero_markup_fund_ref": u_s03_0bp / sl,
        "funding_contrib_r_150bp": float(fund_info["funding_usd_150bp"]) / sl,
        "funding_contrib_r_250bp": float(fund_info["funding_usd_250bp"]) / sl,
        "funding_contrib_r_0bp": float(fund_info["funding_usd_0bp"]) / sl,
    }


# =============================================================================
# 4. Portfolio Selectors, Statistical Audits, Excess Alpha, 9-Cell & Verdict
# =============================================================================
def select_live_slot_release_1pos(df_sub: pd.DataFrame) -> pd.DataFrame:
    """1-pos live-slot-release for single asset XAUUSD: accept iff next entry_ts_ms > active actual_exit_ts_ms."""
    if len(df_sub) == 0:
        return df_sub.copy()
    sub = df_sub.sort_values("entry_ts_ms", kind="mergesort")
    accepted_idx: List[int] = []
    active_exit_ts = -1
    for idx_row, row in sub.iterrows():
        e_ts = int(row["entry_ts_ms"])
        if e_ts > active_exit_ts:
            accepted_idx.append(idx_row)
            active_exit_ts = int(row["actual_exit_ts_ms"])
    return df_sub.loc[accepted_idx].sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)


def select_combined_track_a_plus_b_1pos(
    df_a_core: pd.DataFrame,
    df_b_core: pd.DataFrame,
) -> pd.DataFrame:
    """
    Read-only combined companion: Track A + Track B under 1-pos overall live-slot-release.
    At identical entry_ts_ms, prioritizes Track B risk-off flow (prio=0 vs 1).
    """
    a_c = df_a_core.copy()
    a_c["_prio"] = 1
    b_c = df_b_core.copy()
    b_c["_prio"] = 0
    comb = pd.concat([a_c, b_c], ignore_index=True)
    if len(comb) == 0:
        return comb.drop(columns=["_prio"], errors="ignore")
    comb = comb.sort_values(["entry_ts_ms", "_prio"], kind="mergesort")
    accepted_idx: List[int] = []
    active_exit_ts = -1
    for idx_row, row in comb.iterrows():
        e_ts = int(row["entry_ts_ms"])
        if e_ts > active_exit_ts:
            accepted_idx.append(idx_row)
            active_exit_ts = int(row["actual_exit_ts_ms"])
    return (
        comb.loc[accepted_idx]
        .drop(columns=["_prio"])
        .sort_values("entry_ts_ms", kind="mergesort", ignore_index=True)
    )


def compute_xauusd_r_stats(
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
            p_1side = float(1.0 - stats.t.cdf(t_stat, df=n - 1))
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


def compute_excess_alpha_vs_benchmark(
    strat_r: np.ndarray,
    bench_r: np.ndarray,
    *,
    strat_label: str,
    bench_label: str,
) -> Dict[str, Any]:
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
            "welch_p_2side": None,
            "welch_p_1side_gt": None,
            "beats_benchmark_p05_1side": False,
        }
    ms, mb = float(np.mean(s)), float(np.mean(b))
    sds, sdb = float(np.std(s, ddof=1)), float(np.std(b, ddof=1))
    diff = ms - mb
    t_res = stats.ttest_ind(s, b, equal_var=False)
    t_val = float(t_res.statistic)
    p2 = float(t_res.pvalue)
    if math.isnan(t_val) or math.isnan(p2):
        t_val_out, p2_out, p1_out = None, None, None
    else:
        t_val_out = t_val
        p2_out = p2
        p1_out = (0.5 * p2) if t_val >= 0.0 else (1.0 - 0.5 * p2)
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
        "welch_t_stat": t_val_out,
        "welch_p_2side": p2_out,
        "welch_p_1side_gt": p1_out,
        "beats_benchmark_p05_1side": bool(p1_out is not None and diff > 0.0 and p1_out < 0.05),
    }


def detect_xauusd_pseudo_plateau(
    df: pd.DataFrame,
    axis_col: str,
    ordered_levels: Sequence[str],
    r_col: str = "r_s01_base_fund_150bp",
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
    r_col: str = "r_s01_base_fund_150bp",
) -> Dict[str, Any]:
    if track == "TRACK_A":
        grid_labels = TRACK_A_9CELL_LABELS
        a1_labels = TRACK_A_AXIS1_LABELS
        a2_labels = TRACK_A_AXIS2_LABELS
    else:
        grid_labels = TRACK_B_ALL_GRID_LABELS
        a1_labels = TRACK_B_AXIS1_LABELS
        a2_labels = TRACK_B_AXIS2_LABELS

    cells: Dict[str, Dict[str, Any]] = {}
    sum_n = 0
    sum_r_cells = 0.0
    pos_clb_9cells = 0
    for lbl in grid_labels:
        sub = df_sub[df_sub["grid_9cell_id"] == lbl]
        st = compute_xauusd_r_stats(sub[r_col].to_numpy(dtype=np.float64))
        cells[lbl] = st
        sum_n += int(st["n"])
        sum_r_cells += float(st["sum_r"])
        if lbl != TRACK_B_SP500_OUTSIDE_GRID_BUCKET and st["clb_975_t"] is not None and st["clb_975_t"] > 0.0 + EPS:
            pos_clb_9cells += 1

    if sum_n != int(len(df_sub)):
        raise AssertionError(f"[{track}] 9-cell conservation mismatch: sum_n={sum_n} != len={len(df_sub)}")
    total_r = float(df_sub[r_col].sum()) if len(df_sub) > 0 else 0.0
    if abs(sum_r_cells - total_r) > 1e-8:
        raise AssertionError(f"[{track}] 9-cell sum_r mismatch: {sum_r_cells} != {total_r}")

    m_a1 = {
        lbl: compute_xauusd_r_stats(df_sub.loc[df_sub["axis1_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a1_labels
    }
    m_a2 = {
        lbl: compute_xauusd_r_stats(df_sub.loc[df_sub["axis2_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a2_labels
    }
    w1, det1 = detect_xauusd_pseudo_plateau(df_sub, "axis1_bin", a1_labels, r_col=r_col)
    w2, det2 = detect_xauusd_pseudo_plateau(df_sub, "axis2_bin", a2_labels, r_col=r_col)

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


def evaluate_official_w09_verdict(
    *,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    profitable_active_years: int,
    total_active_years: int,
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_20x_net_profit_jpy: float,
    mode2a_20x_dd_pct: float,
    mode2a_20x_ruin: bool,
    mode2a_20x_min_mmr_pct: Optional[float],
    required_profitable_years: int = MIN_PROFITABLE_ACTIVE_YEARS,
) -> Dict[str, Any]:
    """
    Fail-Closed 4-criteria official IS verdict for GSR-XAUUSD-001 (M=2):
      1. s01_base_fund_150bp: E[R] > 0 & HAC CLB_97.5%(t) > 0 & Bonf(2) CLB_98.75%(t) > 0
      2. s02_stress_fund_250bp: E[R] > 0
      3. Robustness: WF Early (2015-2018) > 0 & WF Late (2019-2021) > 0 & Best-Year-Excl > 0 & >= 4 profitable active years
      4. 50k Domestic 20x CFD Safety: Mode 1 (DD<=25%, no ruin) & Mode 2-A 20x 1oz (Net>0, DD<=25%, no ruin, min_MMR>=100%)
    """
    c1_er = bool(er_s01_base is not None and er_s01_base > 0.0 + EPS)
    c1_clb = bool(clb_975_t is not None and clb_975_t > 0.0 + EPS)
    c1_bonf2 = bool(clb_bonf2 is not None and clb_bonf2 > 0.0 + EPS)
    c1 = c1_er and c1_clb and c1_bonf2

    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)

    c3_wfe = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    c3_wfl = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    c3_bye = bool(best_year_excl_er is not None and best_year_excl_er > 0.0 + EPS)
    c3_yrs = int(profitable_active_years) >= int(required_profitable_years)
    c3 = c3_wfe and c3_wfl and c3_bye and c3_yrs

    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_prof = float(mode2a_20x_net_profit_jpy) > 0.0 + EPS
    c4_m2a_dd = (not bool(mode2a_20x_ruin)) and (float(mode2a_20x_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_mmr = bool(mode2a_20x_min_mmr_pct is not None and float(mode2a_20x_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9)
    c4 = c4_m1 and c4_m2a_prof and c4_m2a_dd and c4_m2a_mmr

    passed_cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_pass = c1 and c2 and c3 and c4
    return {
        "criterion_1_s01_base_150bp_stat": c1,
        "criterion_1_breakdown": {"er_gt_0": c1_er, "clb_975_t_gt_0": c1_clb, "bonf2_gt_0": c1_bonf2},
        "criterion_2_s02_stress_250bp_er_gt_0": c2,
        "criterion_3_robustness": c3,
        "criterion_3_breakdown": {
            "wf_early_gt_0": c3_wfe,
            "wf_late_gt_0": c3_wfl,
            "best_year_excl_gt_0": c3_bye,
            "profitable_years_pass": c3_yrs,
            "profitable_active_years": int(profitable_active_years),
            "total_active_years": int(total_active_years),
            "required_profitable_years": int(required_profitable_years),
        },
        "criterion_4_capital_50k_20x_cfd": c4,
        "criterion_4_breakdown": {
            "mode1_dd_le_25_no_ruin": c4_m1,
            "mode2a_20x_net_profit_gt_0": c4_m2a_prof,
            "mode2a_20x_dd_le_25_no_ruin": c4_m2a_dd,
            "mode2a_20x_min_mmr_ge_100": c4_m2a_mmr,
        },
        "criteria_passed_count": int(passed_cnt),
        "criteria_total_count": 4,
        "all_criteria_passed": all_pass,
        "official_verdict": "IS_PASS_CANDIDATE" if all_pass else "IS_FAIL_CANDIDATE_REJECT",
    }


# =============================================================================
# 5. 50,000 JPY Domestic 20x/25x CFD Capital Simulation + Bootstrap + Streaks
# =============================================================================
def simulate_mode1_via_audit_core(
    df_sub: pd.DataFrame,
    *,
    net_usd_col: str = "net_usd_s01_base_fund_150bp",
) -> Dict[str, Any]:
    """
    Mode 1 (1R = 500 JPY on 50,000 JPY) strictly via frozen gsr_audit_core.capital_sim.simulate_fx_expansion.
    Because R = exit_pips / sl_pips is unit-invariant, passing USD/oz values produces exact R-multiple accounting.
    """
    trades_in: List[Dict[str, Any]] = []
    for row in df_sub.itertuples(index=False):
        net_u = float(getattr(row, net_usd_col))
        trades_in.append(
            {
                "direction": int(row.direction_sign),
                "sl_pips": float(row.planned_sl_usd),
                "tp_pips": 1_000_000.0,
                "spread_pips": 0.0,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": net_u,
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


def simulate_domestic_cfd_1oz_mode2a(
    df_sub: pd.DataFrame,
    *,
    net_usd_col: str = "net_usd_s01_base_fund_150bp",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = CFD_LEVERAGE_PRIMARY,
) -> Dict[str, Any]:
    """
    Chronological event-driven 0.01-lot (= 1 troy oz) domestic commodity CFD simulator:
      - Primary leverage = 20x (Japan FSA statutory cap); also run with leverage=25x as reference.
      - Required margin at entry = entry_exec_usd * usdjpy_close_causal / leverage.
      - Realized PnL at exit = net_usd * usdjpy_exit_mid_causal (1 troy oz).
      - Exits settle strictly before entries at equal timestamps.
    """
    mode_tag = f"MODE_2A_001LOT_1OZ_{int(round(leverage))}X"
    n_total = int(len(df_sub))
    if n_total == 0:
        return {
            "mode": mode_tag,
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

    open_pos: Dict[int, float] = {}  # idx -> req_margin_jpy
    cur_margin = 0.0

    for _, ev_type, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m = open_pos.pop(idx)
            cur_margin = max(0.0, cur_margin - req_m)
            row = records.iloc[idx]
            net_u = float(row[net_usd_col])
            uj_exit = float(row["usdjpy_exit_mid_causal"])
            raw_pnl = LOT_1OZ_UNITS * net_u * uj_exit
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
            if eq <= EPS:
                ruin_flag = True
        else:
            if ruin_flag or eq <= EPS:
                margin_skipped += 1
                continue
            row = records.iloc[idx]
            entry_exec = float(row["entry_exec"])
            uj_entry = float(row["usdjpy_close_causal"])
            req_m = LOT_1OZ_UNITS * entry_exec * uj_entry / float(leverage)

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
    seed: int,
    block_len: int = BOOT_BLOCK_LEN,
    n_resamples: int = BOOT_N_RESAMPLES,
) -> Dict[str, Any]:
    arr = np.asarray(r_arr, dtype=np.float64).ravel()
    n = int(arr.size)
    if n < 2:
        return {
            "n": n, "block_len": block_len, "n_resamples": n_resamples, "seed": seed,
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
    r_base_col = "r_s01_base_fund_150bp"
    scenarios: Dict[str, Any] = {}
    for sc_key, _ in SCENARIO_SPECS:
        scenarios[sc_key] = compute_xauusd_r_stats(df_sub[f"r_{sc_key}"].to_numpy(dtype=np.float64))

    # Spot-vs-Funding Decomposition
    n = int(len(df_sub))
    spot_er = scenarios["s01_nofund_official"]["mean_r"]
    base_er = scenarios["s01_base_fund_150bp"]["mean_r"]
    fund_contrib_er = (float(base_er) - float(spot_er)) if (base_er is not None and spot_er is not None) else None
    decomp = {
        "n": n,
        "spot_drift_er_s01_nofund": spot_er,
        "net_realized_funding_er_150bp": fund_contrib_er,
        "total_er_s01_base_150bp": base_er,
        "mean_realized_swap_days": float(df_sub["realized_swap_days"].mean()) if n else 0.0,
        "mean_realized_funding_usd_150bp": float(df_sub["funding_usd_150bp"].mean()) if n else 0.0,
        "mean_realized_funding_usd_0bp": float(df_sub["funding_usd_0bp"].mean()) if n else 0.0,
        "mean_realized_funding_usd_250bp": float(df_sub["funding_usd_250bp"].mean()) if n else 0.0,
        "mean_us2y_rate_pct": float(df_sub["mean_us2y_rate_pct"].mean()) if n else 0.0,
        "mean_realized_holding_days": float(df_sub["realized_holding_days"].mean()) if n else 0.0,
    }

    # Yearly (2015..2021), WF Early (2015-2018 Rate-Hike/Pos Real Yield) vs WF Late (2019-2021 Neg Real Yield/COVID)
    by_year: Dict[str, Any] = {}
    best_yr_key = None
    best_yr_sum = -float("inf")
    active_years = 0
    profitable_years = 0
    for yr in IS_YEARS:
        ydf = df_sub[df_sub["year_utc"] == yr]
        st = compute_xauusd_r_stats(ydf[r_base_col].to_numpy(dtype=np.float64))
        by_year[str(yr)] = st
        if st["n"] > 0:
            active_years += 1
            if st["mean_r"] is not None and float(st["mean_r"]) > 0.0 + EPS:
                profitable_years += 1
            if float(st["sum_r"]) > best_yr_sum:
                best_yr_sum = float(st["sum_r"])
                best_yr_key = str(yr)

    wf_early = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] <= 2018][r_base_col].to_numpy(dtype=np.float64))
    wf_late = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] >= 2019][r_base_col].to_numpy(dtype=np.float64))
    pre_covid = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] <= 2019][r_base_col].to_numpy(dtype=np.float64))
    covid = compute_xauusd_r_stats(df_sub[df_sub["year_utc"] >= 2020][r_base_col].to_numpy(dtype=np.float64))

    if best_yr_key is not None:
        bye_df = df_sub[df_sub["year_utc"] != int(best_yr_key)]
        best_year_excl = compute_xauusd_r_stats(bye_df[r_base_col].to_numpy(dtype=np.float64))
    else:
        best_year_excl = compute_xauusd_r_stats(np.array([], dtype=np.float64))

    by_dow = {
        str(d): compute_xauusd_r_stats(df_sub[df_sub["entry_day_of_week"] == d][r_base_col].to_numpy(dtype=np.float64))
        for d in range(5)
    }
    by_dst = {
        "EDT": compute_xauusd_r_stats(df_sub[df_sub["is_ny_dst"] == True][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
        "EST": compute_xauusd_r_stats(df_sub[df_sub["is_ny_dst"] == False][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
    }
    by_trigger = (
        {
            src: compute_xauusd_r_stats(df_sub[df_sub["track_b_trigger_source"] == src][r_base_col].to_numpy(dtype=np.float64))
            for src in ("VIX_ONLY", "SP500_ONLY", "BOTH")
        }
        if track == "TRACK_B"
        else None
    )

    # Gap & execution hygiene
    gap_mask = df_sub["gap_through_sl_flag"].to_numpy(dtype=bool) if n else np.array([], dtype=bool)
    exec_audit = {
        "n": n,
        "crossed_weekend_trades": int((df_sub["realized_weekend_crossings"] >= 1).sum()) if n else 0,
        "gap_through_sl_count": int(np.sum(gap_mask)) if n else 0,
        "weekend_gap_exit_count": int(df_sub["weekend_gap_exit_flag"].sum()) if n else 0,
        "holiday_fc_fallback_count": int(df_sub["holiday_fc_fallback"].sum()) if n else 0,
        "usdjpy_exit_fallback_count": int(df_sub["usdjpy_exit_fallback"].sum()) if n else 0,
        "max_single_loss_r_s01_base": round(float(df_sub[r_base_col].min()), 6) if n else 0.0,
        "max_gap_slippage_usd": round(float(df_sub["gap_slippage_usd"].max()), 4) if n else 0.0,
        "max_gap_slippage_r": round(float(df_sub["gap_slippage_r"].max()), 4) if n else 0.0,
        "exit_reason_counts": {str(k): int(v) for k, v in df_sub["exit_reason"].value_counts().items()} if n else {},
    }

    # 50,000 JPY Capital Simulations: Mode 1 (1R=500 JPY) + Mode 2-A 20x Primary + Mode 2-A 25x Ref
    mode1 = simulate_mode1_via_audit_core(df_sub, net_usd_col="net_usd_s01_base_fund_150bp")
    mode2a_20x = simulate_domestic_cfd_1oz_mode2a(
        df_sub, net_usd_col="net_usd_s01_base_fund_150bp", leverage=CFD_LEVERAGE_PRIMARY
    )
    mode2a_25x = simulate_domestic_cfd_1oz_mode2a(
        df_sub, net_usd_col="net_usd_s01_base_fund_150bp", leverage=CFD_LEVERAGE_REF
    )

    verdict = evaluate_official_w09_verdict(
        er_s01_base=scenarios["s01_base_fund_150bp"]["mean_r"],
        clb_975_t=scenarios["s01_base_fund_150bp"]["clb_975_t"],
        clb_bonf2=scenarios["s01_base_fund_150bp"]["clb_bonf2"],
        er_s02_stress=scenarios["s02_stress_fund_250bp"]["mean_r"],
        wf_early_er=wf_early["mean_r"],
        wf_late_er=wf_late["mean_r"],
        best_year_excl_er=best_year_excl["mean_r"],
        profitable_active_years=profitable_years,
        total_active_years=active_years,
        mode1_dd_pct=float(mode1["max_dd_pct"]),
        mode1_ruin=bool(mode1["ruin_flag"]),
        mode2a_20x_net_profit_jpy=float(mode2a_20x["net_profit_jpy"]),
        mode2a_20x_dd_pct=float(mode2a_20x["max_dd_pct"]),
        mode2a_20x_ruin=bool(mode2a_20x["ruin_flag"]),
        mode2a_20x_min_mmr_pct=mode2a_20x["min_mmr_pct"],
    )

    grid_res = compute_grid_and_marginals(df_sub, track=track, r_col=r_base_col) if include_grid else None
    boot_res = (
        run_stationary_bootstrap_mdd(df_sub[r_base_col].to_numpy(dtype=np.float64), seed=boot_seed)
        if include_bootstrap
        else None
    )

    excess_alpha = None
    if benchmark_df is not None and benchmark_label is not None:
        excess_alpha = {
            "s01_base_fund_150bp": compute_excess_alpha_vs_benchmark(
                df_sub["r_s01_base_fund_150bp"].to_numpy(dtype=np.float64),
                benchmark_df["r_s01_base_fund_150bp"].to_numpy(dtype=np.float64),
                strat_label=series_id,
                bench_label=benchmark_label,
            ),
            "s01_nofund_official": compute_excess_alpha_vs_benchmark(
                df_sub["r_s01_nofund_official"].to_numpy(dtype=np.float64),
                benchmark_df["r_s01_nofund_official"].to_numpy(dtype=np.float64),
                strat_label=series_id,
                bench_label=benchmark_label,
            ),
        }

    return {
        "series_id": series_id,
        "track": track,
        "n": n,
        "scenarios": scenarios,
        "spot_vs_funding_decomposition": decomp,
        "by_year": by_year,
        "profitable_active_years": int(profitable_years),
        "total_active_years": int(active_years),
        "wf_early_2015_2018_rate_hike": wf_early,
        "wf_late_2019_2021_neg_real_yield": wf_late,
        "pre_covid_2015_2019": pre_covid,
        "covid_2020_2021": covid,
        "best_year_key": best_yr_key,
        "best_year_excluded": best_year_excl,
        "by_entry_dow": by_dow,
        "by_ny_dst": by_dst,
        "by_trigger_source": by_trigger,
        "execution_and_gap_audit": exec_audit,
        "capital_mode1_1r_500jpy": mode1,
        "capital_mode2a_1oz_20x_primary": mode2a_20x,
        "capital_mode2a_1oz_25x_ref": mode2a_25x,
        "official_4criteria_verdict": verdict,
        "grid_9cell_and_marginals": grid_res,
        "stationary_bootstrap": boot_res,
        "excess_alpha_vs_benchmark": excess_alpha,
    }


# =============================================================================
# 7. Reverse-Year Full-Tick Streaming Production Evaluator (XAUUSD + USDJPY)
# =============================================================================
def _is_ny_dst_from_ms(ts_ms: int) -> bool:
    dt_ny = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=TZ_NY)
    off = dt_ny.dst()
    return bool(off is not None and off > timedelta(0))


def build_xauusd_trade_requests(ledger_df: pd.DataFrame) -> List[Dict[str, Any]]:
    reqs: List[Dict[str, Any]] = []
    for row in ledger_df.itertuples(index=False):
        if not bool(row.core_spread_pass):
            continue
        is_dst = _is_ny_dst_from_ms(int(row.entry_ts_ms))
        base = {
            "symbol": SYMBOL,
            "signal_d1_date": str(row.signal_d1_date),
            "entry_date": str(row.entry_date),
            "year_utc": int(row.year_utc),
            "entry_day_of_week": int(row.entry_day_of_week),
            "is_ny_dst": is_dst,
            "entry_ts_ms": int(row.entry_ts_ms),
            "planned_sl_usd": float(row.planned_sl_usd),
            "atr14_d1_usd": float(row.atr14_d1_usd),
            "pre_entry_spread_usd": float(row.pre_entry_spread_usd),
            "spread_tax_pct_r": float(row.spread_tax_pct_r),
            "usdjpy_close_causal": float(row.usdjpy_close_causal),
            "r_usd_10y_real_pct": float(row.r_usd_10y_real_pct),
            "r_usd_10y_real_chg_20d_bps": float(row.r_usd_10y_real_chg_20d_bps),
            "vix_close": float(row.vix_close),
            "vix_z60": float(row.vix_z60),
            "sp500_ret_5d_pct": float(row.sp500_ret_5d_pct),
            "track_b_trigger_source": str(row.track_b_trigger_source),
        }

        # Unconditional CORE benchmarks (10d & 5d LONG, EXIT_A)
        reqs.append({
            **base,
            "request_family": "BENCH_10D_LONG",
            "track": "BENCH_10D",
            "exit_mode": "EXIT_A_TIMESTOP",
            "direction_sign": 1,
            "side": "LONG",
            "forced_close_ts_ms": int(row.forced_close_ts_ms_a),
            "is_stage1_nonoverlap": False,
            "axis1_bin": "BENCH",
            "axis2_bin": "BENCH",
            "grid_9cell_id": "BENCH",
        })
        reqs.append({
            **base,
            "request_family": "BENCH_5D_LONG",
            "track": "BENCH_5D",
            "exit_mode": "EXIT_A_TIMESTOP",
            "direction_sign": 1,
            "side": "LONG",
            "forced_close_ts_ms": int(row.forced_close_ts_ms_b),
            "is_stage1_nonoverlap": False,
            "axis1_bin": "BENCH",
            "axis2_bin": "BENCH",
            "grid_9cell_id": "BENCH",
        })

        # Track A CORE (EXIT_A LONG, EXIT_B LONG, REVERSE SHORT EXIT_A)
        if bool(row.track_a_core_pass):
            ta_meta = {
                **base,
                "track": "TRACK_A",
                "forced_close_ts_ms": int(row.forced_close_ts_ms_a),
                "is_stage1_nonoverlap": bool(row.track_a_nonoverlap_10d),
                "axis1_bin": str(row.track_a_axis1_bin),
                "axis2_bin": str(row.track_a_axis2_bin),
                "grid_9cell_id": str(row.track_a_grid_9cell_id),
            }
            reqs.append({**ta_meta, "request_family": "TRACK_A_EXIT_A", "exit_mode": "EXIT_A_TIMESTOP", "direction_sign": 1, "side": "LONG"})
            reqs.append({**ta_meta, "request_family": "TRACK_A_EXIT_B", "exit_mode": "EXIT_B_BE_TRAIL", "direction_sign": 1, "side": "LONG"})
            reqs.append({**ta_meta, "request_family": "TRACK_A_REVERSE_EXIT_A", "exit_mode": "EXIT_A_TIMESTOP", "direction_sign": -1, "side": "SHORT"})

        # Track B CORE (EXIT_A LONG, EXIT_B LONG, REVERSE SHORT EXIT_A)
        if bool(row.track_b_core_pass):
            tb_meta = {
                **base,
                "track": "TRACK_B",
                "forced_close_ts_ms": int(row.forced_close_ts_ms_b),
                "is_stage1_nonoverlap": bool(row.track_b_nonoverlap_5d),
                "axis1_bin": str(row.track_b_axis1_bin),
                "axis2_bin": str(row.track_b_axis2_bin),
                "grid_9cell_id": str(row.track_b_grid_9cell_id),
            }
            reqs.append({**tb_meta, "request_family": "TRACK_B_EXIT_A", "exit_mode": "EXIT_A_TIMESTOP", "direction_sign": 1, "side": "LONG"})
            reqs.append({**tb_meta, "request_family": "TRACK_B_EXIT_B", "exit_mode": "EXIT_B_BE_TRAIL", "direction_sign": 1, "side": "LONG"})
            reqs.append({**tb_meta, "request_family": "TRACK_B_REVERSE_EXIT_A", "exit_mode": "EXIT_A_TIMESTOP", "direction_sign": -1, "side": "SHORT"})

    return reqs


def stream_evaluate_xauusd_trades(
    reqs: List[Dict[str, Any]],
    *,
    xauusd_parquet_dir: Path,
    fx_parquet_is_root: Path,
    rate_lookup: CausalUsd2yLookup,
    years: Sequence[int] = IS_YEARS,
    guard: Optional[ResourceGuard] = None,
) -> Tuple[pd.DataFrame, Dict[str, int]]:
    """
    Reverse-year streaming (2021 -> 2015) with 25-day Jan overlap buffer:
      1. Pass 1: XAUUSD IS ticks (7 files read ONCE each) -> full-tick Bid/Ask execution + causal funding.
      2. Pass 2: USDJPY IS ticks (7 files read ONCE each) -> exact causal USDJPY tick mid <= actual_exit_ts_ms.
    """
    by_entry_year: Dict[int, List[Dict[str, Any]]] = {int(y): [] for y in years}
    for r in reqs:
        ey = datetime.fromtimestamp(int(r["entry_ts_ms"]) / 1000.0, tz=timezone.utc).year
        by_entry_year[ey].append(r)

    xau_ticks_scanned = 0
    out_rows: List[Dict[str, Any]] = []
    next_jan_ts = np.empty(0, dtype=np.int64)
    next_jan_bid = np.empty(0, dtype=np.float64)
    next_jan_ask = np.empty(0, dtype=np.float64)

    for yr in sorted((int(y) for y in years), reverse=True):
        if guard is not None:
            guard.check(stage=f"xauusd_ticks_{yr}")
        tk_p = xauusd_parquet_dir / f"{SYMBOL}_ticks_{yr}.parquet"
        ts, bid, ask = read_is_tick_parquet_checked(tk_p, context=f"stage2:XAUUSD_ticks_{yr}")
        xau_ticks_scanned += int(ts.size)

        if next_jan_ts.size > 0:
            comb_ts = np.concatenate((ts, next_jan_ts))
            comb_bid = np.concatenate((bid, next_jan_bid))
            comb_ask = np.concatenate((ask, next_jan_ask))
        else:
            comb_ts, comb_bid, comb_ask = ts, bid, ask

        for req in by_entry_year.get(yr, []):
            sim = simulate_single_xauusd_trade_ticks(
                entry_ts_ms=int(req["entry_ts_ms"]),
                forced_close_ts_ms=int(req["forced_close_ts_ms"]),
                direction_sign=int(req["direction_sign"]),
                planned_sl_usd=float(req["planned_sl_usd"]),
                atr14_d1_usd=float(req["atr14_d1_usd"]),
                exit_mode=str(req["exit_mode"]),
                tick_ts=comb_ts,
                tick_bid=comb_bid,
                tick_ask=comb_ask,
            )
            if sim.get("entry_missing"):
                raise RuntimeError(f"Missing entry tick for {req['request_family']} on {req['signal_d1_date']}!")
            fund_info = compute_causal_gold_funding_usd(
                direction_sign=int(req["direction_sign"]),
                actual_entry_ts_ms=int(sim["actual_entry_ts_ms"]),
                actual_exit_ts_ms=int(sim["actual_exit_ts_ms"]),
                entry_ref_mid_usd=float(sim["entry_mid"]),
                rate_lookup=rate_lookup,
            )
            scores = score_xauusd_trade_scenarios(sim, fund_info, float(req["planned_sl_usd"]))
            rec = {**req, **sim, **fund_info, **scores}
            rec.pop("entry_missing", None)
            out_rows.append(rec)

        # Retain first JAN_OVERLAP_DAYS of year yr as next_jan buffer for year yr-1
        jan_cut_ms = int(round(datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)) + JAN_OVERLAP_DAYS * MS_PER_DAY
        j_hi = int(np.searchsorted(ts, jan_cut_ms, side="right"))
        next_jan_ts = ts[:j_hi].copy()
        next_jan_bid = bid[:j_hi].copy()
        next_jan_ask = ask[:j_hi].copy()
        del ts, bid, ask, comb_ts, comb_bid, comb_ask
        gc.collect()

    del next_jan_ts, next_jan_bid, next_jan_ask
    gc.collect()

    df_out = pd.DataFrame(out_rows)
    df_out = df_out.sort_values(["request_family", "entry_ts_ms"], kind="mergesort", ignore_index=True)

    # Pass 2: Attach exact causal USDJPY IS tick mid <= actual_exit_ts_ms (7 files read ONCE each)
    exit_ts_arr = df_out["actual_exit_ts_ms"].to_numpy(dtype=np.int64)
    exit_years = np.array(
        [datetime.fromtimestamp(int(x) / 1000.0, tz=timezone.utc).year for x in exit_ts_arr],
        dtype=np.int64,
    )
    usdjpy_exit_mid = np.full(len(df_out), np.nan, dtype=np.float64)
    usdjpy_fallback = np.zeros(len(df_out), dtype=bool)
    usdjpy_ticks_scanned = 0

    for yr in sorted(int(y) for y in years):
        if guard is not None:
            guard.check(stage=f"usdjpy_ticks_{yr}")
        idxs = np.where(exit_years == yr)[0]
        if idxs.size == 0:
            continue
        uj_p = fx_parquet_is_root / "ticks" / "USDJPY" / f"{yr}.parquet"
        uts, ubid, uask = read_is_tick_parquet_checked(uj_p, context=f"stage2:USDJPY_ticks_{yr}")
        usdjpy_ticks_scanned += int(uts.size)
        pos = np.searchsorted(uts, exit_ts_arr[idxs], side="right") - 1
        for loc_i, row_i in enumerate(idxs):
            p_i = int(pos[loc_i])
            if p_i >= 0 and int(uts[p_i]) <= int(exit_ts_arr[row_i]):
                usdjpy_exit_mid[row_i] = 0.5 * (float(ubid[p_i]) + float(uask[p_i]))
            else:
                usdjpy_exit_mid[row_i] = float(df_out["usdjpy_close_causal"].iloc[row_i])
                usdjpy_fallback[row_i] = True
        del uts, ubid, uask
        gc.collect()

    df_out["usdjpy_exit_mid_causal"] = usdjpy_exit_mid
    df_out["usdjpy_exit_fallback"] = usdjpy_fallback
    df_out["net_jpy_1oz_s01_base_fund_150bp"] = df_out["net_usd_s01_base_fund_150bp"] * df_out["usdjpy_exit_mid_causal"]
    df_out["net_jpy_1oz_s01_nofund_official"] = df_out["net_usd_s01_nofund_official"] * df_out["usdjpy_exit_mid_causal"]
    df_out["net_jpy_1oz_s02_stress_fund_250bp"] = df_out["net_usd_s02_stress_fund_250bp"] * df_out["usdjpy_exit_mid_causal"]

    scan_stats = {
        "xauusd_ticks_scanned": int(xau_ticks_scanned),
        "usdjpy_ticks_scanned": int(usdjpy_ticks_scanned),
        "total_trade_simulations": int(len(df_out)),
        "usdjpy_exit_fallback_total": int(usdjpy_fallback.sum()),
    }
    return df_out, scan_stats


# =============================================================================
# 8. CSV Exporters & Markdown Report Renderer (Pure LF, Curiosity Box v1.2)
# =============================================================================
def _fmt_f(val: Optional[float], spec: str = "+.4f", na: str = "N/A") -> str:
    if val is None or not math.isfinite(float(val)):
        return na
    return format(float(val), spec)


def write_stage2_csvs(summary: Dict[str, Any], repo_out_dir: Path) -> List[Path]:
    # CSV 1: Summary & 6-scenario funding stress across all series
    rows_1: List[Dict[str, Any]] = []
    for sid, b in summary["series_bundles"].items():
        dec = b["spot_vs_funding_decomposition"]
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        vd = b["official_4criteria_verdict"]
        for sc_key, _ in SCENARIO_SPECS:
            st = b["scenarios"][sc_key]
            rows_1.append({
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
                "sharpe_pt": st["sharpe_per_trade"],
                "se_hac": st["se_hac"],
                "t_stat_hac": st["t_stat_hac"],
                "p_1side_hac": st["p_1side_hac"],
                "clb_975_t": st["clb_975_t"],
                "clb_bonf2": st["clb_bonf2"],
                "clb_bonf4": st["clb_bonf4"],
                "sum_r": st["sum_r"],
                "skewness": st["skewness"],
                "mean_swap_days": dec["mean_realized_swap_days"],
                "mean_funding_usd_150bp": dec["mean_realized_funding_usd_150bp"],
                "mode1_dd_pct": m1["max_dd_pct"],
                "mode2a_20x_net_jpy": m20["net_profit_jpy"],
                "mode2a_20x_dd_pct": m20["max_dd_pct"],
                "mode2a_20x_min_mmr": m20["min_mmr_pct"],
                "mode2a_25x_min_mmr": m25["min_mmr_pct"],
                "official_verdict": vd["official_verdict"],
            })
    p1 = repo_out_dir / "stage2_xauusd001_summary_and_funding_stress_gsr_2027w09.csv"
    b1 = pd.DataFrame(rows_1).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b1
    p1.write_bytes(b1)

    # CSV 2: 9-cell (+ SP500) & Yearly & Regime (Rate-Hike vs Neg-Real-Yield)
    rows_2: List[Dict[str, Any]] = []
    for sid in ("TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR", "TRACK_A_EXIT_B_LSR", "TRACK_B_EXIT_B_LSR",
                "UNCONDITIONAL_BASELINE_10D_LONG", "UNCONDITIONAL_BASELINE_5D_LONG"):
        b = summary["series_bundles"][sid]
        for yr in IS_YEARS:
            st = b["by_year"][str(yr)]
            rows_2.append({
                "series_id": sid, "section": "YEARLY", "key": str(yr),
                "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"],
                "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"],
            })
        for rk, rkey in (
            ("WF_EARLY_2015_2018", "wf_early_2015_2018_rate_hike"),
            ("WF_LATE_2019_2021", "wf_late_2019_2021_neg_real_yield"),
            ("PRE_COVID_2015_2019", "pre_covid_2015_2019"),
            ("COVID_2020_2021", "covid_2020_2021"),
            ("BEST_YEAR_EXCL", "best_year_excluded"),
        ):
            st = b[rkey]
            rows_2.append({
                "series_id": sid, "section": "REGIME", "key": rk,
                "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"],
                "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"],
            })
        if b["grid_9cell_and_marginals"] is not None:
            for cid, st in b["grid_9cell_and_marginals"]["cells"].items():
                rows_2.append({
                    "series_id": sid, "section": "GRID_9CELL", "key": cid,
                    "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"],
                    "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"],
                })
    p2 = repo_out_dir / "stage2_xauusd001_9cell_yearly_regime_gsr_2027w09.csv"
    b2 = pd.DataFrame(rows_2).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b2
    p2.write_bytes(b2)

    # CSV 3: Portfolio capital modes, streaks, DD, execution hygiene, bootstrap
    rows_3: List[Dict[str, Any]] = []
    for sid, b in summary["series_bundles"].items():
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        ex = b["execution_and_gap_audit"]
        bt = b["stationary_bootstrap"] or {}
        rows_3.append({
            "series_id": sid,
            "n": b["n"],
            "mode1_final_jpy": m1["final_capital_jpy"],
            "mode1_net_jpy": m1["net_profit_jpy"],
            "mode1_max_dd_pct": m1["max_dd_pct"],
            "mode1_ruin": m1["ruin_flag"],
            "mode2a_20x_final_jpy": m20["final_capital_jpy"],
            "mode2a_20x_net_jpy": m20["net_profit_jpy"],
            "mode2a_20x_max_dd_pct": m20["max_dd_pct"],
            "mode2a_20x_min_mmr_pct": m20["min_mmr_pct"],
            "mode2a_20x_max_losing_streak": m20["max_losing_streak"],
            "mode2a_20x_ruin": m20["ruin_flag"],
            "mode2a_25x_net_jpy": m25["net_profit_jpy"],
            "mode2a_25x_max_dd_pct": m25["max_dd_pct"],
            "mode2a_25x_min_mmr_pct": m25["min_mmr_pct"],
            "gap_through_sl_count": ex["gap_through_sl_count"],
            "weekend_gap_exit_count": ex["weekend_gap_exit_count"],
            "holiday_fc_fallback_count": ex["holiday_fc_fallback_count"],
            "max_single_loss_r": ex["max_single_loss_r_s01_base"],
            "boot_er_ci_low_975": bt.get("boot_er_ci_low_975"),
            "boot_mdd_p50_pct": bt.get("mdd_p50_pct"),
            "boot_mdd_p95_pct": bt.get("mdd_p95_pct"),
            "boot_mdd_p99_pct": bt.get("mdd_p99_pct"),
            "boot_prob_ruin_pct": bt.get("prob_ruin_pct"),
        })
    p3 = repo_out_dir / "stage2_xauusd001_portfolio_streaks_dd_gsr_2027w09.csv"
    b3 = pd.DataFrame(rows_3).to_csv(index=False, lineterminator="\n").encode("utf-8")
    assert b"\r" not in b3
    p3.write_bytes(b3)

    return [p1, p2, p3]


def render_stage2_xauusd_report(summary: Dict[str, Any]) -> str:
    bs = summary["series_bundles"]
    ta = bs["TRACK_A_EXIT_A_LSR"]
    tb = bs["TRACK_B_EXIT_A_LSR"]
    ta_b = bs["TRACK_A_EXIT_B_LSR"]
    tb_b = bs["TRACK_B_EXIT_B_LSR"]
    b10 = bs["UNCONDITIONAL_BASELINE_10D_LONG"]
    b5 = bs["UNCONDITIONAL_BASELINE_5D_LONG"]
    comb = bs["COMBINED_TRACK_A_PLUS_B_PORTFOLIO"]
    rev_a = bs["REVERSE_TRACK_A_EXIT_A"]
    rev_b = bs["REVERSE_TRACK_B_EXIT_A"]
    rg = summary["resource_guard"]
    sc = summary["scan_telemetry"]
    ov = summary["official_m2_overall_verdict"]

    lines: List[str] = []
    lines.append("# GSR-2027W09 Phase 3 Step 3-A 第2工程（IS 2015–2021 2.99億フルティック厳密 Bid/Ask ＆ 因果ロングファンディング監査）報告書 — `GSR-XAUUSD-001`")
    lines.append("")
    lines.append("## 0. エグゼクティブ・メタデータ ＆ OOS 完全物理遮断宣言")
    lines.append("")
    lines.append("| 項目 | 実測値 |")
    lines.append("|---|---|")
    lines.append(f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |")
    lines.append(f"| 戦略トラック | `{STRATEGY_TRACK}`（非FX資産クラス初戦・金スポット `XAUUSD`） |")
    lines.append(f"| 生成時刻 (JST) / 実行環境 | `{summary['generated_at_jst']}` / `{summary['machine']}` (`Python {summary['python_version']}`, `gsr_audit_core v{summary['gsr_audit_core_version']}`) |")
    lines.append(f"| OOS 完全物理遮断 | `oos_locked=True` / `oos_outcomes_locked=True` / `oos_rows_inspected=0`（XAUUSD・USDJPY・マクロ全て `<= 2021-12-31` 限定、外部通信ゼロ） |")
    lines.append(f"| 走査ティック実測 | `XAUUSD`: **`{sc['xauusd_ticks_scanned']:,}`** ティック / `USDJPY` 円換算: **`{sc['usdjpy_ticks_scanned']:,}`** ティック / 評価トレード総数 `{sc['total_trade_simulations']:,}` |")
    lines.append(f"| ResourceGuard 実測 | Peak RSS **`{rg['peak_process_tree_rss_gib']:.4f} GiB`**（上限 `24.0 GiB`）、Min Avail RAM **`{rg['min_system_avail_ram_gib']:.4f} GiB`**（下限 `10.0 GiB`）、所要 **`{rg['total_elapsed_sec']}s`**、`breached={rg['breached']}` |")
    lines.append(f"| **公式 M=2 仮判定（`GSR-XAUUSD-001`）** | **`{ov['overall_verdict']}`**（合格トラック数: **`{ov['passed_tracks_count']} / 2`**） |")
    lines.append("")

    # 1. Official M=2 4-Criteria Gate Table
    lines.append("## 1. 公式主契約 M=2（`EXIT_A_TIMESTOP`, 1ポジライブスロット解放）事前登録 4 条件厳格合否表")
    lines.append("")
    lines.append("| 事前登録条件（`s01_base_fund_150bp` 主ゲート・Fail-Closed） | Track A: 10d 実質金利低下×金トレンド LONG (`n=" + str(ta["n"]) + "`) | Track B: 5d 安全資産フロー LONG (`n=" + str(tb["n"]) + "`) |")
    lines.append("|---|---|---|")
    va, vb = ta["official_4criteria_verdict"], tb["official_4criteria_verdict"]
    sa, sb = ta["scenarios"]["s01_base_fund_150bp"], tb["scenarios"]["s01_base_fund_150bp"]
    sta, stb = ta["scenarios"]["s02_stress_fund_250bp"], tb["scenarios"]["s02_stress_fund_250bp"]
    lines.append(f"| **条件①** `s01_base_fund_150bp`: `E[R]>0` & `CLB97.5%>0` & `Bonf(2)>0` | **{'PASS' if va['criterion_1_s01_base_150bp_stat'] else 'FAIL'}** (`E[R]={_fmt_f(sa['mean_r'])}`, `CLB={_fmt_f(sa['clb_975_t'])}`, `Bonf2={_fmt_f(sa['clb_bonf2'])}`) | **{'PASS' if vb['criterion_1_s01_base_150bp_stat'] else 'FAIL'}** (`E[R]={_fmt_f(sb['mean_r'])}`, `CLB={_fmt_f(sb['clb_975_t'])}`, `Bonf2={_fmt_f(sb['clb_bonf2'])}`) |")
    lines.append(f"| **条件②** `s02_stress_fund_250bp` (`$0.20` RT & `+250bp/yr`): `E[R]>0` | **{'PASS' if va['criterion_2_s02_stress_250bp_er_gt_0'] else 'FAIL'}** (`E[R]={_fmt_f(sta['mean_r'])}`) | **{'PASS' if vb['criterion_2_s02_stress_250bp_er_gt_0'] else 'FAIL'}** (`E[R]={_fmt_f(stb['mean_r'])}`) |")
    lines.append(f"| **条件③** 頑健性（WF前半/後半>0 & 最良年除外>0 & 黒字年>=4） | **{'PASS' if va['criterion_3_robustness'] else 'FAIL'}** (前半 `{_fmt_f(ta['wf_early_2015_2018_rate_hike']['mean_r'])}`, 後半 `{_fmt_f(ta['wf_late_2019_2021_neg_real_yield']['mean_r'])}`, 最良年 `{ta['best_year_key']}` 除 `{_fmt_f(ta['best_year_excluded']['mean_r'])}`, 黒字 `{ta['profitable_active_years']}/{ta['total_active_years']}` 年) | **{'PASS' if vb['criterion_3_robustness'] else 'FAIL'}** (前半 `{_fmt_f(tb['wf_early_2015_2018_rate_hike']['mean_r'])}`, 後半 `{_fmt_f(tb['wf_late_2019_2021_neg_real_yield']['mean_r'])}`, 最良年 `{tb['best_year_key']}` 除 `{_fmt_f(tb['best_year_excluded']['mean_r'])}`, 黒字 `{tb['profitable_active_years']}/{tb['total_active_years']}` 年) |")
    lines.append(f"| **条件④** 5万円国内20倍CFD安全（Mode 1 DD<=25% & Mode 2-A 20x 1oz 黒字・DD<=25%・MMR>=100%） | **{'PASS' if va['criterion_4_capital_50k_20x_cfd'] else 'FAIL'}** (M1 DD `{ta['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%`, M2A20x `{ta['capital_mode2a_1oz_20x_primary']['net_profit_jpy']:+,.0f}`円 / DD `{ta['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` / minMMR `{_fmt_f(ta['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%`) | **{'PASS' if vb['criterion_4_capital_50k_20x_cfd'] else 'FAIL'}** (M1 DD `{tb['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%`, M2A20x `{tb['capital_mode2a_1oz_20x_primary']['net_profit_jpy']:+,.0f}`円 / DD `{tb['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` / minMMR `{_fmt_f(tb['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%`) |")
    lines.append(f"| **公式仮判定（4/4 必須）** | **`{va['official_verdict']}`** (`{va['criteria_passed_count']}/4`) | **`{vb['official_verdict']}`** (`{vb['criteria_passed_count']}/4`) |")
    lines.append("")

    # 2. 6-Scenario Comparison Across All Series
    lines.append("## 2. 全系統 6 コストシナリオ ＆ Bonf(2) / Bonf(4) 比較表（`E[R]` / `CLB97.5%`）")
    lines.append("")
    lines.append("| 系統（役割） | `n` | `s00_gross_mid` | `s00_raw_tick` | `s01_nofund` (純スポット) | **`s01_base_150bp` (公式主)** | `CLB97.5%` / `Bonf2` / `Bonf4` | `s02_stress_250bp` | `s03_0bp_ref` |")
    lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|")
    order_sids = [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR [公式M=2]"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR [公式M=2]"),
        ("TRACK_A_EXIT_B_LSR", "Track A EXIT_B LSR [二次Bonf4]"),
        ("TRACK_B_EXIT_B_LSR", "Track B EXIT_B LSR [二次Bonf4]"),
        ("UNCONDITIONAL_BASELINE_10D_LONG", "無条件 10d LONG [基準]"),
        ("UNCONDITIONAL_BASELINE_5D_LONG", "無条件 5d LONG [基準]"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 Track A+B 1pos [参考]"),
        ("STRICT_FIXED_NONOVERLAP_TRACK_A", "固定非重複 Track A [参考]"),
        ("STRICT_FIXED_NONOVERLAP_TRACK_B", "固定非重複 Track B [参考]"),
        ("UNRESTRICTED_CORE_TRACK_A", "無制限 CORE Track A [診断]"),
        ("UNRESTRICTED_CORE_TRACK_B", "無制限 CORE Track B [診断]"),
        ("REVERSE_TRACK_A_EXIT_A", "逆方向 SHORT Track A [反証]"),
        ("REVERSE_TRACK_B_EXIT_A", "逆方向 SHORT Track B [反証]"),
    ]
    for sid, label in order_sids:
        b = bs[sid]
        sc_m = b["scenarios"]
        sb0 = sc_m["s01_base_fund_150bp"]
        lines.append(
            f"| {label} | {b['n']} | `{_fmt_f(sc_m['s00_gross_mid_nofund']['mean_r'])}` | `{_fmt_f(sc_m['s00_raw_tick_nofund']['mean_r'])}` | `{_fmt_f(sc_m['s01_nofund_official']['mean_r'])}` | **`{_fmt_f(sb0['mean_r'])}`** | `{_fmt_f(sb0['clb_975_t'])}` / `{_fmt_f(sb0['clb_bonf2'])}` / `{_fmt_f(sb0['clb_bonf4'])}` | `{_fmt_f(sc_m['s02_stress_fund_250bp']['mean_r'])}` | `{_fmt_f(sc_m['s03_zero_markup_fund_ref']['mean_r'])}` |"
        )
    lines.append("")

    # 3. Spot Drift vs Realized Funding Decomposition
    lines.append("## 3. 純スポットドリフト vs 実現ロング・ファンディングコスト分解（`s01_base_150bp`）")
    lines.append("")
    lines.append("| 系統 | `n` | 純スポット `E[R]` (`s01_nofund`) | 実現ファンディング `E[R]` (`+150bp`) | 合計 `E[R]` (`s01_base`) | 平均スワップ日 | 平均実現コスト (`+150bp` USD/oz) | 平均保有日数 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for sid, label in [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR"),
        ("UNCONDITIONAL_BASELINE_10D_LONG", "無条件 10d LONG"),
        ("UNCONDITIONAL_BASELINE_5D_LONG", "無条件 5d LONG"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 A+B 1pos"),
        ("REVERSE_TRACK_A_EXIT_A", "逆方向 SHORT Track A"),
        ("REVERSE_TRACK_B_EXIT_A", "逆方向 SHORT Track B"),
    ]:
        d = bs[sid]["spot_vs_funding_decomposition"]
        lines.append(
            f"| {label} | {d['n']} | `{_fmt_f(d['spot_drift_er_s01_nofund'])}` | `{_fmt_f(d['net_realized_funding_er_150bp'])}` | **`{_fmt_f(d['total_er_s01_base_150bp'])}`** | `{d['mean_realized_swap_days']:.2f}` | `{d['mean_realized_funding_usd_150bp']:+.3f}` | `{d['mean_realized_holding_days']:.2f}` |"
        )
    lines.append("")

    # 4. Excess Alpha vs Unconditional Gold Long Benchmark
    lines.append("## 4. 無条件金ロング基準（Unconditional Baseline LONG）に対する超過アルファ監査（Welch 検定）")
    lines.append("")
    lines.append("| 比較ペア（`s01_base_fund_150bp`） | 戦略 `E[R]` (`Sharpe/t`) | 無条件基準 `E[R]` (`Sharpe/t`) | **超過アルファ `ΔE[R]`** | Welch `t` / 片側 `p` | Mode 1 DD (戦略 vs 基準) | Mode 2-A 20x DD (戦略 vs 基準) |")
    lines.append("|---|---|---|---|---|---|---|")
    for strat_b, bench_b, lbl in [
        (ta, b10, "Track A (10d) vs 無条件 10d"),
        (tb, b5, "Track B (5d) vs 無条件 5d"),
        (ta_b, b10, "Track A EXIT_B vs 無条件 10d"),
        (tb_b, b5, "Track B EXIT_B vs 無条件 5d"),
    ]:
        ea = strat_b["excess_alpha_vs_benchmark"]["s01_base_fund_150bp"]
        lines.append(
            f"| {lbl} | `{_fmt_f(ea['strategy_mean_r'])}` (`{_fmt_f(ea['strategy_sharpe_pt'], '.3f')}`) | `{_fmt_f(ea['benchmark_mean_r'])}` (`{_fmt_f(ea['benchmark_sharpe_pt'], '.3f')}`) | **`{_fmt_f(ea['excess_mean_r'])}`** | `t={_fmt_f(ea['welch_t_stat'], '+.3f')}` / `p={_fmt_f(ea['welch_p_1side_gt'], '.4f')}` | `{strat_b['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` vs `{bench_b['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` | `{strat_b['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` vs `{bench_b['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%` |"
        )
    lines.append("")

    # 5. Yearly, Regime Split, Trigger Source, Reverse Refutation, Gap Hygiene
    lines.append("## 5. 年次（2015–2021）・レジーム（利上げ期 vs マイナス実質金利期）・Track B 内訳・逆方向反証・ギャップ監査")
    lines.append("")
    lines.append("| 年 / レジーム | Track A `n` / `E[R]` | Track B `n` / `E[R]` | 無条件 10d `n` / `E[R]` | 無条件 5d `n` / `E[R]` | 合成 A+B `n` / `E[R]` |")
    lines.append("|---|---|---|---|---|---|")
    for yr in IS_YEARS:
        ys = str(yr)
        lines.append(
            f"| {ys} | `{ta['by_year'][ys]['n']}` / `{_fmt_f(ta['by_year'][ys]['mean_r'])}` | `{tb['by_year'][ys]['n']}` / `{_fmt_f(tb['by_year'][ys]['mean_r'])}` | `{b10['by_year'][ys]['n']}` / `{_fmt_f(b10['by_year'][ys]['mean_r'])}` | `{b5['by_year'][ys]['n']}` / `{_fmt_f(b5['by_year'][ys]['mean_r'])}` | `{comb['by_year'][ys]['n']}` / `{_fmt_f(comb['by_year'][ys]['mean_r'])}` |"
        )
    for lbl, rkey in (
        ("**WF 前半 (2015–2018 利上げ/正実質金利期)**", "wf_early_2015_2018_rate_hike"),
        ("**WF 後半 (2019–2021 マイナス実質金利/COVID期)**", "wf_late_2019_2021_neg_real_yield"),
        ("最良年除外 (`Best-Year-Excluded`)", "best_year_excluded"),
    ):
        lines.append(
            f"| {lbl} | `{ta[rkey]['n']}` / **`{_fmt_f(ta[rkey]['mean_r'])}`** | `{tb[rkey]['n']}` / **`{_fmt_f(tb[rkey]['mean_r'])}`** | `{b10[rkey]['n']}` / `{_fmt_f(b10[rkey]['mean_r'])}` | `{b5[rkey]['n']}` / `{_fmt_f(b5[rkey]['mean_r'])}` | `{comb[rkey]['n']}` / `{_fmt_f(comb[rkey]['mean_r'])}` |"
        )
    lines.append("")
    tbt = tb["by_trigger_source"]
    lines.append(
        f"- **Track B トリガー内訳（`s01_base_150bp`）**: "
        f"`VIX_ONLY` (`n={tbt['VIX_ONLY']['n']}`, `E[R]={_fmt_f(tbt['VIX_ONLY']['mean_r'])}`), "
        f"`SP500_ONLY` (`n={tbt['SP500_ONLY']['n']}`, `E[R]={_fmt_f(tbt['SP500_ONLY']['mean_r'])}`), "
        f"`BOTH` (`n={tbt['BOTH']['n']}`, `E[R]={_fmt_f(tbt['BOTH']['mean_r'])}`)"
    )
    lines.append(
        f"- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**: "
        f"Reverse Track A (`n={rev_a['n']}`, `s01_nofund={_fmt_f(rev_a['scenarios']['s01_nofund_official']['mean_r'])}`, `s01_base={_fmt_f(rev_a['scenarios']['s01_base_fund_150bp']['mean_r'])}`) / "
        f"Reverse Track B (`n={rev_b['n']}`, `s01_nofund={_fmt_f(rev_b['scenarios']['s01_nofund_official']['mean_r'])}`, `s01_base={_fmt_f(rev_b['scenarios']['s01_base_fund_150bp']['mean_r'])}`)"
    )
    ea_g, eb_g = ta["execution_and_gap_audit"], tb["execution_and_gap_audit"]
    lines.append(
        f"- **歪度・実行衛生・週末ギャップ貫通 SL 監査**: "
        f"Track A (`skew={_fmt_f(sa['skewness'], '+.3f')}`, `gap_SL={ea_g['gap_through_sl_count']}`, `wknd_gap={ea_g['weekend_gap_exit_count']}`, `max_loss={ea_g['max_single_loss_r_s01_base']:+.3f}R`, `exit={ea_g['exit_reason_counts']}`) / "
        f"Track B (`skew={_fmt_f(sb['skewness'], '+.3f')}`, `gap_SL={eb_g['gap_through_sl_count']}`, `wknd_gap={eb_g['weekend_gap_exit_count']}`, `max_loss={eb_g['max_single_loss_r_s01_base']:+.3f}R`, `exit={eb_g['exit_reason_counts']}`)"
    )
    lines.append("")

    # 6. 9-Cell Grid & Pseudo-Plateau
    lines.append("## 6. 事前登録 9 セル（＋Track B `SP500_ONLY_OUTSIDE_VIX_GRID`）＆ `PSEUDO_PLATEAU_WARNING`")
    lines.append("")
    ga, gb = ta["grid_9cell_and_marginals"], tb["grid_9cell_and_marginals"]
    lines.append(f"- **Track A 9セル保存則**: `sum_n={ga['conservation_total_n']} == {ta['n']}` / 正 CLB97.5% セル `{ga['positive_clb_9cells_count']}/9` / `PSEUDO_PLATEAU_WARNING={ga['pseudo_plateau_warning']}`")
    lines.append(f"- **Track B 9セル+SP500 保存則**: `sum_n={gb['conservation_total_n']} == {tb['n']}` / 正 CLB97.5% セル `{gb['positive_clb_9cells_count']}/9` / `PSEUDO_PLATEAU_WARNING={gb['pseudo_plateau_warning']}`")
    lines.append("")
    lines.append("| Track A 9セル | `n` | `E[R]` | `CLB97.5%` | Track B グリッド | `n` | `E[R]` | `CLB97.5%` |")
    lines.append("|---|---:|---:|---:|---|---:|---:|---:|")
    ak_list = list(TRACK_A_9CELL_LABELS)
    bk_list = list(TRACK_B_ALL_GRID_LABELS)
    for i in range(max(len(ak_list), len(bk_list))):
        ak = ak_list[i] if i < len(ak_list) else "—"
        bk = bk_list[i] if i < len(bk_list) else "—"
        ca = ga["cells"][ak] if ak != "—" else None
        cb = gb["cells"][bk] if bk != "—" else None
        lines.append(
            f"| `{ak}` | {ca['n'] if ca else '—'} | `{_fmt_f(ca['mean_r']) if ca else '—'}` | `{_fmt_f(ca['clb_975_t']) if ca else '—'}` | "
            f"`{bk}` | {cb['n'] if cb else '—'} | `{_fmt_f(cb['mean_r']) if cb else '—'}` | `{_fmt_f(cb['clb_975_t']) if cb else '—'}` |"
        )
    lines.append("")

    # 7. 50,000 JPY Capital Modes (Mode 1 vs Mode 2-A 20x Primary & 25x Ref) & Bootstrap
    lines.append("## 7. 50,000 円国内 20 倍 CFD（1 oz 固定・25 倍参考併記）vs Mode 1（1R = 500 円）DD 乖離 ＆ Block Bootstrap")
    lines.append("")
    lines.append("| 系統（`s01_base_fund_150bp`） | Mode 1 純利益 / Max DD | **Mode 2-A 20x (1oz 主)** 純利益 / Max DD / minMMR / 最大連敗 | Mode 2-A 25x 参考 DD / minMMR | Block Boot (`b=5, 10k`) `ER CI下限` / `MDD p50/p95/p99` / `破産率` |")
    lines.append("|---|---|---|---|---|")
    for sid, lbl in [
        ("TRACK_A_EXIT_A_LSR", "Track A EXIT_A LSR"),
        ("TRACK_B_EXIT_A_LSR", "Track B EXIT_A LSR"),
        ("TRACK_A_EXIT_B_LSR", "Track A EXIT_B LSR"),
        ("TRACK_B_EXIT_B_LSR", "Track B EXIT_B LSR"),
        ("UNCONDITIONAL_BASELINE_10D_LONG", "無条件 10d LONG"),
        ("UNCONDITIONAL_BASELINE_5D_LONG", "無条件 5d LONG"),
        ("COMBINED_TRACK_A_PLUS_B_PORTFOLIO", "合成 Track A+B 1pos"),
    ]:
        b = bs[sid]
        m1 = b["capital_mode1_1r_500jpy"]
        m20 = b["capital_mode2a_1oz_20x_primary"]
        m25 = b["capital_mode2a_1oz_25x_ref"]
        bt = b["stationary_bootstrap"]
        lines.append(
            f"| {lbl} | `{m1['net_profit_jpy']:+,.0f}`円 / `{m1['max_dd_pct']:.2f}%` | **`{m20['net_profit_jpy']:+,.0f}`円** / **`{m20['max_dd_pct']:.2f}%`** / `{_fmt_f(m20['min_mmr_pct'], '.1f')}%` / `{m20['max_losing_streak']}` | `{m25['max_dd_pct']:.2f}%` / `{_fmt_f(m25['min_mmr_pct'], '.1f')}%` | `{_fmt_f(bt['boot_er_ci_low_975'])}` / `{bt['mdd_p50_pct']}%` / `{bt['mdd_p95_pct']}%` / `{bt['mdd_p99_pct']}%` / `{bt['prob_ruin_pct']}%` |"
        )
    lines.append("")

    # 8. Math-Driven Curiosity Box v1.2
    lines.append("## 8. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）")
    lines.append("")
    ea_a = ta["excess_alpha_vs_benchmark"]["s01_base_fund_150bp"]
    ea_b = tb["excess_alpha_vs_benchmark"]["s01_base_fund_150bp"]
    dd_ratio_a = (ta["capital_mode2a_1oz_20x_primary"]["max_dd_pct"] / max(0.01, ta["capital_mode1_1r_500jpy"]["max_dd_pct"]))
    dd_ratio_b = (tb["capital_mode2a_1oz_20x_primary"]["max_dd_pct"] / max(0.01, tb["capital_mode1_1r_500jpy"]["max_dd_pct"]))
    lines.append(
        f"- **ちゃぶ台返し①：『金スポットの利益は本当にマクロ選別（アルファ）か、それとも単なる無条件パッシブ・ドリフト（ベータ）か？』**: "
        f"無条件 10d LONG 基準（`n={b10['n']}`）の実測 `E[R]` は **`{_fmt_f(b10['scenarios']['s01_base_fund_150bp']['mean_r'])}`**（純スポット `{_fmt_f(b10['scenarios']['s01_nofund_official']['mean_r'])}`）、無条件 5d LONG 基準（`n={b5['n']}`）は **`{_fmt_f(b5['scenarios']['s01_base_fund_150bp']['mean_r'])}`** である。"
        f"これに対し Track A の超過アルファ `ΔE[R]` は **`{_fmt_f(ea_a['excess_mean_r'])}`**（Welch `t={_fmt_f(ea_a['welch_t_stat'], '+.2f')}`, 片側 `p={_fmt_f(ea_a['welch_p_1side_gt'], '.4f')}`）、Track B の超過アルファ `ΔE[R]` は **`{_fmt_f(ea_b['excess_mean_r'])}`**（Welch `t={_fmt_f(ea_b['welch_t_stat'], '+.2f')}`, 片側 `p={_fmt_f(ea_b['welch_p_1side_gt'], '.4f')}`）と定量分離された。"
    )
    lines.append(
        f"- **ちゃぶ台返し②：『50,000 円・国内 20 倍 CFD（1 oz 固定）の DD 拡大は致命傷か？』**: "
        f"Stage 1 で事前警告した「1R 実効円リスク ≒ 4%（500 円の約 4 倍）」は Stage 2 で直撃し、Mode 2-A (20x 1 oz) の Max DD は Mode 1 (1R=500円) 比で Track A **`{dd_ratio_a:.2f} 倍`**（`{ta['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` ➔ `{ta['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%`）、Track B **`{dd_ratio_b:.2f} 倍`**（`{tb['capital_mode1_1r_500jpy']['max_dd_pct']:.2f}%` ➔ `{tb['capital_mode2a_1oz_20x_primary']['max_dd_pct']:.2f}%`）へ増幅された。証拠金維持率（min MMR `{_fmt_f(ta['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%` / `{_fmt_f(tb['capital_mode2a_1oz_20x_primary']['min_mmr_pct'], '.1f')}%`）よりも、**1 oz 離散ロットの下限サイズ制約による DD 拡大**こそが 5 万円口座で金 CFD を扱う際の構造的ボトルネックである。"
    )
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# =============================================================================
# 9. Main Pipeline Orchestrator
# =============================================================================
def run_w09_stage2_pipeline(
    *,
    xauusd_parquet_dir: Path = DEFAULT_XAUUSD_PARQUET_DIR,
    fx_parquet_is_root: Path = DEFAULT_FX_PARQUET_IS_ROOT,
    w09_macro_parquet: Path = DEFAULT_W09_MACRO_PARQUET,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
) -> Dict[str, Any]:
    validate_max_workers(max_workers)
    t_total = time.perf_counter()

    local_ledger_dir.mkdir(parents=True, exist_ok=True)
    repo_out_dir.mkdir(parents=True, exist_ok=True)

    guard = ResourceGuard(
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        evidence_dir=local_ledger_dir,
        label="w09_stage2_xauusd001",
        enforce_threads=True,
    )
    guard.check(stage="pipeline_start")

    # 1. Gate 1 10-file SHA-256 Fail-Closed verification
    gate1_res = verify_gate1_inputs()

    # 2. Load Stage 1 Opportunity Ledger & assert exact Stage 1 population
    ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_xauusd_001.parquet"
    ledger_df = pq.read_table(ledger_pq).to_pandas()
    assert_strict_is_ts(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64), context="ledger:entry_ts_ms", allow_pre_is=False)
    assert_strict_is_ts(ledger_df["forced_close_ts_ms_a"].to_numpy(dtype=np.int64), context="ledger:fc_a", allow_pre_is=False)

    actual_pop = {
        "common_baseline_rows": int(len(ledger_df)),
        "core_pass_days": int(ledger_df["core_spread_pass"].sum()),
        "track_a_all": int(ledger_df["track_a_signal"].sum()),
        "track_a_core": int(ledger_df["track_a_core_pass"].sum()),
        "track_a_nonoverlap_10d": int(ledger_df["track_a_nonoverlap_10d"].sum()),
        "track_b_all": int(ledger_df["track_b_signal"].sum()),
        "track_b_core": int(ledger_df["track_b_core_pass"].sum()),
        "track_b_nonoverlap_5d": int(ledger_df["track_b_nonoverlap_5d"].sum()),
    }
    if actual_pop != EXPECTED_STAGE1_POPULATION:
        raise RuntimeError(f"Stage 1 population mismatch! actual={actual_pop} != expected={EXPECTED_STAGE1_POPULATION}")

    # 3. Load W09 IS Macro Parquet (read-only) & build CausalUsd2yLookup
    macro_long_df = pq.read_table(w09_macro_parquet).to_pandas()
    rate_lookup = CausalUsd2yLookup(macro_long_df)
    del macro_long_df
    guard.check(stage="after_gate1_and_macro")

    # 4. Build trade requests & run reverse-year full-tick Bid/Ask + USDJPY streaming
    reqs = build_xauusd_trade_requests(ledger_df)
    outcomes_df, scan_tel = stream_evaluate_xauusd_trades(
        reqs,
        xauusd_parquet_dir=xauusd_parquet_dir,
        fx_parquet_is_root=fx_parquet_is_root,
        rate_lookup=rate_lookup,
        guard=guard,
    )
    guard.check(stage="after_tick_streaming")

    # 5. Save full trade outcomes Parquet locally on SSD ONLY (NEVER Git or Drive!)
    outcomes_pq_path = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_xauusd_001.parquet"
    outcomes_df.to_parquet(outcomes_pq_path, index=False, compression="zstd")
    outcomes_pq_sha = compute_sha256(outcomes_pq_path)

    # 6. Slice series & evaluate all 13 bundles
    def _fam(name: str) -> pd.DataFrame:
        return outcomes_df[outcomes_df["request_family"] == name].copy().reset_index(drop=True)

    b10_lsr = select_live_slot_release_1pos(_fam("BENCH_10D_LONG"))
    b5_lsr = select_live_slot_release_1pos(_fam("BENCH_5D_LONG"))

    ta_a_core = _fam("TRACK_A_EXIT_A")
    tb_a_core = _fam("TRACK_B_EXIT_A")
    ta_b_core = _fam("TRACK_A_EXIT_B")
    tb_b_core = _fam("TRACK_B_EXIT_B")
    ta_rev_core = _fam("TRACK_A_REVERSE_EXIT_A")
    tb_rev_core = _fam("TRACK_B_REVERSE_EXIT_A")

    ta_a_lsr = select_live_slot_release_1pos(ta_a_core)
    tb_a_lsr = select_live_slot_release_1pos(tb_a_core)
    ta_b_lsr = select_live_slot_release_1pos(ta_b_core)
    tb_b_lsr = select_live_slot_release_1pos(tb_b_core)
    comb_lsr = select_combined_track_a_plus_b_1pos(ta_a_core, tb_a_core)
    ta_fixed = ta_a_core[ta_a_core["is_stage1_nonoverlap"] == True].copy().reset_index(drop=True)  # noqa: E712
    tb_fixed = tb_a_core[tb_a_core["is_stage1_nonoverlap"] == True].copy().reset_index(drop=True)  # noqa: E712
    ta_rev_lsr = select_live_slot_release_1pos(ta_rev_core)
    tb_rev_lsr = select_live_slot_release_1pos(tb_rev_core)

    bundles: Dict[str, Any] = {
        "UNCONDITIONAL_BASELINE_10D_LONG": evaluate_series_bundle(
            b10_lsr, series_id="UNCONDITIONAL_BASELINE_10D_LONG", track="BENCH_10D",
            boot_seed=BOOT_BASE_SEED + 10, include_grid=False, include_bootstrap=True,
        ),
        "UNCONDITIONAL_BASELINE_5D_LONG": evaluate_series_bundle(
            b5_lsr, series_id="UNCONDITIONAL_BASELINE_5D_LONG", track="BENCH_5D",
            boot_seed=BOOT_BASE_SEED + 20, include_grid=False, include_bootstrap=True,
        ),
        "TRACK_A_EXIT_A_LSR": evaluate_series_bundle(
            ta_a_lsr, series_id="TRACK_A_EXIT_A_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 1, include_grid=True, include_bootstrap=True,
            benchmark_df=b10_lsr, benchmark_label="UNCONDITIONAL_BASELINE_10D_LONG",
        ),
        "TRACK_B_EXIT_A_LSR": evaluate_series_bundle(
            tb_a_lsr, series_id="TRACK_B_EXIT_A_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 2, include_grid=True, include_bootstrap=True,
            benchmark_df=b5_lsr, benchmark_label="UNCONDITIONAL_BASELINE_5D_LONG",
        ),
        "TRACK_A_EXIT_B_LSR": evaluate_series_bundle(
            ta_b_lsr, series_id="TRACK_A_EXIT_B_LSR", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 3, include_grid=True, include_bootstrap=True,
            benchmark_df=b10_lsr, benchmark_label="UNCONDITIONAL_BASELINE_10D_LONG",
        ),
        "TRACK_B_EXIT_B_LSR": evaluate_series_bundle(
            tb_b_lsr, series_id="TRACK_B_EXIT_B_LSR", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 4, include_grid=True, include_bootstrap=True,
            benchmark_df=b5_lsr, benchmark_label="UNCONDITIONAL_BASELINE_5D_LONG",
        ),
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO": evaluate_series_bundle(
            comb_lsr, series_id="COMBINED_TRACK_A_PLUS_B_PORTFOLIO", track="COMBINED",
            boot_seed=BOOT_BASE_SEED + 5, include_grid=False, include_bootstrap=True,
        ),
        "STRICT_FIXED_NONOVERLAP_TRACK_A": evaluate_series_bundle(
            ta_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 6, include_grid=True, include_bootstrap=False,
        ),
        "STRICT_FIXED_NONOVERLAP_TRACK_B": evaluate_series_bundle(
            tb_fixed, series_id="STRICT_FIXED_NONOVERLAP_TRACK_B", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 7, include_grid=True, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_A": evaluate_series_bundle(
            ta_a_core, series_id="UNRESTRICTED_CORE_TRACK_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 8, include_grid=True, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_B": evaluate_series_bundle(
            tb_a_core, series_id="UNRESTRICTED_CORE_TRACK_B", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 9, include_grid=True, include_bootstrap=False,
        ),
        "REVERSE_TRACK_A_EXIT_A": evaluate_series_bundle(
            ta_rev_lsr, series_id="REVERSE_TRACK_A_EXIT_A", track="TRACK_A",
            boot_seed=BOOT_BASE_SEED + 11, include_grid=False, include_bootstrap=False,
        ),
        "REVERSE_TRACK_B_EXIT_A": evaluate_series_bundle(
            tb_rev_lsr, series_id="REVERSE_TRACK_B_EXIT_A", track="TRACK_B",
            boot_seed=BOOT_BASE_SEED + 12, include_grid=False, include_bootstrap=False,
        ),
    }

    ta_pass = bool(bundles["TRACK_A_EXIT_A_LSR"]["official_4criteria_verdict"]["all_criteria_passed"])
    tb_pass = bool(bundles["TRACK_B_EXIT_A_LSR"]["official_4criteria_verdict"]["all_criteria_passed"])
    passed_cnt = int(ta_pass) + int(tb_pass)
    overall_verdict = {
        "official_m2_tracks": ["TRACK_A_EXIT_A_LSR", "TRACK_B_EXIT_A_LSR"],
        "track_a_passed": ta_pass,
        "track_b_passed": tb_pass,
        "passed_tracks_count": passed_cnt,
        "overall_verdict": "IS_PASS_CANDIDATE_FOR_SPARK_AUDIT" if passed_cnt >= 1 else "IS_FAIL_0_OF_2_PROVISIONAL_FREEZE",
    }

    guard.check(stage="pipeline_end")
    rg_tel = guard.telemetry()
    rg_tel["max_workers"] = int(max_workers)
    rg_tel["total_elapsed_sec"] = round(time.perf_counter() - t_total, 3)

    summary: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "symbol": SYMBOL,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).isoformat(),
        "machine": platform.node(),
        "python_version": platform.python_version(),
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "gate1_inputs": gate1_res,
        "stage1_population_verified": actual_pop,
        "scan_telemetry": scan_tel,
        "local_ssd_trade_outcomes_never_git_or_drive": {
            "path": str(outcomes_pq_path),
            "size_bytes": int(outcomes_pq_path.stat().st_size),
            "sha256": outcomes_pq_sha,
            "rows": int(len(outcomes_df)),
            "cols": int(len(outcomes_df.columns)),
        },
        "official_m2_overall_verdict": overall_verdict,
        "series_bundles": bundles,
        "resource_guard": rg_tel,
    }

    # 7. Write 6 Repo deliverables (pure LF, strict JSON)
    summary_path = repo_out_dir / "stage2_results_summary_gsr_xauusd_001.json"
    summary_sha = write_strict_json(summary_path, summary, indent=2)

    csv_paths = write_stage2_csvs(summary, repo_out_dir)

    report_md = render_stage2_xauusd_report(summary)
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in Stage 2 report!")
    report_path = repo_out_dir / "GSR-2027W09_Stage2_XAUUSD001_Report.md"
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    spark_manifest = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "generated_at_jst": summary["generated_at_jst"],
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "oos_rows_inspected": 0,
        "official_m2_overall_verdict": overall_verdict,
        "track_a_exit_a_lsr_headline": {
            "n": bundles["TRACK_A_EXIT_A_LSR"]["n"],
            "s01_nofund_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_150bp_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["mean_r"],
            "s01_base_150bp_clb975": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_975_t"],
            "s01_base_150bp_bonf2": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_bonf2"],
            "s02_stress_250bp_er": bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s02_stress_fund_250bp"]["mean_r"],
            "excess_alpha_vs_10d_bench": bundles["TRACK_A_EXIT_A_LSR"]["excess_alpha_vs_benchmark"]["s01_base_fund_150bp"],
            "mode1_dd_pct": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode1_1r_500jpy"]["max_dd_pct"],
            "mode2a_20x_net_jpy": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["net_profit_jpy"],
            "mode2a_20x_dd_pct": bundles["TRACK_A_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["max_dd_pct"],
            "verdict": bundles["TRACK_A_EXIT_A_LSR"]["official_4criteria_verdict"],
        },
        "track_b_exit_a_lsr_headline": {
            "n": bundles["TRACK_B_EXIT_A_LSR"]["n"],
            "s01_nofund_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_nofund_official"]["mean_r"],
            "s01_base_150bp_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["mean_r"],
            "s01_base_150bp_clb975": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_975_t"],
            "s01_base_150bp_bonf2": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]["clb_bonf2"],
            "s02_stress_250bp_er": bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s02_stress_fund_250bp"]["mean_r"],
            "excess_alpha_vs_5d_bench": bundles["TRACK_B_EXIT_A_LSR"]["excess_alpha_vs_benchmark"]["s01_base_fund_150bp"],
            "mode1_dd_pct": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode1_1r_500jpy"]["max_dd_pct"],
            "mode2a_20x_net_jpy": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["net_profit_jpy"],
            "mode2a_20x_dd_pct": bundles["TRACK_B_EXIT_A_LSR"]["capital_mode2a_1oz_20x_primary"]["max_dd_pct"],
            "verdict": bundles["TRACK_B_EXIT_A_LSR"]["official_4criteria_verdict"],
        },
        "deliverables_sha256": {
            summary_path.name: {"size_bytes": int(summary_path.stat().st_size), "sha256": summary_sha},
            report_path.name: {"size_bytes": int(report_path.stat().st_size), "sha256": report_sha},
            **{cp.name: {"size_bytes": int(cp.stat().st_size), "sha256": compute_sha256(cp)} for cp in csv_paths},
        },
        "local_ssd_trade_outcomes": summary["local_ssd_trade_outcomes_never_git_or_drive"],
        "resource_guard": rg_tel,
    }
    spark_path = repo_out_dir / "spark_audit_handover_manifest_gsr_xauusd_001.json"
    write_strict_json(spark_path, spark_manifest, indent=2)

    # 8. Byte-identical sync of all 6 deliverables to Drive Stage 2 folder
    deliverables = [summary_path, spark_path, report_path, *csv_paths]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src_p in deliverables:
            r_sha = compute_sha256(src_p)
            dst_p = drive_stage2_dir / src_p.name
            dst_p.write_bytes(src_p.read_bytes())
            if compute_sha256(dst_p) != r_sha:
                raise RuntimeError(f"Drive S2 sync SHA mismatch: {dst_p}")

    ta_s = bundles["TRACK_A_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]
    tb_s = bundles["TRACK_B_EXIT_A_LSR"]["scenarios"]["s01_base_fund_150bp"]
    print(
        f"[W09 STAGE 2 COMPLETE] verdict={overall_verdict['overall_verdict']} ({passed_cnt}/2) | "
        f"Track A LSR n={ta_s['n']} E[R]={_fmt_f(ta_s['mean_r'])} CLB={_fmt_f(ta_s['clb_975_t'])} Bonf2={_fmt_f(ta_s['clb_bonf2'])} | "
        f"Track B LSR n={tb_s['n']} E[R]={_fmt_f(tb_s['mean_r'])} CLB={_fmt_f(tb_s['clb_975_t'])} Bonf2={_fmt_f(tb_s['clb_bonf2'])} | "
        f"elapsed={rg_tel['total_elapsed_sec']}s peak_rss={rg_tel['peak_process_tree_rss_gib']:.4f}GiB",
        flush=True,
    )
    for src_p in deliverables:
        print(f"  [OUT] {src_p.name} | {src_p.stat().st_size} B | {compute_sha256(src_p)}", flush=True)

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GSR-2027W09 Stage 2 IS Full-Tick & Funding Audit (GSR-XAUUSD-001).")
    parser.add_argument("--max-workers", type=int, default=DEFAULT_WORKERS)
    args = parser.parse_args()
    run_w09_stage2_pipeline(max_workers=args.max_workers)


if __name__ == "__main__":
    main()
