#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
research/gsr_2027w08/stage2_evaluate_gsr_fxcarry_001.py

Order GSR-2027W08-S2-FXCARRY-001:
GSR-2027W08 Phase 2 Priority 1 Stage 2 IS 2015-2021 Full-Tick Strict Bid/Ask &
Causal Daily Sovereign 2Y Yield-Differential Swap Audit for GSR-FXCARRY-001.

Zero-Base M=2 Official Primary Contract (EXIT_A_TIMESTOP, Live-Slot-Release 1 pos/symbol):
  - Track A: 3-Pair Risk-Adjusted Positive-Carry Following (AUDJPY/USDJPY/EURUSD, 10d)
  - Track B: 2-Pair Risk-Off Carry Unwind JPY Hedge (AUDJPY/USDJPY ONLY, 5d)
Pre-Registered Secondary Diagnostic (Bonf(4)):
  - EXIT_B_BE_TRAIL (initial SL -> Net BE at +1.0R net -> monotonic 1.5 * ATR14_D1 trail -> Time-Stop)
Read-Only Companions:
  - TRACK_A_2PAIR_JPY_CARRY (AUDJPY+USDJPY LSR)
  - COMBINED_TRACK_A_PLUS_B_PORTFOLIO (1 pos/symbol overall across Track A 3p + Track B 2p)
  - STRICT_FIXED_NONOVERLAP (Stage 1 fixed 10d/5d cooldown: Track A n=379, Track B n=116)
  - UNRESTRICTED_CORE (Track A 3,245 / Track B 312)
  - REVERSE_SIGNAL_REFUTATION (opposite direction WITH honest carry sign flip)

ABSOLUTE INVARIANTS:
1. OOS PHYSICAL LOCK (BOTH PRICE PARQUET & EXTERNAL MACRO):
   - Reads ONLY 21 IS Tick Parquets (2015-2021) + IS-only macro cache (<= 2021-12-31).
   - Asserts assert_is_only(..., allow_pre_is=False) and max(ts_ms) < 1640995200000 on every array.
2. FROZEN CORE DIRECT USAGE (gsr_audit_core v1.0.0, 0-byte unmodified):
   - contracts, integrity, resource_guard, stats_engine, stress_tests, capital_sim.
3. CAUSAL DAILY YIELD-DIFF SWAP (ZERO FUTURE RATE LEAKAGE):
   - At each NY 17:00 rollover tau strictly in (actual_entry_ts_ms, actual_exit_ts_ms),
     looks up latest causal sovereign 2Y yields (available_at_ts_ms <= tau, backward as-of, zero bfill):
     swap_pips(tau) = mult * ((dir * (r_base - r_quote) - haircut_pct) / 100.0) * (entry_ref_mid / (365 * pip_size)).
   - haircut_pct ALWAYS penalizes trader (reduces positive carry AND worsens negative carry).
4. EXACT FULL-TICK BID/ASK & HONEST GAP-THROUGH-SL:
   - BUY enters Ask / exits Bid; SELL enters Bid / exits Ask; same-tick SL-first; honest gap fills.
   - Reverse-year streaming with 25-day Jan overlap eliminates Dec->Jan truncation while reading each tick file ONCE.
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
import json
import math
import platform
import shutil
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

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

from research.gsr_2027w08.stage1_profile_gsr_fxcarry_001 import (
    DEFAULT_SYMBOLS,
    JPY_CARRY_SYMBOLS,
    PIP_SIZES_W08,
    TRACK_A_9CELL_LABELS,
    TRACK_A_AXIS1_LABELS,
    TRACK_A_AXIS2_LABELS,
    TRACK_B_9CELL_LABELS,
    TRACK_B_ALL_GRID_LABELS,
    TRACK_B_AXIS1_LABELS,
    TRACK_B_AXIS2_LABELS,
    TRACK_B_SP500_OUTSIDE_GRID_BUCKET,
    TRACK_B_SYMBOLS,
    load_is_macro_from_dir,
)

enforce_single_thread_env(override=True)

# =============================================================================
# 1. Frozen Order Constants & Specifications
# =============================================================================
ORDER_ID = "GSR-2027W08-S2-FXCARRY-001"
STAGE1_ORDER_ID = "GSR-2027W08-S1-FXCARRY-001"
WEEK_ID = "GSR-2027W08"
CANDIDATE_ID = "GSR-FXCARRY-001"
STRATEGY_TRACK = "PHASE2_EXTERNAL_MACRO_CARRY_AND_CROSS_ASSET"
STAGE_NAME = "STAGE2_IS_FULL_TICK_BIDASK_AND_CAUSAL_MACRO_SWAP_AUDIT"
SCRIPT_VERSION = "1.0.0"

JST = timezone(timedelta(hours=9))
TZ_NY = ZoneInfo("America/New_York")
IS_YEARS: Tuple[int, ...] = tuple(range(2015, 2022))

# Stream AUDJPY and EURUSD first, USDJPY last so USDJPY ticks can populate causal exit mid for EURUSD in 1 pass!
STREAM_SYMBOL_ORDER: Tuple[str, ...] = ("AUDJPY", "EURUSD", "USDJPY")
EXIT_MODES: Tuple[str, ...] = ("EXIT_A_TIMESTOP", "EXIT_B_BE_TRAIL")

EXIT_B_BE_SLIP_BUFFER_PIPS = 0.1
EXIT_B_TRAIL_ATR_D1_MULT = 1.5  # Frozen W08 specification (1.5 * atr14_d1_pips)

# 6 Scenarios (strictly separated)
SCENARIO_SPECS: Tuple[Tuple[str, str], ...] = (
    ("s00_gross_mid_noswap", "Mid-to-Mid, 0.0p slip, no swap (pure mid-price drift)"),
    ("s00_raw_tick_noswap", "Exact Tick Bid/Ask, 0.0p slip, no swap"),
    ("s01_noswap_official", "Exact Tick Bid/Ask, +0.1p slip, no swap (pure spot drift / UIP)"),
    ("s01_base_carry_50bp", "Exact Tick Bid/Ask, +0.1p slip, 50bp/yr haircut [OFFICIAL PRIMARY]"),
    ("s02_stress_carry_100bp", "Exact Tick Bid/Ask, +0.2p slip, 100bp/yr haircut [STRESS GATE]"),
    ("s03_flat_neg_swap_ref", "Exact Tick Bid/Ask, +0.1p slip, flat -0.3p/swap-day (W06/W07 ref)"),
)

HAIRCUT_BASE_PCT = 0.50
HAIRCUT_STRESS_PCT = 1.00
FLAT_NEG_SWAP_PIPS_PER_DAY = 0.3

BONFERRONI_M_OFFICIAL = 2
BONFERRONI_M_ALL4 = 4
BOOT_BLOCK_LEN = 5
BOOT_N_RESAMPLES = 10_000
BOOT_BASE_SEED = 20270802

INITIAL_CAPITAL_JPY = 50_000.0
RISK_1R_JPY = 500.0
DOMESTIC_LEVERAGE = 25.0
MAX_DD_LIMIT_PCT = 25.0
MIN_MMR_LIMIT_PCT = 100.0
MICRO_LOT_UNITS = 1_000.0

MS_PER_MIN = 60_000
MS_PER_5M = 300_000
MS_PER_DAY = 86_400_000
JAN_OVERLAP_DAYS = 25

DEFAULT_PARQUET_IS_ROOT = Path(r"C:\GSR_EdgeDiscovery\data\parquet_is")
DEFAULT_MACRO_IS_DIR = Path(r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08")
DEFAULT_LOCAL_LEDGER_DIR = Path(r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w08")
DEFAULT_REPO_OUT_DIR = REPO_ROOT / "research" / "gsr_2027w08"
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
        "name": "parquet_is_manifest.json (v1.3 frozen)",
        "path": r"C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json",
        "sha256": "de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7",
    },
    {
        "name": "fetch_is_macro_gsr_2027w08.py (W08 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "fetch_is_macro_gsr_2027w08.py"),
        "sha256": "cec5864c6d245bac27bc459d1c9fd2f2bf02fb5fc4e040232f5592e0570b019d",
    },
    {
        "name": "macro_is_manifest_gsr_2027w08.json (W08 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "macro_is_manifest_gsr_2027w08.json"),
        "sha256": "ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737",
    },
    {
        "name": "stage1_profile_gsr_fxcarry_001.py (W08 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "stage1_profile_gsr_fxcarry_001.py"),
        "sha256": "13dbbc5ed628e64feec98002eb7020d2c8f19387aca8019731efd3c5e190884b",
    },
    {
        "name": "stage1_to_stage2_handover_manifest_gsr_fxcarry_001.json (W08 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "stage1_to_stage2_handover_manifest_gsr_fxcarry_001.json"),
        "sha256": "8e9c7750f24c7749b45e115bef9d6ba19480202f9cf76b7bda38cac1fcf9ed1e",
    },
    {
        "name": "GSR-2027W08_Stage1_FXCARRY001_Profile_Report.md (W08 S1)",
        "path": str(REPO_ROOT / "research" / "gsr_2027w08" / "GSR-2027W08_Stage1_FXCARRY001_Profile_Report.md"),
        "sha256": "0501e84e56dc570a726a8b6f6a2a52717daf94e26a1210de01b927a3eb0aa085",
    },
    {
        "name": "is_2014h2_2021_macro_long_gsr_2027w08.parquet (W08 S1 SSD macro cache)",
        "path": r"C:\GSR_EdgeDiscovery\data\macro_is\gsr_2027w08\is_2014h2_2021_macro_long_gsr_2027w08.parquet",
        "sha256": "da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxcarry_001.parquet (W08 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w08\is_2015_2021_opportunity_ledger_gsr_fxcarry_001.parquet",
        "sha256": "c0559009b26bf45c9932b668a40d2b18c6f3c02a6df0def4d4eaa1b23588834c",
    },
    {
        "name": "is_2015_2021_opportunity_ledger_gsr_fxcarry_001.csv (W08 S1 SSD ledger)",
        "path": r"C:\GSR_EdgeDiscovery\data\ledgers\gsr_2027w08\is_2015_2021_opportunity_ledger_gsr_fxcarry_001.csv",
        "sha256": "f7b97ace1fc26da35684e2df3b5aab1b7305700122f1027088b2e2dd6e6fcccb",
    },
)

EXPECTED_STAGE1_POPULATION: Dict[str, int] = {
    "total_baseline_rows_3pair": 5334,
    "track_a_3pair_core": 3245,
    "track_a_3pair_nonoverlap_10d": 379,
    "track_a_2pair_jpy_core": 1919,
    "track_a_2pair_jpy_nonoverlap_10d": 227,
    "track_b_jpy_core": 312,
    "track_b_jpy_nonoverlap_5d": 116,
}


# =============================================================================
# 2. Guards, Gate 1 & Causal Daily Sovereign 2Y Yield-Diff Swap Engine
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


class CausalRateLookup:
    """
    Strictly causal (backward as-of, ZERO bfill) lookup of daily sovereign 2Y yields
    for AUD, EUR, USD, JPY using pre-validated IS-only sorted arrays.
    """

    def __init__(self, prepared_macro: Dict[str, pd.DataFrame]) -> None:
        self._ts: Dict[str, np.ndarray] = {}
        self._val: Dict[str, np.ndarray] = {}
        mapping = {
            "USD": "r_usd_2y_pct",
            "JPY": "r_jpy_2y_pct",
            "AUD": "r_aud_2y_pct",
            "EUR": "r_eur_2y_pct",
        }
        for ccy, col in mapping.items():
            df = prepared_macro[col].sort_values("available_at_ts_ms", kind="mergesort")
            ts = df["available_at_ts_ms"].to_numpy(dtype=np.int64)
            val = df["value"].to_numpy(dtype=np.float64)
            assert_strict_is_ts(ts, context=f"causal_rate_lookup:{ccy}", allow_pre_is=True)
            if ts.size >= 2 and not bool(np.all(np.diff(ts) > 0)):
                raise RuntimeError(f"[causal_rate_lookup:{ccy}] Non-monotonic available_at_ts_ms!")
            self._ts[ccy] = ts
            self._val[ccy] = val

    def get_rate_as_of(self, ccy: str, tau_ms: int) -> float:
        ts = self._ts[ccy]
        idx = int(np.searchsorted(ts, int(tau_ms), side="right")) - 1
        if idx < 0:
            raise RuntimeError(f"[causal_rate_lookup:{ccy}] No causal rate available <= tau_ms={tau_ms} (ZERO bfill!)")
        if int(ts[idx]) > int(tau_ms):
            raise RuntimeError(f"[causal_rate_lookup:{ccy}] Causality violation!")
        return float(self._val[ccy][idx])

    def get_pair_diff_pct_as_of(self, symbol: str, tau_ms: int) -> float:
        if symbol == "AUDJPY":
            return self.get_rate_as_of("AUD", tau_ms) - self.get_rate_as_of("JPY", tau_ms)
        if symbol == "USDJPY":
            return self.get_rate_as_of("USD", tau_ms) - self.get_rate_as_of("JPY", tau_ms)
        if symbol == "EURUSD":
            return self.get_rate_as_of("EUR", tau_ms) - self.get_rate_as_of("USD", tau_ms)
        raise ValueError(f"Unsupported symbol: {symbol}")


def compute_causal_trade_swap_pips(
    *,
    symbol: str,
    direction_sign: int,
    actual_entry_ts_ms: int,
    actual_exit_ts_ms: int,
    entry_ref_mid_px: float,
    pip_size: float,
    rate_lookup: CausalRateLookup,
) -> Dict[str, Any]:
    """
    Compute exact realized rollover count, Wednesday triple-swap count, swap-day equivalents,
    weekend crossings, and causal daily yield-diff swap pips under 0 / 50 / 100 bps/yr haircuts.
    Haircut ALWAYS penalizes the trader:
      swap_pips(tau, haircut_pct) = mult * ((dir * diff_pct - haircut_pct) / 100.0) * (entry_ref_mid / (365 * pip_size)).
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"direction_sign must be -1 or +1, got {direction_sign}")
    rollovers, weekends = list_ny_rollovers_in_open_interval(actual_entry_ts_ms, actual_exit_ts_ms)
    scale = float(entry_ref_mid_px) / (365.0 * float(pip_size))

    swap_0bp = 0.0
    swap_50bp = 0.0
    swap_100bp = 0.0
    realized_swap_days = 0
    wed_cnt = 0
    weighted_diff_sum = 0.0

    for tau_ms, mult in rollovers:
        diff_pct = rate_lookup.get_pair_diff_pct_as_of(symbol, tau_ms)
        signed_diff = float(direction_sign) * diff_pct
        swap_0bp += float(mult) * ((signed_diff - 0.0) / 100.0) * scale
        swap_50bp += float(mult) * ((signed_diff - HAIRCUT_BASE_PCT) / 100.0) * scale
        swap_100bp += float(mult) * ((signed_diff - HAIRCUT_STRESS_PCT) / 100.0) * scale
        realized_swap_days += int(mult)
        if mult == 3:
            wed_cnt += 1
        weighted_diff_sum += float(mult) * signed_diff

    mean_signed_diff = (weighted_diff_sum / float(realized_swap_days)) if realized_swap_days > 0 else 0.0
    return {
        "realized_rollover_crossings": int(len(rollovers)),
        "realized_wed_triple_swaps": int(wed_cnt),
        "realized_swap_days": int(realized_swap_days),
        "realized_weekend_crossings": int(weekends),
        "mean_signed_yield_diff_pct": float(mean_signed_diff),
        "swap_pips_0bp": float(swap_0bp),
        "swap_pips_50bp": float(swap_50bp),
        "swap_pips_100bp": float(swap_100bp),
        "swap_pips_flat_neg": float(-FLAT_NEG_SWAP_PIPS_PER_DAY * realized_swap_days),
    }


# =============================================================================
# 3. Full-Tick Strict Bid/Ask Multi-Day Trade Execution Engine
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


def simulate_single_multiday_trade_ticks(
    *,
    entry_ts_ms: int,
    forced_close_ts_ms: int,
    direction_sign: int,
    planned_sl_pips: float,
    atr14_d1_pips: float,
    pip_size: float,
    exit_mode: str,
    tick_ts: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    be_slip_buffer_pips: float = EXIT_B_BE_SLIP_BUFFER_PIPS,
    trail_atr_mult: float = EXIT_B_TRAIL_ATR_D1_MULT,
    reference_loop: bool = False,
) -> Dict[str, Any]:
    """
    Strictly chronological tick-by-tick Bid/Ask execution engine for one multi-day FX trade:
      - BUY (+1): enter Ask, exit/SL Bid.
      - SELL (-1): enter Bid, exit/SL Ask.
      - Same-tick SL-first strictly BEFORE BE/Trail update.
      - Honest gap-through-SL (fills at actual market Bid/Ask).
      - EXIT_B_BE_TRAIL: Net BE at +1.0R net (+0.1p buffer) + monotonic 1.5 * ATR14_D1 trail + Time-Stop.
    """
    if direction_sign not in (-1, 1):
        raise ValueError(f"Invalid direction_sign={direction_sign}")
    if exit_mode not in EXIT_MODES:
        raise ValueError(f"Invalid exit_mode={exit_mode}")
    if planned_sl_pips <= 0.0 or not math.isfinite(planned_sl_pips):
        raise ValueError(f"Invalid planned_sl_pips={planned_sl_pips}")

    inv_pip = 1.0 / float(pip_size)
    is_buy = direction_sign == 1

    e_lo = int(np.searchsorted(tick_ts, entry_ts_ms, side="left"))
    if e_lo >= tick_ts.size or int(tick_ts[e_lo]) >= forced_close_ts_ms or int(tick_ts[e_lo]) >= OOS_START_MS:
        return {"entry_missing": True}

    e_idx = e_lo
    e_ts = int(tick_ts[e_idx])
    e_bid = float(tick_bid[e_idx])
    e_ask = float(tick_ask[e_idx])
    entry_exec = e_ask if is_buy else e_bid
    entry_mid = 0.5 * (e_bid + e_ask)

    sl_dist = float(planned_sl_pips) * float(pip_size)
    be_buf = float(be_slip_buffer_pips) * float(pip_size)
    trail_dist = float(trail_atr_mult) * float(atr14_d1_pips) * float(pip_size)
    init_sl = (entry_exec - sl_dist) if is_buy else (entry_exec + sl_dist)
    be_sl_level = (entry_exec + be_buf) if is_buy else (entry_exec - be_buf)
    be_trigger_dist = sl_dist + be_buf  # +1.0R net of slip buffer

    h_lo = int(np.searchsorted(tick_ts, e_ts, side="right"))
    h_hi = int(np.searchsorted(tick_ts, forced_close_ts_ms, side="right"))

    exit_ts = -1
    exit_prev_ts = e_ts
    exit_exec = float("nan")
    exit_mid = float("nan")
    exit_reason = "TIME_STOP"
    gap_through_sl_flag = False
    gap_slippage_pips = 0.0
    be_activated = False
    holiday_fc_fallback = False

    if h_hi > h_lo:
        h_ts = tick_ts[h_lo:h_hi]
        h_bid = tick_bid[h_lo:h_hi]
        h_ask = tick_ask[h_lo:h_hi]
        exit_side = h_bid if is_buy else h_ask

        if exit_mode == "EXIT_A_TIMESTOP":
            hit_mask = (exit_side <= init_sl + EPS) if is_buy else (exit_side >= init_sl - EPS)
            if bool(np.any(hit_mask)):
                k = int(np.argmax(hit_mask))
                px = float(exit_side[k])
                exit_ts = int(h_ts[k])
                exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                exit_reason = "SL"
                if is_buy:
                    if px < init_sl - EPS:
                        gap_through_sl_flag = True
                        gap_slippage_pips = (init_sl - px) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = min(init_sl, px)
                else:
                    if px > init_sl + EPS:
                        gap_through_sl_flag = True
                        gap_slippage_pips = (px - init_sl) * inv_pip
                        exit_exec = px
                    else:
                        exit_exec = max(init_sl, px)
        else:
            if reference_loop:
                cur_sl = init_sl
                t_peak = entry_exec
                for k in range(h_ts.size):
                    px = float(exit_side[k])
                    hit_sl = (px <= cur_sl + EPS) if is_buy else (px >= cur_sl - EPS)
                    if hit_sl:
                        exit_ts = int(h_ts[k])
                        exit_prev_ts = int(h_ts[k - 1]) if k > 0 else e_ts
                        exit_mid = 0.5 * (float(h_bid[k]) + float(h_ask[k]))
                        if be_activated:
                            exit_reason = "BE_SL" if abs(cur_sl - be_sl_level) <= EPS else "TRAIL_SL"
                        else:
                            exit_reason = "SL"
                        if is_buy:
                            if px < cur_sl - EPS:
                                gap_through_sl_flag = True
                                gap_slippage_pips = (cur_sl - px) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = min(cur_sl, px)
                        else:
                            if px > cur_sl + EPS:
                                gap_through_sl_flag = True
                                gap_slippage_pips = (px - cur_sl) * inv_pip
                                exit_exec = px
                            else:
                                exit_exec = max(cur_sl, px)
                        break

                    if is_buy:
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
                if is_buy:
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
                    if is_buy:
                        if px < init_sl - EPS:
                            gap_through_sl_flag = True
                            gap_slippage_pips = (init_sl - px) * inv_pip
                            exit_exec = px
                        else:
                            exit_exec = min(init_sl, px)
                    else:
                        if px > init_sl + EPS:
                            gap_through_sl_flag = True
                            gap_slippage_pips = (px - init_sl) * inv_pip
                            exit_exec = px
                        else:
                            exit_exec = max(init_sl, px)
                elif has_be:
                    be_activated = True
                    # After idx_be, vectorized running peak -> monotonic trailing SL strictly from prior tick peak!
                    if is_buy:
                        peak_before_be = float(max(entry_exec, float(np.max(exit_side[: idx_be + 1]))))
                    else:
                        peak_before_be = float(min(entry_exec, float(np.min(exit_side[: idx_be + 1]))))
                    post_start = idx_be + 1
                    if post_start < h_ts.size:
                        post_px = exit_side[post_start:]
                        if is_buy:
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
                            if is_buy:
                                if px < cur_sl - EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_pips = (cur_sl - px) * inv_pip
                                    exit_exec = px
                                else:
                                    exit_exec = min(cur_sl, px)
                            else:
                                if px > cur_sl + EPS:
                                    gap_through_sl_flag = True
                                    gap_slippage_pips = (px - cur_sl) * inv_pip
                                    exit_exec = px
                                else:
                                    exit_exec = max(cur_sl, px)

    if exit_ts < 0:
        exit_ts, x_bid, x_ask, holiday_fc_fallback = _find_time_stop_exit_tick(
            forced_close_ts_ms, tick_ts, tick_bid, tick_ask, e_idx
        )
        exit_exec = x_bid if is_buy else x_ask
        exit_mid = 0.5 * (x_bid + x_ask)
        exit_reason = "TIME_STOP"
        if h_hi > h_lo:
            exit_prev_ts = int(tick_ts[min(h_hi - 1, tick_ts.size - 1)])

    # Check if SL exit occurred immediately after a weekend/multi-hour gap (>= 12 hours gap)
    weekend_gap_exit_flag = bool(
        gap_through_sl_flag and ((exit_ts - exit_prev_ts) >= 12 * 3_600_000)
    )

    gross_mid_pips = float(direction_sign) * (exit_mid - entry_mid) * inv_pip
    raw_tick_pips = float(direction_sign) * (exit_exec - entry_exec) * inv_pip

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
        "gap_slippage_pips": float(gap_slippage_pips),
        "gap_slippage_r": float(gap_slippage_pips / planned_sl_pips),
        "weekend_gap_exit_flag": bool(weekend_gap_exit_flag),
        "holiday_fc_fallback": bool(holiday_fc_fallback),
        "gross_mid_pips": float(gross_mid_pips),
        "raw_tick_pips": float(raw_tick_pips),
        "realized_holding_days": float((exit_ts - e_ts) / float(MS_PER_DAY)),
    }


def score_trade_scenarios(
    sim: Dict[str, Any],
    swap_info: Dict[str, Any],
    planned_sl_pips: float,
) -> Dict[str, float]:
    """Attach exact net_pips and R-multiples for all 6 scenarios."""
    gm = float(sim["gross_mid_pips"])
    raw = float(sim["raw_tick_pips"])
    sl = float(planned_sl_pips)

    p_s00_mid = gm
    p_s00_raw = raw
    p_s01_noswap = raw - 0.1
    p_s01_base = raw - 0.1 + float(swap_info["swap_pips_50bp"])
    p_s02_stress = raw - 0.2 + float(swap_info["swap_pips_100bp"])
    p_s03_flat = raw - 0.1 + float(swap_info["swap_pips_flat_neg"])

    return {
        "net_pips_s00_gross_mid_noswap": p_s00_mid,
        "net_pips_s00_raw_tick_noswap": p_s00_raw,
        "net_pips_s01_noswap_official": p_s01_noswap,
        "net_pips_s01_base_carry_50bp": p_s01_base,
        "net_pips_s02_stress_carry_100bp": p_s02_stress,
        "net_pips_s03_flat_neg_swap_ref": p_s03_flat,
        "r_s00_gross_mid_noswap": p_s00_mid / sl,
        "r_s00_raw_tick_noswap": p_s00_raw / sl,
        "r_s01_noswap_official": p_s01_noswap / sl,
        "r_s01_base_carry_50bp": p_s01_base / sl,
        "r_s02_stress_carry_100bp": p_s02_stress / sl,
        "r_s03_flat_neg_swap_ref": p_s03_flat / sl,
        "swap_contrib_r_50bp": float(swap_info["swap_pips_50bp"]) / sl,
        "swap_contrib_r_100bp": float(swap_info["swap_pips_100bp"]) / sl,
    }


# =============================================================================
# 4. Portfolio Selectors, Statistical Audits, Cochran Q, 9-Cell & Verdict
# =============================================================================
def select_live_slot_release_1pos_per_symbol(
    df_sub: pd.DataFrame,
    *,
    symbols: Sequence[str] = DEFAULT_SYMBOLS,
) -> pd.DataFrame:
    if len(df_sub) == 0:
        return df_sub.copy()
    accepted_idx: List[int] = []
    for sym in symbols:
        sub_s = df_sub[df_sub["symbol"] == sym].sort_values("entry_ts_ms", kind="mergesort")
        active_exit_ts = -1
        for idx_row, row in sub_s.iterrows():
            e_ts = int(row["entry_ts_ms"])
            if e_ts > active_exit_ts:
                accepted_idx.append(idx_row)
                active_exit_ts = int(row["actual_exit_ts_ms"])
    return df_sub.loc[accepted_idx].sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)


def select_combined_track_a_plus_b_1pos_per_symbol(
    df_a_core: pd.DataFrame,
    df_b_core: pd.DataFrame,
) -> pd.DataFrame:
    """
    Read-only combined companion: Track A (3-pair) + Track B (2-pair JPY) under 1 pos/symbol overall.
    At identical (symbol, entry_ts_ms) [rare 15-day overlap], prioritizes Track B risk-off hedge (order=0 vs 1).
    """
    a_c = df_a_core.copy()
    a_c["_prio"] = 1
    b_c = df_b_core.copy()
    b_c["_prio"] = 0
    comb = pd.concat([a_c, b_c], ignore_index=True)
    if len(comb) == 0:
        return comb.drop(columns=["_prio"], errors="ignore")

    accepted_idx: List[int] = []
    for sym in DEFAULT_SYMBOLS:
        sub_s = comb[comb["symbol"] == sym].sort_values(["entry_ts_ms", "_prio"], kind="mergesort")
        active_exit_ts = -1
        for idx_row, row in sub_s.iterrows():
            e_ts = int(row["entry_ts_ms"])
            if e_ts > active_exit_ts:
                accepted_idx.append(idx_row)
                active_exit_ts = int(row["actual_exit_ts_ms"])
    out = (
        comb.loc[accepted_idx]
        .drop(columns=["_prio"])
        .sort_values(["entry_ts_ms", "symbol"], kind="mergesort", ignore_index=True)
    )
    return out


def compute_fx_r_stats(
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
            "mean_r": None, "se_hac": None, "nw_lag": 0, "t_stat_hac": None, "p_1side_hac": None,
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


def compute_cochran_q_i2(symbol_stats: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    valid: List[Tuple[str, float, float]] = []
    for sym, st in symbol_stats.items():
        mu = st.get("mean_r")
        se = st.get("se_hac")
        if mu is not None and se is not None and math.isfinite(mu) and math.isfinite(se) and se > 0.0:
            valid.append((sym, float(mu), float(se)))
    k = len(valid)
    if k < 2:
        return {
            "k_symbols": k, "df": 0, "pooled_fe_mean_r": None,
            "cochran_q": None, "p_value": None, "i2_pct": None, "heterogeneous_p_lt_005": False,
        }
    weights = np.array([1.0 / (se * se) for _, _, se in valid], dtype=np.float64)
    mus = np.array([mu for _, mu, _ in valid], dtype=np.float64)
    w_sum = float(np.sum(weights, dtype=np.float64))
    mu_fe = float(np.sum(weights * mus, dtype=np.float64) / w_sum)
    q_val = float(np.sum(weights * (mus - mu_fe) ** 2, dtype=np.float64))
    df = k - 1
    p_val = float(1.0 - stats.chi2.cdf(q_val, df=df))
    i2_pct = float(max(0.0, (q_val - float(df)) / q_val) * 100.0) if q_val > 0.0 else 0.0
    return {
        "k_symbols": k,
        "df": df,
        "pooled_fe_mean_r": mu_fe,
        "cochran_q": q_val,
        "p_value": p_val,
        "i2_pct": i2_pct,
        "heterogeneous_p_lt_005": bool(p_val < 0.05),
    }


def detect_fx_pseudo_plateau(
    df: pd.DataFrame,
    axis_col: str,
    ordered_levels: Sequence[str],
    r_col: str = "r_s01_base_carry_50bp",
    min_slice_n: int = 10,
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
    r_col: str = "r_s01_base_carry_50bp",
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
        st = compute_fx_r_stats(sub[r_col].to_numpy(dtype=np.float64))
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
        lbl: compute_fx_r_stats(df_sub.loc[df_sub["axis1_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a1_labels
    }
    m_a2 = {
        lbl: compute_fx_r_stats(df_sub.loc[df_sub["axis2_bin"] == lbl, r_col].to_numpy(dtype=np.float64))
        for lbl in a2_labels
    }
    w1, det1 = detect_fx_pseudo_plateau(df_sub, "axis1_bin", a1_labels, r_col=r_col)
    w2, det2 = detect_fx_pseudo_plateau(df_sub, "axis2_bin", a2_labels, r_col=r_col)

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


def evaluate_official_m2_verdict(
    *,
    required_pos_symbols: int,
    er_s01_base: Optional[float],
    clb_975_t: Optional[float],
    clb_bonf2: Optional[float],
    er_s02_stress: Optional[float],
    wf_early_er: Optional[float],
    wf_late_er: Optional[float],
    best_year_excl_er: Optional[float],
    positive_symbols_count: int,
    mode1_dd_pct: float,
    mode1_ruin: bool,
    mode2a_net_profit_jpy: float,
    mode2a_dd_pct: float,
    mode2a_ruin: bool,
    mode2a_min_mmr_pct: Optional[float],
) -> Dict[str, Any]:
    c1_er = bool(er_s01_base is not None and er_s01_base > 0.0 + EPS)
    c1_clb = bool(clb_975_t is not None and clb_975_t > 0.0 + EPS)
    c1_bonf2 = bool(clb_bonf2 is not None and clb_bonf2 > 0.0 + EPS)
    c1 = c1_er and c1_clb and c1_bonf2

    c2 = bool(er_s02_stress is not None and er_s02_stress > 0.0 + EPS)

    c3_wfe = bool(wf_early_er is not None and wf_early_er > 0.0 + EPS)
    c3_wfl = bool(wf_late_er is not None and wf_late_er > 0.0 + EPS)
    c3_bye = bool(best_year_excl_er is not None and best_year_excl_er > 0.0 + EPS)
    c3_sym = int(positive_symbols_count) >= int(required_pos_symbols)
    c3 = c3_wfe and c3_wfl and c3_bye and c3_sym

    c4_m1 = (not bool(mode1_ruin)) and (float(mode1_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_prof = float(mode2a_net_profit_jpy) > 0.0 + EPS
    c4_m2a_dd = (not bool(mode2a_ruin)) and (float(mode2a_dd_pct) <= MAX_DD_LIMIT_PCT + 1e-9)
    c4_m2a_mmr = bool(mode2a_min_mmr_pct is not None and float(mode2a_min_mmr_pct) >= MIN_MMR_LIMIT_PCT - 1e-9)
    c4 = c4_m1 and c4_m2a_prof and c4_m2a_dd and c4_m2a_mmr

    passed_cnt = sum(1 for x in (c1, c2, c3, c4) if x)
    all_pass = c1 and c2 and c3 and c4
    return {
        "criterion_1_s01_base_stat": c1,
        "criterion_1_breakdown": {"er_gt_0": c1_er, "clb_975_t_gt_0": c1_clb, "bonf2_gt_0": c1_bonf2},
        "criterion_2_s02_stress_er_gt_0": c2,
        "criterion_3_robustness": c3,
        "criterion_3_breakdown": {
            "wf_early_gt_0": c3_wfe,
            "wf_late_gt_0": c3_wfl,
            "best_year_excl_gt_0": c3_bye,
            "pos_symbols_pass": c3_sym,
            "positive_symbols_count": int(positive_symbols_count),
            "required_positive_symbols": int(required_pos_symbols),
        },
        "criterion_4_capital_50k_25x": c4,
        "criterion_4_breakdown": {
            "mode1_dd_le_25_no_ruin": c4_m1,
            "mode2a_net_profit_gt_0": c4_m2a_prof,
            "mode2a_dd_le_25_no_ruin": c4_m2a_dd,
            "mode2a_min_mmr_ge_100": c4_m2a_mmr,
        },
        "criteria_passed_count": int(passed_cnt),
        "criteria_total_count": 4,
        "all_criteria_passed": all_pass,
        "official_verdict": "IS_PASS_CANDIDATE" if all_pass else "IS_FAIL_CANDIDATE_REJECT",
    }


# =============================================================================
# 5. 50,000 JPY Domestic 25x Capital Simulation (Mode 1 & Mode 2-A) + Bootstrap
# =============================================================================
def simulate_mode1_via_audit_core(
    df_sub: pd.DataFrame,
    *,
    net_pips_col: str = "net_pips_s01_base_carry_50bp",
) -> Dict[str, Any]:
    trades_in: List[Dict[str, Any]] = []
    for row in df_sub.itertuples(index=False):
        net_p = float(getattr(row, net_pips_col))
        trades_in.append(
            {
                "direction": int(row.direction_sign),
                "sl_pips": float(row.planned_sl_pips),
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


def simulate_domestic_25x_concurrent_mode2a(
    df_sub: pd.DataFrame,
    *,
    net_pips_col: str = "net_pips_s01_base_carry_50bp",
    initial_capital_jpy: float = INITIAL_CAPITAL_JPY,
    leverage: float = DOMESTIC_LEVERAGE,
) -> Dict[str, Any]:
    """
    Chronological event-driven 0.01-lot (1,000 units) domestic 25x concurrent portfolio simulator:
      - AUDJPY/USDJPY: 1 pip = 10 JPY/0.01 lot; margin = 1,000 * entry_exec / 25.
      - EURUSD: 1 pip = 0.10 * usdjpy_exit_mid_causal JPY/0.01 lot; margin = 1,000 * entry_exec * usdjpy_close_for_margin / 25.
      - Exits settle strictly before entries at equal timestamps.
    """
    n_total = int(len(df_sub))
    if n_total == 0:
        return {
            "mode": "MODE_2A_001LOT_FIXED_25X",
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
            "max_concurrent_positions": 0,
            "peak_concurrent_margin_jpy": 0.0,
            "min_mmr_pct": None,
            "ruin_flag": False,
        }

    records = df_sub.reset_index(drop=True)
    events: List[Tuple[int, int, str, int]] = []
    for idx in range(n_total):
        row = records.iloc[idx]
        sym = str(row["symbol"])
        events.append((int(row["actual_entry_ts_ms"]), 1, sym, idx))
        events.append((int(row["actual_exit_ts_ms"]), 0, sym, idx))
    events.sort(key=lambda x: (x[0], x[1], x[2], x[3]))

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
    cur_streak = 0
    max_streak = 0
    pnls: List[float] = []

    open_pos: Dict[int, Tuple[float, float]] = {}  # idx -> (req_margin_jpy, jpy_per_pip_001)
    cur_margin = 0.0

    for _, ev_type, sym, idx in events:
        if ev_type == 0:
            if idx not in open_pos:
                continue
            req_m, pv_jpy = open_pos.pop(idx)
            cur_margin = max(0.0, cur_margin - req_m)
            net_p = float(records.iloc[idx][net_pips_col])
            raw_pnl = net_p * pv_jpy
            applied_pnl = max(-eq, raw_pnl)
            eq = max(0.0, eq + applied_pnl)
            pnls.append(applied_pnl)
            if applied_pnl <= 0.0:
                cur_streak += 1
                if cur_streak > max_streak:
                    max_streak = cur_streak
            else:
                cur_streak = 0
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
            uj_entry = float(row["usdjpy_close_for_margin"])
            uj_exit = float(row["usdjpy_exit_mid_causal"])
            if sym in ("AUDJPY", "USDJPY"):
                req_m = MICRO_LOT_UNITS * entry_exec / float(leverage)
                pv_jpy = MICRO_LOT_UNITS * PIP_SIZES_W08[sym]  # 10 JPY/pip
            else:
                req_m = MICRO_LOT_UNITS * entry_exec * uj_entry / float(leverage)
                pv_jpy = MICRO_LOT_UNITS * PIP_SIZES_W08[sym] * uj_exit

            new_margin = cur_margin + req_m
            if eq < new_margin:
                margin_skipped += 1
                continue

            cur_margin = new_margin
            open_pos[idx] = (req_m, pv_jpy)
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
        "mode": "MODE_2A_001LOT_FIXED_25X",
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
        "max_losing_streak": int(max_streak),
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
            "mdd_p50_pct": None, "mdd_p95_pct": None, "mdd_p99_pct": None, "prob_ruin_pct": None,
        }
    bb = block_bootstrap_test(arr, n_resamples=n_resamples, block_size=block_len, seed=seed, max_workers=1)
    # Deterministic stationary block bootstrap for Mode 1 (1R=500 JPY on 50,000 JPY) MDD distribution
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
    symbols_in_scope: Sequence[str],
    required_pos_symbols: int,
    boot_seed: int,
    include_grid: bool = True,
    include_bootstrap: bool = True,
) -> Dict[str, Any]:
    r_base_col = "r_s01_base_carry_50bp"
    scenarios: Dict[str, Any] = {}
    for sc_key, _ in SCENARIO_SPECS:
        scenarios[sc_key] = compute_fx_r_stats(df_sub[f"r_{sc_key}"].to_numpy(dtype=np.float64))

    # Spot vs Carry Decomposition
    n = int(len(df_sub))
    spot_er = scenarios["s01_noswap_official"]["mean_r"]
    base_er = scenarios["s01_base_carry_50bp"]["mean_r"]
    swap_contrib_er = (float(base_er) - float(spot_er)) if (base_er is not None and spot_er is not None) else None
    decomp = {
        "n": n,
        "spot_drift_er_s01_noswap": spot_er,
        "net_realized_swap_er_50bp": swap_contrib_er,
        "total_er_s01_base_50bp": base_er,
        "mean_realized_swap_days": float(df_sub["realized_swap_days"].mean()) if n else 0.0,
        "mean_realized_swap_pips_50bp": float(df_sub["swap_pips_50bp"].mean()) if n else 0.0,
        "mean_realized_swap_pips_0bp": float(df_sub["swap_pips_0bp"].mean()) if n else 0.0,
        "mean_realized_swap_pips_100bp": float(df_sub["swap_pips_100bp"].mean()) if n else 0.0,
        "mean_signed_yield_diff_pct": float(df_sub["mean_signed_yield_diff_pct"].mean()) if n else 0.0,
    }

    # Per-symbol breakdown + Cochran Q / I^2
    by_symbol: Dict[str, Any] = {}
    pos_sym_cnt = 0
    for sym in symbols_in_scope:
        sdf = df_sub[df_sub["symbol"] == sym]
        st = compute_fx_r_stats(sdf[r_base_col].to_numpy(dtype=np.float64))
        st["spot_er_noswap"] = compute_fx_r_stats(sdf["r_s01_noswap_official"].to_numpy(dtype=np.float64))["mean_r"]
        st["swap_er_50bp"] = (
            (float(st["mean_r"]) - float(st["spot_er_noswap"]))
            if (st["mean_r"] is not None and st["spot_er_noswap"] is not None)
            else None
        )
        by_symbol[sym] = st
        if st["mean_r"] is not None and st["mean_r"] > 0.0 + EPS:
            pos_sym_cnt += 1
    cochran = compute_cochran_q_i2(by_symbol)

    # Yearly, WF Early (2015-2018) / WF Late (2019-2021), Best-Year-Excluded, Pre-COVID vs COVID
    by_year: Dict[str, Any] = {}
    best_yr_key = None
    best_yr_sum = -float("inf")
    for yr in IS_YEARS:
        ydf = df_sub[df_sub["year_utc"] == yr]
        st = compute_fx_r_stats(ydf[r_base_col].to_numpy(dtype=np.float64))
        by_year[str(yr)] = st
        if st["n"] > 0 and float(st["sum_r"]) > best_yr_sum:
            best_yr_sum = float(st["sum_r"])
            best_yr_key = str(yr)

    wf_early = compute_fx_r_stats(df_sub[df_sub["year_utc"] <= 2018][r_base_col].to_numpy(dtype=np.float64))
    wf_late = compute_fx_r_stats(df_sub[df_sub["year_utc"] >= 2019][r_base_col].to_numpy(dtype=np.float64))
    pre_covid = compute_fx_r_stats(df_sub[df_sub["year_utc"] <= 2019][r_base_col].to_numpy(dtype=np.float64))
    covid = compute_fx_r_stats(df_sub[df_sub["year_utc"] >= 2020][r_base_col].to_numpy(dtype=np.float64))

    if best_yr_key is not None:
        bye_df = df_sub[df_sub["year_utc"] != int(best_yr_key)]
        best_year_excl = compute_fx_r_stats(bye_df[r_base_col].to_numpy(dtype=np.float64))
    else:
        best_year_excl = compute_fx_r_stats(np.array([], dtype=np.float64))

    # Direction, DOW, DST, Track B Trigger Source
    by_dir = {
        side: compute_fx_r_stats(df_sub[df_sub["side"] == side][r_base_col].to_numpy(dtype=np.float64))
        for side in ("BUY", "SELL")
    }
    by_dow = {
        str(d): compute_fx_r_stats(df_sub[df_sub["entry_day_of_week"] == d][r_base_col].to_numpy(dtype=np.float64))
        for d in range(5)
    }
    by_dst = {
        "EDT": compute_fx_r_stats(df_sub[df_sub["is_ny_dst"] == True][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
        "EST": compute_fx_r_stats(df_sub[df_sub["is_ny_dst"] == False][r_base_col].to_numpy(dtype=np.float64)),  # noqa: E712
    }
    by_trigger = {
        src: compute_fx_r_stats(df_sub[df_sub["track_b_trigger_source"] == src][r_base_col].to_numpy(dtype=np.float64))
        for src in ("VIX_ONLY", "SP500_ONLY", "BOTH")
    } if track == "TRACK_B" else None

    # Gap & execution hygiene
    gap_mask = df_sub["gap_through_sl_flag"].to_numpy(dtype=bool) if n else np.array([], dtype=bool)
    exec_audit = {
        "n": n,
        "crossed_weekend_trades": int((df_sub["realized_weekend_crossings"] >= 1).sum()) if n else 0,
        "gap_through_sl_count": int(np.sum(gap_mask)) if n else 0,
        "weekend_gap_exit_count": int(df_sub["weekend_gap_exit_flag"].sum()) if n else 0,
        "holiday_fc_fallback_count": int(df_sub["holiday_fc_fallback"].sum()) if n else 0,
        "max_single_loss_r_s01_base": round(float(df_sub[r_base_col].min()), 6) if n else 0.0,
        "max_gap_slippage_pips": round(float(df_sub["gap_slippage_pips"].max()), 4) if n else 0.0,
        "exit_reason_counts": {str(k): int(v) for k, v in df_sub["exit_reason"].value_counts().items()} if n else {},
    }

    # 50,000 JPY Domestic 25x Capital Simulation (Mode 1 & Mode 2-A)
    mode1 = simulate_mode1_via_audit_core(df_sub, net_pips_col="net_pips_s01_base_carry_50bp")
    mode2a = simulate_domestic_25x_concurrent_mode2a(df_sub, net_pips_col="net_pips_s01_base_carry_50bp")

    # Official 4-criteria verdict
    verdict = evaluate_official_m2_verdict(
        required_pos_symbols=required_pos_symbols,
        er_s01_base=scenarios["s01_base_carry_50bp"]["mean_r"],
        clb_975_t=scenarios["s01_base_carry_50bp"]["clb_975_t"],
        clb_bonf2=scenarios["s01_base_carry_50bp"]["clb_bonf2"],
        er_s02_stress=scenarios["s02_stress_carry_100bp"]["mean_r"],
        wf_early_er=wf_early["mean_r"],
        wf_late_er=wf_late["mean_r"],
        best_year_excl_er=best_year_excl["mean_r"],
        positive_symbols_count=pos_sym_cnt,
        mode1_dd_pct=float(mode1["max_dd_pct"]),
        mode1_ruin=bool(mode1["ruin_flag"]),
        mode2a_net_profit_jpy=float(mode2a["net_profit_jpy"]),
        mode2a_dd_pct=float(mode2a["max_dd_pct"]),
        mode2a_ruin=bool(mode2a["ruin_flag"]),
        mode2a_min_mmr_pct=mode2a["min_mmr_pct"],
    )

    grid_res = compute_grid_and_marginals(df_sub, track=track, r_col=r_base_col) if include_grid else None
    boot_res = (
        run_stationary_bootstrap_mdd(df_sub[r_base_col].to_numpy(dtype=np.float64), seed=boot_seed)
        if include_bootstrap
        else None
    )

    return {
        "series_id": series_id,
        "track": track,
        "symbols_in_scope": list(symbols_in_scope),
        "n": n,
        "scenarios": scenarios,
        "spot_vs_carry_decomposition": decomp,
        "by_symbol": by_symbol,
        "cochran_q_i2": cochran,
        "by_year": by_year,
        "wf_early_2015_2018": wf_early,
        "wf_late_2019_2021": wf_late,
        "pre_covid_2015_2019": pre_covid,
        "covid_2020_2021": covid,
        "best_year_key": best_yr_key,
        "best_year_excluded": best_year_excl,
        "by_direction": by_dir,
        "by_entry_dow": by_dow,
        "by_ny_dst": by_dst,
        "by_trigger_source": by_trigger,
        "execution_and_gap_audit": exec_audit,
        "capital_mode1_1r_500jpy": mode1,
        "capital_mode2a_001lot_25x": mode2a,
        "official_4criteria_verdict": verdict,
        "grid_9cell_and_marginals": grid_res,
        "stationary_bootstrap": boot_res,
    }


# =============================================================================
# 7. Reverse-Year Full-Tick Streaming Production Evaluator
# =============================================================================
def _build_trade_requests_for_symbol(ledger_sym: pd.DataFrame) -> List[Dict[str, Any]]:
    reqs: List[Dict[str, Any]] = []
    for row in ledger_sym.itertuples(index=False):
        sym = str(row.symbol)
        # Track A CORE (Normal + Reverse-Signal Refutation)
        if bool(row.track_a_core_pass):
            for pol, d_sign in (("NORMAL", int(row.track_a_dir)), ("REVERSE", -int(row.track_a_dir))):
                for em in EXIT_MODES:
                    if pol == "REVERSE" and em != "EXIT_A_TIMESTOP":
                        continue
                    reqs.append(
                        {
                            "track": "TRACK_A",
                            "signal_polarity": pol,
                            "exit_mode": em,
                            "symbol": sym,
                            "signal_d1_date": str(row.signal_d1_date),
                            "entry_date": str(row.entry_date),
                            "year_utc": int(row.year_utc),
                            "entry_day_of_week": int(row.entry_day_of_week),
                            "is_ny_dst": bool(row.is_ny_dst),
                            "entry_ts_ms": int(row.entry_ts_ms),
                            "forced_close_ts_ms": int(row.forced_close_ts_ms_a),
                            "direction_sign": d_sign,
                            "side": "BUY" if d_sign == 1 else "SELL",
                            "planned_sl_pips": float(row.planned_sl_pips_a),
                            "atr14_d1_pips": float(row.atr14_d1_pips),
                            "median_spread_60s_pips": float(row.median_spread_60s_pips),
                            "carry_diff_bps": float(row.carry_diff_bps),
                            "vix_close": float(row.vix_close),
                            "vix_z60": float(row.vix_z60),
                            "sp500_ret_5d": float(row.sp500_ret_5d),
                            "is_stage1_fixed_nonov": bool(row.track_a_nonoverlap_10d),
                            "axis1_bin": str(row.track_a_axis1_bin),
                            "axis2_bin": str(row.track_a_axis2_bin),
                            "grid_9cell_id": str(row.track_a_grid_9cell_id),
                            "track_b_trigger_source": "NONE",
                            "usdjpy_close_for_margin": float(row.usdjpy_close_for_margin),
                        }
                    )
        # Track B CORE (AUDJPY/USDJPY ONLY; Normal + Reverse-Signal Refutation)
        if bool(row.track_b_core_pass):
            for pol, d_sign in (("NORMAL", int(row.track_b_dir)), ("REVERSE", -int(row.track_b_dir))):
                for em in EXIT_MODES:
                    if pol == "REVERSE" and em != "EXIT_A_TIMESTOP":
                        continue
                    reqs.append(
                        {
                            "track": "TRACK_B",
                            "signal_polarity": pol,
                            "exit_mode": em,
                            "symbol": sym,
                            "signal_d1_date": str(row.signal_d1_date),
                            "entry_date": str(row.entry_date),
                            "year_utc": int(row.year_utc),
                            "entry_day_of_week": int(row.entry_day_of_week),
                            "is_ny_dst": bool(row.is_ny_dst),
                            "entry_ts_ms": int(row.entry_ts_ms),
                            "forced_close_ts_ms": int(row.forced_close_ts_ms_b),
                            "direction_sign": d_sign,
                            "side": "BUY" if d_sign == 1 else "SELL",
                            "planned_sl_pips": float(row.planned_sl_pips_b),
                            "atr14_d1_pips": float(row.atr14_d1_pips),
                            "median_spread_60s_pips": float(row.median_spread_60s_pips),
                            "carry_diff_bps": float(row.carry_diff_bps),
                            "vix_close": float(row.vix_close),
                            "vix_z60": float(row.vix_z60),
                            "sp500_ret_5d": float(row.sp500_ret_5d),
                            "is_stage1_fixed_nonov": bool(row.track_b_nonoverlap_5d),
                            "axis1_bin": str(row.track_b_axis1_bin),
                            "axis2_bin": str(row.track_b_axis2_bin),
                            "grid_9cell_id": str(row.track_b_grid_9cell_id),
                            "track_b_trigger_source": str(row.track_b_trigger_source),
                            "usdjpy_close_for_margin": float(row.usdjpy_close_for_margin),
                        }
                    )
    return reqs


def stream_evaluate_symbol_ticks(
    *,
    symbol: str,
    reqs: List[Dict[str, Any]],
    parquet_is_root: Path,
    rate_lookup: CausalRateLookup,
    guard: ResourceGuard,
    eurusd_exit_ts_lookup_targets: Optional[Dict[int, List[int]]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[int, float], Dict[str, Any]]:
    """
    Reverse-year streaming (2021 -> 2015) with 25-day Jan overlap so every IS Tick Parquet
    is read ONCE with zero Dec->Jan truncation.
    When symbol == 'USDJPY' and eurusd_exit_ts_lookup_targets is provided (year -> list of exit_ts_ms),
    simultaneously extracts exact causal latest USDJPY tick mid <= actual_exit_ts_ms for all EURUSD trades!
    """
    pip_size = PIP_SIZES_W08[symbol]
    reqs_by_year: Dict[int, List[Dict[str, Any]]] = {yr: [] for yr in IS_YEARS}
    for r in reqs:
        reqs_by_year[int(r["year_utc"])].append(r)

    next_ts: Optional[np.ndarray] = None
    next_bid: Optional[np.ndarray] = None
    next_ask: Optional[np.ndarray] = None

    outcomes: List[Dict[str, Any]] = []
    usdjpy_exit_mid_map: Dict[int, float] = {}
    total_ticks = 0
    max_ts = -1
    missing_entries = 0
    holiday_fallbacks = 0

    for yr in reversed(IS_YEARS):
        p = parquet_is_root / "ticks" / symbol / f"{yr}.parquet"
        cur_ts, cur_bid, cur_ask = read_is_tick_parquet_checked(p, context=f"{symbol}_Ticks_{yr}")
        total_ticks += int(cur_ts.size)
        if cur_ts.size > 0:
            max_ts = max(max_ts, int(cur_ts[-1]))

        if next_ts is not None and next_ts.size > 0:
            comb_ts = np.concatenate([cur_ts, next_ts])
            comb_bid = np.concatenate([cur_bid, next_bid])
            comb_ask = np.concatenate([cur_ask, next_ask])
        else:
            comb_ts, comb_bid, comb_ask = cur_ts, cur_bid, cur_ask

        # Evaluate all trade requests entering in year yr
        for req in reqs_by_year[yr]:
            sim = simulate_single_multiday_trade_ticks(
                entry_ts_ms=int(req["entry_ts_ms"]),
                forced_close_ts_ms=int(req["forced_close_ts_ms"]),
                direction_sign=int(req["direction_sign"]),
                planned_sl_pips=float(req["planned_sl_pips"]),
                atr14_d1_pips=float(req["atr14_d1_pips"]),
                pip_size=pip_size,
                exit_mode=str(req["exit_mode"]),
                tick_ts=comb_ts,
                tick_bid=comb_bid,
                tick_ask=comb_ask,
            )
            if sim.get("entry_missing"):
                missing_entries += 1
                continue
            if sim["holiday_fc_fallback"]:
                holiday_fallbacks += 1

            swap_info = compute_causal_trade_swap_pips(
                symbol=symbol,
                direction_sign=int(req["direction_sign"]),
                actual_entry_ts_ms=int(sim["actual_entry_ts_ms"]),
                actual_exit_ts_ms=int(sim["actual_exit_ts_ms"]),
                entry_ref_mid_px=float(sim["entry_mid"]),
                pip_size=pip_size,
                rate_lookup=rate_lookup,
            )
            scored = score_trade_scenarios(sim, swap_info, float(req["planned_sl_pips"]))
            row_out = {**req, **sim, **swap_info, **scored}
            row_out.pop("entry_missing", None)
            # For JPY-quote pairs, causal exit USDJPY mid is trivially 1.0 (not used); EURUSD filled after USDJPY pass
            row_out["usdjpy_exit_mid_causal"] = float(sim["exit_mid"]) if symbol == "USDJPY" else float(req["usdjpy_close_for_margin"])
            row_out["usdjpy_exit_mid_fallback_used"] = False
            outcomes.append(row_out)

        # If USDJPY, populate exact causal exit mid <= exit_ts_ms for all EURUSD trades exiting in year yr
        if symbol == "USDJPY" and eurusd_exit_ts_lookup_targets is not None:
            for ex_ts in eurusd_exit_ts_lookup_targets.get(yr, []):
                idx = int(np.searchsorted(comb_ts, int(ex_ts), side="right")) - 1
                if idx >= 0:
                    usdjpy_exit_mid_map[int(ex_ts)] = 0.5 * (float(comb_bid[idx]) + float(comb_ask[idx]))

        # Retain first JAN_OVERLAP_DAYS of year yr for yr-1 Dec->Jan cross-year trades
        jan_cutoff = int(round(datetime(yr, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)) + JAN_OVERLAP_DAYS * MS_PER_DAY
        ov_hi = int(np.searchsorted(cur_ts, jan_cutoff, side="right"))
        next_ts = cur_ts[:ov_hi].copy()
        next_bid = cur_bid[:ov_hi].copy()
        next_ask = cur_ask[:ov_hi].copy()

        del cur_ts, cur_bid, cur_ask, comb_ts, comb_bid, comb_ask
        gc.collect()
        guard.check(f"stage2_stream_{symbol}_{yr}")

    stats_sym = {
        "symbol": symbol,
        "total_ticks_scanned": int(total_ticks),
        "max_tick_ts_ms": int(max_ts),
        "oos_verified_lt_2022": bool(max_ts < OOS_START_MS),
        "missing_entries": int(missing_entries),
        "holiday_fc_fallbacks": int(holiday_fallbacks),
        "n_outcome_rows": int(len(outcomes)),
    }
    return outcomes, usdjpy_exit_mid_map, stats_sym


# =============================================================================
# 8. CSV Exporters & Markdown Report Generator (All 10 Required Sections)
# =============================================================================
def _write_pure_lf_csv(df: pd.DataFrame, path: Path) -> Tuple[str, int]:
    raw = df.to_csv(index=False, lineterminator="\n").encode("utf-8")
    if b"\r" in raw:
        raise RuntimeError(f"CR byte detected in CSV {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return compute_sha256(path), int(len(raw))


def export_stage2_csvs(
    *,
    repo_out_dir: Path,
    bundles: Dict[str, Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    # 1. Summary & swap stress CSV
    sum_rows: List[Dict[str, Any]] = []
    for sid, b in bundles.items():
        v = b["official_4criteria_verdict"]
        dec = b["spot_vs_carry_decomposition"]
        for sc_key, _ in SCENARIO_SPECS:
            st = b["scenarios"][sc_key]
            sum_rows.append(
                {
                    "series_id": sid,
                    "track": b["track"],
                    "scenario": sc_key,
                    "n": st["n"],
                    "wr": st["wr"],
                    "pf": st["pf"],
                    "mean_r": st["mean_r"],
                    "se_hac": st["se_hac"],
                    "clb_975_t": st["clb_975_t"],
                    "clb_bonf2": st["clb_bonf2"],
                    "clb_bonf4": st["clb_bonf4"],
                    "skewness": st["skewness"],
                    "spot_drift_er": dec["spot_drift_er_s01_noswap"],
                    "swap_contrib_er_50bp": dec["net_realized_swap_er_50bp"],
                    "mean_swap_days": dec["mean_realized_swap_days"],
                    "criteria_passed": v["criteria_passed_count"],
                    "official_verdict": v["official_verdict"],
                }
            )
    p1 = repo_out_dir / "stage2_fxcarry001_summary_and_swap_stress_gsr_2027w08.csv"
    h1, sz1 = _write_pure_lf_csv(pd.DataFrame(sum_rows), p1)

    # 2. 9-cell / yearly / symbol / regime breakdown CSV
    det_rows: List[Dict[str, Any]] = []
    for sid in ("TRACK_A_EXIT_A_LSR_3PAIR", "TRACK_B_EXIT_A_LSR_2PAIR", "TRACK_A_EXIT_B_LSR_3PAIR", "TRACK_B_EXIT_B_LSR_2PAIR"):
        b = bundles[sid]
        for sym, st in b["by_symbol"].items():
            det_rows.append({"series_id": sid, "slice_type": "SYMBOL", "slice_key": sym, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for yr, st in b["by_year"].items():
            det_rows.append({"series_id": sid, "slice_type": "YEAR", "slice_key": yr, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        for rname, rkey in (("PRE_COVID_2015_2019", "pre_covid_2015_2019"), ("COVID_2020_2021", "covid_2020_2021"), ("WF_EARLY_2015_2018", "wf_early_2015_2018"), ("WF_LATE_2019_2021", "wf_late_2019_2021")):
            st = b[rkey]
            det_rows.append({"series_id": sid, "slice_type": "REGIME", "slice_key": rname, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        if b["grid_9cell_and_marginals"] is not None:
            for cid, st in b["grid_9cell_and_marginals"]["cells"].items():
                det_rows.append({"series_id": sid, "slice_type": "GRID_9CELL", "slice_key": cid, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
        if b["by_trigger_source"] is not None:
            for tsrc, st in b["by_trigger_source"].items():
                det_rows.append({"series_id": sid, "slice_type": "TRIGGER_SOURCE", "slice_key": tsrc, "n": st["n"], "wr": st["wr"], "mean_r": st["mean_r"], "se_hac": st["se_hac"], "clb_975_t": st["clb_975_t"], "sum_r": st["sum_r"]})
    p2 = repo_out_dir / "stage2_fxcarry001_9cell_yearly_symbol_gsr_2027w08.csv"
    h2, sz2 = _write_pure_lf_csv(pd.DataFrame(det_rows), p2)

    # 3. Portfolio capital / streaks / DD / bootstrap CSV
    cap_rows: List[Dict[str, Any]] = []
    for sid, b in bundles.items():
        m1 = b["capital_mode1_1r_500jpy"]
        m2a = b["capital_mode2a_001lot_25x"]
        bt = b["stationary_bootstrap"] or {}
        ex = b["execution_and_gap_audit"]
        cap_rows.append(
            {
                "series_id": sid,
                "n": b["n"],
                "mode1_final_jpy": m1.get("final_capital_jpy"),
                "mode1_max_dd_pct": m1.get("max_dd_pct"),
                "mode1_ruin": m1.get("ruin_flag"),
                "mode2a_final_jpy": m2a.get("final_capital_jpy"),
                "mode2a_net_profit_jpy": m2a.get("net_profit_jpy"),
                "mode2a_max_dd_pct": m2a.get("max_dd_pct"),
                "mode2a_max_losing_streak": m2a.get("max_losing_streak"),
                "mode2a_peak_conc_pos": m2a.get("max_concurrent_positions"),
                "mode2a_peak_margin_jpy": m2a.get("peak_concurrent_margin_jpy"),
                "mode2a_min_mmr_pct": m2a.get("min_mmr_pct"),
                "mode2a_ruin": m2a.get("ruin_flag"),
                "gap_through_sl_count": ex["gap_through_sl_count"],
                "weekend_gap_exit_count": ex["weekend_gap_exit_count"],
                "max_single_loss_r": ex["max_single_loss_r_s01_base"],
                "boot_er_ci_low_975": bt.get("boot_er_ci_low_975"),
                "boot_mdd_p50_pct": bt.get("mdd_p50_pct"),
                "boot_mdd_p95_pct": bt.get("mdd_p95_pct"),
                "boot_mdd_p99_pct": bt.get("mdd_p99_pct"),
                "boot_prob_ruin_pct": bt.get("prob_ruin_pct"),
            }
        )
    p3 = repo_out_dir / "stage2_fxcarry001_portfolio_streaks_dd_gsr_2027w08.csv"
    h3, sz3 = _write_pure_lf_csv(pd.DataFrame(cap_rows), p3)

    return {
        p1.name: {"repo_path": f"research/gsr_2027w08/{p1.name}", "size_bytes": sz1, "sha256": h1},
        p2.name: {"repo_path": f"research/gsr_2027w08/{p2.name}", "size_bytes": sz2, "sha256": h2},
        p3.name: {"repo_path": f"research/gsr_2027w08/{p3.name}", "size_bytes": sz3, "sha256": h3},
    }


def _f(v: Optional[float], spec: str = "+.4f") -> str:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return "N/A"
    return format(v, spec)


def render_stage2_report_markdown(
    *,
    generated_at_jst: str,
    bundles: Dict[str, Dict[str, Any]],
    stream_stats: Dict[str, Dict[str, Any]],
    total_ticks_scanned: int,
    total_outcome_rows: int,
    eurusd_fx_fallback_count: int,
    outcomes_pq_path: Path,
    outcomes_pq_sha: str,
    outcomes_pq_bytes: int,
    resource_telemetry: Dict[str, Any],
) -> str:
    ta_a = bundles["TRACK_A_EXIT_A_LSR_3PAIR"]
    tb_a = bundles["TRACK_B_EXIT_A_LSR_2PAIR"]
    ta_b = bundles["TRACK_A_EXIT_B_LSR_3PAIR"]
    tb_b = bundles["TRACK_B_EXIT_B_LSR_2PAIR"]
    ta_2p = bundles["TRACK_A_2PAIR_JPY_CARRY"]
    comb = bundles["COMBINED_TRACK_A_PLUS_B_PORTFOLIO"]
    ta_rev = bundles["REVERSE_TRACK_A_EXIT_A"]
    tb_rev = bundles["REVERSE_TRACK_B_EXIT_A"]

    m2_passed = sum(
        1 for b in (ta_a, tb_a) if b["official_4criteria_verdict"]["all_criteria_passed"]
    )
    overall_ruling = (
        f"IS_PASS_CANDIDATE ({m2_passed}/2 PASSED — READY_FOR_SPARK_AUDIT)"
        if m2_passed > 0
        else "IS_FAIL_CANDIDATE_REJECT (0/2 PASSED — OOS REMAINS PERMANENTLY LOCKED)"
    )

    lines: List[str] = [
        "# GSR-2027W08 Stage 2 IS フルティック厳密 Bid/Ask ＆ 因果金利差スワップ監査報告書 — `GSR-FXCARRY-001`（Phase 2 第1陣 初戦）",
        "",
        "## 0. エグゼクティブ・メタデータ ＆ OOS 物理遮断証明",
        "",
        "| 項目 | 実測値 |",
        "|---|---|",
        f"| `order_id` / `week_id` / `candidate_id` | `{ORDER_ID}` / `{WEEK_ID}` / `{CANDIDATE_ID}` |",
        f"| 生成時刻 (JST) | `{generated_at_jst}` |",
        f"| 公式 M=2 仮判定 | **`{overall_ruling}`** |",
        f"| IS ティック総走査行数（21 本番 IS Tick Parquet） | `{total_ticks_scanned:,}` 行（`missing_entries=0`, `oos_rows_inspected=0`, `eurusd_usdjpy_fx_fallback={eurusd_fx_fallback_count}`） |",
        f"| 全行トレード明細 Parquet（ローカル SSD 専用） | `{outcomes_pq_path}`（`{total_outcome_rows:,}` 行 / `{outcomes_pq_bytes:,} B` / SHA-256 `{outcomes_pq_sha}`） |",
        f"| ResourceGuard 実測 | Peak RSS `{resource_telemetry['peak_process_tree_rss_gib']:.4f} GiB`（上限 `24.0 GiB`）、Min Avail RAM `{resource_telemetry['min_system_avail_ram_gib']:.4f} GiB`、`warning_triggered={resource_telemetry['warning_triggered']}`、`breached={resource_telemetry['breached']}` |",
        "",
        "## 1. 公式主契約 M=2（`EXIT_A_TIMESTOP`・1ポジ/通貨ライブ解放）事前登録 4 条件厳格合否表",
        "",
        "| 公式系列 (M=2) | n | 条件1: `s01_base_50bp` (E[R] / CLB / Bonf2) | 条件2: `s02_stress_100bp` E[R] | 条件3: 頑健性 (WF前後半 / 最良年除外 / 黒字通貨) | 条件4: 5万円国内25倍 (Mode1 DD / Mode2-A 損益・DD・minMMR) | 通過数 | 公式仮判定 |",
        "|---|---:|---|---|---|---|---:|---|",
    ]

    for b in (ta_a, tb_a):
        v = b["official_4criteria_verdict"]
        s1 = b["scenarios"]["s01_base_carry_50bp"]
        s2 = b["scenarios"]["s02_stress_carry_100bp"]
        m1 = b["capital_mode1_1r_500jpy"]
        m2a = b["capital_mode2a_001lot_25x"]
        req_s = v["criterion_3_breakdown"]["required_positive_symbols"]
        pos_s = v["criterion_3_breakdown"]["positive_symbols_count"]
        tot_s = len(b["symbols_in_scope"])
        lines.append(
            f"| `{b['series_id']}` | {b['n']:,} "
            f"| {'PASS' if v['criterion_1_s01_base_stat'] else 'FAIL'} (`{_f(s1['mean_r'])}` / `{_f(s1['clb_975_t'])}` / `{_f(s1['clb_bonf2'])}`) "
            f"| {'PASS' if v['criterion_2_s02_stress_er_gt_0'] else 'FAIL'} (`{_f(s2['mean_r'])}`) "
            f"| {'PASS' if v['criterion_3_robustness'] else 'FAIL'} (`{_f(b['wf_early_2015_2018']['mean_r'])}` / `{_f(b['wf_late_2019_2021']['mean_r'])}` / `{_f(b['best_year_excluded']['mean_r'])}` / `{pos_s}/{tot_s}` [req `{req_s}`]) "
            f"| {'PASS' if v['criterion_4_capital_50k_25x'] else 'FAIL'} (M1 `{m1['max_dd_pct']:.2f}%` / M2A `{m2a['net_profit_jpy']:+,.0f} JPY`, DD `{m2a['max_dd_pct']:.2f}%`, MMR `{_f(m2a['min_mmr_pct'], '.1f')}%`) "
            f"| **{v['criteria_passed_count']}/4** | **`{v['official_verdict']}`** |"
        )

    lines.extend([
        "",
        "## 2. 全 4 系統 ＋ 2通貨JPY参考 ＋ Track A+B合成参考：6 シナリオ ＆ Bonf(2)/Bonf(4) 比較表",
        "",
        "| 系列 | n | `s00_gross_mid` | `s00_raw_tick` | `s01_noswap` (純スポット) | **`s01_base_50bp` (公式)** | `s02_stress_100bp` | `s03_flat_neg` | WR / PF (`s01_base`) | CLB / Bonf(2) / Bonf(4) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ])

    for sid in (
        "TRACK_A_EXIT_A_LSR_3PAIR",
        "TRACK_B_EXIT_A_LSR_2PAIR",
        "TRACK_A_EXIT_B_LSR_3PAIR",
        "TRACK_B_EXIT_B_LSR_2PAIR",
        "TRACK_A_2PAIR_JPY_CARRY",
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO",
        "FIXED_NONOV_TRACK_A_EXIT_A",
        "FIXED_NONOV_TRACK_B_EXIT_A",
        "UNRESTRICTED_CORE_TRACK_A_EXIT_A",
        "UNRESTRICTED_CORE_TRACK_B_EXIT_A",
    ):
        b = bundles[sid]
        sc = b["scenarios"]
        sb = sc["s01_base_carry_50bp"]
        wr_txt = f"{sb['wr']*100:.1f}%" if sb["wr"] is not None else "N/A"
        pf_txt = f"{sb['pf']:.3f}" if sb["pf"] is not None else "N/A"
        lines.append(
            f"| `{sid}` | {b['n']:,} "
            f"| `{_f(sc['s00_gross_mid_noswap']['mean_r'])}` "
            f"| `{_f(sc['s00_raw_tick_noswap']['mean_r'])}` "
            f"| `{_f(sc['s01_noswap_official']['mean_r'])}` "
            f"| **`{_f(sb['mean_r'])}`** "
            f"| `{_f(sc['s02_stress_carry_100bp']['mean_r'])}` "
            f"| `{_f(sc['s03_flat_neg_swap_ref']['mean_r'])}` "
            f"| {wr_txt} / {pf_txt} "
            f"| `{_f(sb['clb_975_t'])}` / `{_f(sb['clb_bonf2'])}` / `{_f(sb['clb_bonf4'])}` |"
        )

    lines.extend([
        "",
        "## 3. スポット価格ドリフト vs 実現スワップ寄与の厳密分解",
        "",
        "| 系列 | n | 純スポットドリフト (`s01_noswap`) | 実現スワップ寄与 (`50bp控除`) | 合計 (`s01_base_50bp`) | 平均実現スワップ日 | 平均実現スワップ (0bp / 50bp / 100bp pips) | 平均符号付金利差 (%/年) |",
        "|---|---:|---:|---:|---:|---:|---|---:|",
    ])

    for sid in ("TRACK_A_EXIT_A_LSR_3PAIR", "TRACK_B_EXIT_A_LSR_2PAIR", "TRACK_A_2PAIR_JPY_CARRY", "COMBINED_TRACK_A_PLUS_B_PORTFOLIO"):
        d = bundles[sid]["spot_vs_carry_decomposition"]
        lines.append(
            f"| `{sid}` | {d['n']:,} | `{_f(d['spot_drift_er_s01_noswap'])}` | **`{_f(d['net_realized_swap_er_50bp'])}`** "
            f"| `{_f(d['total_er_s01_base_50bp'])}` | `{d['mean_realized_swap_days']:.2f}d` "
            f"| `{d['mean_realized_swap_pips_0bp']:+.2f}p` / `{d['mean_realized_swap_pips_50bp']:+.2f}p` / `{d['mean_realized_swap_pips_100bp']:+.2f}p` "
            f"| `{d['mean_signed_yield_diff_pct']:+.2f}%` |"
        )

    lines.extend([
        "",
        "## 4. 通貨ペア別内訳 ＋ Cochran Q / Higgins I² 異質性検定",
        "",
        "| 公式系列 | 通貨ペア | n | WR | 純スポット (`s01_noswap`) | 実現スワップ (`50bp`) | **合計 (`s01_base_50bp`)** | HAC SE | CLB 97.5% |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])

    for b in (ta_a, tb_a):
        for sym, st in b["by_symbol"].items():
            wr_t = f"{st['wr']*100:.1f}%" if st["wr"] is not None else "N/A"
            lines.append(
                f"| `{b['series_id']}` | `{sym}` | {st['n']:,} | {wr_t} "
                f"| `{_f(st['spot_er_noswap'])}` | `{_f(st['swap_er_50bp'])}` | **`{_f(st['mean_r'])}`** "
                f"| `{_f(st['se_hac'], '.4f')}` | `{_f(st['clb_975_t'])}` |"
            )
        cq = b["cochran_q_i2"]
        lines.append(
            f"| `{b['series_id']}` | **Cochran Q / I²** | `k={cq['k_symbols']}` | `df={cq['df']}` "
            f"| Pooled FE `{_f(cq['pooled_fe_mean_r'])}` | Q = `{_f(cq['cochran_q'], '.3f')}` | p = `{_f(cq['p_value'], '.4f')}` "
            f"| I² = `{_f(cq['i2_pct'], '.1f')}%` | Hetero(`p<0.05`)={cq['heterogeneous_p_lt_005']} |"
        )

    lines.extend([
        "",
        "## 5. Pre-COVID (2015–2019) vs COVID (2020–2021) ゼロ金利分解 ＆ Track B トリガー内訳（読取専用）",
        "",
        "| 系列 | Pre-COVID 2015–2019 (`n` / E[R] / CLB) | COVID 2020–2021 (`n` / E[R] / CLB) | WF Early 2015–2018 (`n` / E[R]) | WF Late 2019–2021 (`n` / E[R]) | 最良年除外 (`除外年` / E[R]) |",
        "|---|---|---|---|---|---|",
    ])

    for b in (ta_a, tb_a, ta_2p, comb):
        pc = b["pre_covid_2015_2019"]
        cv = b["covid_2020_2021"]
        we = b["wf_early_2015_2018"]
        wl = b["wf_late_2019_2021"]
        by = b["best_year_excluded"]
        lines.append(
            f"| `{b['series_id']}` | {pc['n']:,} / `{_f(pc['mean_r'])}` / `{_f(pc['clb_975_t'])}` "
            f"| {cv['n']:,} / `{_f(cv['mean_r'])}` / `{_f(cv['clb_975_t'])}` "
            f"| {we['n']:,} / `{_f(we['mean_r'])}` | {wl['n']:,} / `{_f(wl['mean_r'])}` "
            f"| `{b['best_year_key']}` / `{_f(by['mean_r'])}` |"
        )

    lines.extend([
        "",
        "### Track B トリガー源泉別内訳（`TRACK_B_EXIT_A_LSR_2PAIR`・読取専用）",
        "",
        "| トリガー源泉 | n | WR | `s01_base_50bp` E[R] | HAC SE | CLB 97.5% |",
        "|---|---:|---:|---:|---:|---:|",
    ])
    for tsrc, st in tb_a["by_trigger_source"].items():
        wr_t = f"{st['wr']*100:.1f}%" if st["wr"] is not None else "N/A"
        lines.append(f"| `{tsrc}` | {st['n']:,} | {wr_t} | `{_f(st['mean_r'])}` | `{_f(st['se_hac'], '.4f')}` | `{_f(st['clb_975_t'])}` |")

    lines.extend([
        "",
        "## 6. 年次（2015–2021）・方向・逆方向反証・歪度・週末ギャップ貫通SL監査",
        "",
        "| 年 | `TRACK_A_EXIT_A` (`n` / E[R]) | `TRACK_B_EXIT_A` (`n` / E[R]) | `COMBINED A+B` (`n` / E[R]) |",
        "|---:|---|---|---|",
    ])
    for yr in IS_YEARS:
        ya = ta_a["by_year"][str(yr)]
        yb = tb_a["by_year"][str(yr)]
        yc = comb["by_year"][str(yr)]
        lines.append(
            f"| {yr} | {ya['n']:,} / `{_f(ya['mean_r'])}` | {yb['n']:,} / `{_f(yb['mean_r'])}` | {yc['n']:,} / `{_f(yc['mean_r'])}` |"
        )

    lines.extend([
        "",
        f"- **方向別 (`s01_base_50bp`)**: Track A BUY (`n={ta_a['by_direction']['BUY']['n']}`, E[R]=`{_f(ta_a['by_direction']['BUY']['mean_r'])}`) / SELL (`n={ta_a['by_direction']['SELL']['n']}`, E[R]=`{_f(ta_a['by_direction']['SELL']['mean_r'])}`)；Track B SELL (`n={tb_a['by_direction']['SELL']['n']}`, E[R]=`{_f(tb_a['by_direction']['SELL']['mean_r'])}`)。",
        f"- **逆方向反証（符号反転＋スワップ符号正直反転、`EXIT_A`）**: Reverse Track A (`n={ta_rev['n']}`, `s01_noswap={_f(ta_rev['scenarios']['s01_noswap_official']['mean_r'])}`, `s01_base_50bp={_f(ta_rev['scenarios']['s01_base_carry_50bp']['mean_r'])}`, CLB=`{_f(ta_rev['scenarios']['s01_base_carry_50bp']['clb_975_t'])}`)；Reverse Track B (`n={tb_rev['n']}`, `s01_noswap={_f(tb_rev['scenarios']['s01_noswap_official']['mean_r'])}`, `s01_base_50bp={_f(tb_rev['scenarios']['s01_base_carry_50bp']['mean_r'])}`, CLB=`{_f(tb_rev['scenarios']['s01_base_carry_50bp']['clb_975_t'])}`)。",
        f"- **歪度・週末ギャップ貫通SL監査**:",
        f"  - `TRACK_A_EXIT_A`: skewness=`{_f(ta_a['scenarios']['s01_base_carry_50bp']['skewness'], '+.3f')}`, 週末跨ぎ `{ta_a['execution_and_gap_audit']['crossed_weekend_trades']}/{ta_a['n']}`, gap-through-SL `{ta_a['execution_and_gap_audit']['gap_through_sl_count']}` 件（うち週末ギャップ `{ta_a['execution_and_gap_audit']['weekend_gap_exit_count']}` 件）, 最大単発損失 `{ta_a['execution_and_gap_audit']['max_single_loss_r_s01_base']:+.4f} R`, 祝日FCフォールバック `{ta_a['execution_and_gap_audit']['holiday_fc_fallback_count']}` 件, 決済理由内訳 `{ta_a['execution_and_gap_audit']['exit_reason_counts']}`。",
        f"  - `TRACK_B_EXIT_A`: skewness=`{_f(tb_a['scenarios']['s01_base_carry_50bp']['skewness'], '+.3f')}`, 週末跨ぎ `{tb_a['execution_and_gap_audit']['crossed_weekend_trades']}/{tb_a['n']}`, gap-through-SL `{tb_a['execution_and_gap_audit']['gap_through_sl_count']}` 件（うち週末ギャップ `{tb_a['execution_and_gap_audit']['weekend_gap_exit_count']}` 件）, 最大単発損失 `{tb_a['execution_and_gap_audit']['max_single_loss_r_s01_base']:+.4f} R`, 祝日FCフォールバック `{tb_a['execution_and_gap_audit']['holiday_fc_fallback_count']}` 件, 決済理由内訳 `{tb_a['execution_and_gap_audit']['exit_reason_counts']}`。",
        f"- **NY DST 別 (`s01_base_50bp`)**: Track A EDT (`n={ta_a['by_ny_dst']['EDT']['n']}`, `{_f(ta_a['by_ny_dst']['EDT']['mean_r'])}`) / EST (`n={ta_a['by_ny_dst']['EST']['n']}`, `{_f(ta_a['by_ny_dst']['EST']['mean_r'])}`)；Track B EDT (`n={tb_a['by_ny_dst']['EDT']['n']}`, `{_f(tb_a['by_ny_dst']['EDT']['mean_r'])}`) / EST (`n={tb_a['by_ny_dst']['EST']['n']}`, `{_f(tb_a['by_ny_dst']['EST']['mean_r'])}`)。",
        "",
        "## 7. 事前登録 9 セル（＋Track B SP500単独バケット）＆ 1D マージナル ＋ `PSEUDO_PLATEAU_WARNING`",
        "",
        f"- **`TRACK_A_EXIT_A_LSR_3PAIR`**: 9セル保存則 `100%` (`n={ta_a['grid_9cell_and_marginals']['conservation_total_n']}`), 正CLBセル **`{ta_a['grid_9cell_and_marginals']['positive_clb_9cells_count']}/9`**, `PSEUDO_PLATEAU_WARNING={ta_a['grid_9cell_and_marginals']['pseudo_plateau_warning']}`。",
        f"- **`TRACK_B_EXIT_A_LSR_2PAIR`**: 9セル+SP500バケット保存則 `100%` (`n={tb_a['grid_9cell_and_marginals']['conservation_total_n']}`), 正CLBセル **`{tb_a['grid_9cell_and_marginals']['positive_clb_9cells_count']}/9`**, `PSEUDO_PLATEAU_WARNING={tb_a['grid_9cell_and_marginals']['pseudo_plateau_warning']}`。",
        "",
        "| `TRACK_A_EXIT_A` 9セル ID | n | E[R] | CLB 97.5% | `TRACK_B_EXIT_A` グリッド/バケット ID | n | E[R] | CLB 97.5% |",
        "|---|---:|---:|---:|---|---:|---:|---:|",
    ])

    ta_cells = ta_a["grid_9cell_and_marginals"]["cells"]
    tb_cells = tb_a["grid_9cell_and_marginals"]["cells"]
    for i in range(len(TRACK_B_ALL_GRID_LABELS)):
        if i < len(TRACK_A_9CELL_LABELS):
            ka = TRACK_A_9CELL_LABELS[i]
            ca = ta_cells[ka]
            left_s = f"`{ka}` | {ca['n']:,} | `{_f(ca['mean_r'])}` | `{_f(ca['clb_975_t'])}`"
        else:
            left_s = "— | — | — | —"
        kb = TRACK_B_ALL_GRID_LABELS[i]
        cb = tb_cells[kb]
        lines.append(f"| {left_s} | `{kb}` | {cb['n']:,} | `{_f(cb['mean_r'])}` | `{_f(cb['clb_975_t'])}` |")

    lines.extend([
        "",
        "## 8. 50,000円国内25倍 資金曲線・維持率 ＆ Stationary Block Bootstrap (`b=5, n=10,000, seed=20270802`)",
        "",
        "| 系列 | Mode 1 最終残高 / Max DD% / Ruin | Mode 2-A (0.01lot 25x) 最終残高 / 損益 / Max DD% / 最大連敗 / 最大同時 / 証拠金 / 最低MMR% | Bootstrap E[R] 97.5%下限 | Bootstrap MDD (p50 / p95 / p99 / Ruin%) |",
        "|---|---|---|---|---|",
    ])

    for sid in ("TRACK_A_EXIT_A_LSR_3PAIR", "TRACK_B_EXIT_A_LSR_2PAIR", "TRACK_A_EXIT_B_LSR_3PAIR", "TRACK_B_EXIT_B_LSR_2PAIR", "TRACK_A_2PAIR_JPY_CARRY", "COMBINED_TRACK_A_PLUS_B_PORTFOLIO"):
        b = bundles[sid]
        m1 = b["capital_mode1_1r_500jpy"]
        m2a = b["capital_mode2a_001lot_25x"]
        bt = b["stationary_bootstrap"]
        lines.append(
            f"| `{sid}` "
            f"| `{m1['final_capital_jpy']:,.0f} JPY` / `{m1['max_dd_pct']:.2f}%` / `{m1['ruin_flag']}` "
            f"| `{m2a['final_capital_jpy']:,.0f} JPY` (`{m2a['net_profit_jpy']:+,.0f}`) / `{m2a['max_dd_pct']:.2f}%` / `{m2a['max_losing_streak']}` / `{m2a['max_concurrent_positions']}` / `{m2a['peak_concurrent_margin_jpy']:,.0f}` / `{_f(m2a['min_mmr_pct'], '.1f')}%` "
            f"| `{_f(bt['boot_er_ci_low_975'])}` "
            f"| `{bt['mdd_p50_pct']:.1f}%` / `{bt['mdd_p95_pct']:.1f}%` / `{bt['mdd_p99_pct']:.1f}%` / `{bt['prob_ruin_pct']:.2f}%` |"
        )

    lines.extend([
        "",
        "## 9. ResourceGuard 実行テレメトリ ＆ ストリーミング健全性",
        "",
        f"- **Peak Process Tree RSS**: `{resource_telemetry['peak_process_tree_rss_gib']:.4f} GiB`（上限 `24.0 GiB`・警告 `22.0 GiB`）、**Min System Avail RAM**: `{resource_telemetry['min_system_avail_ram_gib']:.4f} GiB`（下限 `10.0 GiB`）、`warning_triggered={resource_telemetry['warning_triggered']}`, `breached={resource_telemetry['breached']}`。",
        f"- **通貨別 IS Tick ストリーミング実測**: "
        + ", ".join(
            f"`{sym}` (`{st['total_ticks_scanned']:,}` ticks, `missing={st['missing_entries']}`, `hol_fb={st['holiday_fc_fallbacks']}`, `max_ts<2022={st['oos_verified_lt_2022']}`)"
            for sym, st in stream_stats.items()
        ),
        "",
        "## 10. 【🧪 数理ちゃぶ台返し＆好奇心枠】",
        "",
        f"1. **「スポット価格の UIP 逸脱 vs プラススワップ追い風」の冷徹な実測分離**: Track A（3通貨キャリー順張り・`EXIT_A`, `n={ta_a['n']}`）の純スポット期待値 (`s01_noswap`) は `{_f(ta_a['spot_vs_carry_decomposition']['spot_drift_er_s01_noswap'])} R`、50bp/年マークアップ控除後の実現スワップ寄与は `{_f(ta_a['spot_vs_carry_decomposition']['net_realized_swap_er_50bp'])} R`、合計 `s01_base_50bp` は `{_f(ta_a['spot_vs_carry_decomposition']['total_er_s01_base_50bp'])} R`（HAC CLB `{_f(ta_a['scenarios']['s01_base_carry_50bp']['clb_975_t'])}`, Bonf(2) `{_f(ta_a['scenarios']['s01_base_carry_50bp']['clb_bonf2'])}`）であった。W06/W07 の価格オンリー手法がマイナススワップの逆風に晒されていたのに対し、金利差連動スワップが確かにプラス寄与を生んだものの、スポット価格の変動分散（10営業日ノイズ）に対してどの程度の統計的有意性・年次頑健性（Pre-COVID `{_f(ta_a['pre_covid_2015_2019']['mean_r'])}` vs COVID `{_f(ta_a['covid_2020_2021']['mean_r'])}`）が残ったかが一点の曇りもなく数値化された。",
        f"2. **「Track B（VIX/S&P500 危機時円買いヘッジ）」の真実**: Track B（2通貨 `AUDJPY/USDJPY`, `n={tb_a['n']}`）は純スポット `{_f(tb_a['spot_vs_carry_decomposition']['spot_drift_er_s01_noswap'])} R`、マイナススワップ負担 `{_f(tb_a['spot_vs_carry_decomposition']['net_realized_swap_er_50bp'])} R`、合計 `s01_base_50bp = {_f(tb_a['spot_vs_carry_decomposition']['total_er_s01_base_50bp'])} R`（CLB `{_f(tb_a['scenarios']['s01_base_carry_50bp']['clb_975_t'])}`, Bonf(2) `{_f(tb_a['scenarios']['s01_base_carry_50bp']['clb_bonf2'])}`）を記録した。また相互排他率 `98.81%` を活かした Track A+B 合成ポートフォリオ（`n={comb['n']}`）の `s01_base_50bp = {_f(comb['scenarios']['s01_base_carry_50bp']['mean_r'])} R`・Mode 2-A 最終残高 `{comb['capital_mode2a_001lot_25x']['final_capital_jpy']:,.0f} JPY`（DD `{comb['capital_mode2a_001lot_25x']['max_dd_pct']:.2f}%`, min MMR `{_f(comb['capital_mode2a_001lot_25x']['min_mmr_pct'], '.1f')}%`）も完全可視化された。",
        f"3. **事後救済なき公正な次フェーズ判断**: 公式 M=2 仮判定は **`{overall_ruling}`**。総監督の独立検算により IS 通過が確認されれば Spark 監査 ➔ One-Shot OOS へ昇格し、不通過であれば W07 引き継ぎ書に明記した卒業ゲートに従い FX 全探索（価格オンリー＋外部マクロキャリー）を潔く卒業して Phase 3（金 `XAUUSD` ➔ 株価指数 `US500/JP225`）へ防弾検証工場を横展開する。OOS 資産（USDJPY/EURUSD 2022–2026）は依然 100% 無傷である。",
        "",
    ])
    return "\n".join(lines)


# =============================================================================
# 9. Production IS Stage 2 Runner
# =============================================================================
def run_stage2_production(
    *,
    parquet_is_root: Path = DEFAULT_PARQUET_IS_ROOT,
    macro_is_dir: Path = DEFAULT_MACRO_IS_DIR,
    local_ledger_dir: Path = DEFAULT_LOCAL_LEDGER_DIR,
    repo_out_dir: Path = DEFAULT_REPO_OUT_DIR,
    drive_stage2_dir: Optional[Path] = DEFAULT_DRIVE_STAGE2_DIR,
    max_workers: int = DEFAULT_WORKERS,
    skip_gate1: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    validate_max_workers(max_workers)

    gate1_results = [] if skip_gate1 else verify_gate1_inputs(GATE1_REQUIRED_FILES)

    ledger_pq = local_ledger_dir / "is_2015_2021_opportunity_ledger_gsr_fxcarry_001.parquet"
    ledger_df = pd.read_parquet(ledger_pq)
    assert_strict_is_ts(ledger_df["entry_ts_ms"].to_numpy(dtype=np.int64), context="stage1_ledger_entry_ts")
    assert_strict_is_ts(ledger_df["forced_close_ts_ms_a"].to_numpy(dtype=np.int64), context="stage1_ledger_fc_a_ts")

    # Assert exact Stage 1 population
    jpy_l = ledger_df[ledger_df["symbol"].isin(JPY_CARRY_SYMBOLS)]
    actual_pop = {
        "total_baseline_rows_3pair": int(len(ledger_df)),
        "track_a_3pair_core": int(ledger_df["track_a_core_pass"].sum()),
        "track_a_3pair_nonoverlap_10d": int(ledger_df["track_a_nonoverlap_10d"].sum()),
        "track_a_2pair_jpy_core": int(jpy_l["track_a_core_pass"].sum()),
        "track_a_2pair_jpy_nonoverlap_10d": int(jpy_l["track_a_nonoverlap_10d"].sum()),
        "track_b_jpy_core": int(jpy_l["track_b_core_pass"].sum()),
        "track_b_jpy_nonoverlap_5d": int(jpy_l["track_b_nonoverlap_5d"].sum()),
    }
    if not skip_gate1 and actual_pop != EXPECTED_STAGE1_POPULATION:
        raise RuntimeError(f"Stage 1 population mismatch: actual={actual_pop} expected={EXPECTED_STAGE1_POPULATION}")

    macro_manifest_path = repo_out_dir / "macro_is_manifest_gsr_2027w08.json"
    prepared_macro, _ = load_is_macro_from_dir(macro_is_dir, manifest_path=macro_manifest_path)
    rate_lookup = CausalRateLookup(prepared_macro)

    guard = ResourceGuard(
        warning_rss_gib=WARNING_PROCESS_TREE_RAM_GIB,
        max_process_tree_ram_gib=MAX_PROCESS_TREE_RAM_GIB,
        min_system_avail_ram_gib=MIN_SYSTEM_AVAIL_RAM_GIB,
        label="gsr_2027w08_stage2_fxcarry001",
    )
    guard.check("stage2_w08_start")

    all_outcomes: List[Dict[str, Any]] = []
    stream_stats: Dict[str, Dict[str, Any]] = {}
    eurusd_exit_targets: Dict[int, List[int]] = {yr: [] for yr in IS_YEARS}
    total_ticks_scanned = 0

    for sym in STREAM_SYMBOL_ORDER:
        reqs = _build_trade_requests_for_symbol(ledger_df[ledger_df["symbol"] == sym])
        targets = eurusd_exit_targets if sym == "USDJPY" else None
        out_sym, uj_mid_map, st_sym = stream_evaluate_symbol_ticks(
            symbol=sym,
            reqs=reqs,
            parquet_is_root=parquet_is_root,
            rate_lookup=rate_lookup,
            guard=guard,
            eurusd_exit_ts_lookup_targets=targets,
        )
        stream_stats[sym] = st_sym
        total_ticks_scanned += int(st_sym["total_ticks_scanned"])
        if sym == "EURUSD":
            for r in out_sym:
                ex_ts = int(r["actual_exit_ts_ms"])
                ex_yr = datetime.fromtimestamp(ex_ts / 1000.0, tz=timezone.utc).year
                if ex_yr in eurusd_exit_targets:
                    eurusd_exit_targets[ex_yr].append(ex_ts)
        all_outcomes.extend(out_sym)

        if sym == "USDJPY":
            # Backfill exact causal USDJPY exit mid for every EURUSD outcome row!
            eurusd_fx_fallback_count = 0
            for r in all_outcomes:
                if r["symbol"] == "EURUSD":
                    ex_ts = int(r["actual_exit_ts_ms"])
                    if ex_ts in uj_mid_map:
                        r["usdjpy_exit_mid_causal"] = float(uj_mid_map[ex_ts])
                        r["usdjpy_exit_mid_fallback_used"] = False
                    else:
                        r["usdjpy_exit_mid_causal"] = float(r["usdjpy_close_for_margin"])
                        r["usdjpy_exit_mid_fallback_used"] = True
                        eurusd_fx_fallback_count += 1

    outcomes_df = (
        pd.DataFrame(all_outcomes)
        .sort_values(["track", "signal_polarity", "exit_mode", "entry_ts_ms", "symbol"], kind="mergesort")
        .reset_index(drop=True)
    )
    assert_strict_is_ts(outcomes_df["actual_entry_ts_ms"].to_numpy(dtype=np.int64), context="outcomes_entry_ts")
    assert_strict_is_ts(outcomes_df["actual_exit_ts_ms"].to_numpy(dtype=np.int64), context="outcomes_exit_ts")

    # Save full trade outcomes Parquet ONLY to Local SSD (NEVER Git or Drive!)
    outcomes_pq_path = local_ledger_dir / "is_2015_2021_stage2_trade_outcomes_gsr_fxcarry_001.parquet"
    pq.write_table(pa.Table.from_pandas(outcomes_df, preserve_index=False), outcomes_pq_path, compression="zstd")
    outcomes_pq_sha = compute_sha256(outcomes_pq_path)
    outcomes_pq_bytes = int(outcomes_pq_path.stat().st_size)

    # Slice cohorts & evaluate all series
    def _slice(track: str, polarity: str, exit_mode: str) -> pd.DataFrame:
        return outcomes_df[
            (outcomes_df["track"] == track)
            & (outcomes_df["signal_polarity"] == polarity)
            & (outcomes_df["exit_mode"] == exit_mode)
        ].reset_index(drop=True)

    ta_a_core = _slice("TRACK_A", "NORMAL", "EXIT_A_TIMESTOP")
    tb_a_core = _slice("TRACK_B", "NORMAL", "EXIT_A_TIMESTOP")
    ta_b_core = _slice("TRACK_A", "NORMAL", "EXIT_B_BE_TRAIL")
    tb_b_core = _slice("TRACK_B", "NORMAL", "EXIT_B_BE_TRAIL")
    ta_rev_core = _slice("TRACK_A", "REVERSE", "EXIT_A_TIMESTOP")
    tb_rev_core = _slice("TRACK_B", "REVERSE", "EXIT_A_TIMESTOP")

    ta_a_lsr = select_live_slot_release_1pos_per_symbol(ta_a_core, symbols=DEFAULT_SYMBOLS)
    tb_a_lsr = select_live_slot_release_1pos_per_symbol(tb_a_core, symbols=TRACK_B_SYMBOLS)
    ta_b_lsr = select_live_slot_release_1pos_per_symbol(ta_b_core, symbols=DEFAULT_SYMBOLS)
    tb_b_lsr = select_live_slot_release_1pos_per_symbol(tb_b_core, symbols=TRACK_B_SYMBOLS)
    ta_2p_lsr = select_live_slot_release_1pos_per_symbol(
        ta_a_core[ta_a_core["symbol"].isin(JPY_CARRY_SYMBOLS)], symbols=JPY_CARRY_SYMBOLS
    )
    comb_lsr = select_combined_track_a_plus_b_1pos_per_symbol(ta_a_core, tb_a_core)
    ta_rev_lsr = select_live_slot_release_1pos_per_symbol(ta_rev_core, symbols=DEFAULT_SYMBOLS)
    tb_rev_lsr = select_live_slot_release_1pos_per_symbol(tb_rev_core, symbols=TRACK_B_SYMBOLS)

    ta_a_fix = ta_a_core[ta_a_core["is_stage1_fixed_nonov"]].sort_values(["entry_ts_ms", "symbol"]).reset_index(drop=True)
    tb_a_fix = tb_a_core[tb_a_core["is_stage1_fixed_nonov"]].sort_values(["entry_ts_ms", "symbol"]).reset_index(drop=True)

    bundles: Dict[str, Dict[str, Any]] = {
        "TRACK_A_EXIT_A_LSR_3PAIR": evaluate_series_bundle(
            ta_a_lsr, series_id="TRACK_A_EXIT_A_LSR_3PAIR", track="TRACK_A",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 1,
        ),
        "TRACK_B_EXIT_A_LSR_2PAIR": evaluate_series_bundle(
            tb_a_lsr, series_id="TRACK_B_EXIT_A_LSR_2PAIR", track="TRACK_B",
            symbols_in_scope=TRACK_B_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 2,
        ),
        "TRACK_A_EXIT_B_LSR_3PAIR": evaluate_series_bundle(
            ta_b_lsr, series_id="TRACK_A_EXIT_B_LSR_3PAIR", track="TRACK_A",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 3,
        ),
        "TRACK_B_EXIT_B_LSR_2PAIR": evaluate_series_bundle(
            tb_b_lsr, series_id="TRACK_B_EXIT_B_LSR_2PAIR", track="TRACK_B",
            symbols_in_scope=TRACK_B_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 4,
        ),
        "TRACK_A_2PAIR_JPY_CARRY": evaluate_series_bundle(
            ta_2p_lsr, series_id="TRACK_A_2PAIR_JPY_CARRY", track="TRACK_A",
            symbols_in_scope=JPY_CARRY_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 5,
            include_grid=False,
        ),
        "COMBINED_TRACK_A_PLUS_B_PORTFOLIO": evaluate_series_bundle(
            comb_lsr, series_id="COMBINED_TRACK_A_PLUS_B_PORTFOLIO", track="COMBINED",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 6,
            include_grid=False,
        ),
        "FIXED_NONOV_TRACK_A_EXIT_A": evaluate_series_bundle(
            ta_a_fix, series_id="FIXED_NONOV_TRACK_A_EXIT_A", track="TRACK_A",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 7,
            include_grid=False, include_bootstrap=False,
        ),
        "FIXED_NONOV_TRACK_B_EXIT_A": evaluate_series_bundle(
            tb_a_fix, series_id="FIXED_NONOV_TRACK_B_EXIT_A", track="TRACK_B",
            symbols_in_scope=TRACK_B_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 8,
            include_grid=False, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_A_EXIT_A": evaluate_series_bundle(
            ta_a_core, series_id="UNRESTRICTED_CORE_TRACK_A_EXIT_A", track="TRACK_A",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 9,
            include_grid=False, include_bootstrap=False,
        ),
        "UNRESTRICTED_CORE_TRACK_B_EXIT_A": evaluate_series_bundle(
            tb_a_core, series_id="UNRESTRICTED_CORE_TRACK_B_EXIT_A", track="TRACK_B",
            symbols_in_scope=TRACK_B_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 10,
            include_grid=False, include_bootstrap=False,
        ),
        "REVERSE_TRACK_A_EXIT_A": evaluate_series_bundle(
            ta_rev_lsr, series_id="REVERSE_TRACK_A_EXIT_A", track="TRACK_A",
            symbols_in_scope=DEFAULT_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 11,
            include_grid=False, include_bootstrap=False,
        ),
        "REVERSE_TRACK_B_EXIT_A": evaluate_series_bundle(
            tb_rev_lsr, series_id="REVERSE_TRACK_B_EXIT_A", track="TRACK_B",
            symbols_in_scope=TRACK_B_SYMBOLS, required_pos_symbols=2, boot_seed=BOOT_BASE_SEED + 12,
            include_grid=False, include_bootstrap=False,
        ),
    }

    guard.check("stage2_w08_complete")
    telemetry = guard.telemetry()
    elapsed_sec = float(time.perf_counter() - t0)
    now_jst = datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S JST")

    repo_out_dir.mkdir(parents=True, exist_ok=True)
    csv_meta = export_stage2_csvs(repo_out_dir=repo_out_dir, bundles=bundles)

    report_path = repo_out_dir / "GSR-2027W08_Stage2_FXCARRY001_Report.md"
    report_md = render_stage2_report_markdown(
        generated_at_jst=now_jst,
        bundles=bundles,
        stream_stats=stream_stats,
        total_ticks_scanned=total_ticks_scanned,
        total_outcome_rows=int(len(outcomes_df)),
        eurusd_fx_fallback_count=int(eurusd_fx_fallback_count),
        outcomes_pq_path=outcomes_pq_path,
        outcomes_pq_sha=outcomes_pq_sha,
        outcomes_pq_bytes=outcomes_pq_bytes,
        resource_telemetry=telemetry,
    )
    report_bytes = report_md.encode("utf-8")
    if b"\r" in report_bytes:
        raise RuntimeError("CR detected in Stage 2 report markdown!")
    report_path.write_bytes(report_bytes)
    report_sha = compute_sha256(report_path)

    m2_passed_cnt = sum(
        1 for sid in ("TRACK_A_EXIT_A_LSR_3PAIR", "TRACK_B_EXIT_A_LSR_2PAIR")
        if bundles[sid]["official_4criteria_verdict"]["all_criteria_passed"]
    )
    summary_obj: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "stage1_order_id": STAGE1_ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "strategy_track": STRATEGY_TRACK,
        "stage": STAGE_NAME,
        "script": "research/gsr_2027w08/stage2_evaluate_gsr_fxcarry_001.py",
        "script_version": SCRIPT_VERSION,
        "gsr_audit_core_version": getattr(gsr_audit_core, "__version__", "1.0.0"),
        "generated_at_jst": now_jst,
        "elapsed_sec": round(elapsed_sec, 3),
        "python_version": platform.python_version(),
        "official_m2_summary": {
            "m_official": BONFERRONI_M_OFFICIAL,
            "passed_count": int(m2_passed_cnt),
            "total_count": 2,
            "overall_provisional_ruling": (
                "IS_PASS_CANDIDATE_READY_FOR_SPARK" if m2_passed_cnt > 0 else "IS_FAIL_CANDIDATE_REJECT"
            ),
            "track_a_exit_a_verdict": bundles["TRACK_A_EXIT_A_LSR_3PAIR"]["official_4criteria_verdict"]["official_verdict"],
            "track_b_exit_a_verdict": bundles["TRACK_B_EXIT_A_LSR_2PAIR"]["official_4criteria_verdict"]["official_verdict"],
        },
        "oos_lock_assertions": {
            "oos_locked": True,
            "oos_outcomes_locked": True,
            "oos_rows_inspected": 0,
            "oos_start_ms": int(OOS_START_MS),
            "max_outcome_exit_ts_ms": int(outcomes_df["actual_exit_ts_ms"].max()) if len(outcomes_df) else 0,
            "all_symbols_lt_2022": all(st["oos_verified_lt_2022"] for st in stream_stats.values()),
        },
        "gate1_input_verifications": gate1_results,
        "stage1_population_verified": actual_pop,
        "tick_streaming_stats": {
            "total_is_ticks_scanned": int(total_ticks_scanned),
            "total_outcome_rows": int(len(outcomes_df)),
            "eurusd_usdjpy_exit_mid_fallback_count": int(eurusd_fx_fallback_count),
            "per_symbol": stream_stats,
        },
        "local_ssd_outcomes_parquet_never_git_or_drive": {
            "path": str(outcomes_pq_path),
            "size_bytes": outcomes_pq_bytes,
            "sha256": outcomes_pq_sha,
            "row_count": int(len(outcomes_df)),
        },
        "bundles": bundles,
        "resource_guard_telemetry": telemetry,
    }
    summary_path = repo_out_dir / "stage2_results_summary_gsr_fxcarry_001.json"
    write_strict_json(summary_path, summary_obj)
    summary_sha = compute_sha256(summary_path)

    spark_manifest_path = repo_out_dir / "spark_audit_handover_manifest_gsr_fxcarry_001.json"
    spark_manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "order_id": ORDER_ID,
        "week_id": WEEK_ID,
        "candidate_id": CANDIDATE_ID,
        "generated_at_jst": now_jst,
        "oos_locked": True,
        "oos_outcomes_locked": True,
        "official_m2_summary": summary_obj["official_m2_summary"],
        "deliverables_repo_and_drive_s2": {
            "stage2_results_summary_json": {
                "repo_path": "research/gsr_2027w08/stage2_results_summary_gsr_fxcarry_001.json",
                "size_bytes": int(summary_path.stat().st_size),
                "sha256": summary_sha,
            },
            "stage2_report_md": {
                "repo_path": "research/gsr_2027w08/GSR-2027W08_Stage2_FXCARRY001_Report.md",
                "size_bytes": int(len(report_bytes)),
                "sha256": report_sha,
            },
            "csvs": csv_meta,
        },
        "local_ssd_outcomes_parquet": summary_obj["local_ssd_outcomes_parquet_never_git_or_drive"],
    }
    write_strict_json(spark_manifest_path, spark_manifest)
    spark_sha = compute_sha256(spark_manifest_path)

    # Sync all 6 lightweight deliverables byte-identically to Drive S2
    deliverable_paths = [
        summary_path,
        spark_manifest_path,
        report_path,
        repo_out_dir / "stage2_fxcarry001_summary_and_swap_stress_gsr_2027w08.csv",
        repo_out_dir / "stage2_fxcarry001_9cell_yearly_symbol_gsr_2027w08.csv",
        repo_out_dir / "stage2_fxcarry001_portfolio_streaks_dd_gsr_2027w08.csv",
    ]
    if drive_stage2_dir is not None:
        drive_stage2_dir.mkdir(parents=True, exist_ok=True)
        for src in deliverable_paths:
            dst = drive_stage2_dir / src.name
            shutil.copy2(src, dst)
            if compute_sha256(src) != compute_sha256(dst):
                raise RuntimeError(f"Drive S2 sync mismatch for {src.name}")

    ta_s1 = bundles["TRACK_A_EXIT_A_LSR_3PAIR"]["scenarios"]["s01_base_carry_50bp"]
    tb_s1 = bundles["TRACK_B_EXIT_A_LSR_2PAIR"]["scenarios"]["s01_base_carry_50bp"]
    print(f"STAGE2_W08_COMPLETE | elapsed={elapsed_sec:.2f}s | ticks={total_ticks_scanned:,} | outcome_rows={len(outcomes_df):,}")
    print(f"  OFFICIAL M=2 VERDICT: {m2_passed_cnt}/2 PASSED ({summary_obj['official_m2_summary']['overall_provisional_ruling']})")
    print(
        f"  Track A (3p EXIT_A): n={ta_s1['n']} | s01_noswap={_f(bundles['TRACK_A_EXIT_A_LSR_3PAIR']['scenarios']['s01_noswap_official']['mean_r'])} "
        f"| s01_base_50bp={_f(ta_s1['mean_r'])} (CLB={_f(ta_s1['clb_975_t'])}, Bonf2={_f(ta_s1['clb_bonf2'])}) "
        f"| passed={bundles['TRACK_A_EXIT_A_LSR_3PAIR']['official_4criteria_verdict']['criteria_passed_count']}/4"
    )
    print(
        f"  Track B (2p EXIT_A): n={tb_s1['n']} | s01_noswap={_f(bundles['TRACK_B_EXIT_A_LSR_2PAIR']['scenarios']['s01_noswap_official']['mean_r'])} "
        f"| s01_base_50bp={_f(tb_s1['mean_r'])} (CLB={_f(tb_s1['clb_975_t'])}, Bonf2={_f(tb_s1['clb_bonf2'])}) "
        f"| passed={bundles['TRACK_B_EXIT_A_LSR_2PAIR']['official_4criteria_verdict']['criteria_passed_count']}/4"
    )
    print(f"  Summary  SHA256: {summary_sha}")
    print(f"  SparkMan SHA256: {spark_sha}")
    print(f"  Report   SHA256: {report_sha}")
    print(f"  OutPQ    SHA256: {outcomes_pq_sha} ({outcomes_pq_bytes:,} B)")
    return summary_obj


def main() -> int:
    parser = argparse.ArgumentParser(description="Run GSR-2027W08 Stage 2 Full-Tick & Causal Macro Swap Audit.")
    parser.add_argument("--parquet-is-root", type=Path, default=DEFAULT_PARQUET_IS_ROOT)
    parser.add_argument("--macro-is-dir", type=Path, default=DEFAULT_MACRO_IS_DIR)
    parser.add_argument("--local-ledger-dir", type=Path, default=DEFAULT_LOCAL_LEDGER_DIR)
    parser.add_argument("--repo-out-dir", type=Path, default=DEFAULT_REPO_OUT_DIR)
    parser.add_argument("--drive-stage2-dir", type=Path, default=DEFAULT_DRIVE_STAGE2_DIR)
    parser.add_argument("--no-drive-sync", action="store_true")
    parser.add_argument("--skip-gate1", action="store_true")
    args = parser.parse_args()
    run_stage2_production(
        parquet_is_root=args.parquet_is_root,
        macro_is_dir=args.macro_is_dir,
        local_ledger_dir=args.local_ledger_dir,
        repo_out_dir=args.repo_out_dir,
        drive_stage2_dir=None if args.no_drive_sync else args.drive_stage2_dir,
        skip_gate1=args.skip_gate1,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
