"""
gsr_audit_core.contracts — Immutable numeric contracts and OOS physical guards.

DO NOT MODIFY without explicit Master_Director order and Champ independent audit sign-off.
"""

from __future__ import annotations

from typing import Dict, Final, Iterable, Optional, Union

import numpy as np
import pandas as pd

# =============================================================================
# Immutable Core Constants
# =============================================================================
PAYOFF: Final[float] = 1.85
PAYOFF_WIN: Final[float] = PAYOFF - 1.0  # 0.85
PAYOFF_LOSS: Final[float] = -1.0
BREAKEVEN_WR: Final[float] = 1.0 / PAYOFF  # 0.5405405405405406
EPS: Final[float] = 1e-9

IS_START_UTC: Final[str] = "2015-01-01T00:00:00Z"
IS_START_MS: Final[int] = 1420070400000  # 2015-01-01 00:00:00 UTC
OOS_START_UTC: Final[str] = "2022-01-01T00:00:00Z"
OOS_START_MS: Final[int] = 1640995200000  # 2022-01-01 00:00:00 UTC

DEFAULT_WORKERS: Final[int] = 4
HARD_MAX_WORKERS: Final[int] = 8

# Canonical GiB (1024^3 bytes) memory limits (CR-01 remediation)
WARNING_PROCESS_TREE_RAM_GIB: Final[float] = 22.0
MAX_PROCESS_TREE_RAM_GIB: Final[float] = 24.0
MIN_SYSTEM_AVAIL_RAM_GIB: Final[float] = 10.0

# Legacy aliases retained for import compatibility (strictly identical GiB values)
MAX_PROCESS_TREE_RAM_GB: Final[float] = MAX_PROCESS_TREE_RAM_GIB
MIN_SYSTEM_AVAIL_RAM_GB: Final[float] = MIN_SYSTEM_AVAIL_RAM_GIB

FORCED_THREAD_ENV: Final[Dict[str, str]] = {
    "OMP_NUM_THREADS": "1",
    "OPENBLAS_NUM_THREADS": "1",
    "MKL_NUM_THREADS": "1",
    "NUMEXPR_NUM_THREADS": "1",
    "PYARROW_NUM_THREADS": "1",
}

PIP_SIZES: Final[Dict[str, float]] = {
    "AUDJPY": 0.01,
    "EURUSD": 0.0001,
    "USDJPY": 0.01,
}


def validate_max_workers(max_workers: Optional[int]) -> int:
    """Validate worker count against [1, HARD_MAX_WORKERS], defaulting to DEFAULT_WORKERS."""
    workers = DEFAULT_WORKERS if max_workers is None else int(max_workers)
    if workers < 1 or workers > HARD_MAX_WORKERS:
        raise ValueError(
            f"max_workers={workers} violates hard policy [1, {HARD_MAX_WORKERS}] "
            f"(default={DEFAULT_WORKERS})."
        )
    return workers


def series_to_epoch_ms(ts: pd.Series) -> pd.Series:
    """
    Convert a pandas datetime Series to UTC int64 epoch milliseconds strictly using
    pandas 3.1.2 compatible ts.dt.as_unit('ms').astype('int64').
    """
    if not isinstance(ts, pd.Series):
        ts = pd.Series(ts)
    if ts.dt.tz is None:
        ts_utc = ts.dt.tz_localize("UTC")
    else:
        ts_utc = ts.dt.tz_convert("UTC")
    return ts_utc.dt.as_unit("ms").astype("int64")


def assert_is_only(
    ts_ms: Union[int, np.integer, np.ndarray, pd.Series, pd.Index, Iterable[int]],
    *,
    allow_pre_is: bool = True,
    context: str = "",
) -> None:
    """
    Hard OOS barrier guard. Raises RuntimeError immediately if ANY timestamp
    meets or exceeds OOS_START_MS (1640995200000 == 2022-01-01T00:00:00Z),
    or if non-finite / NaN timestamps are detected.
    """
    prefix = f"[{context}] " if context else ""

    if isinstance(ts_ms, (int, np.integer)):
        val = int(ts_ms)
        if val >= OOS_START_MS:
            raise RuntimeError(
                f"{prefix}OOS CONTAMINATION BLOCKED: timestamp_ms={val} >= OOS_START_MS={OOS_START_MS}."
            )
        if not allow_pre_is and val < IS_START_MS:
            raise RuntimeError(
                f"{prefix}PRE-IS TIMESTAMP BLOCKED: timestamp_ms={val} < IS_START_MS={IS_START_MS}."
            )
        return

    if isinstance(ts_ms, (float, np.floating)):
        if not np.isfinite(ts_ms):
            raise RuntimeError(f"{prefix}Non-finite timestamp detected in assert_is_only.")
        val = int(ts_ms)
        if val >= OOS_START_MS:
            raise RuntimeError(
                f"{prefix}OOS CONTAMINATION BLOCKED: timestamp_ms={val} >= OOS_START_MS={OOS_START_MS}."
            )
        if not allow_pre_is and val < IS_START_MS:
            raise RuntimeError(
                f"{prefix}PRE-IS TIMESTAMP BLOCKED: timestamp_ms={val} < IS_START_MS={IS_START_MS}."
            )
        return

    arr = np.asarray(ts_ms)
    if arr.size == 0:
        return

    if np.issubdtype(arr.dtype, np.floating):
        if not np.all(np.isfinite(arr)):
            raise RuntimeError(f"{prefix}NaN/Inf timestamp detected in assert_is_only.")
        arr_i64 = arr.astype(np.int64)
    elif np.issubdtype(arr.dtype, np.integer):
        arr_i64 = arr.astype(np.int64, copy=False)
    else:
        if pd.isna(arr).any():
            raise RuntimeError(f"{prefix}Missing/NaN timestamp detected in assert_is_only.")
        arr_i64 = arr.astype(np.int64)

    oos_mask = arr_i64 >= OOS_START_MS
    if bool(np.any(oos_mask)):
        breach_count = int(np.sum(oos_mask))
        first_breach = int(arr_i64[oos_mask][0])
        raise RuntimeError(
            f"{prefix}OOS CONTAMINATION BLOCKED: detected {breach_count} timestamp(s) "
            f">= OOS_START_MS={OOS_START_MS} (first={first_breach})."
        )

    if not allow_pre_is:
        pre_mask = arr_i64 < IS_START_MS
        if bool(np.any(pre_mask)):
            pre_count = int(np.sum(pre_mask))
            first_pre = int(arr_i64[pre_mask][0])
            raise RuntimeError(
                f"{prefix}PRE-IS TIMESTAMP BLOCKED: detected {pre_count} timestamp(s) "
                f"< IS_START_MS={IS_START_MS} (first={first_pre})."
            )
