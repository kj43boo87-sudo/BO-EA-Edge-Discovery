"""
gsr_audit_core.stress_tests — Block Bootstrap (ProcessPoolExecutor, max_workers=4 default / cap 8),
Friction Stress (+0.0 to +0.3 pip), and Tick Execution Latency Jitter (+0.5s/+1s/+2s/+3s).
"""

from __future__ import annotations

import math
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from gsr_audit_core.contracts import (
    DEFAULT_WORKERS,
    EPS,
    PAYOFF,
    assert_is_only,
    validate_max_workers,
)
from gsr_audit_core.resource_guard import (
    ResourceGuard,
    ResourceLimitBreachError,
    enforce_single_thread_env,
)
from gsr_audit_core.stats_engine import compute_bo_stats


def _bootstrap_worker_init() -> None:
    enforce_single_thread_env(override=True)


def _block_bootstrap_chunk(
    returns: np.ndarray,
    n_iter: int,
    block_size: int,
    seed_int: int,
) -> np.ndarray:
    """
    Execute a chunk of circular moving-block bootstrap resamples in float64.
    Fully deterministic for a given seed_int.
    """
    enforce_single_thread_env(override=True)
    arr = np.asarray(returns, dtype=np.float64)
    n = int(arr.size)
    b = max(1, min(int(block_size), n))
    n_blocks = int(math.ceil(n / b))

    rng = np.random.default_rng(seed_int)
    means = np.empty(n_iter, dtype=np.float64)

    # Circular wrap avoids edge under-weighting
    extended = np.concatenate([arr, arr[: b - 1]]) if b > 1 else arr
    offsets = np.arange(b, dtype=np.int64)

    # Process in moderate sub-batches to keep peak worker RAM tiny
    batch_sz = min(n_iter, max(1, 2_000_000 // max(1, n)))
    pos = 0
    while pos < n_iter:
        cur = min(batch_sz, n_iter - pos)
        starts = rng.integers(0, n, size=(cur, n_blocks), dtype=np.int64)
        idx = (starts[:, :, None] + offsets[None, None, :]).reshape(cur, n_blocks * b)[:, :n]
        samples = extended[idx]
        means[pos : pos + cur] = np.mean(samples, axis=1, dtype=np.float64)
        pos += cur

    return means


def block_bootstrap_test(
    returns: np.ndarray,
    *,
    n_resamples: int = 10_000,
    block_size: int = 10,
    seed: int = 42,
    max_workers: int = DEFAULT_WORKERS,
    guard: Optional[ResourceGuard] = None,
) -> Dict[str, Any]:
    """
    Run circular moving-block bootstrap (default 10,000 resamples) in float64 using
    ProcessPoolExecutor (default max_workers=4, hard cap 8) with single-thread pinning
    and ResourceGuard fail-closed monitoring.
    """
    enforce_single_thread_env(override=True)
    workers = validate_max_workers(max_workers)
    arr = np.asarray(returns, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        raise ValueError("returns array is empty.")
    if not np.all(np.isfinite(arr)):
        raise ValueError("Non-finite values detected in returns.")
    if n_resamples < 1:
        raise ValueError("n_resamples must be >= 1.")

    b = max(1, min(int(block_size), n))
    obs_mean = float(np.mean(arr, dtype=np.float64))

    own_guard = guard is None
    active_guard = (
        ResourceGuard(label="block_bootstrap", enforce_threads=True) if own_guard else guard
    )
    assert active_guard is not None

    if own_guard:
        active_guard.start_monitor()
    try:
        active_guard.check(stage="bootstrap_start")

        n_chunks = min(workers * 2, n_resamples) if workers > 1 else 1
        base_chunk = n_resamples // n_chunks
        rem = n_resamples % n_chunks
        chunk_sizes = [base_chunk + (1 if i < rem else 0) for i in range(n_chunks)]

        ss = np.random.SeedSequence(int(seed))
        child_seeds = [int(s.generate_state(1, dtype=np.uint64)[0]) for s in ss.spawn(n_chunks)]

        chunk_results: List[Tuple[int, np.ndarray]] = []
        if workers == 1 or n_chunks == 1:
            for idx, (c_n, c_seed) in enumerate(zip(chunk_sizes, child_seeds)):
                active_guard.check(stage=f"bootstrap_chunk_{idx}")
                chunk_results.append((idx, _block_bootstrap_chunk(arr, c_n, b, c_seed)))
        else:
            with ProcessPoolExecutor(
                max_workers=workers,
                initializer=_bootstrap_worker_init,
            ) as executor:
                pending = deque(enumerate(zip(chunk_sizes, child_seeds)))
                in_flight = {}
                try:
                    while pending or in_flight:
                        while pending and len(in_flight) < workers:
                            idx, (c_n, c_seed) = pending[0]
                            active_guard.check_can_submit(stage=f"bootstrap_submit_{idx}")
                            pending.popleft()
                            fut = executor.submit(_block_bootstrap_chunk, arr, c_n, b, c_seed)
                            in_flight[fut] = idx

                        if not in_flight:
                            break

                        done, _ = wait(in_flight.keys(), timeout=0.05, return_when=FIRST_COMPLETED)
                        active_guard.raise_if_breached()
                        for fut in done:
                            idx = in_flight.pop(fut)
                            chunk_results.append((idx, fut.result()))
                        if done:
                            active_guard.check(stage="bootstrap_after_complete", halt_on_warning=bool(pending))
                except ResourceLimitBreachError:
                    active_guard.signal_stop()
                    for f_rem in list(in_flight.keys()):
                        f_rem.cancel()
                    raise

        chunk_results.sort(key=lambda t: t[0])
        boot_means = np.concatenate([res for _, res in chunk_results])
    finally:
        if own_guard:
            active_guard.stop_monitor()

    ci_lower_975 = float(np.percentile(boot_means, 2.5))
    ci_upper_975 = float(np.percentile(boot_means, 97.5))
    boot_mean = float(np.mean(boot_means, dtype=np.float64))
    boot_se = float(np.std(boot_means, ddof=1, dtype=np.float64)) if n_resamples > 1 else 0.0
    p_val_le_zero = float(np.mean(boot_means <= 0.0, dtype=np.float64))

    return {
        "n_observations": n,
        "n_resamples": int(n_resamples),
        "block_size": b,
        "seed": int(seed),
        "max_workers": workers,
        "mean_observed": obs_mean,
        "bootstrap_mean": boot_mean,
        "bootstrap_se": boot_se,
        "ci_lower_975": ci_lower_975,
        "ci_upper_975": ci_upper_975,
        "p_value_le_zero": p_val_le_zero,
        "beats_zero_ci_975": bool(ci_lower_975 > 0.0),
    }


def friction_stress_test(
    diff_pips: np.ndarray,
    *,
    friction_levels: Sequence[float] = (0.0, 0.1, 0.2, 0.3),
    payoff: float = PAYOFF,
    eps: float = EPS,
) -> Dict[str, Any]:
    """
    Evaluate BO performance under +0.0 to +0.3 pip adverse execution friction.
    """
    arr = np.asarray(diff_pips, dtype=np.float64).ravel()
    levels_out: Dict[str, Dict[str, Any]] = {}
    surviving_raw: List[float] = []
    surviving_clb_t: List[float] = []

    for fp in friction_levels:
        fp_f = float(fp)
        key = f"friction_{fp_f:.1f}pip"
        st = compute_bo_stats(arr, friction_pips=fp_f, payoff=payoff, eps=eps)
        levels_out[key] = st
        if st["beats_be_raw"]:
            surviving_raw.append(fp_f)
        if st["beats_be_clb975_t"]:
            surviving_clb_t.append(fp_f)

    return {
        "friction_levels": [float(x) for x in friction_levels],
        "results": levels_out,
        "surviving_levels_raw": surviving_raw,
        "surviving_levels_clb975_t": surviving_clb_t,
        "survives_all_raw": len(surviving_raw) == len(friction_levels),
        "survives_all_clb975_t": len(surviving_clb_t) == len(friction_levels),
    }


def tick_latency_jitter_test(
    entry_ts_ms: np.ndarray,
    expiry_ts_ms: np.ndarray,
    directions: np.ndarray,
    tick_ts_ms: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    *,
    pip_size: float,
    jitter_seconds: Sequence[float] = (0.0, 0.5, 1.0, 2.0, 3.0),
    price_mode: str = "mid",
    shift_expiry: bool = True,
    payoff: float = PAYOFF,
    eps: float = EPS,
) -> Dict[str, Any]:
    """
    Evaluate sensitivity to tick execution delay jitter (+0.5s / +1s / +2s / +3s).
    Strictly enforces assert_is_only on both signal and tick timestamps and uses float64.

    Execution quote lookup at time T uses the latest available tick with tick_ts <= T
    (no future tick lookahead).
    - price_mode == "mid": uses (bid + ask) / 2.0 for both entry and expiry.
    - price_mode == "bid_ask": LONG enters at Ask / exits at Bid; SHORT enters at Bid / exits at Ask.
    """
    e_ts = np.asarray(entry_ts_ms, dtype=np.int64).ravel()
    x_ts = np.asarray(expiry_ts_ms, dtype=np.int64).ravel()
    dirs = np.asarray(directions, dtype=np.int8).ravel()
    t_ts = np.asarray(tick_ts_ms, dtype=np.int64).ravel()
    t_bid = np.asarray(tick_bid, dtype=np.float64).ravel()
    t_ask = np.asarray(tick_ask, dtype=np.float64).ravel()

    if not (e_ts.size == x_ts.size == dirs.size):
        raise ValueError("entry_ts_ms, expiry_ts_ms, and directions must have equal length.")
    if not (t_ts.size == t_bid.size == t_ask.size) or t_ts.size == 0:
        raise ValueError("tick arrays must be non-empty and equal length.")
    if price_mode not in ("mid", "bid_ask"):
        raise ValueError(f"Unsupported price_mode={price_mode}; expected 'mid' or 'bid_ask'.")

    assert_is_only(e_ts, context="tick_latency_jitter:entry_ts")
    assert_is_only(x_ts, context="tick_latency_jitter:expiry_ts")
    assert_is_only(t_ts, context="tick_latency_jitter:tick_ts")

    if not bool(np.all(t_ts[:-1] <= t_ts[1:])):
        raise ValueError("tick_ts_ms must be sorted in non-decreasing chronological order.")

    t_mid = 0.5 * (t_bid + t_ask)
    results: Dict[str, Dict[str, Any]] = {}

    for j_sec in jitter_seconds:
        delta_ms = int(round(float(j_sec) * 1000.0))
        q_entry_ts = e_ts + delta_ms
        q_expiry_ts = (x_ts + delta_ms) if shift_expiry else x_ts
        assert_is_only(q_entry_ts, context=f"tick_latency_jitter:+{j_sec}s_entry")
        assert_is_only(q_expiry_ts, context=f"tick_latency_jitter:+{j_sec}s_expiry")

        idx_e = np.searchsorted(t_ts, q_entry_ts, side="right") - 1
        idx_x = np.searchsorted(t_ts, q_expiry_ts, side="right") - 1
        valid = (idx_e >= 0) & (idx_x >= 0)

        valid_e = idx_e[valid]
        valid_x = idx_x[valid]
        valid_dirs = dirs[valid].astype(np.float64)

        if price_mode == "mid":
            entry_px = t_mid[valid_e]
            expiry_px = t_mid[valid_x]
        else:
            is_long = valid_dirs > 0.0
            entry_px = np.where(is_long, t_ask[valid_e], t_bid[valid_e])
            expiry_px = np.where(is_long, t_bid[valid_x], t_ask[valid_x])

        diff_pips = ((expiry_px - entry_px) * valid_dirs) / float(pip_size)
        st = compute_bo_stats(diff_pips, friction_pips=0.0, payoff=payoff, eps=eps)
        st["jitter_sec"] = float(j_sec)
        st["unmatched_quotes"] = int(np.sum(~valid))
        results[f"jitter_+{float(j_sec):.1f}s"] = st

    return {
        "price_mode": price_mode,
        "shift_expiry": shift_expiry,
        "jitter_seconds": [float(s) for s in jitter_seconds],
        "results": results,
    }
