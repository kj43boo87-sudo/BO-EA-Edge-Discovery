"""
gsr_audit_core.stats_engine — EPS=1e-9 BO outcome classification, Newey-West HAC 97.5% CLB
(Normal z & Student-t), and Non-Cumulative 3D Disjoint Marginals with PSEUDO_PLATEAU_WARNING.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
from scipy import stats

from gsr_audit_core.contracts import BREAKEVEN_WR, EPS, PAYOFF, PAYOFF_LOSS


def classify_bo_outcomes(
    net_pips: np.ndarray,
    *,
    eps: float = EPS,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    Classify BO trade outcomes in float64 using permanent EPS=1e-9 rule:
      - WIN:  net_pips > eps
      - DRAW: abs(net_pips) <= eps  (strictly treated as LOSE)
      - LOSE: ~wins_mask (includes strict loss < -eps and all draws)
    """
    arr = np.asarray(net_pips, dtype=np.float64)
    if arr.ndim != 1:
        arr = arr.ravel()
    if arr.size > 0 and not np.all(np.isfinite(arr)):
        raise ValueError("Non-finite value (NaN/Inf) detected in net_pips.")

    eps_f = float(eps)
    wins_mask = arr > eps_f
    draws_mask = np.abs(arr) <= eps_f
    losses_mask = ~wins_mask
    return wins_mask, draws_mask, losses_mask


def select_nw_lag(n: int, min_lag: int = 5) -> int:
    """
    Newey-West automatic bandwidth L = floor(4 * (n / 100)^(2/9)),
    floored at min_lag (5) and capped at n - 1.
    """
    if n <= 1:
        return 0
    l_nw = int(math.floor(4.0 * ((n / 100.0) ** (2.0 / 9.0))))
    return min(n - 1, max(int(min_lag), l_nw))


def newey_west_hac_se(
    x: np.ndarray,
    max_lag: Optional[int] = None,
) -> Tuple[float, int]:
    """
    Compute Newey-West HAC standard error of the sample mean in float64
    using the Bartlett kernel with non-negative long-run variance safeguard.
    """
    arr = np.asarray(x, dtype=np.float64).ravel()
    n = int(arr.size)
    if n <= 1:
        return float("nan"), 0
    if not np.all(np.isfinite(arr)):
        raise ValueError("Non-finite value detected in newey_west_hac_se input.")

    lag_used = select_nw_lag(n) if max_lag is None else min(int(max_lag), n - 1)
    lag_used = max(0, lag_used)

    mu = float(np.mean(arr, dtype=np.float64))
    u = arr - mu
    gamma0 = float(np.dot(u, u) / n)
    lrv = gamma0
    for lag in range(1, lag_used + 1):
        weight = 1.0 - (lag / (lag_used + 1.0))
        gamma_l = float(np.dot(u[lag:], u[:-lag]) / n)
        lrv += 2.0 * weight * gamma_l

    if lrv < 0.0:
        lrv = gamma0
    se = math.sqrt(max(lrv, 0.0) / n)
    return se, lag_used


def compute_hac_clb_975(
    x: np.ndarray,
    *,
    max_lag: Optional[int] = None,
    confidence_one_sided: float = 0.975,
) -> Dict[str, Any]:
    """
    Compute sample mean, Newey-West HAC SE, and 97.5% one-sided confidence lower bounds
    using BOTH Normal z and Student-t critical values.
    """
    arr = np.asarray(x, dtype=np.float64).ravel()
    n = int(arr.size)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "se_hac": None,
            "nw_lag": 0,
            "z_crit": None,
            "t_crit": None,
            "clb_norm": None,
            "clb_t": None,
        }

    mean_val = float(np.mean(arr, dtype=np.float64))
    se_hac, nw_lag = newey_west_hac_se(arr, max_lag=max_lag)
    z_crit = float(stats.norm.ppf(confidence_one_sided))

    if n >= 2 and not math.isnan(se_hac):
        t_crit = float(stats.t.ppf(confidence_one_sided, df=n - 1))
        clb_norm = mean_val - z_crit * se_hac
        clb_t = mean_val - t_crit * se_hac
    else:
        t_crit = None
        clb_norm = None
        clb_t = None

    return {
        "n": n,
        "mean": mean_val,
        "se_hac": None if math.isnan(se_hac) else se_hac,
        "nw_lag": nw_lag,
        "z_crit": z_crit,
        "t_crit": t_crit,
        "clb_norm": clb_norm,
        "clb_t": clb_t,
    }


def compute_bo_stats(
    diff_pips: np.ndarray,
    *,
    friction_pips: float = 0.0,
    payoff: float = PAYOFF,
    eps: float = EPS,
    max_lag: Optional[int] = None,
    confidence_one_sided: float = 0.975,
) -> Dict[str, Any]:
    """
    Evaluate BO_STANDARD statistics in float64 with strict EPS=1e-9 draw=LOSE rule
    and Newey-West HAC 97.5% one-sided CLB (Normal z & Student-t).
    """
    arr = np.asarray(diff_pips, dtype=np.float64).ravel()
    n = int(arr.size)
    be_wr = 1.0 / float(payoff)
    payoff_win = float(payoff) - 1.0

    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "draws": 0,
            "win_rate": None,
            "breakeven_wr": be_wr,
            "ev": None,
            "se_hac_ev": None,
            "se_hac_wr": None,
            "nw_lag": 0,
            "t_stat_ev": None,
            "clb_975_ev_norm": None,
            "clb_975_ev_t": None,
            "clb_975_wr_norm": None,
            "clb_975_wr_t": None,
            "median_net_pips": None,
            "mean_net_pips": None,
            "beats_be_raw": False,
            "beats_be_clb975_norm": False,
            "beats_be_clb975_t": False,
        }

    net_pips = arr - float(friction_pips)
    wins_mask, draws_mask, _ = classify_bo_outcomes(net_pips, eps=eps)

    wins = int(np.sum(wins_mask))
    draws = int(np.sum(draws_mask))
    losses = n - wins

    w_arr = wins_mask.astype(np.float64)
    ev_arr = np.where(wins_mask, payoff_win, PAYOFF_LOSS).astype(np.float64)

    ev_hac = compute_hac_clb_975(ev_arr, max_lag=max_lag, confidence_one_sided=confidence_one_sided)
    wr_hac = compute_hac_clb_975(w_arr, max_lag=max_lag, confidence_one_sided=confidence_one_sided)

    wr = float(wr_hac["mean"])
    ev = float(ev_hac["mean"])
    se_ev = ev_hac["se_hac"]
    se_wr = wr_hac["se_hac"]
    t_stat = (ev / se_ev) if (se_ev is not None and se_ev > 0.0) else None

    clb_ev_norm = ev_hac["clb_norm"]
    clb_ev_t = ev_hac["clb_t"]
    clb_wr_norm = wr_hac["clb_norm"]
    clb_wr_t = wr_hac["clb_t"]

    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "draws": draws,
        "win_rate": wr,
        "breakeven_wr": be_wr,
        "ev": ev,
        "se_hac_ev": se_ev,
        "se_hac_wr": se_wr,
        "nw_lag": ev_hac["nw_lag"],
        "t_stat_ev": t_stat,
        "clb_975_ev_norm": clb_ev_norm,
        "clb_975_ev_t": clb_ev_t,
        "clb_975_wr_norm": clb_wr_norm,
        "clb_975_wr_t": clb_wr_t,
        "median_net_pips": float(np.median(net_pips)),
        "mean_net_pips": float(np.mean(net_pips, dtype=np.float64)),
        "beats_be_raw": bool(wr > be_wr and ev > 0.0),
        "beats_be_clb975_norm": bool(clb_ev_norm is not None and clb_ev_norm > 0.0),
        "beats_be_clb975_t": bool(clb_ev_t is not None and clb_ev_t > 0.0),
    }


def detect_pseudo_plateau_along_axis(
    df: pd.DataFrame,
    axis_col: str,
    *,
    diff_pips_col: str = "diff_pips",
    ordered_levels: Optional[Sequence[Any]] = None,
    friction_pips: float = 0.0,
    payoff: float = PAYOFF,
    eps: float = EPS,
    min_slice_n: int = 10,
) -> Dict[str, Any]:
    """
    Compare cumulative subsets (<= level_i and >= level_i) against exact non-cumulative
    disjoint incremental slices (== level_i) along one ordered axis.

    Triggers PSEUDO_PLATEAU_WARNING if a cumulative subset appears profitable (cum_ev > 0)
    while its newly added peripheral disjoint slice is unprofitable (slice_ev <= 0, n >= min_slice_n).
    """
    levels = list(ordered_levels) if ordered_levels is not None else sorted(df[axis_col].dropna().unique().tolist())

    disjoint_slices: List[Dict[str, Any]] = []
    cumulative_prefix: List[Dict[str, Any]] = []
    cumulative_suffix: List[Dict[str, Any]] = []
    warnings: List[Dict[str, Any]] = []

    for idx, lvl in enumerate(levels):
        slice_arr = df.loc[df[axis_col] == lvl, diff_pips_col].to_numpy(dtype=np.float64)
        slice_stats = compute_bo_stats(slice_arr, friction_pips=friction_pips, payoff=payoff, eps=eps)
        disjoint_slices.append({"axis": axis_col, "level": lvl, "order_idx": idx, **slice_stats})

        # Cumulative prefix: levels[0..idx]
        prefix_levels = levels[: idx + 1]
        pref_arr = df.loc[df[axis_col].isin(prefix_levels), diff_pips_col].to_numpy(dtype=np.float64)
        pref_stats = compute_bo_stats(pref_arr, friction_pips=friction_pips, payoff=payoff, eps=eps)
        cumulative_prefix.append(
            {
                "axis": axis_col,
                "cumulative_rule": f"<= {lvl}",
                "up_to_level": lvl,
                "order_idx": idx,
                "cum_n": pref_stats["n"],
                "cum_ev": pref_stats["ev"],
                "cum_wr": pref_stats["win_rate"],
                "marginal_slice_n": slice_stats["n"],
                "marginal_slice_ev": slice_stats["ev"],
                "marginal_slice_wr": slice_stats["win_rate"],
            }
        )

        if (
            idx >= 1
            and pref_stats["ev"] is not None
            and slice_stats["ev"] is not None
            and pref_stats["ev"] > 0.0
            and slice_stats["n"] >= min_slice_n
            and slice_stats["ev"] <= 0.0
        ):
            warnings.append(
                {
                    "code": "PSEUDO_PLATEAU_WARNING",
                    "axis": axis_col,
                    "direction": "prefix_cumulative_masking_negative_outer_slice",
                    "level": lvl,
                    "cumulative_ev": pref_stats["ev"],
                    "cumulative_n": pref_stats["n"],
                    "marginal_slice_ev": slice_stats["ev"],
                    "marginal_slice_n": slice_stats["n"],
                }
            )

        # Cumulative suffix: levels[idx..]
        suffix_levels = levels[idx:]
        suff_arr = df.loc[df[axis_col].isin(suffix_levels), diff_pips_col].to_numpy(dtype=np.float64)
        suff_stats = compute_bo_stats(suff_arr, friction_pips=friction_pips, payoff=payoff, eps=eps)
        cumulative_suffix.append(
            {
                "axis": axis_col,
                "cumulative_rule": f">= {lvl}",
                "from_level": lvl,
                "order_idx": idx,
                "cum_n": suff_stats["n"],
                "cum_ev": suff_stats["ev"],
                "cum_wr": suff_stats["win_rate"],
                "marginal_slice_n": slice_stats["n"],
                "marginal_slice_ev": slice_stats["ev"],
                "marginal_slice_wr": slice_stats["win_rate"],
            }
        )

        if (
            idx < len(levels) - 1
            and suff_stats["ev"] is not None
            and slice_stats["ev"] is not None
            and suff_stats["ev"] > 0.0
            and slice_stats["n"] >= min_slice_n
            and slice_stats["ev"] <= 0.0
        ):
            warnings.append(
                {
                    "code": "PSEUDO_PLATEAU_WARNING",
                    "axis": axis_col,
                    "direction": "suffix_cumulative_masking_negative_outer_slice",
                    "level": lvl,
                    "cumulative_ev": suff_stats["ev"],
                    "cumulative_n": suff_stats["n"],
                    "marginal_slice_ev": slice_stats["ev"],
                    "marginal_slice_n": slice_stats["n"],
                }
            )

    return {
        "axis": axis_col,
        "levels": levels,
        "disjoint_slices": disjoint_slices,
        "cumulative_prefix": cumulative_prefix,
        "cumulative_suffix": cumulative_suffix,
        "pseudo_plateau_warning": len(warnings) > 0,
        "warnings": warnings,
    }


def compute_disjoint_3d_marginals(
    df: pd.DataFrame,
    dim_cols: Tuple[str, str, str],
    *,
    diff_pips_col: str = "diff_pips",
    ordered_levels_map: Optional[Dict[str, Sequence[Any]]] = None,
    friction_pips: float = 0.0,
    payoff: float = PAYOFF,
    eps: float = EPS,
    min_cell_n: int = 30,
    min_slice_n: int = 10,
) -> Dict[str, Any]:
    """
    Compute non-cumulative 3D disjoint cells, 1D disjoint marginal slices along all 3 axes,
    and automatic PSEUDO_PLATEAU_WARNING detection (cumulative illusion vs incremental slice loss).
    """
    if len(dim_cols) != 3:
        raise ValueError(f"dim_cols must specify exactly 3 dimensions, got {dim_cols}")

    c1, c2, c3 = dim_cols
    cells_3d: List[Dict[str, Any]] = []
    for key, grp in df.groupby([c1, c2, c3], sort=True, observed=True):
        k1, k2, k3 = key
        arr = grp[diff_pips_col].to_numpy(dtype=np.float64)
        st = compute_bo_stats(arr, friction_pips=friction_pips, payoff=payoff, eps=eps)
        cells_3d.append(
            {
                c1: k1,
                c2: k2,
                c3: k3,
                "is_valid_cell_n": st["n"] >= min_cell_n,
                **st,
            }
        )

    axis_audits: Dict[str, Dict[str, Any]] = {}
    all_warnings: List[Dict[str, Any]] = []
    for col in dim_cols:
        lvl_override = ordered_levels_map.get(col) if ordered_levels_map else None
        audit = detect_pseudo_plateau_along_axis(
            df,
            col,
            diff_pips_col=diff_pips_col,
            ordered_levels=lvl_override,
            friction_pips=friction_pips,
            payoff=payoff,
            eps=eps,
            min_slice_n=min_slice_n,
        )
        axis_audits[col] = audit
        all_warnings.extend(audit["warnings"])

    valid_cells = [c for c in cells_3d if c["is_valid_cell_n"]]
    positive_valid_cells = [c for c in valid_cells if c["beats_be_raw"]]
    clb_positive_valid_cells = [c for c in valid_cells if c["beats_be_clb975_t"]]

    return {
        "dim_cols": list(dim_cols),
        "total_cells_3d": len(cells_3d),
        "valid_cells_n_ge_min": len(valid_cells),
        "positive_valid_cells": len(positive_valid_cells),
        "clb975_t_positive_valid_cells": len(clb_positive_valid_cells),
        "pseudo_plateau_warning": len(all_warnings) > 0,
        "warning_codes": ["PSEUDO_PLATEAU_WARNING"] if all_warnings else [],
        "warnings": all_warnings,
        "cells_3d": cells_3d,
        "marginals_1d": axis_audits,
    }
