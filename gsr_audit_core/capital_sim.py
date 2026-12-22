"""
gsr_audit_core.capital_sim — Unified Capital Curve Simulator for BO_STANDARD & FX_EXPANSION.

Implements CR-03 / CR-03B / CR-03C Remediation
(Orders GSR-INFRA-20261220-01R3 & GSR-INFRA-20261222-01R4):
- CR-03: Strict input validation (NaN, Inf, non-bool flags, invalid directions, negative spread,
  non-positive SL/TP), contradictory SL/exit rejection, and insufficient balance / post-ruin auto-halt.
- CR-03B: Strict _validate_strict_bool() applied to ALL boolean config arguments
  (is_wins_mask, allow_gap_slippage, negative_balance_protection) so non-bools like "False"/"True"/0/1/None
  are immediately rejected with ValueError instead of implicit truthy coercion.
- CR-03C: Explicit structural separation between:
  * audit_mode="OFFICIAL_AUDIT" (default): forbids negative_balance_protection=False with ValueError,
    guarantees equity >= 0 and max_dd_pct <= 100.0%, sets eligible_for_official_audit=True.
  * audit_mode="STRESS_NEGATIVE_BALANCE": explicitly permits negative_balance_protection=False for
    reference-only gap/loss stress testing, always sets eligible_for_official_audit=False.
  * Always records pre-protection theoretical loss evidence: theoretical_uncapped_loss_jpy,
    theoretical_uncapped_pnl_jpy, theoretical_uncapped_final_balance_jpy,
    theoretical_uncapped_min_balance_jpy, total_negative_balance_clipped_jpy,
    negative_balance_clip_events_count.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any, Dict, Final, List, Literal, Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import EPS, PAYOFF
from gsr_audit_core.stats_engine import classify_bo_outcomes

AuditMode = Literal["OFFICIAL_AUDIT", "STRESS_NEGATIVE_BALANCE"]
VALID_AUDIT_MODES: Final[Tuple[str, ...]] = ("OFFICIAL_AUDIT", "STRESS_NEGATIVE_BALANCE")


def _validate_finite_float(
    val: Any,
    name: str,
    *,
    strictly_positive: bool = False,
    non_negative: bool = False,
) -> float:
    if isinstance(val, (bool, np.bool_)):
        raise ValueError(f"Invalid numeric value for '{name}': boolean {val!r} is not allowed.")
    if val is None:
        raise ValueError(f"Invalid numeric value for '{name}': None is not allowed.")
    try:
        if pd.isna(val):
            raise ValueError(f"Invalid numeric value for '{name}': NaN/NA is not allowed.")
    except (TypeError, ValueError) as exc:
        if isinstance(exc, ValueError) and "NaN/NA" in str(exc):
            raise
    try:
        f = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid numeric value for '{name}': {val!r}") from exc
    if not math.isfinite(f):
        raise ValueError(f"Non-finite value (NaN/Inf) for '{name}': {val!r}")
    if strictly_positive and f <= 0.0:
        raise ValueError(f"'{name}' must be > 0, got {f}")
    if non_negative and f < 0.0:
        raise ValueError(f"'{name}' must be >= 0, got {f}")
    return f


def _validate_strict_bool(val: Any, name: str) -> bool:
    if isinstance(val, (bool, np.bool_)):
        return bool(val)
    raise ValueError(
        f"Invalid boolean value for '{name}': expected strict bool/np.bool_, got {type(val).__name__} ({val!r})."
    )


def _validate_audit_mode(val: Any) -> AuditMode:
    if not isinstance(val, str) or val not in VALID_AUDIT_MODES:
        raise ValueError(
            f"Invalid 'audit_mode': expected one of {VALID_AUDIT_MODES}, got {type(val).__name__} ({val!r})."
        )
    return val  # type: ignore[return-value]


def _validate_direction(val: Any) -> int:
    if isinstance(val, (bool, np.bool_)):
        raise ValueError(f"Invalid 'direction': boolean {val!r} is not allowed; expected +1 or -1.")
    f = _validate_finite_float(val, "direction")
    if f not in (1.0, -1.0):
        raise ValueError(f"Invalid 'direction': expected +1 or -1, got {val!r}")
    return int(f)


def _compute_equity_metrics(
    pnl_jpy: np.ndarray,
    *,
    initial_capital_jpy: float,
    max_dd_limit_pct: float,
    total_input_trades: int,
    skipped_insufficient_balance_trades: int,
    stopped_insufficient_balance: bool,
    halt_trade_index: Optional[int],
    negative_balance_protection: bool = True,
) -> Dict[str, Any]:
    pnl = np.asarray(pnl_jpy, dtype=np.float64).ravel()
    executed = int(pnl.size)
    init_cap = float(initial_capital_jpy)

    equity = np.empty(executed + 1, dtype=np.float64)
    equity[0] = init_cap
    cur = init_cap
    for i in range(executed):
        cur = cur + float(pnl[i])
        if negative_balance_protection and cur < 0.0:
            cur = 0.0
        equity[i + 1] = cur

    running_peak = np.maximum.accumulate(equity)
    dd_jpy = running_peak - equity
    with np.errstate(divide="ignore", invalid="ignore"):
        dd_pct = np.where(running_peak > 0.0, (dd_jpy / running_peak) * 100.0, 0.0)

    max_dd_jpy = float(np.max(dd_jpy)) if equity.size > 0 else 0.0
    max_dd_pct = float(np.max(dd_pct)) if equity.size > 0 else 0.0
    if negative_balance_protection and max_dd_pct > 100.0 + 1e-9:
        raise RuntimeError(f"Structural invariant violated: max_dd_pct={max_dd_pct:.6f}% > 100.0%.")
    max_dd_pct = min(max_dd_pct, 100.0) if negative_balance_protection else max_dd_pct

    max_streak = 0
    cur_streak = 0
    for val in pnl:
        if val <= 0.0:
            cur_streak += 1
            if cur_streak > max_streak:
                max_streak = cur_streak
        else:
            cur_streak = 0

    gross_profit = float(np.sum(pnl[pnl > 0.0], dtype=np.float64)) if executed > 0 else 0.0
    gross_loss = float(-np.sum(pnl[pnl < 0.0], dtype=np.float64)) if executed > 0 else 0.0
    if gross_loss > 0.0:
        pf: Optional[float] = gross_profit / gross_loss
    elif gross_profit > 0.0:
        pf = None
    else:
        pf = 0.0

    final_cap = float(equity[-1])
    net_profit = final_cap - init_cap
    ret_pct = (net_profit / init_cap) * 100.0 if init_cap > 0.0 else 0.0

    return {
        "total_input_trades": int(total_input_trades),
        "executed_trades": executed,
        "skipped_insufficient_balance_trades": int(skipped_insufficient_balance_trades),
        "stopped_insufficient_balance": bool(stopped_insufficient_balance),
        "halt_trade_index": halt_trade_index,
        "n_trades": executed,
        "initial_capital_jpy": init_cap,
        "final_capital_jpy": final_cap,
        "net_profit_jpy": net_profit,
        "return_pct": ret_pct,
        "expectancy_jpy": float(np.mean(pnl, dtype=np.float64)) if executed > 0 else 0.0,
        "gross_profit_jpy": gross_profit,
        "gross_loss_jpy": gross_loss,
        "profit_factor": pf,
        "max_dd_jpy": max_dd_jpy,
        "max_dd_pct": max_dd_pct,
        "max_dd_limit_pct": float(max_dd_limit_pct),
        "dd_within_limit": bool(max_dd_pct <= float(max_dd_limit_pct)),
        "max_losing_streak": int(max_streak),
        "ruined": bool(stopped_insufficient_balance or np.any(equity <= 0.0)),
        "equity_curve_jpy": equity.tolist(),
    }


def simulate_bo_standard(
    net_pips_or_wins: Sequence[Any] | np.ndarray,
    *,
    is_wins_mask: bool = False,
    stake_jpy: float = 1_000.0,
    initial_capital_jpy: float = 50_000.0,
    payoff: float = PAYOFF,
    eps: float = EPS,
    max_dd_limit_pct: float = 25.0,
) -> Dict[str, Any]:
    """
    Simulate BO_STANDARD capital curve with fixed 1,000 JPY stake on 50,000 JPY capital scale.
    Strictly validates all config & trade inputs and automatically halts when balance < stake_jpy or <= 0.
    """
    is_wins_flag = _validate_strict_bool(is_wins_mask, "is_wins_mask")
    init_cap = _validate_finite_float(initial_capital_jpy, "initial_capital_jpy", strictly_positive=True)
    stake = _validate_finite_float(stake_jpy, "stake_jpy", strictly_positive=True)
    payoff_f = _validate_finite_float(payoff, "payoff", strictly_positive=True)
    if payoff_f <= 1.0:
        raise ValueError(f"'payoff' must be > 1.0, got {payoff_f}")
    eps_f = _validate_finite_float(eps, "eps", non_negative=True)
    dd_lim = _validate_finite_float(max_dd_limit_pct, "max_dd_limit_pct", strictly_positive=True)

    raw_list = list(net_pips_or_wins) if not isinstance(net_pips_or_wins, np.ndarray) else net_pips_or_wins
    total_input = int(len(raw_list))

    if is_wins_flag:
        if isinstance(raw_list, np.ndarray) and raw_list.dtype == np.bool_:
            wins_all = raw_list.ravel()
        else:
            wins_all = np.array(
                [_validate_strict_bool(v, f"wins_mask[{i}]") for i, v in enumerate(raw_list)],
                dtype=bool,
            )
        draws_all = np.zeros(total_input, dtype=bool)
    else:
        vals = np.array(
            [_validate_finite_float(v, f"net_pips[{i}]") for i, v in enumerate(raw_list)],
            dtype=np.float64,
        )
        wins_all, draws_all, _ = classify_bo_outcomes(vals, eps=eps_f)

    win_pnl = stake * (payoff_f - 1.0)
    loss_pnl = -stake

    equity_cur = init_cap
    executed_pnl: List[float] = []
    wins = 0
    losses = 0
    draws = 0
    stopped_insufficient = False
    halt_idx: Optional[int] = None
    skipped = 0

    for i in range(total_input):
        if equity_cur <= 0.0 or equity_cur + eps_f < stake:
            stopped_insufficient = True
            if halt_idx is None:
                halt_idx = i
            skipped = total_input - i
            break

        is_win = bool(wins_all[i])
        is_draw = bool(draws_all[i])
        pnl_i = win_pnl if is_win else loss_pnl
        if is_win:
            wins += 1
        else:
            losses += 1
            if is_draw:
                draws += 1

        equity_cur += pnl_i
        executed_pnl.append(pnl_i)

    pnl_arr = np.asarray(executed_pnl, dtype=np.float64)
    metrics = _compute_equity_metrics(
        pnl_arr,
        initial_capital_jpy=init_cap,
        max_dd_limit_pct=dd_lim,
        total_input_trades=total_input,
        skipped_insufficient_balance_trades=skipped,
        stopped_insufficient_balance=stopped_insufficient,
        halt_trade_index=halt_idx,
        negative_balance_protection=True,
    )
    executed = int(pnl_arr.size)

    return {
        "mode": "BO_STANDARD",
        "audit_mode": "OFFICIAL_AUDIT",
        "eligible_for_official_audit": True,
        "stake_jpy": stake,
        "payoff": payoff_f,
        "wins": wins,
        "losses": losses,
        "draws": draws,
        "win_rate": (wins / executed) if executed > 0 else 0.0,
        **metrics,
    }


def simulate_fx_expansion(
    trades: Union[pd.DataFrame, Sequence[Dict[str, Any]]],
    *,
    initial_capital_jpy: float = 50_000.0,
    max_risk_per_trade_jpy: float = 1_000.0,
    risk_pct_cap: Optional[float] = None,
    min_balance_jpy: Optional[float] = None,
    max_dd_limit_pct: float = 25.0,
    allow_gap_slippage: bool = False,
    negative_balance_protection: bool = True,
    audit_mode: AuditMode = "OFFICIAL_AUDIT",
    eps: float = EPS,
) -> Dict[str, Any]:
    """
    Simulate FX_EXPANSION capital curve on the same 50,000 JPY / max DD <= 25% scale.

    CR-03 / CR-03B / CR-03C Hard Rules:
    1. Strict config & trade validation: ALL bool settings (allow_gap_slippage,
       negative_balance_protection) and trade flags (hit_sl, hit_tp) are validated via
       _validate_strict_bool(); NaN/Inf/non-bool/negative spread/non-positive SL&TP -> ValueError.
    2. Explicit audit_mode separation:
       - "OFFICIAL_AUDIT" (default): forbids negative_balance_protection=False with ValueError,
         guarantees equity >= 0 and max_dd_pct <= 100.0%, outputs eligible_for_official_audit=True.
       - "STRESS_NEGATIVE_BALANCE": explicitly permits negative_balance_protection=False for
         reference-only stress testing, always outputs eligible_for_official_audit=False.
    3. Pre-protection theoretical loss evidence is ALWAYS recorded (theoretical_uncapped_loss_jpy,
       theoretical_uncapped_pnl_jpy, theoretical_uncapped_final_balance_jpy,
       theoretical_uncapped_min_balance_jpy, total_negative_balance_clipped_jpy,
       negative_balance_clip_events_count).
    4. Contradictory SL/exit guard & conservative same-bar SL-first penalty.
    5. Insufficient balance / ruin stop: halts when equity <= 0 or equity < min_balance_jpy.
    """
    mode_checked = _validate_audit_mode(audit_mode)
    gap_allowed = _validate_strict_bool(allow_gap_slippage, "allow_gap_slippage")
    nbp_enabled = _validate_strict_bool(negative_balance_protection, "negative_balance_protection")

    if mode_checked == "OFFICIAL_AUDIT" and not nbp_enabled:
        raise ValueError(
            "negative_balance_protection=False is prohibited when audit_mode='OFFICIAL_AUDIT'. "
            "Explicitly specify audit_mode='STRESS_NEGATIVE_BALANCE' for non-official stress testing."
        )

    eligible_for_official = mode_checked == "OFFICIAL_AUDIT"

    init_cap = _validate_finite_float(initial_capital_jpy, "initial_capital_jpy", strictly_positive=True)
    max_risk_jpy = _validate_finite_float(max_risk_per_trade_jpy, "max_risk_per_trade_jpy", strictly_positive=True)
    dd_lim = _validate_finite_float(max_dd_limit_pct, "max_dd_limit_pct", strictly_positive=True)
    eps_f = _validate_finite_float(eps, "eps", non_negative=True)
    if risk_pct_cap is not None:
        rpc = _validate_finite_float(risk_pct_cap, "risk_pct_cap", strictly_positive=True)
        if rpc > 1.0:
            raise ValueError(f"'risk_pct_cap' must be in (0, 1], got {rpc}")
    else:
        rpc = None
    min_bal = (
        _validate_finite_float(min_balance_jpy, "min_balance_jpy", strictly_positive=True)
        if min_balance_jpy is not None
        else max_risk_jpy
    )

    if isinstance(trades, pd.DataFrame):
        records: List[Dict[str, Any]] = trades.to_dict(orient="records")
    else:
        records = [dict(r) for r in trades]

    total_input = len(records)
    if total_input == 0:
        metrics = _compute_equity_metrics(
            np.array([], dtype=np.float64),
            initial_capital_jpy=init_cap,
            max_dd_limit_pct=dd_lim,
            total_input_trades=0,
            skipped_insufficient_balance_trades=0,
            stopped_insufficient_balance=False,
            halt_trade_index=None,
            negative_balance_protection=nbp_enabled,
        )
        return {
            "mode": "FX_EXPANSION",
            "audit_mode": mode_checked,
            "eligible_for_official_audit": eligible_for_official,
            "negative_balance_protection": nbp_enabled,
            "max_risk_per_trade_jpy": max_risk_jpy,
            "allow_gap_slippage": gap_allowed,
            "wins": 0,
            "losses": 0,
            "breakevens": 0,
            "win_rate": 0.0,
            "avg_r": 0.0,
            "mean_spread_pips": 0.0,
            "same_bar_sl_first_count": 0,
            "gap_slippage_trades_count": 0,
            "total_expected_max_loss_jpy": 0.0,
            "total_realized_loss_jpy": 0.0,
            "max_single_trade_expected_loss_jpy": 0.0,
            "max_single_trade_realized_loss_jpy": 0.0,
            "theoretical_uncapped_pnl_jpy": 0.0,
            "theoretical_uncapped_loss_jpy": 0.0,
            "max_single_trade_theoretical_uncapped_loss_jpy": 0.0,
            "theoretical_uncapped_final_balance_jpy": init_cap,
            "theoretical_uncapped_min_balance_jpy": init_cap,
            "total_negative_balance_clipped_jpy": 0.0,
            "negative_balance_clip_events_count": 0,
            **metrics,
        }

    # Pre-validate ALL input rows upfront so malformed/contradictory data is ALWAYS rejected
    validated_rows: List[Dict[str, Any]] = []
    for idx, row in enumerate(records):
        _validate_direction(row.get("direction"))
        sl_pips = _validate_finite_float(row.get("sl_pips"), f"trades[{idx}].sl_pips", strictly_positive=True)
        tp_pips = _validate_finite_float(row.get("tp_pips"), f"trades[{idx}].tp_pips", strictly_positive=True)
        spread_pips = _validate_finite_float(
            row.get("spread_pips", 0.0), f"trades[{idx}].spread_pips", non_negative=True
        )

        has_flags = "hit_sl" in row or "hit_tp" in row
        has_bars = "bar_mae_pips" in row or "bar_mfe_pips" in row
        if has_flags:
            if "hit_sl" not in row or "hit_tp" not in row:
                raise ValueError(f"trades[{idx}] must provide both 'hit_sl' and 'hit_tp'.")
            hit_sl = _validate_strict_bool(row["hit_sl"], f"trades[{idx}].hit_sl")
            hit_tp = _validate_strict_bool(row["hit_tp"], f"trades[{idx}].hit_tp")
        elif has_bars:
            if "bar_mae_pips" not in row or "bar_mfe_pips" not in row:
                raise ValueError(f"trades[{idx}] must provide both 'bar_mae_pips' and 'bar_mfe_pips'.")
            mae_pips = _validate_finite_float(row["bar_mae_pips"], f"trades[{idx}].bar_mae_pips", non_negative=True)
            mfe_pips = _validate_finite_float(row["bar_mfe_pips"], f"trades[{idx}].bar_mfe_pips", non_negative=True)
            hit_sl = mae_pips + spread_pips >= sl_pips - eps_f
            hit_tp = mfe_pips - spread_pips >= tp_pips - eps_f
        else:
            raise ValueError(
                f"trades[{idx}] must provide (hit_sl, hit_tp) or (bar_mae_pips, bar_mfe_pips)."
            )

        exit_pips: Optional[float] = None
        is_gap_slippage = False
        if not hit_sl and not hit_tp:
            if "exit_pips" not in row:
                raise ValueError(
                    f"trades[{idx}] has hit_sl=False and hit_tp=False but is missing 'exit_pips'."
                )
            exit_pips = _validate_finite_float(row["exit_pips"], f"trades[{idx}].exit_pips")
            if exit_pips < -sl_pips - eps_f:
                if not gap_allowed:
                    raise ValueError(
                        f"Contradictory FX input at trades[{idx}]: hit_sl=False and hit_tp=False "
                        f"but exit_pips={exit_pips} < -sl_pips={-sl_pips}. "
                        f"Set allow_gap_slippage=True explicitly if modeling gap/slippage beyond SL."
                    )
                is_gap_slippage = True
            elif exit_pips > tp_pips + eps_f:
                if not gap_allowed:
                    raise ValueError(
                        f"Contradictory FX input at trades[{idx}]: hit_sl=False and hit_tp=False "
                        f"but exit_pips={exit_pips} > tp_pips={tp_pips}. "
                        f"Set allow_gap_slippage=True explicitly if modeling positive gap beyond TP."
                    )
                is_gap_slippage = True

        validated_rows.append(
            {
                "sl_pips": sl_pips,
                "tp_pips": tp_pips,
                "spread_pips": spread_pips,
                "hit_sl": hit_sl,
                "hit_tp": hit_tp,
                "exit_pips": exit_pips,
                "is_gap_slippage": is_gap_slippage,
            }
        )

    equity_cur = init_cap
    theoretical_equity_cur = init_cap
    theoretical_min_balance = init_cap
    theoretical_total_pnl = 0.0
    theoretical_total_loss = 0.0
    max_single_theoretical_loss = 0.0
    total_clipped_jpy = 0.0
    clip_events_count = 0

    pnl_list: List[float] = []
    r_list: List[float] = []
    spreads: List[float] = []
    wins = 0
    losses = 0
    breakevens = 0
    same_bar_sl_first = 0
    gap_slippage_count = 0
    total_expected_max_loss = 0.0
    total_realized_loss = 0.0
    max_single_expected_loss = 0.0
    max_single_realized_loss = 0.0
    stopped_insufficient = False
    halt_idx: Optional[int] = None
    skipped = 0

    for idx, vrow in enumerate(validated_rows):
        if equity_cur <= 0.0 or equity_cur + eps_f < min_bal:
            stopped_insufficient = True
            if halt_idx is None:
                halt_idx = idx
            skipped = total_input - idx
            break

        sl_pips = vrow["sl_pips"]
        tp_pips = vrow["tp_pips"]
        spread_pips = vrow["spread_pips"]
        hit_sl = vrow["hit_sl"]
        hit_tp = vrow["hit_tp"]
        exit_pips = vrow["exit_pips"]
        if vrow["is_gap_slippage"]:
            gap_slippage_count += 1

        spreads.append(spread_pips)

        risk_jpy = max_risk_jpy if rpc is None else min(max_risk_jpy, equity_cur * rpc)
        risk_jpy = min(risk_jpy, equity_cur)
        effective_risk_pips = sl_pips + spread_pips

        if hit_sl and hit_tp:
            same_bar_sl_first += 1
            r_mult = -1.0
        elif hit_sl:
            r_mult = -1.0
        elif hit_tp:
            net_tp_pips = tp_pips - spread_pips
            r_mult = net_tp_pips / effective_risk_pips
        else:
            assert exit_pips is not None
            net_exit_pips = exit_pips - spread_pips
            r_mult = net_exit_pips / effective_risk_pips

        raw_trade_pnl = risk_jpy * r_mult

        # Track pre-protection theoretical (uncapped) loss & balance strictly before any zero-cut
        theoretical_total_pnl += raw_trade_pnl
        theoretical_equity_cur = equity_cur + raw_trade_pnl
        if theoretical_equity_cur < theoretical_min_balance:
            theoretical_min_balance = theoretical_equity_cur
        if raw_trade_pnl < -eps_f:
            theo_loss_i = -raw_trade_pnl
            theoretical_total_loss += theo_loss_i
            if theo_loss_i > max_single_theoretical_loss:
                max_single_theoretical_loss = theo_loss_i

        if nbp_enabled and (equity_cur + raw_trade_pnl < 0.0):
            applied_trade_pnl = -equity_cur
            clipped_i = applied_trade_pnl - raw_trade_pnl  # positive amount waived by zero-cut
            total_clipped_jpy += clipped_i
            clip_events_count += 1
        else:
            applied_trade_pnl = raw_trade_pnl

        total_expected_max_loss += risk_jpy
        if risk_jpy > max_single_expected_loss:
            max_single_expected_loss = risk_jpy

        if raw_trade_pnl < -eps_f:
            realized_loss_i = -raw_trade_pnl
            total_realized_loss += realized_loss_i
            if realized_loss_i > max_single_realized_loss:
                max_single_realized_loss = realized_loss_i

        if applied_trade_pnl > eps_f:
            wins += 1
        elif abs(applied_trade_pnl) <= eps_f:
            breakevens += 1
        else:
            losses += 1

        equity_cur += applied_trade_pnl
        if nbp_enabled and equity_cur < 0.0:
            equity_cur = 0.0
        pnl_list.append(applied_trade_pnl)
        r_list.append(r_mult)

    pnl_arr = np.asarray(pnl_list, dtype=np.float64)
    r_arr = np.asarray(r_list, dtype=np.float64)
    executed = int(pnl_arr.size)
    metrics = _compute_equity_metrics(
        pnl_arr,
        initial_capital_jpy=init_cap,
        max_dd_limit_pct=dd_lim,
        total_input_trades=total_input,
        skipped_insufficient_balance_trades=skipped,
        stopped_insufficient_balance=stopped_insufficient,
        halt_trade_index=halt_idx,
        negative_balance_protection=nbp_enabled,
    )

    return {
        "mode": "FX_EXPANSION",
        "audit_mode": mode_checked,
        "eligible_for_official_audit": eligible_for_official,
        "negative_balance_protection": nbp_enabled,
        "max_risk_per_trade_jpy": max_risk_jpy,
        "allow_gap_slippage": gap_allowed,
        "wins": wins,
        "losses": losses,
        "breakevens": breakevens,
        "win_rate": (wins / executed) if executed > 0 else 0.0,
        "avg_r": float(np.mean(r_arr, dtype=np.float64)) if executed > 0 else 0.0,
        "mean_spread_pips": float(np.mean(np.asarray(spreads, dtype=np.float64))) if executed > 0 else 0.0,
        "same_bar_sl_first_count": same_bar_sl_first,
        "gap_slippage_trades_count": gap_slippage_count,
        "total_expected_max_loss_jpy": round(total_expected_max_loss, 4),
        "total_realized_loss_jpy": round(total_realized_loss, 4),
        "max_single_trade_expected_loss_jpy": round(max_single_expected_loss, 4),
        "max_single_trade_realized_loss_jpy": round(max_single_realized_loss, 4),
        "theoretical_uncapped_pnl_jpy": round(theoretical_total_pnl, 4),
        "theoretical_uncapped_loss_jpy": round(theoretical_total_loss, 4),
        "max_single_trade_theoretical_uncapped_loss_jpy": round(max_single_theoretical_loss, 4),
        "theoretical_uncapped_final_balance_jpy": round(theoretical_equity_cur, 4),
        "theoretical_uncapped_min_balance_jpy": round(theoretical_min_balance, 4),
        "total_negative_balance_clipped_jpy": round(total_clipped_jpy, 4),
        "negative_balance_clip_events_count": clip_events_count,
        **metrics,
    }


def validate_official_eligibility(
    result: Any,
    *,
    label: str = "result",
) -> bool:
    """
    CR-03D Strict Official Audit Eligibility Validator (Fail-Closed).

    Rejects with ValueError if:
      1. result is not a Mapping (dict),
      2. required key 'audit_mode' is missing or invalid,
      3. required key 'eligible_for_official_audit' is missing or not a strict bool
         (rejects "False", "True", 0, 1, None, etc.),
      4. contradictory state: audit_mode == 'STRESS_NEGATIVE_BALANCE' with
         eligible_for_official_audit is True.

    Returns True iff audit_mode == 'OFFICIAL_AUDIT' and eligible_for_official_audit is True.
    """
    if not isinstance(result, Mapping):
        raise ValueError(
            f"Invalid '{label}': expected Mapping/dict, got {type(result).__name__}."
        )
    if "audit_mode" not in result:
        raise ValueError(f"Missing required key 'audit_mode' in '{label}'.")
    if "eligible_for_official_audit" not in result:
        raise ValueError(f"Missing required key 'eligible_for_official_audit' in '{label}'.")

    mode = _validate_audit_mode(result["audit_mode"])
    eligible = _validate_strict_bool(
        result["eligible_for_official_audit"],
        f"{label}.eligible_for_official_audit",
    )

    if mode == "STRESS_NEGATIVE_BALANCE" and eligible:
        raise ValueError(
            f"Contradictory eligibility in '{label}': audit_mode='STRESS_NEGATIVE_BALANCE' "
            f"cannot have eligible_for_official_audit=True."
        )

    return mode == "OFFICIAL_AUDIT" and eligible


def compare_bo_and_fx_capital(
    bo_result: Mapping[str, Any],
    fx_result: Mapping[str, Any],
    *,
    max_dd_limit_pct: float = 25.0,
) -> Dict[str, Any]:
    """
    Compare BO_STANDARD and FX_EXPANSION results on the same capital & <=25% DD scale.

    CR-03D: Strictly validates official eligibility on BOTH inputs via validate_official_eligibility()
    (no implicit bool coercion, no missing-key True fallback). Exposes official_audit_dd_pass
    which requires BOTH official eligibility AND DD within limit.
    """
    dd_lim = _validate_finite_float(max_dd_limit_pct, "max_dd_limit_pct", strictly_positive=True)
    bo_eligible = validate_official_eligibility(bo_result, label="bo_result")
    fx_eligible = validate_official_eligibility(fx_result, label="fx_result")
    bo_dd_pct = _validate_finite_float(bo_result.get("max_dd_pct"), "bo_result.max_dd_pct", non_negative=True)
    fx_dd_pct = _validate_finite_float(fx_result.get("max_dd_pct"), "fx_result.max_dd_pct", non_negative=True)

    combined_eligible = bo_eligible and fx_eligible
    bo_dd_ok = bo_dd_pct <= dd_lim
    fx_dd_ok = fx_dd_pct <= dd_lim
    both_dd_ok = bo_dd_ok and fx_dd_ok
    official_dd_pass = combined_eligible and both_dd_ok

    return {
        "max_dd_limit_pct": dd_lim,
        "eligible_for_official_audit": combined_eligible,
        "both_dd_within_limit": both_dd_ok,
        "both_within_dd_limit": both_dd_ok,
        "official_audit_dd_pass": official_dd_pass,
        "bo_standard": {
            "audit_mode": bo_result["audit_mode"],
            "eligible_for_official_audit": bo_eligible,
            "executed_trades": bo_result["executed_trades"],
            "skipped_insufficient_balance_trades": bo_result["skipped_insufficient_balance_trades"],
            "final_capital_jpy": bo_result["final_capital_jpy"],
            "net_profit_jpy": bo_result["net_profit_jpy"],
            "return_pct": bo_result["return_pct"],
            "max_dd_pct": bo_dd_pct,
            "dd_within_limit": bo_dd_ok,
            "official_audit_dd_pass": bo_eligible and bo_dd_ok,
            "profit_factor": bo_result["profit_factor"],
        },
        "fx_expansion": {
            "audit_mode": fx_result["audit_mode"],
            "eligible_for_official_audit": fx_eligible,
            "executed_trades": fx_result["executed_trades"],
            "skipped_insufficient_balance_trades": fx_result["skipped_insufficient_balance_trades"],
            "final_capital_jpy": fx_result["final_capital_jpy"],
            "net_profit_jpy": fx_result["net_profit_jpy"],
            "return_pct": fx_result["return_pct"],
            "max_dd_pct": fx_dd_pct,
            "dd_within_limit": fx_dd_ok,
            "official_audit_dd_pass": fx_eligible and fx_dd_ok,
            "profit_factor": fx_result["profit_factor"],
            "same_bar_sl_first_count": fx_result["same_bar_sl_first_count"],
            "theoretical_uncapped_loss_jpy": fx_result.get("theoretical_uncapped_loss_jpy", 0.0),
            "total_negative_balance_clipped_jpy": fx_result.get("total_negative_balance_clipped_jpy", 0.0),
        },
    }
