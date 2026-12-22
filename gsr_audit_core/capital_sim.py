"""
gsr_audit_core.capital_sim — Unified Capital Curve Simulator for BO_STANDARD & FX_EXPANSION.

Implements CR-03 Remediation (Order GSR-INFRA-20261220-01R3):
- Strict input validation: rejects NaN, Inf, non-boolean truth values, invalid directions,
  and negative spread / non-positive SL or TP immediately with ValueError.
- Contradictory SL/exit rejection: when hit_sl=False and hit_tp=False, rejects exit_pips < -sl_pips
  (or exit_pips > tp_pips) with ValueError unless allow_gap_slippage=True is explicitly specified.
  When allow_gap_slippage=True, separates expected_max_loss_jpy vs realized_loss_jpy cleanly.
- Insufficient balance / post-ruin auto-halt: stops executing new trades once equity <= 0 or
  equity < required stake/risk cap (BO: 1,000 JPY; FX: max_risk_per_trade_jpy), separating
  executed_trades and skipped_insufficient_balance_trades, structurally guaranteeing
  max_dd_pct <= 100.0% (preventing W51-style >100% DD anomalies).
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Sequence, Union

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import EPS, PAYOFF
from gsr_audit_core.stats_engine import classify_bo_outcomes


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
    Strictly validates inputs and automatically halts new trades when balance < stake_jpy or <= 0.
    """
    init_cap = _validate_finite_float(initial_capital_jpy, "initial_capital_jpy", strictly_positive=True)
    stake = _validate_finite_float(stake_jpy, "stake_jpy", strictly_positive=True)
    payoff_f = _validate_finite_float(payoff, "payoff", strictly_positive=True)
    if payoff_f <= 1.0:
        raise ValueError(f"'payoff' must be > 1.0, got {payoff_f}")
    eps_f = _validate_finite_float(eps, "eps", non_negative=True)
    dd_lim = _validate_finite_float(max_dd_limit_pct, "max_dd_limit_pct", strictly_positive=True)

    raw_list = list(net_pips_or_wins) if not isinstance(net_pips_or_wins, np.ndarray) else net_pips_or_wins
    total_input = int(len(raw_list))

    if is_wins_mask:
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
    eps: float = EPS,
) -> Dict[str, Any]:
    """
    Simulate FX_EXPANSION capital curve on the same 50,000 JPY / max DD <= 25% scale.

    CR-03 Hard Rules:
    1. Strict validation: rejects NaN, Inf, non-bool hit_sl/hit_tp, invalid direction,
       negative spread, or non-positive SL/TP immediately with ValueError.
    2. Contradictory SL/exit guard: when hit_sl=False and hit_tp=False, rejects
       exit_pips < -sl_pips - eps (or exit_pips > tp_pips + eps) with ValueError unless
       allow_gap_slippage=True is explicitly enabled. When allow_gap_slippage=True,
       tracks expected_max_loss_jpy separately from realized_loss_jpy.
    3. Insufficient balance / ruin stop: halts trading if equity <= 0 or equity < required
       minimum balance (default max_risk_per_trade_jpy=1,000 JPY), recording executed_trades
       and skipped_insufficient_balance_trades separately and preventing >100% DD.
    4. Conservative same-bar SL-first penalty: hit_sl=True & hit_tp=True -> SL LOSS.
    """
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
            negative_balance_protection=negative_balance_protection,
        )
        return {
            "mode": "FX_EXPANSION",
            "max_risk_per_trade_jpy": max_risk_jpy,
            "allow_gap_slippage": bool(allow_gap_slippage),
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
                if not allow_gap_slippage:
                    raise ValueError(
                        f"Contradictory FX input at trades[{idx}]: hit_sl=False and hit_tp=False "
                        f"but exit_pips={exit_pips} < -sl_pips={-sl_pips}. "
                        f"Set allow_gap_slippage=True explicitly if modeling gap/slippage beyond SL."
                    )
                is_gap_slippage = True
            elif exit_pips > tp_pips + eps_f:
                if not allow_gap_slippage:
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
        if negative_balance_protection and (equity_cur + raw_trade_pnl < 0.0):
            applied_trade_pnl = -equity_cur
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
        if negative_balance_protection and equity_cur < 0.0:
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
        negative_balance_protection=negative_balance_protection,
    )

    return {
        "mode": "FX_EXPANSION",
        "max_risk_per_trade_jpy": max_risk_jpy,
        "allow_gap_slippage": bool(allow_gap_slippage),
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
        **metrics,
    }


def compare_bo_and_fx_capital(
    bo_result: Dict[str, Any],
    fx_result: Dict[str, Any],
    *,
    max_dd_limit_pct: float = 25.0,
) -> Dict[str, Any]:
    """Compare BO_STANDARD and FX_EXPANSION results on the same capital & <=25% DD scale."""
    return {
        "max_dd_limit_pct": float(max_dd_limit_pct),
        "bo_standard": {
            "executed_trades": bo_result["executed_trades"],
            "skipped_insufficient_balance_trades": bo_result["skipped_insufficient_balance_trades"],
            "final_capital_jpy": bo_result["final_capital_jpy"],
            "net_profit_jpy": bo_result["net_profit_jpy"],
            "return_pct": bo_result["return_pct"],
            "max_dd_pct": bo_result["max_dd_pct"],
            "dd_within_limit": bool(bo_result["max_dd_pct"] <= max_dd_limit_pct),
            "profit_factor": bo_result["profit_factor"],
        },
        "fx_expansion": {
            "executed_trades": fx_result["executed_trades"],
            "skipped_insufficient_balance_trades": fx_result["skipped_insufficient_balance_trades"],
            "final_capital_jpy": fx_result["final_capital_jpy"],
            "net_profit_jpy": fx_result["net_profit_jpy"],
            "return_pct": fx_result["return_pct"],
            "max_dd_pct": fx_result["max_dd_pct"],
            "dd_within_limit": bool(fx_result["max_dd_pct"] <= max_dd_limit_pct),
            "profit_factor": fx_result["profit_factor"],
            "same_bar_sl_first_count": fx_result["same_bar_sl_first_count"],
        },
        "both_dd_within_limit": bool(
            bo_result["max_dd_pct"] <= max_dd_limit_pct
            and fx_result["max_dd_pct"] <= max_dd_limit_pct
        ),
    }
