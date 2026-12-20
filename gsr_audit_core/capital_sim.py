"""
gsr_audit_core.capital_sim — Unified Capital Curve Simulator for BO_STANDARD & FX_EXPANSION.

Evaluates both modes on the same capital scale (default initial capital 50,000 JPY,
max drawdown limit <= 25.0%):
- BO_STANDARD: Fixed 1,000 JPY stake, payoff 1.85 (+850 / -1,000 JPY), draw = LOSE.
- FX_EXPANSION: Initial 50,000 JPY, per-trade max risk cap 1,000 JPY, asymmetric RR,
  conservative same-bar SL-first penalty, observed variable spread in float64.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Union

import numpy as np
import pandas as pd

from gsr_audit_core.contracts import EPS, PAYOFF
from gsr_audit_core.stats_engine import classify_bo_outcomes


def _compute_equity_metrics(
    pnl_jpy: np.ndarray,
    *,
    initial_capital_jpy: float,
    max_dd_limit_pct: float,
) -> Dict[str, Any]:
    pnl = np.asarray(pnl_jpy, dtype=np.float64).ravel()
    n = int(pnl.size)
    init_cap = float(initial_capital_jpy)

    equity = np.empty(n + 1, dtype=np.float64)
    equity[0] = init_cap
    if n > 0:
        equity[1:] = init_cap + np.cumsum(pnl, dtype=np.float64)

    running_peak = np.maximum.accumulate(equity)
    dd_jpy = running_peak - equity
    with np.errstate(divide="ignore", invalid="ignore"):
        dd_pct = np.where(running_peak > 0.0, (dd_jpy / running_peak) * 100.0, 100.0)

    max_dd_jpy = float(np.max(dd_jpy)) if equity.size > 0 else 0.0
    max_dd_pct = float(np.max(dd_pct)) if equity.size > 0 else 0.0

    # Max losing streak
    max_streak = 0
    cur_streak = 0
    for val in pnl:
        if val <= 0.0:
            cur_streak += 1
            if cur_streak > max_streak:
                max_streak = cur_streak
        else:
            cur_streak = 0

    gross_profit = float(np.sum(pnl[pnl > 0.0], dtype=np.float64)) if n > 0 else 0.0
    gross_loss = float(-np.sum(pnl[pnl < 0.0], dtype=np.float64)) if n > 0 else 0.0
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
        "n_trades": n,
        "initial_capital_jpy": init_cap,
        "final_capital_jpy": final_cap,
        "net_profit_jpy": net_profit,
        "return_pct": ret_pct,
        "expectancy_jpy": float(np.mean(pnl, dtype=np.float64)) if n > 0 else 0.0,
        "gross_profit_jpy": gross_profit,
        "gross_loss_jpy": gross_loss,
        "profit_factor": pf,
        "max_dd_jpy": max_dd_jpy,
        "max_dd_pct": max_dd_pct,
        "max_dd_limit_pct": float(max_dd_limit_pct),
        "dd_within_limit": bool(max_dd_pct <= float(max_dd_limit_pct)),
        "max_losing_streak": int(max_streak),
        "ruined": bool(np.any(equity <= 0.0)),
        "equity_curve_jpy": equity.tolist(),
    }


def simulate_bo_standard(
    net_pips_or_wins: np.ndarray,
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
    """
    if is_wins_mask:
        wins_mask = np.asarray(net_pips_or_wins, dtype=bool).ravel()
        draws = 0
    else:
        wins_mask, draws_mask, _ = classify_bo_outcomes(
            np.asarray(net_pips_or_wins, dtype=np.float64), eps=eps
        )
        draws = int(np.sum(draws_mask))

    stake = float(stake_jpy)
    win_pnl = stake * (float(payoff) - 1.0)
    loss_pnl = -stake
    pnl_jpy = np.where(wins_mask, win_pnl, loss_pnl).astype(np.float64)

    metrics = _compute_equity_metrics(
        pnl_jpy,
        initial_capital_jpy=initial_capital_jpy,
        max_dd_limit_pct=max_dd_limit_pct,
    )
    n = int(wins_mask.size)
    wins = int(np.sum(wins_mask))
    losses = n - wins

    return {
        "mode": "BO_STANDARD",
        "stake_jpy": stake,
        "payoff": float(payoff),
        "wins": wins,
        "losses": losses,
        "draws": draws,
        "win_rate": (wins / n) if n > 0 else 0.0,
        **metrics,
    }


def simulate_fx_expansion(
    trades: Union[pd.DataFrame, Sequence[Dict[str, Any]]],
    *,
    initial_capital_jpy: float = 50_000.0,
    max_risk_per_trade_jpy: float = 1_000.0,
    risk_pct_cap: Optional[float] = None,
    max_dd_limit_pct: float = 25.0,
    eps: float = EPS,
) -> Dict[str, Any]:
    """
    Simulate FX_EXPANSION capital curve on the same 50,000 JPY / max DD <= 25% scale.

    Each trade record requires:
      - direction: +1 (LONG) or -1 (SHORT)
      - sl_pips: positive stop-loss distance in pips (float64)
      - tp_pips: positive take-profit distance in pips (float64, supports asymmetric RR)
      - spread_pips: observed variable spread in pips at execution (float64, >= 0)
      - Outcome specification (one of):
        (a) hit_sl (bool) & hit_tp (bool) [+ optional exit_pips if neither hit]
        (b) bar_mfe_pips (float64) & bar_mae_pips (float64) [+ optional exit_pips]
            (where mae_pips >= sl_pips means SL touched and mfe_pips >= tp_pips means TP touched)

    Conservative rules enforced:
      1. Max risk per trade is strictly capped at max_risk_per_trade_jpy (1,000 JPY),
         and optionally min(max_risk_per_trade_jpy, equity * risk_pct_cap).
      2. Same-bar SL-first penalty: if BOTH SL and TP are touched in the same bar
         (without proven intrabar tick order), the trade is strictly resolved as SL LOSS.
      3. Observed variable spread reduces effective reward and/or widens effective risk
         in float64:
           effective_risk_pips = sl_pips + spread_pips
           effective_reward_pips = tp_pips - spread_pips
           r_win = effective_reward_pips / effective_risk_pips
           r_loss = -1.0  (risk_jpy allocated across sl_pips + spread_pips so SL hit loses exactly risk_jpy)
    """
    df = trades.copy() if isinstance(trades, pd.DataFrame) else pd.DataFrame(list(trades))
    n = len(df)
    if n == 0:
        metrics = _compute_equity_metrics(
            np.array([], dtype=np.float64),
            initial_capital_jpy=initial_capital_jpy,
            max_dd_limit_pct=max_dd_limit_pct,
        )
        return {
            "mode": "FX_EXPANSION",
            "max_risk_per_trade_jpy": float(max_risk_per_trade_jpy),
            "wins": 0,
            "losses": 0,
            "breakevens": 0,
            "win_rate": 0.0,
            "avg_r": 0.0,
            "mean_spread_pips": 0.0,
            "same_bar_sl_first_count": 0,
            **metrics,
        }

    equity_cur = float(initial_capital_jpy)
    pnl_list: List[float] = []
    r_list: List[float] = []
    spreads: List[float] = []
    wins = 0
    losses = 0
    breakevens = 0
    same_bar_sl_first = 0

    for _, row in df.iterrows():
        sl_pips = float(row["sl_pips"])
        tp_pips = float(row["tp_pips"])
        spread_pips = float(row.get("spread_pips", 0.0))
        if sl_pips <= 0.0 or tp_pips <= 0.0 or spread_pips < 0.0:
            raise ValueError(
                f"Invalid FX trade distances: sl_pips={sl_pips}, tp_pips={tp_pips}, spread_pips={spread_pips}"
            )
        spreads.append(spread_pips)

        # Position risk strictly capped at max_risk_per_trade_jpy (1,000 JPY)
        risk_jpy = float(max_risk_per_trade_jpy)
        if risk_pct_cap is not None:
            risk_jpy = min(risk_jpy, max(0.0, equity_cur * float(risk_pct_cap)))

        effective_risk_pips = sl_pips + spread_pips
        if "hit_sl" in row and "hit_tp" in row and pd.notna(row["hit_sl"]) and pd.notna(row["hit_tp"]):
            hit_sl = bool(row["hit_sl"])
            hit_tp = bool(row["hit_tp"])
        elif "bar_mae_pips" in row and "bar_mfe_pips" in row:
            hit_sl = float(row["bar_mae_pips"]) + spread_pips >= sl_pips - eps
            hit_tp = float(row["bar_mfe_pips"]) - spread_pips >= tp_pips - eps
        else:
            raise ValueError("Each FX trade must provide (hit_sl, hit_tp) or (bar_mae_pips, bar_mfe_pips).")

        if hit_sl and hit_tp:
            # Conservative same-bar SL-first penalty
            same_bar_sl_first += 1
            r_mult = -1.0
        elif hit_sl:
            r_mult = -1.0
        elif hit_tp:
            net_tp_pips = tp_pips - spread_pips
            r_mult = net_tp_pips / effective_risk_pips
        else:
            raw_exit_pips = float(row.get("exit_pips", 0.0))
            net_exit_pips = raw_exit_pips - spread_pips
            r_mult = net_exit_pips / effective_risk_pips

        trade_pnl = risk_jpy * r_mult
        if trade_pnl > eps:
            wins += 1
        elif abs(trade_pnl) <= eps:
            breakevens += 1
        else:
            losses += 1

        equity_cur += trade_pnl
        pnl_list.append(trade_pnl)
        r_list.append(r_mult)

    pnl_arr = np.asarray(pnl_list, dtype=np.float64)
    r_arr = np.asarray(r_list, dtype=np.float64)
    metrics = _compute_equity_metrics(
        pnl_arr,
        initial_capital_jpy=initial_capital_jpy,
        max_dd_limit_pct=max_dd_limit_pct,
    )

    return {
        "mode": "FX_EXPANSION",
        "max_risk_per_trade_jpy": float(max_risk_per_trade_jpy),
        "wins": wins,
        "losses": losses,
        "breakevens": breakevens,
        "win_rate": wins / n,
        "avg_r": float(np.mean(r_arr, dtype=np.float64)),
        "mean_spread_pips": float(np.mean(np.asarray(spreads, dtype=np.float64))),
        "same_bar_sl_first_count": same_bar_sl_first,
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
            "final_capital_jpy": bo_result["final_capital_jpy"],
            "net_profit_jpy": bo_result["net_profit_jpy"],
            "return_pct": bo_result["return_pct"],
            "max_dd_pct": bo_result["max_dd_pct"],
            "dd_within_limit": bool(bo_result["max_dd_pct"] <= max_dd_limit_pct),
            "profit_factor": bo_result["profit_factor"],
        },
        "fx_expansion": {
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
