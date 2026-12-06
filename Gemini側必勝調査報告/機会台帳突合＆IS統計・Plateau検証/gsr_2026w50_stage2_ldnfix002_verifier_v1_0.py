#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2026W50 STAGE 2: GSR-LDNFIX-002 (EURUSD / GBPUSD) UNFILTERED BASELINE IS VERIFIER (v1.0.0)
Pipeline Case ID : GSR-2026W50 (Stage 2 Record ID: GSR-202612-W1-WED)
Candidate ID     : GSR-LDNFIX-002 (Unfiltered Baseline: ALL_POOLED, move15m_atr >= 1.5)
Governance       : MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md (SHA256: 0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9)

Enforced Verification Contract:
  1. Gate 1 (OOS Physical Lock & 6-File Exact SHA256 Verification):
     - Strictly skip 2022-01-01+ OOS lines during CSV read (allow_oos=False; zero OHLC parsing / memory retention).
     - Verify exact SHA256 of MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md, profile_market_structure_gsr_2026w50_v1_0.py,
       is_2015_2021_opportunity_ledger_gsr_ldnfix002_gsr_2026w50.csv (2,284 rows), exclusions_log_gsr_2026w50.csv (23 rows),
       and Raw M1 EURUSD / GBPUSD, plus record live SHA256 of stage1_to_stage2_handover_manifest_gsr_2026w50.json.
  2. Gate 2, 4, 5 (Strict 5-Min Expiry, Friction Stress & HAC CLB_97.5%):
     - Entry = Open[t+1] (16:00:00 London), Expiry = Open[t+6] (16:05:00 London, 300s), Tie (Draw) = LOSE.
     - Payout = 1.85 (BE = 54.054054%), +0.0 / +0.1 / +0.2 / +0.3 pip adverse spread friction, median signed move.
     - Newey-West HAC (Bartlett kernel, max_lag=5) SE_HAC & 97.5% one-sided CLB (both Normal z=1.959964 and Student-t df=n-1).
     - Primary Contracts: EURUSD_ALL_POOLED (n=1,127), GBPUSD_ALL_POOLED (n=1,157), and Daily-Clustered Portfolio (n=1,530 dates).
     - Legacy Ablation Re-Check: NONE vs PURE_STRONG vs WEAK_SUB.
  3. Gate 3 (Non-Cumulative Disjoint Stability & Priority Falsification Tests):
     - Priority Test: BST vs GMT seasonal split (EURUSD, GBPUSD, Combined) + Year x DST Matrix.
     - Direction (BUY vs SELL), Day of Week (Mon..Fri), Yearly (2015..2021) + Best-Year-Excluded 6-Year Total.
     - Disjoint Microstructure Slices: move15m_atr ([1.5,2.0), [2.0,2.5), [2.5,3.5), [3.5,inf)),
       eta_range, phi_urp, u_tension, w_twap_5m_ratio, cross_corr_15m_eur_gbp, signed_z_vwap_15m (Q1..Q4),
       is_month_end (True vs False), is_dual_pair_same_day (True vs False), cross_usd_coherence (+1 / -1 / 0).
  4. Gate 5 & Portfolio Correlation / Capital Simulation Audit (Init 50,000 JPY, Payout 1.85, No Martingale, DD <= 25%):
     - Dual-pair same-day (n=754) outcome correlation rho_outcome, both-win / both-loss / split-outcome rates
       (Overall and by cross_usd_coherence == +1 vs -1) at +0.1p / +0.2p / +0.3p.
     - 4 Capital Allocation Schemes (Scheme 1: EURUSD 1,000 JPY; Scheme 2: GBPUSD 1,000 JPY;
       Scheme 3: Independent Dual 1,000 JPY each [2,000 JPY on dual days];
       Scheme 4: Risk-Parity Capped [1,000 JPY single day, 500 JPY each on dual days = 1,000 JPY cap]).
"""

import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone, timedelta
import numpy as np
import pandas as pd

try:
    from scipy.stats import t as student_t
except Exception:
    student_t = None

SCRIPT_VERSION = "1.0.0"
PIPELINE_CASE_ID = "GSR-2026W50"
RECORD_ID = "GSR-202612-W1-WED"
CANDIDATE_ID = "GSR-LDNFIX-002"
PAYOUT = 0.85
BREAKEVEN_WR = 1.0 / (1.0 + PAYOUT)
Z_975 = 1.959963984540054
JST = timezone(timedelta(hours=9))

BASE_DRIVE = Path(r"G:\マイドライブ")
PIPELINE_ROOT = BASE_DRIVE / r"AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告"
STAGE1_DIR = PIPELINE_ROOT / r"トレード手法の市場調査＆データ点検"
STAGE2_DIR = PIPELINE_ROOT / r"機会台帳突合＆IS統計・Plateau検証"
M1_DIR = BASE_DRIVE / r"通貨ペア\Dukascopy 1分足"

M1_SPECS = {
    "EURUSD": (M1_DIR / "EURUSD" / "2026.10.16EURUSD(5)-M1-No Session.csv", 0.0001, "029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d"),
    "GBPUSD": (M1_DIR / "GBPUSD" / "2026.10.16GBPUSD(3)-M1-No Session.csv", 0.0001, "05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803"),
}

EXPECTED_SHA256 = {
    "governance_v12": "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9",
    "stage1_py": "3112339fe5a0d04bd2abc2ee4140eb920ed2a6adba6f4ffeffe99c7a3227f213",
    "ledger_csv": "cfd410194260634a5f87735f1f61b3562d32ea6bf32211e3737c761bd566a253",
    "exclusions_csv": "f1074bf6fe179230ee82fe3fd0218f1ddd31ca8ebeb1666abf96ff0d1faab04b",
    "raw_m1_eurusd": M1_SPECS["EURUSD"][2],
    "raw_m1_gbpusd": M1_SPECS["GBPUSD"][2],
}


def calc_sha256(filepath: Path) -> str:
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def t_crit_975(df_val: int) -> float:
    if df_val <= 1:
        return 12.706204736432095
    if student_t is not None:
        return float(student_t.ppf(0.975, df=df_val))
    z = Z_975
    return float(z + (z**3 + z) / (4.0 * df_val) + (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / (96.0 * (df_val**2)))


def load_open_prices(csv_path: Path, target_utc_strs: set, allow_oos: bool = False) -> dict:
    """Strictly skip 2022-01-01+ OOS lines before OHLC float parsing when allow_oos=False."""
    if allow_oos:
        raise RuntimeError("CRITICAL: OOS access is strictly prohibited for GSR-LDNFIX-002 (allow_oos must be False)!")
    lookup = {}
    with open(csv_path, "r", encoding="utf-8", errors="ignore") as f:
        for ln in f:
            if not ln or ln[0] not in "12":
                continue
            yr = ln[:4]
            if yr < "2015" or yr >= "2022":
                continue
            p = [x.strip() for x in ln.split(",")]
            if " " in p[0]:
                dt_part, tm_part, o_idx = p[0].split()[0], p[0].split()[1], 1
            else:
                dt_part, tm_part, o_idx = p[0], p[1], 2
            d_iso = dt_part.replace(".", "-").replace("/", "-")
            hm = ("0" + tm_part if tm_part[1] == ":" else tm_part)[:5]
            ts_key = f"{d_iso} {hm}:00"
            if ts_key in target_utc_strs:
                lookup[ts_key] = float(p[o_idx])
    return lookup


def hac_from_payoffs(payoffs: np.ndarray, max_lag: int = 5) -> dict:
    n = int(len(payoffs))
    if n == 0:
        return {"n": 0, "ev": -1.0, "se_hac": 0.0, "clb975_norm": -1.0, "clb975_t": -1.0, "t_stat": 0.0, "clb_norm_pos": False, "clb_t_pos": False}
    ev = float(np.mean(payoffs))
    if n < 5:
        return {"n": n, "ev": round(ev, 6), "se_hac": 0.0, "clb975_norm": -1.0, "clb975_t": -1.0, "t_stat": 0.0, "clb_norm_pos": False, "clb_t_pos": False}
    u = payoffs - ev
    var_hac = float(np.dot(u, u) / n)
    L = min(max_lag, n - 1)
    for lag in range(1, L + 1):
        wt = 1.0 - lag / (L + 1.0)
        cov = float(np.dot(u[lag:], u[:-lag]) / n)
        var_hac += 2.0 * wt * cov
    var_hac = max(var_hac * (n / max(n - 1, 1)), 1e-12)
    se_ev = float(np.sqrt(var_hac / n))
    clb_norm = float(ev - Z_975 * se_ev)
    clb_t = float(ev - t_crit_975(n - 1) * se_ev)
    t_stat = float(ev / se_ev) if se_ev > 0 else 0.0
    return {
        "n": n, "ev": round(ev, 6), "se_hac": round(se_ev, 6),
        "clb975_norm": round(clb_norm, 6), "clb975_t": round(clb_t, 6), "t_stat": round(t_stat, 4),
        "clb_norm_pos": bool(clb_norm > 0.0), "clb_t_pos": bool(clb_t > 0.0),
    }


def hac_from_wins(wins: np.ndarray, max_lag: int = 5) -> dict:
    n = int(len(wins))
    w_cnt = int(np.sum(wins)) if n > 0 else 0
    wr = float(w_cnt / n) if n > 0 else 0.0
    payoffs = np.where(wins == 1, PAYOUT, -1.0)
    res = hac_from_payoffs(payoffs, max_lag=max_lag)
    res.update({"wins": w_cnt, "losses": n - w_cnt, "wr_pct": round(wr * 100.0, 4), "exceeds_be": bool(wr > BREAKEVEN_WR)})
    return res


def eval_slice(df_sub: pd.DataFrame, sym: str, section: str, dim: str, slc: str, base_wr01: float, base_ev01: float) -> dict:
    m0 = hac_from_wins(df_sub["win_00pip"].to_numpy())
    m1 = hac_from_wins(df_sub["win_01pip"].to_numpy())
    m2 = hac_from_wins(df_sub["win_02pip"].to_numpy())
    m3 = hac_from_wins(df_sub["win_03pip"].to_numpy())
    med_pips = round(float(df_sub["signed_move_pips"].median()), 4) if len(df_sub) > 0 else 0.0
    return {
        "case_id": CANDIDATE_ID, "symbol": sym, "section": section, "dimension": dim, "slice_value": slc,
        "n_valid": m1["n"],
        "wr_00pip_pct": m0["wr_pct"], "ev_00pip": m0["ev"],
        "wins_01pip": m1["wins"], "losses_01pip": m1["losses"],
        "wr_01pip_pct": m1["wr_pct"], "ev_01pip": m1["ev"],
        "se_hac_01pip": m1["se_hac"], "clb975_norm_01pip": m1["clb975_norm"], "clb975_t_01pip": m1["clb975_t"], "t_stat_01pip": m1["t_stat"],
        "wr_02pip_pct": m2["wr_pct"], "ev_02pip": m2["ev"], "clb975_norm_02pip": m2["clb975_norm"], "clb975_t_02pip": m2["clb975_t"],
        "wr_03pip_pct": m3["wr_pct"], "ev_03pip": m3["ev"], "clb975_norm_03pip": m3["clb975_norm"], "clb975_t_03pip": m3["clb975_t"],
        "median_signed_move_pips": med_pips,
        "delta_wr01_vs_base_pctpt": round(m1["wr_pct"] - base_wr01, 4),
        "delta_ev01_vs_base": round(m1["ev"] - base_ev01, 6),
        "exceeds_be_01pip": m1["exceeds_be"], "clb_norm_pos_01pip": m1["clb_norm_pos"], "clb_t_pos_01pip": m1["clb_t_pos"],
    }


def assign_disjoint_quartiles(series: pd.Series) -> pd.Series:
    valid_s = series.dropna()
    bins = pd.qcut(valid_s, q=4, duplicates="drop")
    labels = [f"Q{i+1}_{str(c)}" for i, c in enumerate(bins.cat.categories)]
    mapped = bins.cat.rename_categories(labels).astype(str)
    out = pd.Series("MISSING_NAN", index=series.index, dtype="object")
    out.loc[mapped.index] = mapped
    return out


def simulate_scheme(daily_pnl_jpy: pd.Series, years: pd.Series, init_cap: float = 50000.0) -> dict:
    bal = init_cap
    peak = init_cap
    max_dd_jpy = 0.0
    max_dd_pct = 0.0
    cur_ls = 0
    max_ls = 0
    for pnl in daily_pnl_jpy.to_numpy():
        bal += float(pnl)
        if pnl < 0:
            cur_ls += 1
            if cur_ls > max_ls:
                max_ls = cur_ls
        elif pnl > 0:
            cur_ls = 0
        if bal > peak:
            peak = bal
        dd_jpy = peak - bal
        dd_pct = (dd_jpy / peak) * 100.0 if peak > 0 else 0.0
        if dd_jpy > max_dd_jpy:
            max_dd_jpy = dd_jpy
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct
    yr_pnl = daily_pnl_jpy.groupby(years).sum()
    worst_yr = str(yr_pnl.idxmin()) if len(yr_pnl) > 0 else "unknown"
    worst_yr_pnl = float(yr_pnl.min()) if len(yr_pnl) > 0 else 0.0
    return {
        "init_capital_jpy": round(init_cap, 2),
        "final_balance_jpy": round(bal, 2),
        "net_profit_jpy": round(bal - init_cap, 2),
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_pct": round(max_dd_pct, 4),
        "dd_within_25pct": bool(max_dd_pct <= 25.0),
        "max_consecutive_loss_days": int(max_ls),
        "worst_year": worst_yr,
        "worst_year_pnl_jpy": round(worst_yr_pnl, 2),
    }


def main() -> None:
    gov_p = STAGE1_DIR / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"
    if not gov_p.exists():
        gov_p = PIPELINE_ROOT / "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"
    s1_man_p = STAGE1_DIR / "stage1_to_stage2_handover_manifest_gsr_2026w50.json"

    paths = {
        "governance_v12": gov_p,
        "stage1_py": STAGE1_DIR / "profile_market_structure_gsr_2026w50_v1_0.py",
        "ledger_csv": STAGE1_DIR / "is_2015_2021_opportunity_ledger_gsr_ldnfix002_gsr_2026w50.csv",
        "exclusions_csv": STAGE1_DIR / "exclusions_log_gsr_2026w50.csv",
        "raw_m1_eurusd": M1_SPECS["EURUSD"][0],
        "raw_m1_gbpusd": M1_SPECS["GBPUSD"][0],
    }

    print("[1/5] Gate 1: Verifying exact SHA256 hashes of all 6 canonical files...")
    actual_sha = {}
    for k, p in paths.items():
        if not p.exists():
            raise FileNotFoundError(f"Gate 1 FAIL: Missing {k} at {p}")
        h = calc_sha256(p)
        actual_sha[k] = h
        if h != EXPECTED_SHA256[k]:
            raise RuntimeError(f"Gate 1 SHA256 MISMATCH on {k}: {h} != {EXPECTED_SHA256[k]}")
        print(f"  EXACT_MATCH | {k:16s} | {h}")
    live_s1_man_sha = calc_sha256(s1_man_p) if s1_man_p.exists() else "unknown"
    print(f"  LIVE_SHA256 | stage1_manifest  | {live_s1_man_sha}")

    df = pd.read_csv(paths["ledger_csv"])
    assert len(df) == 2284, f"Expected 2,284 rows, got {len(df)}"
    assert df["entry_utc"].max() < "2022-01-01 00:00:00", "CRITICAL: OOS timestamp detected in W50 ledger!"
    assert (df["m1_continuity_pass"] == True).all(), "Continuity check failed!"

    print("[2/5] Loading IS-Only Raw M1 Open[t+1] & Open[t+6] (allow_oos=False)...")
    opens = {}
    for sym, (m1_p, _, _) in M1_SPECS.items():
        t_set = set(df[df["symbol"] == sym]["entry_utc"]).union(set(df[df["symbol"] == sym]["expiry_utc"]))
        opens[sym] = load_open_prices(m1_p, t_set, allow_oos=False)

    parts = []
    for sym, (_, pip_sz, _) in M1_SPECS.items():
        sub = df[df["symbol"] == sym].copy()
        sub["entry_open"] = sub["entry_utc"].map(opens[sym])
        sub["expiry_open"] = sub["expiry_utc"].map(opens[sym])
        sub = sub[sub["entry_open"].notna() & sub["expiry_open"].notna()].copy()
        dir_sign = np.where(sub["direction"] == "SELL", -1.0, 1.0)
        sub["signed_move_pips"] = np.round((sub["expiry_open"] - sub["entry_open"]) * dir_sign / pip_sz, 4)
        for fp, col in [(0.0, "win_00pip"), (0.1, "win_01pip"), (0.2, "win_02pip"), (0.3, "win_03pip")]:
            sub[col] = (sub["signed_move_pips"] > fp + 1e-9).astype(int)
        sub["year"] = sub["trade_date"].str[:4]
        sub["signed_z_vwap_15m"] = np.where(sub["direction"] == "SELL", 1.0, -1.0) * sub["z_vwap_15m"]
        parts.append(sub)

    full = pd.concat(parts, ignore_index=True).sort_values(["trade_date", "symbol"]).reset_index(drop=True)
    assert len(full) == 2284, f"Expected 2,284 scored rows, got {len(full)}"

    # ==========================================================================
    # [3/5] Primary Contracts, Daily Portfolio HAC, Ablation & Dual-Pair Corr
    # ==========================================================================
    print("[3/5] Computing Primary Contracts, Daily Portfolio HAC (n=1,530), Ablation & Dual-Pair Correlation...")
    standalone_rows = []

    for sym, grp in full.groupby("symbol"):
        m1_all = hac_from_wins(grp["win_01pip"].to_numpy())
        b_wr, b_ev = m1_all["wr_pct"], m1_all["ev"]
        standalone_rows.append(eval_slice(grp, sym, "PRIMARY_CONTRACT", "cohort", f"{sym}_ALL_POOLED", b_wr, b_ev))
        for gr_val in ["NONE", "PURE_STRONG", "WEAK_SUB"]:
            standalone_rows.append(eval_slice(grp[grp["wick_rejection_grade"] == gr_val], sym, "LEGACY_ABLATION", "wick_rejection_grade", gr_val, b_wr, b_ev))

    # Daily-Clustered Portfolio Series (n=1,530 unique trading dates)
    daily_recs = []
    for td, gd in full.groupby("trade_date"):
        rec = {"trade_date": td, "year": td[:4], "n_pairs": len(gd)}
        eur_r = gd[gd["symbol"] == "EURUSD"]
        gbp_r = gd[gd["symbol"] == "GBPUSD"]
        rec["has_eur"] = len(eur_r) == 1
        rec["has_gbp"] = len(gbp_r) == 1
        rec["coherence"] = int(eur_r["cross_usd_coherence"].iloc[0]) if (rec["has_eur"] and rec["has_gbp"]) else 0
        for col in ["win_00pip", "win_01pip", "win_02pip", "win_03pip"]:
            w_eur = int(eur_r[col].iloc[0]) if rec["has_eur"] else None
            w_gbp = int(gbp_r[col].iloc[0]) if rec["has_gbp"] else None
            p_eur = (PAYOUT if w_eur == 1 else -1.0) if w_eur is not None else 0.0
            p_gbp = (PAYOUT if w_gbp == 1 else -1.0) if w_gbp is not None else 0.0
            rec[f"w_eur_{col}"] = w_eur
            rec[f"w_gbp_{col}"] = w_gbp
            # Scheme 1: EUR only 1000; Scheme 2: GBP only 1000; Scheme 3: Dual 1000 each; Scheme 4: Risk-Parity 1000 cap (500 each on dual)
            rec[f"s1_pnl_{col}"] = 1000.0 * p_eur
            rec[f"s2_pnl_{col}"] = 1000.0 * p_gbp
            rec[f"s3_pnl_{col}"] = 1000.0 * (p_eur + p_gbp)
            rec[f"s4_ret_{col}"] = 0.5 * (p_eur + p_gbp) if (rec["has_eur"] and rec["has_gbp"]) else (p_eur + p_gbp)
            rec[f"s4_pnl_{col}"] = 1000.0 * rec[f"s4_ret_{col}"]
        daily_recs.append(rec)
    daily_df = pd.DataFrame(daily_recs).sort_values("trade_date").reset_index(drop=True)
    assert len(daily_df) == 1530

    daily_hac_summary = {}
    for lbl, col in [("0.0p", "win_00pip"), ("0.1p", "win_01pip"), ("0.2p", "win_02pip"), ("0.3p", "win_03pip")]:
        daily_hac_summary[lbl] = hac_from_payoffs(daily_df[f"s4_ret_{col}"].to_numpy())

    # Add Daily Portfolio row to standalone CSV
    m0d, m1d, m2d, m3d = daily_hac_summary["0.0p"], daily_hac_summary["0.1p"], daily_hac_summary["0.2p"], daily_hac_summary["0.3p"]
    standalone_rows.append({
        "case_id": CANDIDATE_ID, "symbol": "PORTFOLIO_EUR_GBP", "section": "PRIMARY_DAILY_CLUSTER",
        "dimension": "daily_risk_parity", "slice_value": "DAILY_PORTFOLIO_1530_DAYS", "n_valid": m1d["n"],
        "wr_00pip_pct": np.nan, "ev_00pip": m0d["ev"], "wins_01pip": np.nan, "losses_01pip": np.nan,
        "wr_01pip_pct": np.nan, "ev_01pip": m1d["ev"], "se_hac_01pip": m1d["se_hac"],
        "clb975_norm_01pip": m1d["clb975_norm"], "clb975_t_01pip": m1d["clb975_t"], "t_stat_01pip": m1d["t_stat"],
        "wr_02pip_pct": np.nan, "ev_02pip": m2d["ev"], "clb975_norm_02pip": m2d["clb975_norm"], "clb975_t_02pip": m2d["clb975_t"],
        "wr_03pip_pct": np.nan, "ev_03pip": m3d["ev"], "clb975_norm_03pip": m3d["clb975_norm"], "clb975_t_03pip": m3d["clb975_t"],
        "median_signed_move_pips": np.nan, "delta_wr01_vs_base_pctpt": 0.0, "delta_ev01_vs_base": 0.0,
        "exceeds_be_01pip": bool(m1d["ev"] > 0), "clb_norm_pos_01pip": m1d["clb_norm_pos"], "clb_t_pos_01pip": m1d["clb_t_pos"],
    })

    # Dual-Pair Same-Day (n=754) Outcome Correlation Audit
    dual_df = daily_df[daily_df["n_pairs"] == 2].copy()
    assert len(dual_df) == 754
    dual_corr_audit = {}
    for fp_lbl, col in [("0.1p", "win_01pip"), ("0.2p", "win_02pip"), ("0.3p", "win_03pip")]:
        dual_corr_audit[fp_lbl] = {}
        for seg_lbl, sub_d in [("ALL_754", dual_df), ("COHERENCE_PLUS1", dual_df[dual_df["coherence"] == 1]), ("COHERENCE_MINUS1", dual_df[dual_df["coherence"] == -1])]:
            we = sub_d[f"w_eur_{col}"].astype(int).to_numpy()
            wg = sub_d[f"w_gbp_{col}"].astype(int).to_numpy()
            n_s = len(sub_d)
            rho = float(np.corrcoef(we, wg)[0, 1]) if n_s > 2 and np.std(we) > 0 and np.std(wg) > 0 else 0.0
            both_win = float(np.mean((we == 1) & (wg == 1)) * 100.0)
            both_loss = float(np.mean((we == 0) & (wg == 0)) * 100.0)
            split_out = float(np.mean(we != wg) * 100.0)
            dual_corr_audit[fp_lbl][seg_lbl] = {
                "n_days": int(n_s), "rho_outcome": round(rho, 4),
                "both_win_pct": round(both_win, 2), "both_loss_pct": round(both_loss, 2), "split_outcome_pct": round(split_out, 2),
            }

    # 4 Capital Allocation Schemes across +0.1p, +0.2p, +0.3p
    cap_sims = {}
    for fp_lbl, col in [("0.1p", "win_01pip"), ("0.2p", "win_02pip"), ("0.3p", "win_03pip")]:
        eur_days = daily_df[daily_df["has_eur"]]
        gbp_days = daily_df[daily_df["has_gbp"]]
        cap_sims[fp_lbl] = {
            "Scheme1_EURUSD_1000JPY": simulate_scheme(eur_days[f"s1_pnl_{col}"], eur_days["year"], 50000.0),
            "Scheme2_GBPUSD_1000JPY": simulate_scheme(gbp_days[f"s2_pnl_{col}"], gbp_days["year"], 50000.0),
            "Scheme3_Dual_Independent_1000x2": simulate_scheme(daily_df[f"s3_pnl_{col}"], daily_df["year"], 50000.0),
            "Scheme4_Dual_RiskParity_1000Cap": simulate_scheme(daily_df[f"s4_pnl_{col}"], daily_df["year"], 50000.0),
        }

    # ==========================================================================
    # [4/5] Gate 3: Non-Cumulative Disjoint Slices & Yearly/BST-GMT Matrix
    # ==========================================================================
    print("[4/5] Computing Gate 3 Non-Cumulative Disjoint Slices & Yearly x BST/GMT Matrix...")
    slice_rows = []
    yearly_rows = []

    for sym_lbl, grp in [("EURUSD", full[full["symbol"] == "EURUSD"].copy()), ("GBPUSD", full[full["symbol"] == "GBPUSD"].copy()), ("COMBINED_EUR_GBP", full.copy())]:
        m1_b = hac_from_wins(grp["win_01pip"].to_numpy())
        b_wr, b_ev = m1_b["wr_pct"], m1_b["ev"]

        # Priority Falsification Test: BST vs GMT
        for dst_v in ["BST", "GMT"]:
            slice_rows.append(eval_slice(grp[grp["dst_regime"] == dst_v], sym_lbl, "PRIORITY_DST_TEST", "dst_regime", dst_v, b_wr, b_ev))

        if sym_lbl == "COMBINED_EUR_GBP":
            continue

        for dv in ["BUY", "SELL"]:
            slice_rows.append(eval_slice(grp[grp["direction"] == dv], sym_lbl, "DIRECTION", "direction", dv, b_wr, b_ev))
        for dow in ["Mon", "Tue", "Wed", "Thu", "Fri"]:
            slice_rows.append(eval_slice(grp[grp["day_of_week"] == dow], sym_lbl, "DAY_OF_WEEK", "day_of_week", dow, b_wr, b_ev))
        for me in [True, False]:
            slice_rows.append(eval_slice(grp[grp["is_month_end"] == me], sym_lbl, "MONTH_END", "is_month_end", str(me), b_wr, b_ev))
        for dp in [True, False]:
            slice_rows.append(eval_slice(grp[grp["is_dual_pair_same_day"] == dp], sym_lbl, "DUAL_PAIR_SAME_DAY", "is_dual_pair_same_day", str(dp), b_wr, b_ev))
        for ch in [1, -1, 0]:
            slice_rows.append(eval_slice(grp[grp["cross_usd_coherence"] == ch], sym_lbl, "CROSS_USD_COHERENCE", "cross_usd_coherence", str(ch), b_wr, b_ev))

        grp["move_4bin"] = pd.cut(grp["move15m_atr"], bins=[1.5, 2.0, 2.5, 3.5, 999.0], right=False, labels=["[1.5, 2.0)", "[2.0, 2.5)", "[2.5, 3.5)", "[3.5, inf)"])
        for mb in ["[1.5, 2.0)", "[2.0, 2.5)", "[2.5, 3.5)", "[3.5, inf)"]:
            slice_rows.append(eval_slice(grp[grp["move_4bin"] == mb], sym_lbl, "MOVE15M_ATR_4BIN", "move15m_atr", mb, b_wr, b_ev))

        for feat in ["eta_range", "phi_urp", "u_tension", "w_twap_5m_ratio", "signed_z_vwap_15m", "cross_corr_15m_eur_gbp"]:
            grp[f"{feat}_q"] = assign_disjoint_quartiles(grp[feat])
            for qv, sq in grp.groupby(f"{feat}_q"):
                slice_rows.append(eval_slice(sq, sym_lbl, f"QUARTILE_{feat.upper()}", feat, str(qv), b_wr, b_ev))

        # Yearly 2015..2021 + Best-Year-Excluded 6-Year Total + Year x DST Matrix
        yr_evs = {}
        for yr in sorted(grp["year"].unique()):
            sub_y = grp[grp["year"] == yr]
            r_y = eval_slice(sub_y, sym_lbl, "YEARLY", "year", yr, b_wr, b_ev)
            yearly_rows.append(r_y)
            yr_evs[yr] = r_y["ev_01pip"]
            for dst_v in ["BST", "GMT"]:
                yearly_rows.append(eval_slice(sub_y[sub_y["dst_regime"] == dst_v], sym_lbl, "YEAR_X_DST", f"{yr}_{dst_v}", dst_v, b_wr, b_ev))
        best_yr = max(yr_evs, key=yr_evs.get)
        ex_best_grp = grp[grp["year"] != best_yr]
        yearly_rows.append(eval_slice(ex_best_grp, sym_lbl, "EX_BEST_YEAR_6YR", "year_excluded", f"ALL_EX_{best_yr}", b_wr, b_ev))

    # ==========================================================================
    # [5/5] Save Lightweight CSVs (3) & Spark Handover Manifest JSON
    # ==========================================================================
    ts_str = datetime.now(JST).strftime("%Y%m%d_%H%M%S")
    out_dir = STAGE2_DIR / f"output_gsr_2026w50_stage2_{ts_str}"
    out_dir.mkdir(parents=True, exist_ok=True)

    csv1 = out_dir / "is_ldnfix002_standalone_and_portfolio_gsr_2026w50.csv"
    csv2 = out_dir / "is_ldnfix002_disjoint_slices_gsr_2026w50.csv"
    csv3 = out_dir / "is_ldnfix002_yearly_and_bst_gmt_matrix_gsr_2026w50.csv"

    pd.DataFrame(standalone_rows).to_csv(csv1, index=False, encoding="utf-8")
    pd.DataFrame(slice_rows).to_csv(csv2, index=False, encoding="utf-8")
    pd.DataFrame(yearly_rows).to_csv(csv3, index=False, encoding="utf-8")
    for fp in (csv1, csv2, csv3):
        (STAGE2_DIR / fp.name).write_bytes(fp.read_bytes())

    manifest = {
        "schema_version": "2.2",
        "governance_version": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "pipeline_case_id": PIPELINE_CASE_ID,
        "record_id": RECORD_ID,
        "candidate_case_id": CANDIDATE_ID,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S"),
        "verification_status": "LOCAL_517MB_IS_ONLY_FULL_VERIFIED",
        "oos_locked": True,
        "gate1_audit": {
            "confirmed_6files_sha256": actual_sha,
            "stage1_manifest_live_sha256": live_s1_man_sha,
            "sha256_all_match": True,
            "total_rows": int(len(full)),
            "unique_trading_dates": int(len(daily_df)),
            "dual_pair_same_day_dates": int(len(dual_df)),
        },
        "primary_contracts_summary": standalone_rows,
        "daily_clustered_portfolio_hac": daily_hac_summary,
        "dual_pair_754d_outcome_correlation": dual_corr_audit,
        "capital_simulation_4schemes_50k": cap_sims,
        "output_files": {
            "output_dir": out_dir.name,
            "verifier_script": Path(__file__).name,
            "verifier_script_sha256": calc_sha256(Path(__file__)),
            "standalone_and_portfolio_csv": csv1.name,
            "standalone_and_portfolio_sha256": calc_sha256(csv1),
            "disjoint_slices_csv": csv2.name,
            "disjoint_slices_sha256": calc_sha256(csv2),
            "yearly_and_bst_gmt_matrix_csv": csv3.name,
            "yearly_and_bst_gmt_matrix_sha256": calc_sha256(csv3),
        },
    }
    man_path = out_dir / "spark_audit_handover_manifest_gsr_2026w50.json"
    man_txt = json.dumps(manifest, ensure_ascii=False, indent=2)
    man_path.write_text(man_txt, encoding="utf-8")
    (STAGE2_DIR / "spark_audit_handover_manifest_gsr_2026w50.json").write_text(man_txt, encoding="utf-8")

    print("\n[5/5] COMPLETED! Daily Portfolio HAC (+0.1p/+0.2p/+0.3p):")
    print(json.dumps(daily_hac_summary, ensure_ascii=False, indent=2))
    print("Dual-Pair 754d Outcome Correlation (+0.1p):", json.dumps(dual_corr_audit["0.1p"], ensure_ascii=False, indent=2))
    print("4-Scheme Capital Sim (+0.1p):", json.dumps(cap_sims["0.1p"], ensure_ascii=False, indent=2))
    print("Output SHA256s:", json.dumps(manifest["output_files"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
