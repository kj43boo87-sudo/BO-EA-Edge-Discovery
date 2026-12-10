#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2026W51 STAGE 2: GSR-LDNFIX-002 ONE-SHOT OOS (2022-2026) VERIFIER (v1.0.0)
Pipeline Case ID : GSR-2026W51 (Stage 2 Record ID: GSR-202612-W2-WED)
Candidate ID     : GSR-LDNFIX-002 (Authorized One-Shot OOS Unfiltered Contract)
Governance       : MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md

Enforced Verification Contract (Immutable W50->W51 Handover):
  1. Gate 1: Exact SHA256 verification of Stage 1 script, manifest, OOS ledger (1,439 rows), exclusions log (12 rows),
     W50 Decision, W50->W51 Handover, and Raw M1 EURUSD / GBPUSD.
  2. Primary Contract (Sole Pass/Fail Criterion):
     - Scheme 1: EURUSD ALL_POOLED (n=728, Open[t+1] -> Open[t+6] 300s, Tie=LOSE, Payout=1.85, Fixed 1,000 JPY).
     - Pass Criteria: +0.1p CLB_97.5%,t > 0, +0.2p WR > 54.0541%, and Peak Max DD <= 25.0%.
  3. Pre-Registered Secondary Contract:
     - Scheme 4: 2-Currency Risk-Parity Cap (1,000 JPY single day, 500 JPY each on 482 dual-pair days; n=957 dates).
  4. Pre-Registered Diagnostics:
     - EURUSD & GBPUSD Non-Cumulative Slices: dst_regime (BST vs GMT), direction (SELL vs BUY), year (2022..2026),
       w_twap_5m_is_fixed_bin (Q1<=0.304, Q2(0.304,0.388], Q3(0.388,0.470], Q4>0.470), legacy wick_rejection_grade.
     - WMR 5-Min Window Phase-Shift Diagnostic:
       First 2 min Open[t+1]->Open[t+3] (16:00-16:02 London) vs Last 3 min Open[t+3]->Open[t+6] (16:02-16:05 London).
     - Sequence Risk & Stationary Block Bootstrap (b=5, 10,000 replications):
       Peak-based Max DD%, Initial-50k-based Max DD%, and Bootstrap MDD_95%.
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
PIPELINE_CASE_ID = "GSR-2026W51"
RECORD_ID = "GSR-202612-W2-WED"
CANDIDATE_ID = "GSR-LDNFIX-002"
PAYOUT = 0.85
BREAKEVEN_WR = 1.0 / (1.0 + PAYOUT)
Z_975 = 1.959963984540054
JST = timezone(timedelta(hours=9))

BASE_DRIVE = Path(r"G:\マイドライブ")
PIPELINE_ROOT = BASE_DRIVE / r"AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告"
STAGE1_DIR = PIPELINE_ROOT / r"トレード手法の市場調査＆データ点検"
STAGE2_DIR = PIPELINE_ROOT / r"機会台帳突合＆IS統計・Plateau検証"
STAGE3_DIR = PIPELINE_ROOT / r"執行監査・週次総括・Git資産整理"
M1_DIR = BASE_DRIVE / r"通貨ペア\Dukascopy 1分足"

M1_SPECS = {
    "EURUSD": (M1_DIR / "EURUSD" / "2026.10.16EURUSD(5)-M1-No Session.csv", 0.0001, "029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d"),
    "GBPUSD": (M1_DIR / "GBPUSD" / "2026.10.16GBPUSD(3)-M1-No Session.csv", 0.0001, "05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803"),
}

EXPECTED_SHA256 = {
    "stage1_py": "ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0",
    "stage1_manifest": "5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728",
    "oos_ledger_csv": "aa808f341433f5405d713f4e02a4b4d6811698d2706fe0dc31a6c7c0b0c8f6eb",
    "exclusions_csv": "f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577",
    "w50_decision": "58e08cf66dfaf86a6914c5b9f012924ff8c011e007c635b13f851064fa9860e4",
    "w50_handover": "850fa9e818ddc8b6e66c3f3781f74a8c7bddc3d90f267ecba0439124e661979a",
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


def load_oos_open_prices(csv_path: Path, target_utc_strs: set) -> dict:
    """Loads 2022+ OOS Open prices for authorized One-Shot OOS verification."""
    lookup = {}
    with open(csv_path, "r", encoding="utf-8", errors="ignore") as f:
        for ln in f:
            if not ln or ln[0] not in "12":
                continue
            if ln[:4] < "2022":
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


def sequence_risk_and_bootstrap(pnl_jpy: np.ndarray, years: np.ndarray, init_cap: float = 50000.0, block_len: int = 5, n_boot: int = 10000, seed: int = 20261209) -> dict:
    bal, peak = init_cap, init_cap
    max_dd_jpy, max_dd_peak_pct = 0.0, 0.0
    cur_ls, max_ls = 0, 0
    for pnl in pnl_jpy:
        bal += float(pnl)
        if pnl < 0:
            cur_ls += 1
            max_ls = max(max_ls, cur_ls)
        elif pnl > 0:
            cur_ls = 0
        peak = max(peak, bal)
        dd_jpy = peak - bal
        max_dd_jpy = max(max_dd_jpy, dd_jpy)
        max_dd_peak_pct = max(max_dd_peak_pct, (dd_jpy / peak) * 100.0 if peak > 0 else 0.0)
    max_dd_init_pct = (max_dd_jpy / init_cap) * 100.0

    # Stationary Block Bootstrap (expected block length b=5, p=1/b=0.2)
    rng = np.random.default_rng(seed)
    n = len(pnl_jpy)
    p_stop = 1.0 / float(block_len)
    boot_mdds = np.empty(n_boot, dtype=np.float64)
    for b_idx in range(n_boot):
        sim = np.empty(n, dtype=np.float64)
        pos = int(rng.integers(0, n))
        for i in range(n):
            sim[i] = pnl_jpy[pos]
            if rng.random() < p_stop:
                pos = int(rng.integers(0, n))
            else:
                pos = (pos + 1) % n
        eq = init_cap + np.cumsum(sim)
        pk = np.maximum.accumulate(np.insert(eq, 0, init_cap))[1:]
        dd = (pk - eq) / np.maximum(pk, 1e-9) * 100.0
        boot_mdds[b_idx] = float(np.max(dd))

    yr_s = pd.Series(pnl_jpy).groupby(years).sum()
    return {
        "init_capital_jpy": round(init_cap, 2),
        "final_balance_jpy": round(bal, 2),
        "net_profit_jpy": round(bal - init_cap, 2),
        "max_dd_jpy": round(max_dd_jpy, 2),
        "max_dd_peak_pct": round(max_dd_peak_pct, 4),
        "max_dd_init_50k_pct": round(max_dd_init_pct, 4),
        "dd_within_25pct_peak": bool(max_dd_peak_pct <= 25.0),
        "max_consecutive_losses": int(max_ls),
        "bootstrap_b5_n10000_mdd_95pct": round(float(np.percentile(boot_mdds, 95)), 4),
        "bootstrap_b5_n10000_mdd_99pct": round(float(np.percentile(boot_mdds, 99)), 4),
        "worst_year": str(yr_s.idxmin()),
        "worst_year_pnl_jpy": round(float(yr_s.min()), 2),
    }


def main() -> None:
    paths = {
        "stage1_py": STAGE1_DIR / "profile_market_structure_gsr_2026w51_v1_0.py",
        "stage1_manifest": STAGE1_DIR / "stage1_to_stage2_handover_manifest_gsr_2026w51.json",
        "oos_ledger_csv": STAGE1_DIR / "oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv",
        "exclusions_csv": STAGE1_DIR / "exclusions_log_gsr_2026w51.csv",
        "w50_decision": STAGE3_DIR / "GSR-2026W50_decision.md",
        "w50_handover": STAGE1_DIR / "GSR-202612-W1-FRI_Stage3_to_Next_Monday_Stage1_Handover.md",
        "raw_m1_eurusd": M1_SPECS["EURUSD"][0],
        "raw_m1_gbpusd": M1_SPECS["GBPUSD"][0],
    }

    print("[1/5] Gate 1: Verifying SHA256 hashes of all 8 canonical W51 files...")
    actual_sha = {}
    for k, p in paths.items():
        if not p.exists():
            raise FileNotFoundError(f"Missing {k} at {p}")
        h = calc_sha256(p)
        actual_sha[k] = h
        if h != EXPECTED_SHA256[k]:
            raise RuntimeError(f"Gate 1 SHA256 MISMATCH on {k}: {h} != {EXPECTED_SHA256[k]}")
        print(f"  EXACT_MATCH | {k:16s} | {h}")

    df = pd.read_csv(paths["oos_ledger_csv"])
    assert len(df) == 1439 and (df["m1_continuity_pass"] == True).all()

    print("[2/5] Loading 2022-2026 OOS Raw M1 Open[t+1], Open[t+3] (Phase Diagnostic), and Open[t+6]...")
    opens = {}
    for sym, (m1_p, _, _) in M1_SPECS.items():
        sub = df[df["symbol"] == sym]
        t_entry = pd.to_datetime(sub["entry_utc"])
        t_mid = (t_entry + pd.Timedelta(minutes=2)).dt.strftime("%Y-%m-%d %H:%M:%S")
        t_set = set(sub["entry_utc"]).union(set(t_mid)).union(set(sub["expiry_utc"]))
        opens[sym] = load_oos_open_prices(m1_p, t_set)

    parts = []
    for sym, (_, pip_sz, _) in M1_SPECS.items():
        sub = df[df["symbol"] == sym].copy()
        sub["mid_utc"] = (pd.to_datetime(sub["entry_utc"]) + pd.Timedelta(minutes=2)).dt.strftime("%Y-%m-%d %H:%M:%S")
        sub["entry_open"] = sub["entry_utc"].map(opens[sym])
        sub["mid_open"] = sub["mid_utc"].map(opens[sym])
        sub["expiry_open"] = sub["expiry_utc"].map(opens[sym])
        sub = sub[sub["entry_open"].notna() & sub["expiry_open"].notna()].copy()
        dir_sign = np.where(sub["direction"] == "SELL", -1.0, 1.0)
        sub["signed_move_pips"] = np.round((sub["expiry_open"] - sub["entry_open"]) * dir_sign / pip_sz, 4)
        sub["phase1_first2m_pips"] = np.round((sub["mid_open"] - sub["entry_open"]) * dir_sign / pip_sz, 4)
        sub["phase2_last3m_pips"] = np.round((sub["expiry_open"] - sub["mid_open"]) * dir_sign / pip_sz, 4)
        for fp, col in [(0.0, "win_00pip"), (0.1, "win_01pip"), (0.2, "win_02pip"), (0.3, "win_03pip")]:
            sub[col] = (sub["signed_move_pips"] > fp + 1e-9).astype(int)
        sub["year"] = sub["trade_date"].str[:4]
        parts.append(sub)

    full = pd.concat(parts, ignore_index=True).sort_values(["trade_date", "symbol"]).reset_index(drop=True)
    assert len(full) == 1439

    print("[3/5] Computing Primary Contract (Scheme 1: EURUSD), Secondary Contract (Scheme 4), and Phase Diagnostics...")
    sa_rows = []
    slice_rows = []

    for sym, grp in full.groupby("symbol"):
        m1_b = hac_from_wins(grp["win_01pip"].to_numpy())
        b_wr, b_ev = m1_b["wr_pct"], m1_b["ev"]
        sec_lbl = "PRIMARY_CONTRACT_SCHEME1" if sym == "EURUSD" else "REFERENCE_GBPUSD"
        sa_rows.append(eval_slice(grp, sym, sec_lbl, "cohort", f"{sym}_ALL_POOLED", b_wr, b_ev))

        for col_n in ["dst_regime", "direction", "year", "w_twap_5m_is_fixed_bin", "wick_rejection_grade", "is_month_end"]:
            for val, sub_g in grp.groupby(col_n):
                slice_rows.append(eval_slice(sub_g, sym, f"DIAG_{col_n.upper()}", col_n, str(val), b_wr, b_ev))

    # WMR 5-Min Window Phase-Shift Diagnostic (First 2 min vs Last 3 min)
    phase_diag = {}
    for sym, grp in full.groupby("symbol"):
        p1 = grp["phase1_first2m_pips"].dropna()
        p2 = grp["phase2_last3m_pips"].dropna()
        phase_diag[sym] = {
            "first2m_1600_1602_median_pips": round(float(p1.median()), 4),
            "first2m_1600_1602_win_gt0_pct": round(float((p1 > 0).mean() * 100.0), 2),
            "last3m_1602_1605_median_pips": round(float(p2.median()), 4),
            "last3m_1602_1605_win_gt0_pct": round(float((p2 > 0).mean() * 100.0), 2),
        }

    # Secondary Contract: Scheme 4 Daily Risk-Parity (n=957 unique OOS dates)
    daily_recs = []
    for td, gd in full.groupby("trade_date"):
        rec = {"trade_date": td, "year": td[:4], "n_pairs": len(gd)}
        eur_r = gd[gd["symbol"] == "EURUSD"]
        gbp_r = gd[gd["symbol"] == "GBPUSD"]
        rec["has_eur"] = len(eur_r) == 1
        rec["has_gbp"] = len(gbp_r) == 1
        for col in ["win_00pip", "win_01pip", "win_02pip", "win_03pip"]:
            pe = (PAYOUT if int(eur_r[col].iloc[0]) == 1 else -1.0) if rec["has_eur"] else 0.0
            pg = (PAYOUT if int(gbp_r[col].iloc[0]) == 1 else -1.0) if rec["has_gbp"] else 0.0
            rec[f"s1_pnl_{col}"] = 1000.0 * pe
            rec[f"s4_ret_{col}"] = 0.5 * (pe + pg) if (rec["has_eur"] and rec["has_gbp"]) else (pe + pg)
            rec[f"s4_pnl_{col}"] = 1000.0 * rec[f"s4_ret_{col}"]
        daily_recs.append(rec)
    daily_df = pd.DataFrame(daily_recs).sort_values("trade_date").reset_index(drop=True)
    assert len(daily_df) == 957

    s4_hac = {lbl: hac_from_payoffs(daily_df[f"s4_ret_{col}"].to_numpy()) for lbl, col in [("0.0p", "win_00pip"), ("0.1p", "win_01pip"), ("0.2p", "win_02pip"), ("0.3p", "win_03pip")]}

    print("[4/5] Running Sequence Risk & Stationary Block Bootstrap (b=5, n=10,000)...")
    eur_only = daily_df[daily_df["has_eur"]]
    seq_risk = {
        "Scheme1_EURUSD_01pip": sequence_risk_and_bootstrap(eur_only["s1_pnl_win_01pip"].to_numpy(), eur_only["year"].to_numpy()),
        "Scheme1_EURUSD_02pip": sequence_risk_and_bootstrap(eur_only["s1_pnl_win_02pip"].to_numpy(), eur_only["year"].to_numpy()),
        "Scheme4_RiskParity_01pip": sequence_risk_and_bootstrap(daily_df["s4_pnl_win_01pip"].to_numpy(), daily_df["year"].to_numpy()),
        "Scheme4_RiskParity_02pip": sequence_risk_and_bootstrap(daily_df["s4_pnl_win_02pip"].to_numpy(), daily_df["year"].to_numpy()),
    }

    prim = [r for r in sa_rows if r["symbol"] == "EURUSD"][0]
    prim_pass = bool(prim["clb_t_pos_01pip"] and prim["wr_02pip_pct"] > BREAKEVEN_WR * 100.0 and seq_risk["Scheme1_EURUSD_01pip"]["dd_within_25pct_peak"])
    verdict = "OOS_PASS" if prim_pass else "OOS_FAIL"

    ts_str = datetime.now(JST).strftime("%Y%m%d_%H%M%S")
    out_dir = STAGE2_DIR / f"output_gsr_2026w51_oos_{ts_str}"
    out_dir.mkdir(parents=True, exist_ok=True)

    csv1 = out_dir / "oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv"
    csv2 = out_dir / "oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv"
    pd.DataFrame(sa_rows).to_csv(csv1, index=False, encoding="utf-8")
    pd.DataFrame(slice_rows).to_csv(csv2, index=False, encoding="utf-8")
    (STAGE2_DIR / csv1.name).write_bytes(csv1.read_bytes())
    (STAGE2_DIR / csv2.name).write_bytes(csv2.read_bytes())

    manifest = {
        "schema_version": "2.2",
        "governance_version": "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md",
        "pipeline_case_id": PIPELINE_CASE_ID,
        "record_id": RECORD_ID,
        "candidate_case_id": CANDIDATE_ID,
        "script_version": SCRIPT_VERSION,
        "generated_at_jst": datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S"),
        "verification_status": "LOCAL_OOS_517MB_FULL_VERIFIED",
        "primary_contract_verdict": verdict,
        "gate1_audit": {"confirmed_sha256": actual_sha, "sha256_all_match": True, "oos_rows_pass": int(len(full)), "unique_oos_dates": int(len(daily_df))},
        "primary_contract_scheme1_eurusd": prim,
        "secondary_contract_scheme4_hac": s4_hac,
        "wmr_phase_shift_diagnostic": phase_diag,
        "sequence_risk_and_bootstrap": seq_risk,
        "output_files": {
            "output_dir": out_dir.name,
            "verifier_script": Path(__file__).name,
            "verifier_script_sha256": calc_sha256(Path(__file__)),
            "standalone_and_portfolio_csv": csv1.name,
            "standalone_and_portfolio_sha256": calc_sha256(csv1),
            "disjoint_slices_yearly_csv": csv2.name,
            "disjoint_slices_yearly_sha256": calc_sha256(csv2),
        },
    }
    man_path = out_dir / "spark_audit_handover_manifest_gsr_2026w51.json"
    man_txt = json.dumps(manifest, ensure_ascii=False, indent=2)
    man_path.write_text(man_txt, encoding="utf-8")
    (STAGE2_DIR / "spark_audit_handover_manifest_gsr_2026w51.json").write_text(man_txt, encoding="utf-8")

    print("\n[5/5] COMPLETED! Primary Contract Verdict:", verdict)
    print(json.dumps({"primary": prim, "scheme4_01p": s4_hac["0.1p"], "phase_diag": phase_diag, "seq_risk": seq_risk}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
