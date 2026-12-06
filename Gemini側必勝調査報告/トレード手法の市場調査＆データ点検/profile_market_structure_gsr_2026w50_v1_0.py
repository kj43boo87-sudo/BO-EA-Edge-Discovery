#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GSR-2026W50 Stage 1 (v1.0.0):
  - Dedicated Pure Label-Free Opportunity Ledger for GSR-LDNFIX-002
    (EURUSD / GBPUSD M1, London 16:00 Fixing Unfiltered Baseline Contract)
  - Strictly IS-Only: 2015-01-01 00:00:00 UTC .. 2021-12-31 23:59:59 UTC (oos_locked: true)
  - 2022-01-01+ OOS rows are physically skipped during raw CSV streaming (never stored in memory)
  - Gate 1 Automatic Verification:
      1. Exact SHA256 verification of EURUSD M1, GBPUSD M1, and W49 reference ledger
      2. 100% row-level match assertion (0 diffs) against W49 GSR-LDNFIX-001
         (EURUSD: 1,127 rows, GBPUSD: 1,157 rows) on:
         (symbol, trade_date, signal_utc, entry_utc, expiry_utc, direction, dst_offset)
  - Pure Label-Free Enforcement: ZERO win/loss or future return columns in output CSV
  - Row-level exclusion audit log exported to exclusions_log_gsr_2026w50.csv
"""

import calendar
import csv
import hashlib
import json
import math
import os
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import numpy as np
import pandas as pd

SCRIPT_VERSION = "1.0.0"
PIPELINE_CASE_ID = "GSR-2026W50"
CANDIDATE_CASE_ID = "GSR-LDNFIX-002"

try:
    TZ_UTC = ZoneInfo("UTC")
    TZ_TOKYO = ZoneInfo("Asia/Tokyo")
    TZ_LONDON = ZoneInfo("Europe/London")
except ZoneInfoNotFoundError as exc:
    sys.stderr.write(
        "[ERROR] IANA タイムゾーンデータベース (tzdata) が見つかりません。\n"
        "Windows 環境では PowerShell で以下を実行してから再実行してください:\n"
        "    pip install tzdata\n"
        f"詳細: {exc}\n"
    )
    sys.exit(1)

DEFAULT_RAW_PATHS = {
    "EURUSD": r"G:\マイドライブ\通貨ペア\Dukascopy 1分足\EURUSD\2026.10.16EURUSD(5)-M1-No Session.csv",
    "GBPUSD": r"G:\マイドライブ\通貨ペア\Dukascopy 1分足\GBPUSD\2026.10.16GBPUSD(3)-M1-No Session.csv",
}
EXPECTED_SHA256 = {
    "EURUSD": "029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d",
    "GBPUSD": "05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803",
    "W49_LEDGER": "0272871721a3e96b6ace75afaa72e13708c8d398355a2cc971459d8cdec1a1c1",
}
PIP_SIZE_MAP = {
    "EURUSD": 0.0001,
    "GBPUSD": 0.0001,
}
EXPECTED_W49_COUNTS = {
    "EURUSD": 1127,
    "GBPUSD": 1157,
}

DEFAULT_STAGE1_DIR = r"G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\トレード手法の市場調査＆データ点検"
W49_LEDGER_FILENAME = "is_2015_2021_opportunity_ledger_multifix_gsr_2026w49.csv"

IS_START_DATE = "2015-01-01"
IS_END_DATE = "2021-12-31"
OOS_START_DATE = "2022-01-01"


def compute_sha256(filepath: str) -> str:
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_exact_sha256(filepath: str, expected_hex: str, label: str) -> dict:
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"[GATE1_FAIL] Required file missing ({label}): {filepath}")
    actual = compute_sha256(filepath)
    if actual.lower() != expected_hex.lower():
        raise RuntimeError(
            f"[GATE1_FAIL] SHA256 mismatch for {label} ({filepath}):\n"
            f"  expected: {expected_hex}\n"
            f"  actual:   {actual}"
        )
    return {
        "label": label,
        "file_path": filepath,
        "bytes": os.path.getsize(filepath),
        "sha256": actual,
        "expected_sha256": expected_hex,
        "status": "EXACT_MATCH",
    }


def is_month_end_weekday(d: date) -> bool:
    """
    Deterministic, pre-known calendar definition (zero future lookahead):
    True iff `d` is the last weekday (Mon-Fri) of its calendar month.
    """
    last_dom = calendar.monthrange(d.year, d.month)[1]
    last_day = date(d.year, d.month, last_dom)
    while last_day.weekday() >= 5:  # Sat=5, Sun=6
        last_day -= timedelta(days=1)
    return d == last_day


def classify_wick_cohort(wick_r: float, bar_t_dir: int, move_dir: int) -> tuple:
    """
    Reference ablation classification (matching W48/W49 definition):
      - is_cand = (wick_r >= 0.35 - 1e-9) or (bar_t_dir != move_dir)
      - not is_cand -> ("NONE", "CONTROL_ONLY")
      - is_cand and wick_r >= 0.25 - 1e-9 -> ("PURE_STRONG", "CANDIDATE")
      - is_cand and wick_r <  0.25 - 1e-9 -> ("WEAK_SUB", "EXCLUDED_TRAP06")
    Note: GSR-LDNFIX-002 primary contract is unfiltered ALL_POOLED (move15m_atr >= 1.5).
    """
    is_cand = (wick_r >= 0.35 - 1e-9) or (bar_t_dir != move_dir)
    if not is_cand:
        return "NONE", "CONTROL_ONLY"
    if wick_r >= 0.25 - 1e-9:
        return "PURE_STRONG", "CANDIDATE"
    return "WEAK_SUB", "EXCLUDED_TRAP06"


def build_london_utc_minute_set() -> set:
    """
    Collect UTC HH:MM strings needed for London 15:59 signal (BST=14:59 UTC, GMT=15:59 UTC):
      - History: 14:40 .. 15:59 UTC (covers t-14..t for both BST and GMT)
      - Continuity presence check: up to 16:05 UTC (t+6 for GMT)
    """
    needed = set()
    t0 = datetime(2020, 1, 1, 14, 30)
    for m in range(100):  # 14:30 .. 16:09 UTC
        needed.add((t0 + timedelta(minutes=m)).strftime("%H:%M"))
    return needed


def load_raw_m1_is_only(raw_csv_path: str, symbol: str, needed_utc_minutes: set) -> tuple:
    """
    Memory-efficient streaming loader that PHYSICALLY BLOCKS all 2022-01-01+ OOS rows.
    Reads OHLC + Volume strictly for IS (2015-01-01 .. 2021-12-31).
    """
    pip_size = PIP_SIZE_MAP[symbol]
    total_raw_rows = 0
    dropped_pre_2015 = 0
    is_total_rows = 0
    oos_rows_physically_skipped = 0
    ohlc_anomalies = 0
    is_min_dt = None
    is_max_dt = None

    bar_map = {}

    with open(raw_csv_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        for row in reader:
            total_raw_rows += 1
            if len(row) < 6:
                continue
            d_raw, t_raw = row[0].strip(), row[1].strip()
            if not d_raw or not d_raw[0].isdigit():
                continue
            d_iso = d_raw.replace(".", "-")
            if d_iso < IS_START_DATE:
                dropped_pre_2015 += 1
                continue
            if d_iso >= OOS_START_DATE:
                # Physical OOS barrier: never parse OHLC or store in memory
                oos_rows_physically_skipped += 1
                continue

            o = float(row[2])
            h = float(row[3])
            l = float(row[4])
            c = float(row[5])
            if h < l or o > h or o < l or c > h or c < l:
                ohlc_anomalies += 1
                continue

            vol = 0.0
            if len(row) >= 7:
                v_str = row[6].strip()
                if v_str:
                    try:
                        v_val = float(v_str)
                        vol = v_val if (math.isfinite(v_val) and v_val >= 0.0) else 0.0
                    except ValueError:
                        vol = 0.0

            dt_str = f"{d_iso} {t_raw}:00"
            is_total_rows += 1
            if is_min_dt is None:
                is_min_dt = dt_str
            is_max_dt = dt_str

            if t_raw in needed_utc_minutes:
                dt_utc = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ_UTC)
                bar_map[dt_utc] = (o, h, l, c, (h - l) / pip_size, vol)

    audit = {
        "symbol": symbol,
        "oos_locked": True,
        "total_raw_rows": total_raw_rows,
        "dropped_pre_2015_rows": dropped_pre_2015,
        "is_2015_2021_total_rows": is_total_rows,
        "is_range_utc": [is_min_dt, is_max_dt],
        "oos_2022_plus_rows_physically_skipped": oos_rows_physically_skipped,
        "ohlc_anomalies_dropped": ohlc_anomalies,
        "london_window_bars_loaded": len(bar_map),
    }
    return bar_map, audit


def compute_london_features(bar_map: dict, sig_dt_utc: datetime, pip_size: float) -> dict:
    """
    Compute strictly Label-Free features using ONLY confirmed bars <= sig_dt_utc (available_at <= t).
    Continuity check for t+1..t+6 performs timestamp presence check ONLY (zero price access).
    """
    atr_bars = []
    for k in range(-13, 1):
        dt_k = sig_dt_utc + timedelta(minutes=k)
        b = bar_map.get(dt_k)
        if b is None:
            return {"status": "MISSING_ATR_HISTORY", "m1_continuity_pass": False}
        atr_bars.append(b)

    atr14_pips = float(np.mean([b[4] for b in atr_bars]))
    if atr14_pips <= 0.0:
        return {"status": "ZERO_ATR14", "m1_continuity_pass": False}

    win_15 = []
    for k in range(-14, 1):
        dt_k = sig_dt_utc + timedelta(minutes=k)
        b = bar_map.get(dt_k)
        if b is None:
            return {"status": "MISSING_15M_WINDOW", "m1_continuity_pass": False}
        win_15.append(b)

    # Continuity presence check for t+1 .. t+6 (ZERO price/return read)
    missing_fwd = []
    for k in range(1, 7):
        dt_k = sig_dt_utc + timedelta(minutes=k)
        if dt_k not in bar_map:
            missing_fwd.append(k)

    cont_pass = (len(missing_fwd) == 0)
    cont_status = "PASS_6BAR_COMPLETE" if cont_pass else f"FAIL_GAP_T+{','.join(map(str, missing_fwd))}"

    opens = [b[0] for b in win_15]
    highs = [b[1] for b in win_15]
    lows = [b[2] for b in win_15]
    closes = [b[3] for b in win_15]
    vols = [b[5] for b in win_15]

    max_high = max(highs)
    min_low = min(lows)
    r15_price = max_high - min_low
    pre_15m_range_pips = r15_price / pip_size

    signed_move_price = closes[-1] - opens[0]
    pre_15m_body_pips = abs(signed_move_price) / pip_size
    move15m_atr = pre_15m_body_pips / atr14_pips

    bar_t_open, bar_t_high, bar_t_low, bar_t_close, _, _ = win_15[-1]
    bar_t_range = bar_t_high - bar_t_low
    bar_t_dir = 1 if bar_t_close > bar_t_open else (-1 if bar_t_close < bar_t_open else 0)

    if signed_move_price > 0:
        direction = "SELL"
        move_dir = 1
        s_t = 1.0
        counter_wick = bar_t_high - max(bar_t_open, bar_t_close)
        k_star = max(i for i, h in enumerate(highs) if h == max_high)
        e_star = max_high
        gamma = 0.5
    elif signed_move_price < 0:
        direction = "BUY"
        move_dir = -1
        s_t = -1.0
        counter_wick = min(bar_t_open, bar_t_close) - bar_t_low
        k_star = max(i for i, l in enumerate(lows) if l == min_low)
        e_star = min_low
        gamma = 2.0
    else:
        direction = "FLAT"
        move_dir = 0
        s_t = 0.0
        counter_wick = 0.0
        k_star = 14
        e_star = closes[-1]
        gamma = 1.0

    wick_rejection_ratio = (counter_wick / bar_t_range) if bar_t_range > 0 else 0.0

    if r15_price > 0 and s_t != 0.0:
        eta_range = abs(signed_move_price) / r15_price
        theta_peak = (14.0 - float(k_star)) / 14.0
        psi_reject = max(0.0, min(1.0, s_t * (e_star - closes[-1]) / r15_price))
        phi_urp = 4.0 * psi_reject * eta_range * ((1.0 - theta_peak) ** gamma)
        u_tension = eta_range * (1.0 - psi_reject)
    else:
        eta_range = 0.0
        theta_peak = 0.0
        psi_reject = 0.0
        phi_urp = 0.0
        u_tension = 0.0

    # z_vwap_15m: volume-weighted typical price VWAP & std over 15:45..15:59 (NaN if sum(V)<=0 or sigma<=0)
    total_vol = sum(vols)
    if total_vol > 0.0:
        tps = [(h + l + c) / 3.0 for h, l, c in zip(highs, lows, closes)]
        vwap_15 = sum(v * tp for v, tp in zip(vols, tps)) / total_vol
        var_15 = sum(v * ((tp - vwap_15) ** 2) for v, tp in zip(vols, tps)) / total_vol
        sigma_15 = math.sqrt(var_15) if var_15 > 0.0 else 0.0
        z_vwap_15m = round((closes[-1] - vwap_15) / sigma_15, 6) if sigma_15 > 0.0 else np.nan
    else:
        z_vwap_15m = np.nan

    # w_twap_5m_ratio: sum(|C_k - O_k|, last 5m 15:55..15:59) / sum(|C_k - O_k|, 15m 15:45..15:59)
    abs_bodies = [abs(c - o) for o, c in zip(opens, closes)]
    denom_15m = sum(abs_bodies)
    if denom_15m > 0.0:
        w_twap_5m_ratio = round(sum(abs_bodies[-5:]) / denom_15m, 6)
    else:
        w_twap_5m_ratio = np.nan

    # 1m returns for cross_corr_15m_eur_gbp
    rets_15 = [(c - o) / o if o > 0.0 else np.nan for o, c in zip(opens, closes)]

    return {
        "status": "OK",
        "direction": direction,
        "move_dir": move_dir,
        "bar_t_dir": bar_t_dir,
        "atr14_pips": round(atr14_pips, 4),
        "pre_15m_range_pips": round(pre_15m_range_pips, 4),
        "pre_15m_body_pips": round(pre_15m_body_pips, 4),
        "move15m_atr": round(move15m_atr, 4),
        "wick_rejection_ratio": round(wick_rejection_ratio, 4),
        "wick_rejection_ratio_raw": wick_rejection_ratio,
        "eta_range": round(eta_range, 6),
        "theta_peak": round(theta_peak, 6),
        "psi_reject": round(psi_reject, 6),
        "phi_urp": round(phi_urp, 6),
        "u_tension": round(u_tension, 6),
        "z_vwap_15m": z_vwap_15m,
        "w_twap_5m_ratio": w_twap_5m_ratio,
        "rets_15": rets_15,
        "m1_continuity_pass": cont_pass,
        "continuity_6bar_status": cont_status,
    }


def compute_cross_pair_metrics(feat_eur: dict, feat_gbp: dict) -> tuple:
    """
    Compute cross-pair structural observation columns at available_at <= t (15:59 London):
      - cross_usd_coherence: +1 if both valid & same 15m move direction, -1 if opposite, 0 if missing/FLAT
      - cross_corr_15m_eur_gbp: Pearson correlation of 15m 1-min returns (NaN if missing or zero variance)
    """
    if (
        feat_eur is None
        or feat_gbp is None
        or feat_eur.get("status") != "OK"
        or feat_gbp.get("status") != "OK"
    ):
        return 0, np.nan

    d_eur = feat_eur["move_dir"]
    d_gbp = feat_gbp["move_dir"]
    if d_eur == 0 or d_gbp == 0:
        coherence = 0
    else:
        coherence = 1 if (d_eur == d_gbp) else -1

    r_e = np.array(feat_eur["rets_15"], dtype=float)
    r_g = np.array(feat_gbp["rets_15"], dtype=float)
    if np.any(np.isnan(r_e)) or np.any(np.isnan(r_g)):
        corr = np.nan
    elif float(np.std(r_e)) == 0.0 or float(np.std(r_g)) == 0.0:
        corr = np.nan
    else:
        corr = round(float(np.corrcoef(r_e, r_g)[0, 1]), 6)

    return coherence, corr


def generate_ldnfix002_ledger(bar_maps_is: dict, out_csv_path: str) -> tuple:
    """
    Generate Pure Label-Free GSR-LDNFIX-002 IS (2015-2021) opportunity ledger
    for EURUSD and GBPUSD (unfiltered ALL_POOLED: move15m_atr >= 1.5).
    """
    symbols = ["EURUSD", "GBPUSD"]
    daily_feats = {}  # (symbol, trade_date_iso) -> feat
    daily_meta = {}   # trade_date_iso -> (sig_utc, entry_utc, expiry_utc, dst_regime, dst_offset, dow, month_end)
    exclusions = []

    d_cur = date(2015, 1, 1)
    d_end = date(2021, 12, 31)

    while d_cur <= d_end:
        if d_cur.weekday() < 5:
            d_iso = d_cur.isoformat()
            sig_local = datetime(d_cur.year, d_cur.month, d_cur.day, 15, 59, 0, tzinfo=TZ_LONDON)
            sig_utc = sig_local.astimezone(TZ_UTC)
            entry_utc = sig_utc + timedelta(minutes=1)
            expiry_utc = sig_utc + timedelta(minutes=6)
            dst_regime = sig_local.tzname()  # BST or GMT
            dst_offset = sig_local.utcoffset().total_seconds() / 3600.0
            dow = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][d_cur.weekday()]
            m_end = is_month_end_weekday(d_cur)
            daily_meta[d_iso] = (sig_utc, entry_utc, expiry_utc, dst_regime, dst_offset, dow, m_end)

            for sym in symbols:
                bmap = bar_maps_is.get(sym, {})
                if sig_utc not in bmap:
                    exclusions.append({
                        "case_id": CANDIDATE_CASE_ID,
                        "symbol": sym,
                        "trade_date": d_iso,
                        "signal_utc": sig_utc.strftime("%Y-%m-%d %H:%M:%S"),
                        "reason": "MISSING_SIGNAL_BAR_HOLIDAY_OR_GAP",
                    })
                    continue

                feat = compute_london_features(bmap, sig_utc, PIP_SIZE_MAP[sym])
                if feat["status"] != "OK":
                    exclusions.append({
                        "case_id": CANDIDATE_CASE_ID,
                        "symbol": sym,
                        "trade_date": d_iso,
                        "signal_utc": sig_utc.strftime("%Y-%m-%d %H:%M:%S"),
                        "reason": feat["status"],
                    })
                    continue

                daily_feats[(sym, d_iso)] = feat
                if feat["move15m_atr"] >= 1.5 and feat["direction"] != "FLAT" and not feat["m1_continuity_pass"]:
                    exclusions.append({
                        "case_id": CANDIDATE_CASE_ID,
                        "symbol": sym,
                        "trade_date": d_iso,
                        "signal_utc": sig_utc.strftime("%Y-%m-%d %H:%M:%S"),
                        "reason": feat["continuity_6bar_status"],
                    })

        d_cur += timedelta(days=1)

    # Identify qualifying dates per symbol (ALL_POOLED: move15m_atr >= 1.5 and direction != FLAT)
    qual_dates = {
        sym: {
            d_iso
            for (s, d_iso), f in daily_feats.items()
            if s == sym and f["move15m_atr"] >= 1.5 and f["direction"] != "FLAT"
        }
        for sym in symbols
    }
    dual_same_days = qual_dates["EURUSD"].intersection(qual_dates["GBPUSD"])

    # Precompute cross-pair metrics for all dates present in either qualifying set
    cross_metrics_by_date = {}
    for d_iso in qual_dates["EURUSD"].union(qual_dates["GBPUSD"]):
        f_eur = daily_feats.get(("EURUSD", d_iso))
        f_gbp = daily_feats.get(("GBPUSD", d_iso))
        cross_metrics_by_date[d_iso] = compute_cross_pair_metrics(f_eur, f_gbp)

    rows = []
    for sym in symbols:
        seq = 0
        for d_iso in sorted(qual_dates[sym]):
            seq += 1
            feat = daily_feats[(sym, d_iso)]
            sig_utc, entry_utc, expiry_utc, dst_regime, dst_offset, dow, m_end = daily_meta[d_iso]
            wick_grade, cohort_role = classify_wick_cohort(
                feat["wick_rejection_ratio_raw"], feat["bar_t_dir"], feat["move_dir"]
            )
            coherence, corr_15m = cross_metrics_by_date[d_iso]

            rows.append({
                "opportunity_id": f"{CANDIDATE_CASE_ID}-{sym}-{seq:04d}",
                "case_id": CANDIDATE_CASE_ID,
                "symbol": sym,
                "trade_date": d_iso,
                "day_of_week": dow,
                "dst_regime": dst_regime,
                "dst_offset": dst_offset,
                "signal_utc": sig_utc.strftime("%Y-%m-%d %H:%M:%S"),
                "entry_utc": entry_utc.strftime("%Y-%m-%d %H:%M:%S"),
                "expiry_utc": expiry_utc.strftime("%Y-%m-%d %H:%M:%S"),
                "direction": feat["direction"],
                "atr14_pips": feat["atr14_pips"],
                "pre_15m_body_pips": feat["pre_15m_body_pips"],
                "pre_15m_range_pips": feat["pre_15m_range_pips"],
                "move15m_atr": feat["move15m_atr"],
                "wick_rejection_ratio": feat["wick_rejection_ratio"],
                "wick_rejection_grade": wick_grade,
                "cohort_role": cohort_role,
                "eta_range": feat["eta_range"],
                "theta_peak": feat["theta_peak"],
                "psi_reject": feat["psi_reject"],
                "phi_urp": feat["phi_urp"],
                "m1_continuity_pass": feat["m1_continuity_pass"],
                "is_month_end": m_end,
                "z_vwap_15m": feat["z_vwap_15m"],
                "u_tension": feat["u_tension"],
                "w_twap_5m_ratio": feat["w_twap_5m_ratio"],
                "is_dual_pair_same_day": (d_iso in dual_same_days),
                "cross_usd_coherence": coherence,
                "cross_corr_15m_eur_gbp": corr_15m,
            })

    df_out = pd.DataFrame(rows)
    # Guard: assert ZERO win/loss or future return columns
    forbidden = {"win_loss_label", "net_pips_result", "win", "pnl", "return", "future_close"}
    leaked = forbidden.intersection(set(df_out.columns))
    if leaked:
        raise RuntimeError(f"[LABEL_FREE_VIOLATION] Forbidden columns found: {leaked}")

    df_out.to_csv(out_csv_path, index=False)

    # Detailed manifest stats
    by_symbol = {}
    for sym in symbols:
        sub = df_out[df_out["symbol"] == sym] if len(df_out) else pd.DataFrame()
        by_symbol[sym] = {
            "total_rows": int(len(sub)),
            "continuity_pass_rows": int(sub["m1_continuity_pass"].sum()) if len(sub) else 0,
            "dst_breakdown": sub["dst_regime"].value_counts().to_dict() if len(sub) else {},
            "direction_breakdown": sub["direction"].value_counts().to_dict() if len(sub) else {},
            "grade_breakdown": sub["wick_rejection_grade"].value_counts().to_dict() if len(sub) else {},
            "is_month_end_true_rows": int(sub["is_month_end"].sum()) if len(sub) else 0,
            "is_dual_pair_same_day_rows": int(sub["is_dual_pair_same_day"].sum()) if len(sub) else 0,
            "nan_counts": {
                "z_vwap_15m": int(sub["z_vwap_15m"].isna().sum()) if len(sub) else 0,
                "w_twap_5m_ratio": int(sub["w_twap_5m_ratio"].isna().sum()) if len(sub) else 0,
                "cross_corr_15m_eur_gbp": int(sub["cross_corr_15m_eur_gbp"].isna().sum()) if len(sub) else 0,
            },
        }

    summary = {
        "file": os.path.basename(out_csv_path),
        "sha256": compute_sha256(out_csv_path),
        "bytes": os.path.getsize(out_csv_path),
        "label_free_columns_only": True,
        "oos_locked": True,
        "total_rows": int(len(df_out)),
        "dual_pair_same_day_unique_dates": int(len(dual_same_days)),
        "by_symbol": by_symbol,
        "exclusions_count": len(exclusions),
        "exclusions_by_reason": dict(Counter(e["reason"] for e in exclusions)),
    }
    return df_out, summary, exclusions


def assert_gate1_match_against_w49(df_w50: pd.DataFrame, w49_csv_path: str) -> dict:
    """
    Gate 1 Mandatory Reconciliation:
    Assert 100% exact match (0 diffs) between W50 GSR-LDNFIX-002 and W49 GSR-LDNFIX-001
    for EURUSD (1,127 rows) and GBPUSD (1,157 rows) on:
      (symbol, trade_date, signal_utc, entry_utc, expiry_utc, direction, dst_offset)
    """
    df_w49_all = pd.read_csv(w49_csv_path)
    df_w49 = df_w49_all[df_w49_all["case_id"] == "GSR-LDNFIX-001"].copy()

    def build_key_set(df, entry_col, expiry_col, offset_col):
        keys = set()
        for r in df.itertuples(index=False):
            keys.add((
                str(r.symbol),
                str(r.trade_date),
                str(r.signal_utc),
                str(getattr(r, entry_col)),
                str(getattr(r, expiry_col)),
                str(r.direction),
                round(float(getattr(r, offset_col)), 4),
            ))
        return keys

    results = {}
    for sym, exp_cnt in EXPECTED_W49_COUNTS.items():
        s50 = df_w50[df_w50["symbol"] == sym]
        s49 = df_w49[df_w49["symbol"] == sym]

        if len(s50) != exp_cnt or len(s49) != exp_cnt:
            raise RuntimeError(
                f"[GATE1_FAIL] Row count mismatch for {sym}: "
                f"W50={len(s50)}, W49={len(s49)}, expected={exp_cnt}"
            )

        k50 = build_key_set(s50, "entry_utc", "expiry_utc", "dst_offset")
        k49 = build_key_set(s49, "expected_entry_utc", "expected_expiry_utc", "utc_offset_hours")
        only_50 = sorted(k50 - k49)
        only_49 = sorted(k49 - k50)

        if only_50 or only_49:
            raise RuntimeError(
                f"[GATE1_FAIL] Key mismatch vs W49 for {sym}: "
                f"only_in_W50={len(only_50)} (sample: {only_50[:3]}), "
                f"only_in_W49={len(only_49)} (sample: {only_49[:3]})"
            )

        results[sym] = {
            "expected_rows": exp_cnt,
            "w50_rows": int(len(s50)),
            "w49_rows": int(len(s49)),
            "diff_count": 0,
            "status": "100%_EXACT_MATCH",
        }

    return results


def write_handover_markdown(manifest: dict, out_md_path: str):
    led = manifest["ledger_summary"]
    g1 = manifest["gate1_w49_reconciliation"]
    sha = manifest["gate1_input_sha256_audits"]
    lines = [
        "# HANDOVER_GSR_2026W50_STAGE1 — 第1工程→第2工程 引き継ぎ書（ローカル全量実測確定版）",
        "",
        f"- **案件ID**: `{manifest['case_id']}` / **対象候補**: `{manifest['candidate_case_id']}`",
        f"- **実行日時 (JST)**: `{manifest['executed_at_jst']}`",
        f"- **スクリプト**: `profile_market_structure_gsr_2026w50_v1_0.py` (v{manifest['script_version']}, SHA256: `{manifest['script_sha256']}`)",
        "- **OOS遮断状態**: `oos_locked: true`（EURUSD / GBPUSD の `2022-01-01+` を読み込み段階で物理スキップ）",
        "- **Label-Free純度**: 勝敗・損益・未来リターン列ゼロ（物理削除済）",
        "",
        "## 1. Gate 1 入力原本SHA256＆W49台帳完全突合結果",
        "| 対象ファイル | Bytes | SHA256 | 照合ステータス |",
        "| :--- | ---: | :--- | :--- |",
    ]
    for k in ["EURUSD", "GBPUSD", "W49_LEDGER"]:
        a = sha[k]
        lines.append(f"| {a['label']} | {a['bytes']:,} | `{a['sha256']}` | **{a['status']}** |")

    lines += [
        "",
        f"- **W49 `GSR-LDNFIX-001` 突合アサーション**: EURUSD `{g1['EURUSD']['w50_rows']}`行（差分 `{g1['EURUSD']['diff_count']}`件 / `{g1['EURUSD']['status']}`）、GBPUSD `{g1['GBPUSD']['w50_rows']}`行（差分 `{g1['GBPUSD']['diff_count']}`件 / `{g1['GBPUSD']['status']}`）",
        "",
        "## 2. `GSR-LDNFIX-002` 専用台帳出力確定サマリー",
        f"- **出力ファイル**: `{led['file']}` (SHA256: `{led['sha256']}`, {led['bytes']:,} bytes, 総行数 `{led['total_rows']}` 行)",
        f"- **同時発火営業日数 (`is_dual_pair_same_day == True`)**: `{led['dual_pair_same_day_unique_dates']}` 日",
        f"- **通貨別内訳**: `{json.dumps(led['by_symbol'], ensure_ascii=False)}`",
        "",
        "## 3. 行単位除外監査ログ",
        f"- **ファイル**: `{manifest['exclusions_log']['file']}` (SHA256: `{manifest['exclusions_log']['sha256']}`, {manifest['exclusions_log']['total_rows']} 行, 理由別: `{led['exclusions_by_reason']}`)",
    ]
    with open(out_md_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main():
    stage1_dir = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_STAGE1_DIR
    os.makedirs(stage1_dir, exist_ok=True)
    w49_path = os.path.join(stage1_dir, W49_LEDGER_FILENAME)

    # Gate 1: Exact SHA256 verification before any processing
    sha_audits = {
        "EURUSD": verify_exact_sha256(DEFAULT_RAW_PATHS["EURUSD"], EXPECTED_SHA256["EURUSD"], "EURUSD Raw M1"),
        "GBPUSD": verify_exact_sha256(DEFAULT_RAW_PATHS["GBPUSD"], EXPECTED_SHA256["GBPUSD"], "GBPUSD Raw M1"),
        "W49_LEDGER": verify_exact_sha256(w49_path, EXPECTED_SHA256["W49_LEDGER"], "W49 Reference Ledger"),
    }

    needed_utc_mins = build_london_utc_minute_set()
    bar_maps_is = {}
    stream_audits = {}
    for sym, path in DEFAULT_RAW_PATHS.items():
        bmap, aud = load_raw_m1_is_only(path, sym, needed_utc_mins)
        bar_maps_is[sym] = bmap
        stream_audits[sym] = aud

    out_csv = os.path.join(stage1_dir, "is_2015_2021_opportunity_ledger_gsr_ldnfix002_gsr_2026w50.csv")
    out_excl = os.path.join(stage1_dir, "exclusions_log_gsr_2026w50.csv")
    out_manifest = os.path.join(stage1_dir, "stage1_to_stage2_handover_manifest_gsr_2026w50.json")
    out_handover = os.path.join(stage1_dir, "HANDOVER_GSR_2026W50_STAGE1.md")

    df_out, ledger_summary, exclusions = generate_ldnfix002_ledger(bar_maps_is, out_csv)

    # Gate 1 Mandatory 100% match assertion against W49 ledger (raises on any diff)
    w49_reconciliation = assert_gate1_match_against_w49(df_out, w49_path)

    pd.DataFrame(
        exclusions,
        columns=["case_id", "symbol", "trade_date", "signal_utc", "reason"],
    ).to_csv(out_excl, index=False)

    manifest = {
        "manifest_version": "1.2.0",
        "script_version": SCRIPT_VERSION,
        "case_id": PIPELINE_CASE_ID,
        "candidate_case_id": CANDIDATE_CASE_ID,
        "executed_at_jst": datetime.now(TZ_TOKYO).isoformat(timespec="seconds"),
        "oos_locked": True,
        "label_free_enforced": True,
        "zero_win_loss_columns": True,
        "is_month_end_definition": "Calendar last weekday (Mon-Fri) of each month (deterministic, zero lookahead)",
        "gate1_input_sha256_audits": sha_audits,
        "raw_m1_stream_audits": stream_audits,
        "gate1_w49_reconciliation": w49_reconciliation,
        "ledger_summary": ledger_summary,
        "exclusions_log": {
            "file": os.path.basename(out_excl),
            "sha256": compute_sha256(out_excl),
            "bytes": os.path.getsize(out_excl),
            "total_rows": len(exclusions),
        },
        "script_sha256": compute_sha256(os.path.abspath(__file__)),
    }

    with open(out_manifest, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)

    write_handover_markdown(manifest, out_handover)
    print(json.dumps(manifest, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
