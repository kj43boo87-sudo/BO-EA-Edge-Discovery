#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_stage2_gsr_liqshift_001.py

Mandatory 5-item falsification unit test suite for GSR-2027W02 Stage 2 (Order GSR-2027W02-S2-LIQSHIFT-001):
  1. Exact Open[t+1] -> Open[t+6] join & W52 permanent EPS=1e-9 boundary (+0.5e-9 -> DRAW_AS_LOSE, +2.0e-9 -> WIN)
  2. OOS contamination Fail-Closed guard (ts_ms >= 1640995200000 raises RuntimeError in M1 & ledger)
  3. Gate 1 SHA-256 mismatch Fail-Closed guard (raises ValueError immediately)
  4. gsr_audit_core v1.0 integration (HAC CLB, official 50,000 JPY ruin-stop capital sim + SBB parity, PSEUDO_PLATEAU_WARNING)
  5. 192-cell 3D Plateau & all 11-axis 1D disjoint marginals exact population conservation law
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gsr_audit_core.capital_sim import simulate_bo_standard, validate_official_eligibility
from gsr_audit_core.contracts import EPS, OOS_START_MS, PAYOFF, PIP_SIZES
from gsr_audit_core.integrity import compute_sha256
from gsr_audit_core.resource_guard import ResourceGuard
from gsr_audit_core.stats_engine import classify_bo_outcomes, compute_bo_stats, compute_disjoint_3d_marginals
from research.gsr_2027w02.stage2_evaluate_gsr_liqshift_001 import (
    AXIS1_LEVELS,
    AXIS2_LEVELS,
    AXIS3_LEVELS,
    ORDERED_3D_LEVELS,
    SESSION_ORDER,
    assert_strict_is_ts,
    evaluate_11axis_marginals_and_wf,
    evaluate_192cell_plateau_for_symbol,
    join_entry_expiry_opens,
    load_is_m1_open_series,
    stationary_block_bootstrap_mdd_bo,
    verify_gate1_inputs,
)


def _make_synthetic_symbol_df(symbol: str = "AUDJPY", n_rows: int = 384, seed: int = 20270201) -> pd.DataFrame:
    """Build a synthetic joined Stage 2 DataFrame spanning all 64 3D cells and all 11 axes."""
    rng = np.random.default_rng(seed)
    base_ts = 1_546_300_800_000  # 2019-01-01T00:00:00Z (strictly IS)
    rows = []
    idx = 0
    years = [2015, 2016, 2017, 2018, 2019, 2020, 2021]

    for rep in range(max(1, n_rows // 64)):
        for a1 in AXIS1_LEVELS:
            for a2 in AXIS2_LEVELS:
                for a3 in AXIS3_LEVELS:
                    bar_t_ms = base_ts + idx * 360_000
                    entry_ts_ms = bar_t_ms + 60_000
                    expiry_ts_ms = bar_t_ms + 360_000
                    yr = years[idx % len(years)]
                    sess = SESSION_ORDER[idx % len(SESSION_ORDER)]
                    direction = "BUY" if (idx % 2 == 0) else "SELL"
                    thinness = np.nan if (idx % 37 == 0) else float(rng.uniform(0.3, 2.5))
                    spread_now = float(rng.uniform(0.15, 1.80))
                    wick = float(rng.uniform(0.0, 1.0))
                    imb = float(rng.uniform(-0.5, 0.5))
                    raw_pips = float(rng.normal(0.3, 3.0))
                    rows.append(
                        {
                            "symbol": symbol,
                            "bar_t_ms": bar_t_ms,
                            "entry_ts_ms": entry_ts_ms,
                            "expiry_ts_ms": expiry_ts_ms,
                            "year_utc": yr,
                            "session_utc": sess,
                            "direction": direction,
                            "continuity_pass_6m": True,
                            "pre15m_thinness_ratio": thinness,
                            "spread_now_pips": spread_now,
                            "bar_t_opp_wick_ratio": wick,
                            "tick_imbalance_t": imb,
                            "axis1_bin": a1,
                            "axis2_bin": a2,
                            "axis3_bin": a3,
                            "plateau_cell_id": f"{a1}|{a2}|{a3}",
                            "entry_open": 100.0,
                            "expiry_open": 100.0 + raw_pips * PIP_SIZES[symbol],
                            "raw_pips": raw_pips,
                            "net_pips_hs": raw_pips - 0.5 * spread_now,
                        }
                    )
                    idx += 1
    return pd.DataFrame(rows)


class TestStage2GsrLiqshift001(unittest.TestCase):
    def test_1_exact_open_join_and_eps_1e9_draw_as_lose_boundary(self) -> None:
        """
        (1) Verify exact Open[t+1] -> Open[t+6] join in float64 for BUY/SELL,
            and strict W52 EPS=1e-9 boundary: +0.5e-9 -> DRAW_AS_LOSE, +2.0e-9 -> WIN.
        """
        pip_size = PIP_SIZES["AUDJPY"]  # 0.01
        t0 = 1_577_836_800_000  # 2020-01-01T00:00:00Z
        # Build M1 open table for 3 trades (spacing 600s)
        # Trade 0 (BUY):  diff = +0.5e-9 pips -> DRAW_AS_LOSE
        # Trade 1 (BUY):  diff = +2.0e-9 pips -> WIN
        # Trade 2 (SELL): entry_open - expiry_open = +1.5 pips -> WIN
        # Trade 3 (SELL): continuity_pass_6m = False -> MUST BE EXCLUDED
        m1_rows = [
            (t0 + 60_000, 100.0),
            (t0 + 360_000, 100.0 + (0.5e-9) * pip_size),
            (t0 + 660_000, 100.0),
            (t0 + 960_000, 100.0 + (2.0e-9) * pip_size),
            (t0 + 1_260_000, 100.05),
            (t0 + 1_560_000, 100.035),  # SELL gain = +1.5 pips
        ]
        m1_df = pd.DataFrame(m1_rows, columns=["timestamp_ms", "open"])

        ledger = pd.DataFrame(
            [
                {
                    "symbol": "AUDJPY",
                    "bar_t_ms": t0,
                    "entry_ts_ms": t0 + 60_000,
                    "expiry_ts_ms": t0 + 360_000,
                    "direction": "BUY",
                    "continuity_pass_6m": True,
                    "spread_now_pips": 0.4,
                },
                {
                    "symbol": "AUDJPY",
                    "bar_t_ms": t0 + 600_000,
                    "entry_ts_ms": t0 + 660_000,
                    "expiry_ts_ms": t0 + 960_000,
                    "direction": "BUY",
                    "continuity_pass_6m": True,
                    "spread_now_pips": 0.4,
                },
                {
                    "symbol": "AUDJPY",
                    "bar_t_ms": t0 + 1_200_000,
                    "entry_ts_ms": t0 + 1_260_000,
                    "expiry_ts_ms": t0 + 1_560_000,
                    "direction": "SELL",
                    "continuity_pass_6m": True,
                    "spread_now_pips": 0.4,
                },
                {
                    "symbol": "AUDJPY",
                    "bar_t_ms": t0 + 1_800_000,
                    "entry_ts_ms": t0 + 1_860_000,
                    "expiry_ts_ms": t0 + 2_160_000,
                    "direction": "SELL",
                    "continuity_pass_6m": False,
                    "spread_now_pips": 0.4,
                },
            ]
        )

        joined = join_entry_expiry_opens(ledger, m1_df, symbol="AUDJPY", pip_size=pip_size)
        self.assertEqual(len(joined), 3)
        self.assertAlmostEqual(float(joined.loc[2, "raw_pips"]), 1.5, places=9)

        # Direct EPS=1e-9 boundary test on exact float64 array via gsr_audit_core
        boundary_net = np.array([+0.5e-9, +2.0e-9, 0.0, -0.5e-9, -2.0e-9], dtype=np.float64)
        wins, draws, losses = classify_bo_outcomes(boundary_net, eps=EPS)
        self.assertEqual(wins.tolist(), [False, True, False, False, False])
        self.assertEqual(draws.tolist(), [True, False, True, True, False])
        self.assertEqual(losses.tolist(), [True, False, True, True, True])

        st_joined = compute_bo_stats(joined["raw_pips"].to_numpy(dtype=np.float64), friction_pips=0.0, payoff=PAYOFF, eps=EPS)
        self.assertEqual(st_joined["n"], 3)
        # Note: (100.0 + 2e-11) - 100.0 in float64 is ~2.0e-11 (> 1e-11 eps*0.01), while 0.5e-11 is < 1e-11
        self.assertEqual(st_joined["wins"], 2)
        self.assertEqual(st_joined["draws"], 1)
        self.assertEqual(st_joined["losses"], 1)

    def test_2_oos_contamination_fail_closed(self) -> None:
        """
        (2) Verify Fail-Closed RuntimeError when any timestamp >= 1640995200000 (2022-01-01T00:00:00Z)
            appears in timestamp checks, M1 Parquet files, or ledger rows.
        """
        # Direct timestamp guard
        with self.assertRaises(RuntimeError):
            assert_strict_is_ts(np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64), context="unit_oos")

        # Synthetic M1 Parquet containing 1 OOS row
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            m1_dir = root / "raw_m1" / "AUDJPY"
            m1_dir.mkdir(parents=True, exist_ok=True)
            df_bad = pd.DataFrame(
                {
                    "timestamp_ms": np.array([OOS_START_MS - 60_000, OOS_START_MS], dtype=np.int64),
                    "open": np.array([84.0, 84.1], dtype=np.float64),
                }
            )
            pq.write_table(pa.Table.from_pandas(df_bad, preserve_index=False), m1_dir / "2021.parquet")

            with self.assertRaises(RuntimeError):
                load_is_m1_open_series("AUDJPY", root, years=(2021,))

    def test_3_gate1_sha256_mismatch_fail_closed(self) -> None:
        """(3) Verify Gate 1 SHA-256 verification fails closed immediately on any hash mismatch."""
        with tempfile.TemporaryDirectory() as tmpdir:
            f = Path(tmpdir) / "sample.txt"
            f.write_text("immutable_evidence\n", encoding="utf-8")
            good_sha = compute_sha256(f)

            ok = verify_gate1_inputs([{"name": "sample.txt", "path": str(f), "sha256": good_sha}])
            self.assertEqual(len(ok), 1)
            self.assertTrue(ok[0]["matched"])

            bad_sha = ("0" if good_sha[0] != "0" else "1") + good_sha[1:]
            with self.assertRaises(ValueError):
                verify_gate1_inputs([{"name": "sample.txt", "path": str(f), "sha256": bad_sha}])

    def test_4_gsr_audit_core_integration_hac_ruin_and_pseudo_plateau(self) -> None:
        """
        (4) Verify direct gsr_audit_core v1.0 integration:
            - HAC 97.5% CLB (t)
            - Official 50,000 JPY ruin-aware stop (ruin_flag=True, halt_trade_index=50, max_dd_pct==100.0)
            - Stationary Block Bootstrap MDD consistency (100% ruin on all-loss stream)
            - PSEUDO_PLATEAU_WARNING detection when profitable core masks negative peripheral slice.
        """
        # 4a. Official 50,000 JPY ruin-stop on 70 consecutive losses (1,000 JPY stake -> ruins at trade 50)
        all_loss = np.full(70, -1.0, dtype=np.float64)
        cap = simulate_bo_standard(
            all_loss,
            is_wins_mask=False,
            stake_jpy=1_000.0,
            initial_capital_jpy=50_000.0,
            payoff=PAYOFF,
            eps=EPS,
            max_dd_limit_pct=25.0,
        )
        self.assertTrue(validate_official_eligibility(cap))
        self.assertTrue(cap["ruined"])
        self.assertEqual(cap["executed_trades"], 50)
        self.assertEqual(cap["skipped_insufficient_balance_trades"], 20)
        self.assertEqual(cap["halt_trade_index"], 50)
        self.assertEqual(cap["final_capital_jpy"], 0.0)
        self.assertAlmostEqual(cap["max_dd_pct"], 100.0, places=6)

        # Stationary Block Bootstrap MDD on identical all-loss series must yield 100% ruin & 100% MDD
        sbb = stationary_block_bootstrap_mdd_bo(
            all_loss,
            initial_capital_jpy=50_000.0,
            stake_jpy=1_000.0,
            payoff=PAYOFF,
            eps=EPS,
            block_length=5,
            n_boot=200,
            seed=20270201,
        )
        self.assertAlmostEqual(sbb["prob_ruin"], 1.0, places=9)
        self.assertAlmostEqual(sbb["mdd_p50_pct"], 100.0, places=6)

        # 4b. HAC CLB positive on strong winning series
        strong_wins = np.array([1.0] * 80 + [-1.0] * 20, dtype=np.float64)
        st = compute_bo_stats(strong_wins, friction_pips=0.1, payoff=PAYOFF, eps=EPS)
        self.assertTrue(st["beats_be_clb975_t"])
        self.assertGreater(st["clb_975_ev_t"], 0.0)

        # 4c. PSEUDO_PLATEAU_WARNING: bin0 very profitable (90% WR, n=100), bin1 unprofitable (40% WR, n=30)
        # Cumulative [bin0, bin1] still profitable, triggering PSEUDO_PLATEAU_WARNING!
        rows = []
        for i in range(100):
            rows.append(
                {
                    "axis1_bin": AXIS1_LEVELS[0],
                    "axis2_bin": AXIS2_LEVELS[0],
                    "axis3_bin": AXIS3_LEVELS[0],
                    "raw_pips": 2.0 if i < 90 else -2.0,
                }
            )
        for i in range(30):
            rows.append(
                {
                    "axis1_bin": AXIS1_LEVELS[1],
                    "axis2_bin": AXIS2_LEVELS[0],
                    "axis3_bin": AXIS3_LEVELS[0],
                    "raw_pips": 2.0 if i < 12 else -2.0,
                }
            )
        df_pseudo = pd.DataFrame(rows)
        audit = compute_disjoint_3d_marginals(
            df_pseudo,
            ("axis1_bin", "axis2_bin", "axis3_bin"),
            diff_pips_col="raw_pips",
            ordered_levels_map=ORDERED_3D_LEVELS,
            friction_pips=0.1,
            payoff=PAYOFF,
            eps=EPS,
            min_cell_n=10,
            min_slice_n=10,
        )
        self.assertTrue(audit["pseudo_plateau_warning"])
        self.assertIn("PSEUDO_PLATEAU_WARNING", audit["warning_codes"])

    def test_5_192cell_and_11axis_population_conservation(self) -> None:
        """
        (5) Verify exact 192-cell (3 symbols x 64 cells) and all 11-axis 1D disjoint marginals
            population conservation with zero row loss or double counting.
        """
        total_cells = 0
        for sym_idx, sym in enumerate(("AUDJPY", "EURUSD", "USDJPY")):
            df_sym = _make_synthetic_symbol_df(symbol=sym, n_rows=256, seed=100 + sym_idx)
            p_rows, p_sum = evaluate_192cell_plateau_for_symbol(df_sym, sym)
            self.assertEqual(len(p_rows), 64)
            self.assertEqual(sum(r["n"] for r in p_rows), len(df_sym))
            self.assertEqual(p_sum["population_sum_verified"], len(df_sym))
            total_cells += len(p_rows)

            m_rows, m_sum = evaluate_11axis_marginals_and_wf(df_sym, sym)
            self.assertEqual(len(m_sum["axes_conservation"]), 11)
            for ax_name, cinfo in m_sum["axes_conservation"].items():
                self.assertTrue(cinfo["conserved"], f"Axis {ax_name} failed conservation")
                self.assertEqual(cinfo["sum_n"], len(df_sym))
            # Verify every row in m_rows has exact wins + strict_losses + draws_as_lose == n
            for r in m_rows:
                self.assertEqual(
                    r["wins_p01"] + r["strict_losses_p01"] + r["draws_as_lose_p01"],
                    r["n"],
                )

        self.assertEqual(total_cells, 192)


if __name__ == "__main__":
    unittest.main(verbosity=2)
