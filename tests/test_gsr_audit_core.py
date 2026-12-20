#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_gsr_audit_core.py — Comprehensive unit tests for gsr_audit_core v1.0.0.

Covers all mandatory verification gates from Order GSR-INFRA-20261218-01R2:
1. EPS=1e-9 boundary test (IEEE-754 floating-point noise like 1.1e-16 -> Draw/LOSE, never WIN)
2. OOS guard test (ts_ms == 1640995200000 -> RuntimeError)
3. RAM Fail-Closed monitor test (strict simulated threshold -> ResourceLimitBreachError + evidence JSON)
4. Pseudo-plateau detection test (profitable cumulative vs losing peripheral slice -> PSEUDO_PLATEAU_WARNING)
5. Numerical verification of Newey-West HAC 97.5% CLB (z & t), 10,000-resample Block Bootstrap,
   Friction Stress, Tick Latency Jitter, Capital Simulators (BO_STANDARD & FX_EXPANSION with same-bar SL-first),
   and Strict JSON allow_nan=False / SHA256 integrity.
"""

from __future__ import annotations

import json
import math
import os
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import numpy as np
import pandas as pd
from scipy import stats

from gsr_audit_core import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    HARD_MAX_WORKERS,
    IS_START_MS,
    MAX_PROCESS_TREE_RAM_GB,
    MIN_SYSTEM_AVAIL_RAM_GB,
    OOS_START_MS,
    PAYOFF,
    ResourceGuard,
    ResourceLimitBreachError,
    assert_is_only,
    block_bootstrap_test,
    classify_bo_outcomes,
    compare_bo_and_fx_capital,
    compute_bo_stats,
    compute_disjoint_3d_marginals,
    compute_hac_clb_975,
    compute_sha256,
    dumps_strict_json,
    enforce_single_thread_env,
    friction_stress_test,
    newey_west_hac_se,
    series_to_epoch_ms,
    simulate_bo_standard,
    simulate_fx_expansion,
    tick_latency_jitter_test,
    validate_max_workers,
    verify_sha256,
    write_strict_json,
)


class TestGsrAuditCore(unittest.TestCase):
    # =========================================================================
    # 1. Immutable Contracts & EPS=1e-9 Boundary Tests
    # =========================================================================
    def test_01_immutable_constants_and_worker_caps(self) -> None:
        self.assertEqual(PAYOFF, 1.85)
        self.assertAlmostEqual(BREAKEVEN_WR, 1.0 / 1.85, places=15)
        self.assertEqual(EPS, 1e-9)
        self.assertEqual(OOS_START_MS, 1640995200000)
        self.assertEqual(DEFAULT_WORKERS, 4)
        self.assertEqual(HARD_MAX_WORKERS, 8)
        self.assertEqual(MAX_PROCESS_TREE_RAM_GB, 24.0)
        self.assertEqual(MIN_SYSTEM_AVAIL_RAM_GB, 10.0)

        self.assertEqual(validate_max_workers(None), 4)
        self.assertEqual(validate_max_workers(4), 4)
        self.assertEqual(validate_max_workers(8), 8)
        with self.assertRaises(ValueError):
            validate_max_workers(9)
        with self.assertRaises(ValueError):
            validate_max_workers(0)

    def test_02_eps_1e9_ieee754_draw_is_lose(self) -> None:
        """IEEE-754 residuals like 1.1e-16 or (0.3 - 0.1 - 0.2) must NOT be classified as WIN."""
        ieee_noise = (0.3 - 0.1 - 0.2)  # -2.77e-17
        pos_noise = 1.1e-16
        at_eps = 1e-9
        neg_eps = -1e-9
        true_win = 1.1e-9
        true_loss = -1.1e-9

        net_pips = np.array([0.0, pos_noise, ieee_noise, at_eps, neg_eps, true_win, true_loss], dtype=np.float64)
        wins, draws, losses = classify_bo_outcomes(net_pips)

        # Only true_win (index 5) is WIN
        np.testing.assert_array_equal(wins, np.array([False, False, False, False, False, True, False]))
        # Indices 0..4 are all DRAW (abs <= 1e-9) and strictly LOSE
        np.testing.assert_array_equal(draws, np.array([True, True, True, True, True, False, False]))
        np.testing.assert_array_equal(losses, np.array([True, True, True, True, True, False, True]))

        st = compute_bo_stats(net_pips, friction_pips=0.0)
        self.assertEqual(st["wins"], 1)
        self.assertEqual(st["draws"], 5)
        self.assertEqual(st["losses"], 6)

    # =========================================================================
    # 2. OOS Physical Guard Tests & pandas 3.1.2 dt.as_unit('ms')
    # =========================================================================
    def test_03_oos_guard_blocks_exact_boundary_and_after(self) -> None:
        # 1 ms before OOS passes
        assert_is_only(OOS_START_MS - 1)
        assert_is_only(np.array([IS_START_MS, OOS_START_MS - 1], dtype=np.int64))

        # Exact OOS boundary (1640995200000) MUST raise RuntimeError
        with self.assertRaises(RuntimeError):
            assert_is_only(1640995200000)
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([IS_START_MS, 1640995200000], dtype=np.int64))
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([1640995200001], dtype=np.int64))
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([float("nan")]))

        # pandas 3.1.2 dt.as_unit('ms') verification
        ts_ser = pd.Series(pd.to_datetime(["2015-01-01 00:00:00.001", "2021-12-31 23:59:59.999"], utc=True))
        ms_ser = series_to_epoch_ms(ts_ser)
        self.assertEqual(int(ms_ser.iloc[0]), 1420070400001)
        self.assertEqual(int(ms_ser.iloc[1]), 1640995199999)

    # =========================================================================
    # 3. Runtime RAM Fail-Closed Guard & Single-Thread Enforcement Tests
    # =========================================================================
    def test_04_resource_guard_fail_closed_and_evidence_json(self) -> None:
        applied = enforce_single_thread_env(override=True)
        for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS", "PYARROW_NUM_THREADS"):
            self.assertEqual(applied[key], "1")
            self.assertEqual(os.environ[key], "1")

        with tempfile.TemporaryDirectory(prefix="gsr_rg_test_") as td:
            # Deliberately impossible RSS threshold (0.0001 GB) to trigger Fail-Closed
            guard = ResourceGuard(
                max_process_tree_ram_gb=0.0001,
                min_system_avail_ram_gb=0.0,
                evidence_dir=Path(td),
                label="unit_test_breach",
            )
            with self.assertRaises(ResourceLimitBreachError) as ctx:
                guard.check(stage="simulated_breach")

            exc = ctx.exception
            self.assertIsNotNone(exc.evidence_path)
            assert exc.evidence_path is not None
            self.assertTrue(exc.evidence_path.is_file())
            ev_data = json.loads(exc.evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(ev_data["event"], "FAIL_CLOSED_RESOURCE_LIMIT_BREACH")
            self.assertEqual(ev_data["label"], "unit_test_breach")
            self.assertGreater(ev_data["snapshot"]["process_tree_rss_gb"], 0.0001)

            # Also verify system available RAM floor breach (999999 GB)
            guard2 = ResourceGuard(
                max_process_tree_ram_gb=1000.0,
                min_system_avail_ram_gb=999_999.0,
                evidence_dir=Path(td),
                label="unit_test_sys_floor",
            )
            with self.assertRaises(ResourceLimitBreachError) as ctx2:
                guard2.check(stage="simulated_sys_floor")
            self.assertIsNotNone(ctx2.exception.evidence_path)
            assert ctx2.exception.evidence_path is not None
            self.assertTrue(ctx2.exception.evidence_path.is_file())

    # =========================================================================
    # 4. Pseudo-Plateau Detection Test (3D Disjoint Marginals)
    # =========================================================================
    def test_05_pseudo_plateau_warning_triggered(self) -> None:
        """
        Construct synthetic 3D grid data where:
        - Level 1 of axis 'x' is a strong profitable spike (80% WR, n=100 -> EV=+0.48)
        - Level 2 of axis 'x' is unprofitable (45% WR, n=50 -> EV=-0.1675)
        - Cumulative (x <= 2) is STILL profitable (102.5/150 -> ~68.3% WR, EV=+0.264 > 0)
        Therefore PSEUDO_PLATEAU_WARNING MUST fire!
        """
        rows = []
        # Level 1: 80 wins (+1.0 pip), 20 losses (-1.0 pip)
        for i in range(100):
            rows.append({"x": 1, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 80 else -1.0})
        # Level 2: 20 wins (+1.0 pip), 30 losses (-1.0 pip) -> 40% WR (< 54.054% BE)
        for i in range(50):
            rows.append({"x": 2, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 20 else -1.0})

        df = pd.DataFrame(rows)
        res = compute_disjoint_3d_marginals(df, ("x", "y", "z"), min_cell_n=20, min_slice_n=10)

        self.assertTrue(res["pseudo_plateau_warning"])
        self.assertIn("PSEUDO_PLATEAU_WARNING", res["warning_codes"])
        self.assertTrue(any(w["axis"] == "x" and w["level"] == 2 for w in res["warnings"]))

        # Contrast: genuinely profitable plateau across all levels -> NO warning
        good_rows = []
        for lvl in (1, 2, 3):
            for i in range(50):
                good_rows.append({"x": lvl, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 35 else -1.0})
        res_good = compute_disjoint_3d_marginals(pd.DataFrame(good_rows), ("x", "y", "z"), min_cell_n=20, min_slice_n=10)
        self.assertFalse(res_good["pseudo_plateau_warning"])
        self.assertEqual(res_good["warning_codes"], [])

    # =========================================================================
    # 5. Numerical Verification: HAC CLB, Block Bootstrap, Friction, Jitter, Capital Sim
    # =========================================================================
    def test_06_hac_clb975_manual_reconciliation(self) -> None:
        # Exact closed-form verification on small deterministic series with lag=1
        x = np.array([1.0, 2.0, 3.0, 4.0, 5.0], dtype=np.float64)
        mu = 3.0
        u = x - mu  # [-2, -1, 0, 1, 2]
        n = 5
        gamma0 = float(np.dot(u, u) / n)  # 10/5 = 2.0
        gamma1 = float(np.dot(u[1:], u[:-1]) / n)  # (2 + 0 + 0 + 2)/5 = 0.8
        # Bartlett weight for lag=1, L=1 is 1 - 1/2 = 0.5
        expected_lrv = gamma0 + 2.0 * 0.5 * gamma1  # 2.8
        expected_se = math.sqrt(expected_lrv / n)

        se, lag = newey_west_hac_se(x, max_lag=1)
        self.assertEqual(lag, 1)
        self.assertAlmostEqual(se, expected_se, places=12)

        clb = compute_hac_clb_975(x, max_lag=1)
        self.assertAlmostEqual(clb["clb_norm"], mu - stats.norm.ppf(0.975) * expected_se, places=12)
        self.assertAlmostEqual(clb["clb_t"], mu - stats.t.ppf(0.975, df=n - 1) * expected_se, places=12)
        # Student-t CLB is strictly more conservative than Normal z CLB
        self.assertLess(clb["clb_t"], clb["clb_norm"])

    def test_07_block_bootstrap_10000_and_friction_and_jitter(self) -> None:
        rng = np.random.default_rng(12345)
        # Clearly positive series (mean ~ +0.20)
        rets = rng.normal(loc=0.20, scale=0.80, size=400).astype(np.float64)

        boot1 = block_bootstrap_test(rets, n_resamples=10_000, block_size=10, seed=42, max_workers=4)
        boot2 = block_bootstrap_test(rets, n_resamples=10_000, block_size=10, seed=42, max_workers=4)

        # Deterministic reproducibility across parallel runs
        self.assertEqual(boot1["bootstrap_mean"], boot2["bootstrap_mean"])
        self.assertEqual(boot1["ci_lower_975"], boot2["ci_lower_975"])
        self.assertEqual(boot1["n_resamples"], 10_000)
        self.assertAlmostEqual(boot1["bootstrap_mean"], float(np.mean(rets)), delta=0.03)
        self.assertTrue(boot1["beats_zero_ci_975"])

        # Friction stress test (+0.0 to +0.3 pip)
        diffs = np.array([0.25] * 60 + [-0.50] * 40, dtype=np.float64)
        fr = friction_stress_test(diffs, friction_levels=(0.0, 0.1, 0.2, 0.3))
        self.assertTrue(fr["results"]["friction_0.0pip"]["beats_be_raw"])
        self.assertTrue(fr["results"]["friction_0.2pip"]["beats_be_raw"])
        # At +0.3 pip, +0.25 - 0.30 = -0.05 -> 0% WR
        self.assertEqual(fr["results"]["friction_0.3pip"]["wins"], 0)
        self.assertFalse(fr["survives_all_raw"])

        # Tick latency jitter test (+0.5s/+1s/+2s/+3s)
        base_ms = 1600000000000  # 2020-09-13 UTC (strictly IS)
        tick_ts = np.array(
            [base_ms + i * 500 for i in range(40)], dtype=np.int64
        )
        # Rising price then flat
        tick_bid = 100.00 + np.linspace(0.0, 0.195, 40, dtype=np.float64)
        tick_ask = tick_bid + 0.01
        entry_ts = np.array([base_ms, base_ms + 2000], dtype=np.int64)
        expiry_ts = entry_ts + 5000
        dirs = np.array([1, 1], dtype=np.int8)

        jt = tick_latency_jitter_test(
            entry_ts,
            expiry_ts,
            dirs,
            tick_ts,
            tick_bid,
            tick_ask,
            pip_size=0.01,
            jitter_seconds=(0.0, 0.5, 1.0, 2.0, 3.0),
            price_mode="mid",
        )
        for k in ("jitter_+0.0s", "jitter_+0.5s", "jitter_+1.0s", "jitter_+2.0s", "jitter_+3.0s"):
            self.assertIn(k, jt["results"])
            self.assertEqual(jt["results"][k]["wins"], 2)

    def test_08_capital_sim_bo_and_fx_with_same_bar_sl_first(self) -> None:
        # BO_STANDARD: 3 wins (+850*3 = +2550), 2 losses (-1000*2 = -2000) -> net +550 JPY
        bo = simulate_bo_standard(
            np.array([1.0, -1.0, -1.0, 1.0, 1.0], dtype=np.float64),
            stake_jpy=1_000.0,
            initial_capital_jpy=50_000.0,
            payoff=1.85,
            max_dd_limit_pct=25.0,
        )
        self.assertAlmostEqual(bo["final_capital_jpy"], 50_550.0, places=6)
        self.assertAlmostEqual(bo["net_profit_jpy"], 550.0, places=6)
        # Peak after trade 1 = 50,850; trough after trade 3 = 48,850 -> DD = 2,000 JPY (2000/50850*100%)
        self.assertAlmostEqual(bo["max_dd_jpy"], 2_000.0, places=6)
        self.assertAlmostEqual(bo["max_dd_pct"], (2_000.0 / 50_850.0) * 100.0, places=6)
        self.assertTrue(bo["dd_within_limit"])

        # FX_EXPANSION: asymmetric RR (SL=10p, TP=25p), variable spread, same-bar SL-first penalty!
        fx_trades = [
            # Trade 1: Clean TP hit, spread=1.0p -> effective_risk=11p, net_tp=24p -> PnL = 1000 * (24/11)
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 25.0, "spread_pips": 1.0, "hit_sl": False, "hit_tp": True},
            # Trade 2: BOTH SL and TP hit in same bar -> MUST resolve conservatively as SL LOSS (-1000 JPY)
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 25.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": True},
            # Trade 3: Clean SL hit -> -1000 JPY
            {"direction": -1, "sl_pips": 10.0, "tp_pips": 25.0, "spread_pips": 0.8, "hit_sl": True, "hit_tp": False},
        ]
        fx = simulate_fx_expansion(
            fx_trades,
            initial_capital_jpy=50_000.0,
            max_risk_per_trade_jpy=1_000.0,
            max_dd_limit_pct=25.0,
        )
        expected_t1 = 1_000.0 * (24.0 / 11.0)
        expected_net = expected_t1 - 1_000.0 - 1_000.0
        self.assertEqual(fx["same_bar_sl_first_count"], 1)
        self.assertEqual(fx["wins"], 1)
        self.assertEqual(fx["losses"], 2)
        self.assertAlmostEqual(fx["net_profit_jpy"], expected_net, places=6)
        self.assertAlmostEqual(fx["final_capital_jpy"], 50_000.0 + expected_net, places=6)
        self.assertTrue(fx["dd_within_limit"])

        cmp_res = compare_bo_and_fx_capital(bo, fx, max_dd_limit_pct=25.0)
        self.assertTrue(cmp_res["both_dd_within_limit"])

    def test_09_integrity_strict_json_and_sha256(self) -> None:
        # allow_nan=False MUST reject NaN and Inf
        with self.assertRaises(ValueError):
            dumps_strict_json({"bad": float("nan")})
        with self.assertRaises(ValueError):
            dumps_strict_json({"bad": float("inf")})

        with tempfile.TemporaryDirectory(prefix="gsr_int_test_") as td:
            p = Path(td) / "strict.json"
            sha = write_strict_json(p, {"ok": True, "val": np.float64(1.25)})
            self.assertEqual(sha, compute_sha256(p))
            ver = verify_sha256(p, sha)
            self.assertTrue(ver["matched"])
            with self.assertRaises(ValueError):
                verify_sha256(p, "0" * 64)


if __name__ == "__main__":
    unittest.main(verbosity=2)
