#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
tests/test_gsr_audit_core.py — Comprehensive unit tests for gsr_audit_core v1.0 (R3).

Covers all mandatory verification gates from Orders GSR-INFRA-20261218-01R2 & GSR-INFRA-20261220-01R3:
1. Immutable constants & EPS=1e-9 boundary tests (IEEE-754 residuals -> Draw/LOSE)
2. OOS guard test (ts_ms == 1640995200000 -> RuntimeError) & pandas 3.1.2 dt.as_unit('ms')
3. CR-01 ResourceGuard tests:
   - Champ counterexample: simulated psutil.AccessDenied on parent & child -> Fail-Closed + evidence JSON (never RSS=0)
   - Background monitor thread exception propagation -> never swallowed, re-raised on parent
   - Pre-limit warning threshold (warning_rss_gib) -> proactive halt of new work + evidence JSON
   - GiB unit standardization in telemetry & evidence JSON
4. Pseudo-plateau detection test (3D disjoint marginals -> PSEUDO_PLATEAU_WARNING)
5. Numerical verification: Newey-West HAC 97.5% CLB (z & t), 10,000-resample Block Bootstrap,
   Friction Stress, Tick Latency Jitter
6. CR-03 Capital Simulator tests:
   - Champ counterexample: initial 50,000 JPY, SL 10p, hit_sl=False, hit_tp=False, exit_pips=-20p -> ValueError
   - Explicit allow_gap_slippage=True separates expected_max_loss_jpy vs realized_loss_jpy
   - Strict rejection of NaN, Inf, non-bool flags, negative spread, non-positive SL/TP
   - Insufficient balance / post-ruin auto-halt for both BO (1,000 JPY stake) and FX (1,000 JPY cap),
     ensuring max_dd_pct <= 100.0% structurally
7. Strict JSON (allow_nan=False) & SHA256 integrity
"""

from __future__ import annotations

import json
import math
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import numpy as np
import pandas as pd
import psutil
from scipy import stats

from gsr_audit_core import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    HARD_MAX_WORKERS,
    IS_START_MS,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    PAYOFF,
    WARNING_PROCESS_TREE_RAM_GIB,
    ResourceGuard,
    ResourceLimitBreachError,
    ResourceMonitoringError,
    ResourceWarningThresholdError,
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
    validate_official_eligibility,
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
        self.assertEqual(WARNING_PROCESS_TREE_RAM_GIB, 22.0)
        self.assertEqual(MAX_PROCESS_TREE_RAM_GIB, 24.0)
        self.assertEqual(MIN_SYSTEM_AVAIL_RAM_GIB, 10.0)

        self.assertEqual(validate_max_workers(None), 4)
        self.assertEqual(validate_max_workers(4), 4)
        self.assertEqual(validate_max_workers(8), 8)
        with self.assertRaises(ValueError):
            validate_max_workers(9)
        with self.assertRaises(ValueError):
            validate_max_workers(0)

    def test_02_eps_1e9_ieee754_draw_is_lose(self) -> None:
        """IEEE-754 residuals like 1.1e-16 or (0.3 - 0.1 - 0.2) must NOT be classified as WIN."""
        ieee_noise = 0.3 - 0.1 - 0.2
        pos_noise = 1.1e-16
        at_eps = 1e-9
        neg_eps = -1e-9
        true_win = 1.1e-9
        true_loss = -1.1e-9

        net_pips = np.array([0.0, pos_noise, ieee_noise, at_eps, neg_eps, true_win, true_loss], dtype=np.float64)
        wins, draws, losses = classify_bo_outcomes(net_pips)

        np.testing.assert_array_equal(wins, np.array([False, False, False, False, False, True, False]))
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
        assert_is_only(OOS_START_MS - 1)
        assert_is_only(np.array([IS_START_MS, OOS_START_MS - 1], dtype=np.int64))

        with self.assertRaises(RuntimeError):
            assert_is_only(1640995200000)
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([IS_START_MS, 1640995200000], dtype=np.int64))
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([1640995200001], dtype=np.int64))
        with self.assertRaises(RuntimeError):
            assert_is_only(np.array([float("nan")]))

        ts_ser = pd.Series(pd.to_datetime(["2015-01-01 00:00:00.001", "2021-12-31 23:59:59.999"], utc=True))
        ms_ser = series_to_epoch_ms(ts_ser)
        self.assertEqual(int(ms_ser.iloc[0]), 1420070400001)
        self.assertEqual(int(ms_ser.iloc[1]), 1640995199999)

    # =========================================================================
    # 3. CR-01 Runtime RAM Fail-Closed Guard, AccessDenied & Warning Tests
    # =========================================================================
    def test_04_cr01_hard_limit_and_gib_telemetry(self) -> None:
        applied = enforce_single_thread_env(override=True)
        for key in (
            "OMP_NUM_THREADS",
            "OPENBLAS_NUM_THREADS",
            "MKL_NUM_THREADS",
            "NUMEXPR_NUM_THREADS",
            "PYARROW_NUM_THREADS",
        ):
            self.assertEqual(applied[key], "1")
            self.assertEqual(os.environ[key], "1")

        with tempfile.TemporaryDirectory(prefix="gsr_rg_test_") as td:
            guard = ResourceGuard(
                max_process_tree_ram_gib=0.0001,
                warning_rss_gib=0.00005,
                min_system_avail_ram_gib=0.0,
                evidence_dir=Path(td),
                label="unit_test_hard_breach",
            )
            with self.assertRaises(ResourceLimitBreachError) as ctx:
                guard.check(stage="simulated_hard_breach")

            exc = ctx.exception
            self.assertEqual(exc.breach_kind, "HARD_LIMIT_BREACH")
            self.assertIsNotNone(exc.evidence_path)
            assert exc.evidence_path is not None
            self.assertTrue(exc.evidence_path.is_file())
            ev_data = json.loads(exc.evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(ev_data["event"], "FAIL_CLOSED_RESOURCE_LIMIT_BREACH")
            self.assertEqual(ev_data["memory_unit"], "GiB (1024^3 bytes)")
            self.assertGreater(ev_data["snapshot"]["process_tree_rss_gib"], 0.0001)

            tel = guard.telemetry()
            self.assertEqual(tel["memory_unit"], "GiB (1024^3 bytes)")
            self.assertIn("peak_process_tree_rss_gib", tel)
            self.assertIn("min_system_avail_ram_gib", tel)
            self.assertIn("limits_gib", tel)

            # System available RAM floor breach
            guard2 = ResourceGuard(
                max_process_tree_ram_gib=1000.0,
                warning_rss_gib=900.0,
                min_system_avail_ram_gib=999_999.0,
                evidence_dir=Path(td),
                label="unit_test_sys_floor",
            )
            with self.assertRaises(ResourceLimitBreachError) as ctx2:
                guard2.check(stage="simulated_sys_floor")
            self.assertIsNotNone(ctx2.exception.evidence_path)
            assert ctx2.exception.evidence_path is not None
            self.assertTrue(ctx2.exception.evidence_path.is_file())

    def test_05_cr01_champ_access_denied_parent_and_child_fail_closed(self) -> None:
        """
        Champ CR-01 Counterexample Reproduction:
        Simulated psutil.AccessDenied on parent OR child MUST NOT return RSS=0;
        it MUST raise ResourceMonitoringError and save Fail-Closed evidence JSON.
        """
        with tempfile.TemporaryDirectory(prefix="gsr_rg_ad_") as td:
            # Case A: Parent process raises AccessDenied
            guard_parent = ResourceGuard(
                evidence_dir=Path(td),
                label="champ_parent_access_denied",
            )
            with mock.patch("gsr_audit_core.resource_guard.psutil.Process") as mock_proc:
                mock_proc.side_effect = psutil.AccessDenied(pid=os.getpid())
                with self.assertRaises(ResourceMonitoringError) as ctx:
                    guard_parent.check(stage="parent_denied")
            self.assertEqual(ctx.exception.breach_kind, "MONITORING_UNAVAILABLE")
            self.assertIsNotNone(ctx.exception.evidence_path)
            assert ctx.exception.evidence_path is not None
            self.assertTrue(ctx.exception.evidence_path.is_file())
            ev = json.loads(ctx.exception.evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(ev["event"], "FAIL_CLOSED_MONITORING_FAILURE")
            self.assertEqual(ev["breach_kind"], "MONITORING_UNAVAILABLE")

            # Case B: Child process raises AccessDenied (must NOT be silenced as 0)
            guard_child = ResourceGuard(
                evidence_dir=Path(td),
                label="champ_child_access_denied",
            )
            fake_child = mock.MagicMock()
            fake_child.pid = 999999
            fake_child.memory_info.side_effect = psutil.AccessDenied(pid=999999)

            fake_parent = mock.MagicMock()
            fake_parent.pid = os.getpid()
            fake_parent.name.return_value = "python.exe"
            fake_parent.memory_info.return_value = mock.MagicMock(rss=100 * 1024 * 1024)
            fake_parent.children.return_value = [fake_child]

            with mock.patch("gsr_audit_core.resource_guard.psutil.Process", return_value=fake_parent):
                with self.assertRaises(ResourceMonitoringError) as ctx_c:
                    guard_child.check(stage="child_denied")
            self.assertEqual(ctx_c.exception.breach_kind, "MONITORING_UNAVAILABLE")
            self.assertIsNotNone(ctx_c.exception.evidence_path)
            assert ctx_c.exception.evidence_path is not None
            self.assertTrue(ctx_c.exception.evidence_path.is_file())

    def test_06_cr01_warning_threshold_and_background_thread_exception_propagation(self) -> None:
        """
        CR-01 Warning Threshold & Background Thread Propagation:
        - Warning threshold (below hard limit) halts new work proactively + saves evidence JSON.
        - Background monitor thread exceptions are never swallowed and re-raise on parent check.
        """
        with tempfile.TemporaryDirectory(prefix="gsr_rg_warn_") as td:
            # Warning threshold below current RSS, hard limit far above current RSS
            guard_w = ResourceGuard(
                warning_rss_gib=0.0001,
                max_process_tree_ram_gib=100.0,
                min_system_avail_ram_gib=0.0,
                evidence_dir=Path(td),
                label="champ_warning_halt",
            )
            with self.assertRaises(ResourceWarningThresholdError) as ctx_w:
                guard_w.check_can_submit(stage="submit_worker")
            self.assertTrue(guard_w.warning_triggered)
            self.assertTrue(guard_w.new_work_halted)
            self.assertFalse(guard_w.can_accept_new_work())
            self.assertEqual(ctx_w.exception.breach_kind, "WARNING_THRESHOLD_HALT")
            self.assertIsNotNone(ctx_w.exception.evidence_path)
            assert ctx_w.exception.evidence_path is not None
            self.assertTrue(ctx_w.exception.evidence_path.is_file())

            # Background monitor thread encounters AccessDenied -> propagates to parent
            guard_bg = ResourceGuard(
                max_process_tree_ram_gib=100.0,
                warning_rss_gib=90.0,
                min_system_avail_ram_gib=0.0,
                evidence_dir=Path(td),
                label="champ_bg_propagation",
                poll_interval_sec=0.05,
            )
            guard_bg.start_monitor()
            try:
                with mock.patch("gsr_audit_core.resource_guard.psutil.Process") as mock_proc:
                    mock_proc.side_effect = psutil.AccessDenied(pid=os.getpid())
                    time.sleep(0.20)
                with self.assertRaises(ResourceMonitoringError) as ctx_bg:
                    guard_bg.raise_if_breached()
                self.assertEqual(ctx_bg.exception.breach_kind, "MONITORING_UNAVAILABLE")
                self.assertIsNotNone(ctx_bg.exception.evidence_path)
            finally:
                guard_bg.stop_monitor(suppress_final_sample_error=True)

    # =========================================================================
    # 4. Pseudo-Plateau Detection Test (3D Disjoint Marginals)
    # =========================================================================
    def test_07_pseudo_plateau_warning_triggered(self) -> None:
        rows = []
        for i in range(100):
            rows.append({"x": 1, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 80 else -1.0})
        for i in range(50):
            rows.append({"x": 2, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 20 else -1.0})

        df = pd.DataFrame(rows)
        res = compute_disjoint_3d_marginals(df, ("x", "y", "z"), min_cell_n=20, min_slice_n=10)

        self.assertTrue(res["pseudo_plateau_warning"])
        self.assertIn("PSEUDO_PLATEAU_WARNING", res["warning_codes"])
        self.assertTrue(any(w["axis"] == "x" and w["level"] == 2 for w in res["warnings"]))

        good_rows = []
        for lvl in (1, 2, 3):
            for i in range(50):
                good_rows.append({"x": lvl, "y": "A", "z": "P1", "diff_pips": 1.0 if i < 35 else -1.0})
        res_good = compute_disjoint_3d_marginals(pd.DataFrame(good_rows), ("x", "y", "z"), min_cell_n=20, min_slice_n=10)
        self.assertFalse(res_good["pseudo_plateau_warning"])
        self.assertEqual(res_good["warning_codes"], [])

    # =========================================================================
    # 5. Numerical Verification: HAC CLB, Block Bootstrap, Friction, Jitter
    # =========================================================================
    def test_08_hac_clb975_manual_reconciliation(self) -> None:
        x = np.array([1.0, 2.0, 3.0, 4.0, 5.0], dtype=np.float64)
        mu = 3.0
        u = x - mu
        n = 5
        gamma0 = float(np.dot(u, u) / n)
        gamma1 = float(np.dot(u[1:], u[:-1]) / n)
        expected_lrv = gamma0 + 2.0 * 0.5 * gamma1
        expected_se = math.sqrt(expected_lrv / n)

        se, lag = newey_west_hac_se(x, max_lag=1)
        self.assertEqual(lag, 1)
        self.assertAlmostEqual(se, expected_se, places=12)

        clb = compute_hac_clb_975(x, max_lag=1)
        self.assertAlmostEqual(clb["clb_norm"], mu - stats.norm.ppf(0.975) * expected_se, places=12)
        self.assertAlmostEqual(clb["clb_t"], mu - stats.t.ppf(0.975, df=n - 1) * expected_se, places=12)
        self.assertLess(clb["clb_t"], clb["clb_norm"])

    def test_09_block_bootstrap_10000_and_friction_and_jitter(self) -> None:
        rng = np.random.default_rng(12345)
        rets = rng.normal(loc=0.20, scale=0.80, size=400).astype(np.float64)

        boot1 = block_bootstrap_test(rets, n_resamples=10_000, block_size=10, seed=42, max_workers=4)
        boot2 = block_bootstrap_test(rets, n_resamples=10_000, block_size=10, seed=42, max_workers=4)

        self.assertEqual(boot1["bootstrap_mean"], boot2["bootstrap_mean"])
        self.assertEqual(boot1["ci_lower_975"], boot2["ci_lower_975"])
        self.assertEqual(boot1["n_resamples"], 10_000)
        self.assertAlmostEqual(boot1["bootstrap_mean"], float(np.mean(rets)), delta=0.03)
        self.assertTrue(boot1["beats_zero_ci_975"])

        diffs = np.array([0.25] * 60 + [-0.50] * 40, dtype=np.float64)
        fr = friction_stress_test(diffs, friction_levels=(0.0, 0.1, 0.2, 0.3))
        self.assertTrue(fr["results"]["friction_0.0pip"]["beats_be_raw"])
        self.assertTrue(fr["results"]["friction_0.2pip"]["beats_be_raw"])
        self.assertEqual(fr["results"]["friction_0.3pip"]["wins"], 0)
        self.assertFalse(fr["survives_all_raw"])

        base_ms = 1600000000000
        tick_ts = np.array([base_ms + i * 500 for i in range(40)], dtype=np.int64)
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

    # =========================================================================
    # 6. CR-03 Capital Simulator: Validation, Contradictory SL/Exit, Post-Ruin Halt
    # =========================================================================
    def test_10_capital_sim_bo_and_fx_with_same_bar_sl_first(self) -> None:
        bo = simulate_bo_standard(
            np.array([1.0, -1.0, -1.0, 1.0, 1.0], dtype=np.float64),
            stake_jpy=1_000.0,
            initial_capital_jpy=50_000.0,
            payoff=1.85,
            max_dd_limit_pct=25.0,
        )
        self.assertAlmostEqual(bo["final_capital_jpy"], 50_550.0, places=6)
        self.assertAlmostEqual(bo["net_profit_jpy"], 550.0, places=6)
        self.assertAlmostEqual(bo["max_dd_jpy"], 2_000.0, places=6)
        self.assertAlmostEqual(bo["max_dd_pct"], (2_000.0 / 50_850.0) * 100.0, places=6)
        self.assertEqual(bo["executed_trades"], 5)
        self.assertEqual(bo["skipped_insufficient_balance_trades"], 0)
        self.assertTrue(bo["dd_within_limit"])

        fx_trades = [
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 25.0, "spread_pips": 1.0, "hit_sl": False, "hit_tp": True},
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 25.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": True},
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

    def test_11_cr03_champ_contradictory_sl_exit_and_malformed_inputs_rejected(self) -> None:
        """
        Champ CR-03 Counterexample Reproduction:
        - Initial 50,000 JPY, SL=10p, hit_sl=False, hit_tp=False, exit_pips=-20p -> ValueError!
        - allow_gap_slippage=True permits modeling gap slippage while separating expected vs realized loss.
        - NaN, Inf, non-bool flags, negative spread/SL/TP -> ValueError!
        """
        contradictory_trade = [
            {
                "direction": 1,
                "sl_pips": 10.0,
                "tp_pips": 20.0,
                "spread_pips": 0.5,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": -20.0,
            }
        ]
        with self.assertRaises(ValueError):
            simulate_fx_expansion(
                contradictory_trade,
                initial_capital_jpy=50_000.0,
                max_risk_per_trade_jpy=1_000.0,
            )

        # Explicit opt-in gap/slippage mode records expected vs realized loss separately
        gap_res = simulate_fx_expansion(
            contradictory_trade,
            initial_capital_jpy=50_000.0,
            max_risk_per_trade_jpy=1_000.0,
            allow_gap_slippage=True,
        )
        self.assertEqual(gap_res["gap_slippage_trades_count"], 1)
        self.assertAlmostEqual(gap_res["total_expected_max_loss_jpy"], 1_000.0, places=4)
        self.assertGreater(gap_res["total_realized_loss_jpy"], gap_res["total_expected_max_loss_jpy"])

        # Reject NaN, Inf, non-bool hit_sl/hit_tp, negative spread, non-positive SL/TP
        bad_cases = [
            {"direction": 1, "sl_pips": float("nan"), "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": False},
            {"direction": 1, "sl_pips": 10.0, "tp_pips": float("inf"), "spread_pips": 0.5, "hit_sl": True, "hit_tp": False},
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": -0.1, "hit_sl": True, "hit_tp": False},
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": "false", "hit_tp": False},
            {"direction": 1, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": 0, "hit_tp": 1},
            {"direction": 0, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": False},
            {"direction": True, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": False},
        ]
        for bad in bad_cases:
            with self.assertRaises(ValueError):
                simulate_fx_expansion([bad])

        # BO strict rejection of NaN/Inf and non-bool wins_mask
        with self.assertRaises(ValueError):
            simulate_bo_standard([1.0, float("nan")])
        with self.assertRaises(ValueError):
            simulate_bo_standard([1.0, float("inf")])
        with self.assertRaises(ValueError):
            simulate_bo_standard(["true", "false"], is_wins_mask=True)
        with self.assertRaises(ValueError):
            simulate_bo_standard([1, 0], is_wins_mask=True)

    def test_12_cr03_insufficient_balance_auto_halt_and_dd_capped_at_100(self) -> None:
        """
        CR-03 Post-Ruin / Insufficient Balance Halt:
        - BO (1,000 JPY stake) & FX (1,000 JPY cap) stop executing trades when balance < 1,000 JPY or <= 0.
        - executed_trades and skipped_insufficient_balance_trades are cleanly separated.
        - max_dd_pct NEVER exceeds 100.0% (structurally prevents W51 105.7% anomaly).
        """
        # BO: initial 2,500 JPY, 10 losses -> executes 2 trades (2500 -> 1500 -> 500 < 1000), skips 8
        bo_partial = simulate_bo_standard(
            [-1.0] * 10,
            stake_jpy=1_000.0,
            initial_capital_jpy=2_500.0,
        )
        self.assertEqual(bo_partial["total_input_trades"], 10)
        self.assertEqual(bo_partial["executed_trades"], 2)
        self.assertEqual(bo_partial["skipped_insufficient_balance_trades"], 8)
        self.assertTrue(bo_partial["stopped_insufficient_balance"])
        self.assertEqual(bo_partial["halt_trade_index"], 2)
        self.assertAlmostEqual(bo_partial["final_capital_jpy"], 500.0, places=6)
        self.assertAlmostEqual(bo_partial["max_dd_pct"], 80.0, places=6)

        # BO: initial 50,000 JPY, 60 consecutive losses -> executes 50, skips 10, max_dd_pct == 100.0%
        bo_ruin = simulate_bo_standard([-1.0] * 60, stake_jpy=1_000.0, initial_capital_jpy=50_000.0)
        self.assertEqual(bo_ruin["executed_trades"], 50)
        self.assertEqual(bo_ruin["skipped_insufficient_balance_trades"], 10)
        self.assertTrue(bo_ruin["ruined"])
        self.assertAlmostEqual(bo_ruin["final_capital_jpy"], 0.0, places=6)
        self.assertLessEqual(bo_ruin["max_dd_pct"], 100.0)
        self.assertAlmostEqual(bo_ruin["max_dd_pct"], 100.0, places=6)

        # FX: initial 2,500 JPY, 10 SL losses -> executes 2, skips 8, stops at 500 JPY
        sl_trade = {"direction": 1, "sl_pips": 10.0, "tp_pips": 20.0, "spread_pips": 0.5, "hit_sl": True, "hit_tp": False}
        fx_partial = simulate_fx_expansion(
            [sl_trade] * 10,
            initial_capital_jpy=2_500.0,
            max_risk_per_trade_jpy=1_000.0,
        )
        self.assertEqual(fx_partial["total_input_trades"], 10)
        self.assertEqual(fx_partial["executed_trades"], 2)
        self.assertEqual(fx_partial["skipped_insufficient_balance_trades"], 8)
        self.assertTrue(fx_partial["stopped_insufficient_balance"])
        self.assertAlmostEqual(fx_partial["final_capital_jpy"], 500.0, places=6)
        self.assertAlmostEqual(fx_partial["max_dd_pct"], 80.0, places=6)

        # FX: initial 50,000 JPY, 60 SL losses -> executes 50, skips 10, max_dd_pct == 100.0%
        fx_ruin = simulate_fx_expansion(
            [sl_trade] * 60,
            initial_capital_jpy=50_000.0,
            max_risk_per_trade_jpy=1_000.0,
        )
        self.assertEqual(fx_ruin["executed_trades"], 50)
        self.assertEqual(fx_ruin["skipped_insufficient_balance_trades"], 10)
        self.assertTrue(fx_ruin["ruined"])
        self.assertAlmostEqual(fx_ruin["final_capital_jpy"], 0.0, places=6)
        self.assertLessEqual(fx_ruin["max_dd_pct"], 100.0)
        self.assertAlmostEqual(fx_ruin["max_dd_pct"], 100.0, places=6)

    # =========================================================================
    # 7. CR-03B / CR-03C: Strict Bool Config & Audit Mode Separation
    # =========================================================================
    def test_14_cr03b_champ_strict_bool_config_rejected(self) -> None:
        """
        Champ CR-03B Counterexample Reproduction:
        Passing non-bool config values ("False", "True", 0, 1, None) for
        allow_gap_slippage, negative_balance_protection, or is_wins_mask MUST raise ValueError.
        """
        valid_fx = [
            {
                "direction": 1,
                "sl_pips": 10.0,
                "tp_pips": 20.0,
                "spread_pips": 0.5,
                "hit_sl": False,
                "hit_tp": True,
            }
        ]
        bad_bools = ("False", "True", 0, 1, None, 1.0)
        for bad in bad_bools:
            with self.assertRaises(ValueError):
                simulate_fx_expansion(valid_fx, allow_gap_slippage=bad)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                simulate_fx_expansion(valid_fx, negative_balance_protection=bad)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                simulate_bo_standard([1.0], is_wins_mask=bad)  # type: ignore[arg-type]

        for bad_mode in ("INVALID_MODE", "", None, 123, True):
            with self.assertRaises(ValueError):
                simulate_fx_expansion(valid_fx, audit_mode=bad_mode)  # type: ignore[arg-type]

    def test_15_cr03c_champ_audit_mode_and_theoretical_uncapped_loss(self) -> None:
        """
        Champ CR-03C Counterexample Reproduction:
        Initial 1,000 JPY, max_risk=1,000 JPY, SL=10p, Spread=1p, exit=-20p, allow_gap_slippage=True:
          (1) OFFICIAL_AUDIT + negative_balance_protection=False -> ValueError
          (2) OFFICIAL_AUDIT (protection ON) -> final=0, max_dd=100.0%, eligible=True,
              while recording theoretical_uncapped_loss_jpy=1909.0909 & clipped=909.0909
          (3) STRESS_NEGATIVE_BALANCE (protection OFF) -> final=-909.0909, max_dd=190.9091%,
              eligible_for_official_audit=False
        """
        gap_trade = [
            {
                "direction": 1,
                "sl_pips": 10.0,
                "tp_pips": 20.0,
                "spread_pips": 1.0,
                "hit_sl": False,
                "hit_tp": False,
                "exit_pips": -20.0,
            }
        ]
        expected_theo_loss = 1_000.0 * (21.0 / 11.0)  # 1909.090909...
        expected_clipped = expected_theo_loss - 1_000.0  # 909.090909...
        expected_stress_dd_pct = (expected_theo_loss / 1_000.0) * 100.0  # 190.909090...%

        # (1) OFFICIAL_AUDIT strictly forbids negative_balance_protection=False
        with self.assertRaises(ValueError):
            simulate_fx_expansion(
                gap_trade,
                initial_capital_jpy=1_000.0,
                max_risk_per_trade_jpy=1_000.0,
                allow_gap_slippage=True,
                negative_balance_protection=False,
                audit_mode="OFFICIAL_AUDIT",
            )

        # (2) OFFICIAL_AUDIT with protection ON
        official = simulate_fx_expansion(
            gap_trade,
            initial_capital_jpy=1_000.0,
            max_risk_per_trade_jpy=1_000.0,
            allow_gap_slippage=True,
            negative_balance_protection=True,
            audit_mode="OFFICIAL_AUDIT",
        )
        self.assertEqual(official["audit_mode"], "OFFICIAL_AUDIT")
        self.assertTrue(official["eligible_for_official_audit"])
        self.assertAlmostEqual(official["final_capital_jpy"], 0.0, places=6)
        self.assertAlmostEqual(official["max_dd_pct"], 100.0, places=6)
        self.assertAlmostEqual(official["theoretical_uncapped_loss_jpy"], expected_theo_loss, places=4)
        self.assertAlmostEqual(official["total_negative_balance_clipped_jpy"], expected_clipped, places=4)
        self.assertAlmostEqual(official["theoretical_uncapped_min_balance_jpy"], -expected_clipped, places=4)
        self.assertEqual(official["negative_balance_clip_events_count"], 1)

        # (3) STRESS_NEGATIVE_BALANCE with protection OFF
        stress = simulate_fx_expansion(
            gap_trade,
            initial_capital_jpy=1_000.0,
            max_risk_per_trade_jpy=1_000.0,
            allow_gap_slippage=True,
            negative_balance_protection=False,
            audit_mode="STRESS_NEGATIVE_BALANCE",
        )
        self.assertEqual(stress["audit_mode"], "STRESS_NEGATIVE_BALANCE")
        self.assertFalse(stress["eligible_for_official_audit"])
        self.assertAlmostEqual(stress["final_capital_jpy"], -expected_clipped, places=4)
        self.assertAlmostEqual(stress["max_dd_pct"], expected_stress_dd_pct, places=4)
        self.assertAlmostEqual(stress["total_negative_balance_clipped_jpy"], 0.0, places=6)
        self.assertEqual(stress["negative_balance_clip_events_count"], 0)

        bo_ref = simulate_bo_standard([1.0], initial_capital_jpy=50_000.0)
        cmp_stress = compare_bo_and_fx_capital(bo_ref, stress)
        self.assertFalse(cmp_stress["eligible_for_official_audit"])
        self.assertFalse(cmp_stress["official_audit_dd_pass"])

    def test_17_cr03d_champ_compare_official_eligibility_all_6_cases(self) -> None:
        """
        Champ CR-03D Counterexample Reproduction (50,000 JPY, SL=10p, TP=20p, Spread=1p,
        exit=-20p, allow_gap_slippage=True, STRESS_NEGATIVE_BALANCE, protection=False
        -> final=48,090.91 JPY, max_dd=3.8182%):
          (1) Valid stress result (eligible=False) -> compare returns eligible=False, official_audit_dd_pass=False
          (2) Tampered eligible_for_official_audit="False" -> ValueError
          (3) Missing eligible_for_official_audit key -> ValueError
          (4) Missing or invalid audit_mode key -> ValueError
          (5) Contradictory audit_mode="STRESS_NEGATIVE_BALANCE" & eligible=True -> ValueError
          (6) Valid OFFICIAL_AUDIT on BOTH BO & FX -> eligible=True, official_audit_dd_pass=True
        """
        bo_official = simulate_bo_standard([1.0, 1.0, -1.0], initial_capital_jpy=50_000.0)
        fx_stress = simulate_fx_expansion(
            [
                {
                    "direction": 1,
                    "sl_pips": 10.0,
                    "tp_pips": 20.0,
                    "spread_pips": 1.0,
                    "hit_sl": False,
                    "hit_tp": False,
                    "exit_pips": -20.0,
                }
            ],
            initial_capital_jpy=50_000.0,
            max_risk_per_trade_jpy=1_000.0,
            allow_gap_slippage=True,
            negative_balance_protection=False,
            audit_mode="STRESS_NEGATIVE_BALANCE",
        )
        # Verify exact Champ scenario numbers: 50,000 - 1,909.0909 = 48,090.9091, max_dd = 3.8182%
        self.assertAlmostEqual(fx_stress["final_capital_jpy"], 50_000.0 - 21_000.0 / 11.0, places=4)
        self.assertAlmostEqual(fx_stress["max_dd_pct"], (21_000.0 / 11.0) / 50_000.0 * 100.0, places=4)
        self.assertFalse(validate_official_eligibility(fx_stress, label="fx_stress"))

        # (1) Normal stress result -> compare marks ineligible and official_audit_dd_pass=False
        cmp1 = compare_bo_and_fx_capital(bo_official, fx_stress, max_dd_limit_pct=25.0)
        self.assertFalse(cmp1["eligible_for_official_audit"])
        self.assertTrue(cmp1["both_within_dd_limit"])
        self.assertFalse(cmp1["official_audit_dd_pass"])

        # (2) Tampered eligible_for_official_audit="False" (and other non-bools) -> ValueError
        for bad_elig in ("False", "True", 0, 1, None):
            tampered = dict(fx_stress)
            tampered["eligible_for_official_audit"] = bad_elig
            with self.assertRaises(ValueError):
                compare_bo_and_fx_capital(bo_official, tampered)

        # (3) Missing eligible_for_official_audit key -> ValueError
        missing_elig = dict(fx_stress)
        del missing_elig["eligible_for_official_audit"]
        with self.assertRaises(ValueError):
            compare_bo_and_fx_capital(bo_official, missing_elig)

        # (4) Missing or invalid audit_mode key -> ValueError
        missing_mode = dict(fx_stress)
        del missing_mode["audit_mode"]
        with self.assertRaises(ValueError):
            compare_bo_and_fx_capital(bo_official, missing_mode)
        bad_mode = dict(fx_stress)
        bad_mode["audit_mode"] = "BOGUS_MODE"
        with self.assertRaises(ValueError):
            compare_bo_and_fx_capital(bo_official, bad_mode)

        # (5) Contradictory STRESS_NEGATIVE_BALANCE + eligible=True -> ValueError
        contradictory = dict(fx_stress)
        contradictory["eligible_for_official_audit"] = True
        with self.assertRaises(ValueError):
            compare_bo_and_fx_capital(bo_official, contradictory)

        # Non-mapping input -> ValueError
        with self.assertRaises(ValueError):
            validate_official_eligibility(None)

        # (6) Valid OFFICIAL_AUDIT on BOTH BO & FX -> eligible=True, official_audit_dd_pass=True
        fx_official = simulate_fx_expansion(
            [
                {
                    "direction": 1,
                    "sl_pips": 10.0,
                    "tp_pips": 20.0,
                    "spread_pips": 0.5,
                    "hit_sl": False,
                    "hit_tp": True,
                }
            ],
            initial_capital_jpy=50_000.0,
            max_risk_per_trade_jpy=1_000.0,
            audit_mode="OFFICIAL_AUDIT",
        )
        self.assertTrue(validate_official_eligibility(bo_official, label="bo_official"))
        self.assertTrue(validate_official_eligibility(fx_official, label="fx_official"))
        cmp6 = compare_bo_and_fx_capital(bo_official, fx_official, max_dd_limit_pct=25.0)
        self.assertTrue(cmp6["eligible_for_official_audit"])
        self.assertTrue(cmp6["official_audit_dd_pass"])

    # =========================================================================
    # 8. Integrity: Strict JSON allow_nan=False & SHA256
    # =========================================================================
    def test_16_integrity_strict_json_and_sha256(self) -> None:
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
