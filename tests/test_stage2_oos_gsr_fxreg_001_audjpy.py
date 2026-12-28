#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit tests for research/gsr_2027w05/stage2_evaluate_oos_gsr_fxreg_001_audjpy.py
Order: GSR-2027W05-S2-FXREG001-AUDJPY-OOS (5 required tests).
"""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

from research.gsr_2027w04.stage2_evaluate_gsr_fxreg_001 import (
    compute_fx_r_stats,
    compute_welch_complement_test,
    simulate_domestic_25x_single_symbol,
    simulate_mode1_via_audit_core,
)
from research.gsr_2027w05.stage1_profile_oos_gsr_fxreg_001_audjpy import (
    validate_audjpy_only_symbol,
)
from research.gsr_2027w05.stage2_evaluate_oos_gsr_fxreg_001_audjpy import (
    BOJ_INTERVENTION_AND_SHOCK_DATES,
    IS_REFERENCE_ER_S01,
    _simulate_ledger_df_against_ticks_by_year,
    audit_boj_intervention_dates,
    compute_bayesian_and_decay_diagnostics,
    evaluate_oneshot_oos_verdict,
    verify_gate1_w05_s2_inputs,
    verify_w04_2021_execution_parity,
)


class TestStage2OosGsrFxreg001Audjpy(unittest.TestCase):
    def test_1_w04_2021_is_exit_b_parity_exact_match(self) -> None:
        """Verify W05 Stage 2 execution engine matches W04 2021 AUDJPY IS full-tick results <= 1e-5."""
        res = verify_w04_2021_execution_parity(tol=1e-5)
        self.assertTrue(res["passed"])
        self.assertEqual(res["base_core_n"], 154)
        self.assertEqual(res["primary_n"], 28)
        self.assertLessEqual(res["base_core_abs_diff"], 1e-5)
        self.assertLessEqual(res["primary_abs_diff"], 1e-5)
        self.assertAlmostEqual(res["actual_base_core_er_s01"], 0.160423, places=5)
        self.assertAlmostEqual(res["actual_primary_er_s01"], 0.198942, places=5)

    def test_2_strict_audjpy_only_and_gate1_sha256_fail_closed(self) -> None:
        """Verify non-AUDJPY symbols and tampered Gate 1 SHA-256 fail closed with ValueError."""
        self.assertEqual(validate_audjpy_only_symbol("AUDJPY"), "AUDJPY")
        for forbidden in ("USDJPY", "EURUSD", "GBPUSD", "EURJPY"):
            with self.assertRaises(ValueError):
                validate_audjpy_only_symbol(forbidden)

        bad_ledger = pd.DataFrame([{"symbol": "USDJPY", "year_utc": 2022}])
        with self.assertRaises(ValueError):
            _simulate_ledger_df_against_ticks_by_year(
                bad_ledger, Path(r"C:\GSR_EdgeDiscovery\data\oos_oneshot_audjpy_w05\parquet_oos"), years=(2022,)
            )

        with tempfile.TemporaryDirectory() as tmpdir:
            dummy = Path(tmpdir) / "dummy_gate1.txt"
            dummy.write_bytes(b"immutable-test-payload\n")
            with self.assertRaises(ValueError):
                verify_gate1_w05_s2_inputs(
                    required_files=[
                        {
                            "name": "tampered_dummy",
                            "path": str(dummy),
                            "sha256": "0" * 64,
                        }
                    ]
                )

    def test_3_oneshot_oos_4_criteria_fail_closed_verdict_logic(self) -> None:
        """Verify strict 4-criteria Fail-Closed verdict: PASS iff all 4 pass; any single failure -> FREEZE."""
        base_pass = dict(
            s01_er=0.20,
            s01_clb_975_t=0.05,
            s02_er=0.18,
            mode1_max_dd_pct=12.5,
            mode1_ruin=False,
            mode2a_net_profit_jpy=15000.0,
            mode2a_max_dd_pct=14.0,
            mode2a_ruin=False,
        )
        v_pass = evaluate_oneshot_oos_verdict(**base_pass)
        self.assertEqual(v_pass["official_verdict"], "OOS_PASS_PENDING_SPARK_AUDIT")
        self.assertTrue(v_pass["all_criteria_passed"])
        self.assertEqual(v_pass["criteria_passed_count"], 4)

        fail_cases = [
            {"s01_er": 0.0},
            {"s01_er": -0.01},
            {"s01_clb_975_t": 0.0},
            {"s01_clb_975_t": -0.02},
            {"s02_er": 0.0},
            {"mode1_max_dd_pct": 25.01},
            {"mode1_ruin": True},
            {"mode2a_net_profit_jpy": 0.0},
            {"mode2a_net_profit_jpy": -100.0},
            {"mode2a_max_dd_pct": 25.01},
            {"mode2a_ruin": True},
        ]
        for override in fail_cases:
            cfg = dict(base_pass)
            cfg.update(override)
            v = evaluate_oneshot_oos_verdict(**cfg)
            self.assertEqual(
                v["official_verdict"],
                "OOS_FAIL_PERMANENT_FREEZE",
                msg=f"Expected FREEZE for override={override}",
            )
            self.assertFalse(v["all_criteria_passed"])

    def test_4_ablation_complement_conservation_and_bayesian_posterior(self) -> None:
        """Verify complement Welch test, conservation, hand-reconciled Bayesian posteriors, and deterministic seed."""
        rng = np.random.default_rng(20270502)
        r_prim = rng.normal(loc=0.22, scale=0.85, size=60)
        r_out = rng.normal(loc=-0.03, scale=0.90, size=140)
        r_base = np.concatenate([r_prim, r_out])

        self.assertEqual(len(r_base), len(r_prim) + len(r_out))
        self.assertAlmostEqual(float(r_base.sum()), float(r_prim.sum() + r_out.sum()), places=12)

        w = compute_welch_complement_test(r_prim, r_out)
        self.assertAlmostEqual(w["delta_er"], float(r_prim.mean() - r_out.mean()), places=6)
        self.assertIsNotNone(w["welch_t"])
        self.assertGreater(w["welch_t"], 0.0)

        b1 = compute_bayesian_and_decay_diagnostics(r_prim, is_ref_er=IS_REFERENCE_ER_S01, prior_sd=0.5, boot_seed=20270502)
        b2 = compute_bayesian_and_decay_diagnostics(r_prim, is_ref_er=IS_REFERENCE_ER_S01, prior_sd=0.5, boot_seed=20270502)
        self.assertEqual(b1, b2)

        st = compute_fx_r_stats(r_prim, bonferroni_m=1)
        mean_r = float(st["mean_r"])
        se_hac = float(st["se_hac"])
        expected_ret = mean_r / IS_REFERENCE_ER_S01
        expected_decay = (1.0 - expected_ret) * 100.0
        expected_flat_t = float(stats.t.cdf(mean_r / se_hac, df=len(r_prim) - 1))
        post_var = 1.0 / ((1.0 / (0.5 ** 2)) + (1.0 / (se_hac ** 2)))
        post_mean = post_var * (mean_r / (se_hac ** 2))
        post_sd = math.sqrt(post_var)
        expected_norm_p = float(1.0 - stats.norm.cdf(0.0, loc=post_mean, scale=post_sd))

        self.assertAlmostEqual(b1["retention_ratio"], round(expected_ret, 4), places=6)
        self.assertAlmostEqual(b1["decay_pct"], round(expected_decay, 2), places=6)
        self.assertAlmostEqual(b1["bayes_flat_student_t_prob_gt_0"], round(expected_flat_t, 6), places=6)
        self.assertAlmostEqual(b1["bayes_normal_prior_0_05_post_mean"], round(post_mean, 6), places=6)
        self.assertAlmostEqual(b1["bayes_normal_prior_0_05_post_sd"], round(post_sd, 6), places=6)
        self.assertAlmostEqual(b1["bayes_normal_prior_0_05_prob_gt_0"], round(expected_norm_p, 6), places=6)

    def test_5_capital_50k_25x_modes_and_boj_shock_audit_helper(self) -> None:
        """Verify Mode 1 / Mode 2-A / Mode 2-B capital engines and BOJ shock date audit helper."""
        sample_df = pd.DataFrame(
            [
                {
                    "symbol": "AUDJPY",
                    "london_date": "2022-09-22",
                    "direction": "BUY",
                    "exit_reason": "TRAIL_SL",
                    "entry_exec_price": 94.50,
                    "planned_sl_pips": 20.0,
                    "raw_bid_ask_pips": 30.1,
                    "r_s01": 1.50,
                },
                {
                    "symbol": "AUDJPY",
                    "london_date": "2023-06-15",
                    "direction": "SELL",
                    "exit_reason": "SL",
                    "entry_exec_price": 96.00,
                    "planned_sl_pips": 25.0,
                    "raw_bid_ask_pips": -24.9,
                    "r_s01": -1.00,
                },
                {
                    "symbol": "AUDJPY",
                    "london_date": "2024-08-05",
                    "direction": "SELL",
                    "exit_reason": "TRAIL_SL",
                    "entry_exec_price": 95.00,
                    "planned_sl_pips": 25.0,
                    "raw_bid_ask_pips": 50.1,
                    "r_s01": 2.00,
                },
                {
                    "symbol": "AUDJPY",
                    "london_date": "2025-03-10",
                    "direction": "BUY",
                    "exit_reason": "TIME_STOP",
                    "entry_exec_price": 93.00,
                    "planned_sl_pips": 20.0,
                    "raw_bid_ask_pips": 10.1,
                    "r_s01": 0.50,
                },
            ]
        )

        m1 = simulate_mode1_via_audit_core(sample_df, slip_pips=0.1)
        m2a = simulate_domestic_25x_single_symbol(sample_df, dynamic_micro=False, slip_pips=0.1)
        m2b = simulate_domestic_25x_single_symbol(sample_df, dynamic_micro=True, slip_pips=0.1)

        self.assertEqual(m1["executed_trades"], 4)
        self.assertAlmostEqual(m1["net_profit_jpy"], (1.5 - 1.0 + 2.0 + 0.5) * 500.0, places=2)
        self.assertFalse(m1["ruin_flag"])
        self.assertEqual(m2a["executed_trades"], 4)
        self.assertGreater(m2a["net_profit_jpy"], 0.0)
        self.assertFalse(m2a["ruin_flag"])
        self.assertEqual(m2b["executed_trades"], 4)
        self.assertGreater(m2b["net_profit_jpy"], 0.0)

        boj = audit_boj_intervention_dates(sample_df, shock_dates=BOJ_INTERVENTION_AND_SHOCK_DATES)
        self.assertEqual(boj["matched_count"], 2)
        self.assertEqual([t["london_date"] for t in boj["matched_trades"]], ["2022-09-22", "2024-08-05"])
        self.assertAlmostEqual(boj["matched_sum_r_s01"], 3.5, places=6)
        self.assertEqual(boj["with_shock_stats"]["n"], 4)
        self.assertEqual(boj["without_shock_stats"]["n"], 2)
        self.assertAlmostEqual(boj["without_shock_stats"]["mean_r"], -0.25, places=6)


if __name__ == "__main__":
    unittest.main()
