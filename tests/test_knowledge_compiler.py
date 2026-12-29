"""
test_knowledge_compiler.py — 6 mandatory falsification unit tests for Knowledge Compiler Phase 1 MVP.

Tests all 5 blindspot firewalls, deterministic idempotency, tamper detection,
and live repository compliance with zero external dependencies and zero OOS access.
"""

from __future__ import annotations

import copy
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict

from gsr_audit_core.integrity import compute_sha256, write_strict_json
from tools.knowledge_compiler.compile_knowledge import compile_to_disk
from tools.knowledge_compiler.lint_knowledge import run_all_firewalls

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_sandbox_repo(tmp_dir: Path) -> Dict[str, Any]:
    """Create a minimal valid self-contained repo with real primary evidence, schemas, and 2 cards."""
    root = tmp_dir / "repo"
    (root / "00_Project_Control").mkdir(parents=True)
    (root / "knowledge" / "schema").mkdir(parents=True)
    (root / "knowledge" / "cards" / "cases").mkdir(parents=True)
    (root / "knowledge" / "cards" / "failures").mkdir(parents=True)

    # Copy canonical JSON schemas
    shutil.copyfile(
        REPO_ROOT / "knowledge" / "schema" / "case_card.schema.json",
        root / "knowledge" / "schema" / "case_card.schema.json",
    )
    shutil.copyfile(
        REPO_ROOT / "knowledge" / "schema" / "failure_card.schema.json",
        root / "knowledge" / "schema" / "failure_card.schema.json",
    )

    # Create primary canonical evidence file
    evidence_path = root / "00_Project_Control" / "SAMPLE_decision.md"
    evidence_path.write_bytes(b"# Sample Canonical Decision\nStatus: Frozen\n")
    evidence_sha = compute_sha256(evidence_path)

    case_card: Dict[str, Any] = {
        "schema_version": "1.0",
        "card_id": "GSR-TEST-001",
        "immutable": True,
        "supersedes": None,
        "week_id": "GSR-2027W04",
        "domain": "FX_EXPANSION",
        "status": "REJECTED_PERMANENT_FREEZE",
        "oos_status": "UNTOUCHED_100PCT_LOCKED",
        "label_free_space": {
            "symbols": ["USDJPY"],
            "timeframe": "M30_H1_H4_TICK",
            "direction_mode": "CONTINUATION",
            "mechanism_family": "SAMPLE_BREAKOUT",
            "mechanism_summary_label_free": "Causal session range breakout gated by higher-timeframe drift and volatility ratio.",
            "prohibited_rescues": [
                "Post-hoc sign inversion or threshold cherry-picking"
            ],
            "linked_failure_ids": ["FAIL-TEST-MECHANISM"],
            "structural_coords": {
                "payoff_type": "FX_BE_PLUS_ATR_TRAIL",
                "holding_horizon_min": 600,
                "session_anchor": "ASIA_TO_LONDON_OPEN",
                "signal_family": "MTF_REGIME_GATED_BREAKOUT",
                "regime_gates_count": 2,
            },
        },
        "director_audit_outcomes": {
            "evaluated_scope": "IS 2015-2021 sandbox test cohort (n=100)",
            "verdict_summary": "REJECTED in sandbox test; quarantined outcome text must not leak to Stage 1.",
            "key_metrics_note": "+0.1p E[R] -0.0955 R, WR 33.69%, CLB -0.2671, Max DD 26.48%, 勝率低下・赤字.",
            "spark_audit_id": "GSR-TEST-SPARK",
            "spark_audit_verdict": "FAIL",
        },
        "evidence_refs": [
            {
                "evidence_type": "DIRECTOR_RULING",
                "repo_rel_path": "00_Project_Control/SAMPLE_decision.md",
                "sha256": evidence_sha,
                "note": "Primary canonical test ruling",
            }
        ],
    }

    failure_card: Dict[str, Any] = {
        "schema_version": "1.0",
        "failure_id": "FAIL-TEST-MECHANISM",
        "immutable": True,
        "supersedes": None,
        "title": "Sample Microstructure Failure Mechanism",
        "physical_mechanism_label_free": "Late-stage drift overextension during session handoff leads to rapid order-flow exhaustion.",
        "applicability_scope": {
            "payoff_structure": "FX continuation breakout with ATR trail",
            "timeframe": "M30 session breakout",
            "execution_contract": "Strict Bid/Ask sequential tick fill",
            "market_scope": "USDJPY Asia-to-London transition",
        },
        "reopen_conditions": [
            "Require an independent pre-registered liquidity catalyst outside late-stage H4 drift"
        ],
        "linked_case_ids": ["GSR-TEST-001"],
        "evidence_refs": [
            {
                "evidence_type": "DIRECTOR_RULING",
                "repo_rel_path": "00_Project_Control/SAMPLE_decision.md",
                "sha256": evidence_sha,
                "note": "Primary canonical test failure evidence",
            }
        ],
    }

    write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", case_card)
    write_strict_json(
        root / "knowledge" / "cards" / "failures" / "FAIL-TEST-MECHANISM.json", failure_card
    )
    compile_to_disk(root)
    return {
        "root": root,
        "evidence_sha": evidence_sha,
        "case_card": case_card,
        "failure_card": failure_card,
    }


class TestKnowledgeCompiler(unittest.TestCase):
    def test_1_stage1_label_free_brief_blocks_outcome_leak(self) -> None:
        """
        (1) Verify director_audit_outcomes never leaks into stage1_label_free_brief.md,
        and injecting any outcome token (+0.2463, WR, CLB, Max DD, 勝率, E[R]) into
        label_free_space or stage1_label_free_brief.md fails closed on Firewall #1.
        """
        with tempfile.TemporaryDirectory() as td:
            ctx = _make_sandbox_repo(Path(td))
            root = ctx["root"]
            base_report = run_all_firewalls(root)
            self.assertTrue(base_report["passed"], base_report)

            # Confirm quarantine: outcome metrics appear in director brief, NOT in stage1 brief
            s1_text = (root / "knowledge" / "compiled" / "stage1_label_free_brief.md").read_text(
                encoding="utf-8"
            )
            dir_text = (root / "knowledge" / "compiled" / "director_full_audit_brief.md").read_text(
                encoding="utf-8"
            )
            self.assertNotIn("-0.0955", s1_text)
            self.assertNotIn("勝率", s1_text)
            self.assertIn("-0.0955", dir_text)

            # Inject outcome leak into label_free_space and recompile -> Firewall #1 must FAIL
            poisoned = copy.deepcopy(ctx["case_card"])
            poisoned["label_free_space"]["mechanism_summary_label_free"] += (
                " Observed +0.2463 E[R], WR 48.18%, CLB +0.0816, Max DD 4.47%, 勝率黒字."
            )
            write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", poisoned)
            compile_to_disk(root)
            report = run_all_firewalls(root)
            self.assertFalse(report["passed"])
            fw1 = report["firewalls"]["firewall_1_stage1_label_free_purity"]
            self.assertFalse(fw1["passed"])
            self.assertGreaterEqual(fw1["error_count"], 5)

    def test_2_evidence_type_and_provenance_fail_closed(self) -> None:
        """
        (2) Verify Firewall #2 fails closed on SCOUT_HYPOTHESIS citation, self-citing
        knowledge cards, SHA-256 mismatch, missing primary file, or missing authoritative type.
        """
        with tempfile.TemporaryDirectory() as td:
            ctx = _make_sandbox_repo(Path(td))
            root = ctx["root"]
            case_path = root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json"

            # (a) SCOUT_HYPOTHESIS rejected
            c_scout = copy.deepcopy(ctx["case_card"])
            c_scout["evidence_refs"].append(
                {
                    "evidence_type": "SCOUT_HYPOTHESIS",
                    "repo_rel_path": "00_Project_Control/SAMPLE_decision.md",
                    "sha256": ctx["evidence_sha"],
                    "note": "Should be rejected",
                }
            )
            write_strict_json(case_path, c_scout)
            compile_to_disk(root)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_2_evidence_type_and_sha256_provenance"]["passed"])

            # (b) SHA-256 mismatch rejected
            c_bad_sha = copy.deepcopy(ctx["case_card"])
            c_bad_sha["evidence_refs"][0]["sha256"] = "0" * 64
            write_strict_json(case_path, c_bad_sha)
            compile_to_disk(root)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_2_evidence_type_and_sha256_provenance"]["passed"])

            # (c) Citing another knowledge card rejected
            c_self = copy.deepcopy(ctx["case_card"])
            fail_path = root / "knowledge" / "cards" / "failures" / "FAIL-TEST-MECHANISM.json"
            c_self["evidence_refs"] = [
                {
                    "evidence_type": "DIRECTOR_RULING",
                    "repo_rel_path": "knowledge/cards/failures/FAIL-TEST-MECHANISM.json",
                    "sha256": compute_sha256(fail_path),
                    "note": "Circular knowledge citation",
                }
            ]
            write_strict_json(case_path, c_self)
            compile_to_disk(root)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_2_evidence_type_and_sha256_provenance"]["passed"])

            # (d) Only FROZEN_SPEC without authoritative evidence_type rejected
            c_no_auth = copy.deepcopy(ctx["case_card"])
            c_no_auth["evidence_refs"][0]["evidence_type"] = "FROZEN_SPEC"
            write_strict_json(case_path, c_no_auth)
            compile_to_disk(root)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_2_evidence_type_and_sha256_provenance"]["passed"])

    def test_3_oos_path_and_external_reference_fail_closed(self) -> None:
        """
        (3) Verify Firewall #5 fails closed when any card references external drive paths,
        path traversal, Dukascopy, parquet_is, .parquet, raw_m1, raw_ticks, or oos_2022_2026.
        """
        bad_tokens = [
            r"C:\GSR_EdgeDiscovery\data\parquet_is\AUDJPY.parquet",
            r"G:\マイドライブ\AIトレーサビリティ\secret.md",
            "Loaded Dukascopy raw_ticks for oos_2022_2026 evaluation",
            "../outside_repo/data.csv",
        ]
        for token in bad_tokens:
            with tempfile.TemporaryDirectory() as td:
                ctx = _make_sandbox_repo(Path(td))
                root = ctx["root"]
                c_bad = copy.deepcopy(ctx["case_card"])
                c_bad["director_audit_outcomes"]["evaluated_scope"] = f"Audit note: {token}"
                write_strict_json(
                    root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", c_bad
                )
                compile_to_disk(root)
                rep = run_all_firewalls(root)
                fw5 = rep["firewalls"]["firewall_5_oos_isolation_and_compiled_tamper_guard"]
                self.assertFalse(fw5["passed"], f"Expected Firewall #5 to block token: {token}")

    def test_4_append_only_supersedes_dag_and_cycle_rejection(self) -> None:
        """
        (4) Verify Firewall #3 accepts valid acyclic supersedes chain (excluding superseded
        ancestors from active views while recording them in manifest) and fails closed on
        immutable!=true, dangling supersedes, and supersedes cycles.
        """
        with tempfile.TemporaryDirectory() as td:
            ctx = _make_sandbox_repo(Path(td))
            root = ctx["root"]

            # Valid supersedes chain: GSR-TEST-001_V2 supersedes GSR-TEST-001
            v2 = copy.deepcopy(ctx["case_card"])
            v2["card_id"] = "GSR-TEST-001_V2"
            v2["supersedes"] = "GSR-TEST-001"
            write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001_V2.json", v2)
            manifest = compile_to_disk(root)
            self.assertEqual(manifest["active_case_ids"], ["GSR-TEST-001_V2"])
            self.assertEqual(manifest["superseded_case_ids"], ["GSR-TEST-001"])
            rep = run_all_firewalls(root)
            self.assertTrue(rep["passed"], rep)

            # Cycle injection: GSR-TEST-001 supersedes GSR-TEST-001_V2 -> must FAIL
            v1_cyc = copy.deepcopy(ctx["case_card"])
            v1_cyc["supersedes"] = "GSR-TEST-001_V2"
            write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", v1_cyc)
            rep_cyc = run_all_firewalls(root)
            self.assertFalse(
                rep_cyc["firewalls"]["firewall_3_append_only_immutability_and_supersedes_dag"]["passed"]
            )

            # Dangling supersedes -> must FAIL
            v1_dang = copy.deepcopy(ctx["case_card"])
            v1_dang["supersedes"] = "GSR-NONEXISTENT-999"
            write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", v1_dang)
            rep_dang = run_all_firewalls(root)
            self.assertFalse(
                rep_dang["firewalls"]["firewall_3_append_only_immutability_and_supersedes_dag"]["passed"]
            )

            # Non-strict boolean immutable: 1 -> must FAIL
            v1_int = copy.deepcopy(ctx["case_card"])
            v1_int["immutable"] = 1
            write_strict_json(root / "knowledge" / "cards" / "cases" / "GSR-TEST-001.json", v1_int)
            rep_int = run_all_firewalls(root)
            self.assertFalse(
                rep_int["firewalls"]["firewall_3_append_only_immutability_and_supersedes_dag"]["passed"]
            )

    def test_5_failure_card_scope_and_reopen_conditions_required(self) -> None:
        """
        (5) Verify Firewall #4 fails closed when a failure card lacks complete
        applicability_scope, has empty reopen_conditions, or links to a non-existent case_id.
        """
        with tempfile.TemporaryDirectory() as td:
            ctx = _make_sandbox_repo(Path(td))
            root = ctx["root"]
            fail_path = root / "knowledge" / "cards" / "failures" / "FAIL-TEST-MECHANISM.json"

            # (a) Empty reopen_conditions
            f_no_reopen = copy.deepcopy(ctx["failure_card"])
            f_no_reopen["reopen_conditions"] = []
            write_strict_json(fail_path, f_no_reopen)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_4_anti_false_rejection_scope"]["passed"])

            # (b) Blank applicability_scope field
            f_blank_scope = copy.deepcopy(ctx["failure_card"])
            f_blank_scope["applicability_scope"]["market_scope"] = "   "
            write_strict_json(fail_path, f_blank_scope)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_4_anti_false_rejection_scope"]["passed"])

            # (c) Dangling linked_case_ids
            f_dangling = copy.deepcopy(ctx["failure_card"])
            f_dangling["linked_case_ids"] = ["GSR-DOES-NOT-EXIST"]
            write_strict_json(fail_path, f_dangling)
            rep = run_all_firewalls(root)
            self.assertFalse(rep["firewalls"]["firewall_4_anti_false_rejection_scope"]["passed"])

    def test_6_compiled_tamper_detection_and_deterministic_idempotency(self) -> None:
        """
        (6) Verify deterministic byte-identical idempotency across repeated compilations,
        immediate tamper detection on any manual edit to compiled views, and live repo 5/5 PASS.
        """
        with tempfile.TemporaryDirectory() as td:
            ctx = _make_sandbox_repo(Path(td))
            root = ctx["root"]
            compiled_dir = root / "knowledge" / "compiled"
            files = sorted(compiled_dir.iterdir(), key=lambda p: p.name)
            hashes_run1 = {p.name: compute_sha256(p) for p in files}

            # Second compilation must produce 100% identical bytes
            compile_to_disk(root)
            hashes_run2 = {p.name: compute_sha256(p) for p in files}
            self.assertEqual(hashes_run1, hashes_run2)

            # Tamper 1 byte in explored_space_matrix.md -> Firewall #5 must immediately FAIL
            matrix_path = compiled_dir / "explored_space_matrix.md"
            orig = matrix_path.read_bytes()
            matrix_path.write_bytes(orig + b"\nManual edit!\n")
            rep_tamper = run_all_firewalls(root)
            fw5 = rep_tamper["firewalls"]["firewall_5_oos_isolation_and_compiled_tamper_guard"]
            self.assertFalse(fw5["passed"])
            self.assertTrue(any("TAMPER_OR_STALE_DETECTED" in e for e in fw5["errors"]))

        # Verify live repository production cards & compiled views pass all 5 firewalls
        live_report = run_all_firewalls(REPO_ROOT)
        self.assertTrue(live_report["passed"], live_report)
        self.assertGreaterEqual(live_report["counts"]["case_cards"], 20)
        self.assertGreaterEqual(live_report["counts"]["failure_cards"], 9)


if __name__ == "__main__":
    unittest.main()
