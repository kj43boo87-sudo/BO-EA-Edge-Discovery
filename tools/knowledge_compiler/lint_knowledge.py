"""
lint_knowledge.py — 5-Blindspot Firewall Lint for GSR Knowledge Compiler (Phase 1 MVP).

Enforces all 5 mandatory governance firewalls (Fail-Closed):
  Firewall #1: Stage 1 Label-Free Purity Exit Lint (zero outcome/performance tokens)
  Firewall #2: Evidence Type Fixed & Original Source SHA-256 Provenance Lint
  Firewall #3: Append-Only Immutability + supersedes DAG Lint
  Firewall #4: Anti-False-Rejection Scope Lint (applicability_scope + reopen_conditions + valid links)
  Firewall #5: OOS Physical Isolation & Generated-View Tamper Guard (deterministic re-compile diff)

Zero external dependencies beyond Python 3.12 stdlib + frozen gsr_audit_core.integrity.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

REPO_ROOT_DEFAULT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT_DEFAULT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT_DEFAULT))

from gsr_audit_core.integrity import compute_sha256  # noqa: E402
from tools.knowledge_compiler.compile_knowledge import (  # noqa: E402
    build_compiled_artifacts,
    compute_source_cards_sha256,
    compute_supersedes_dag,
    load_all_cards,
)
from tools.knowledge_compiler.schema_validator import (  # noqa: E402
    AUTHORITATIVE_EVIDENCE_TYPES,
)

# Firewall #1: Forbidden outcome / performance tokens in Stage 1 Label-Free Brief & label-free fields
LABEL_FREE_FORBIDDEN_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("win_rate", re.compile(r"win_rate", re.IGNORECASE)),
    ("WR", re.compile(r"\bWR\b", re.IGNORECASE)),
    ("EV", re.compile(r"\bEV\b", re.IGNORECASE)),
    ("E[R]", re.compile(r"E\[R\]", re.IGNORECASE)),
    ("CLB", re.compile(r"\bCLB(?:_97\.5%?)?\b", re.IGNORECASE)),
    ("PF", re.compile(r"\bPF\b", re.IGNORECASE)),
    ("profit_factor", re.compile(r"profit_factor", re.IGNORECASE)),
    ("sum_r", re.compile(r"sum_r", re.IGNORECASE)),
    ("Max_DD", re.compile(r"Max\s*DD|max_dd|\bMDD\b", re.IGNORECASE)),
    ("ruin_flag", re.compile(r"ruin_flag", re.IGNORECASE)),
    ("t_stat", re.compile(r"t_stat", re.IGNORECASE)),
    ("p_value", re.compile(r"p_value", re.IGNORECASE)),
    ("Welch", re.compile(r"\bWelch\b", re.IGNORECASE)),
    ("Cochran", re.compile(r"\bCochran\b", re.IGNORECASE)),
    ("BE_54_054", re.compile(r"54\.054\d*%", re.IGNORECASE)),
    ("JP_winrate", re.compile(r"勝率")),
    ("JP_ev", re.compile(r"期待値")),
    ("JP_profit", re.compile(r"黒字")),
    ("JP_loss", re.compile(r"赤字")),
    ("JP_ruin", re.compile(r"破産")),
    ("JP_balance", re.compile(r"残高")),
    ("JP_netprofit", re.compile(r"純利益|純損益")),
    ("AUDJPY_IS_ER", re.compile(r"\+0\.2463")),
    ("USDJPY_IS_ER", re.compile(r"-0\.0955")),
)

# Firewall #5: Forbidden external / raw / OOS path tokens in cards or compiled views
OOS_AND_EXTERNAL_FORBIDDEN_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("WIN_DRIVE_PATH", re.compile(r"[A-Za-z]:\\")),
    ("PATH_TRAVERSAL", re.compile(r"(?:^|[\s`'\"(/\\])\.\.(?:[/\\]|$)")),
    ("DUKASCOPY", re.compile(r"dukascopy", re.IGNORECASE)),
    ("PARQUET_IS", re.compile(r"parquet_is", re.IGNORECASE)),
    ("PARQUET_EXT", re.compile(r"\.parquet\b", re.IGNORECASE)),
    ("RAW_M1", re.compile(r"raw_m1", re.IGNORECASE)),
    ("RAW_TICKS", re.compile(r"raw_ticks", re.IGNORECASE)),
    ("OOS_RAW_FILE", re.compile(r"oos_2022_2026", re.IGNORECASE)),
    ("MY_DRIVE", re.compile(r"マイドライブ")),
)


def _scan_text_patterns(
    text: str,
    patterns: Tuple[Tuple[str, re.Pattern[str]], ...],
    ctx: str,
    firewall_tag: str,
) -> List[str]:
    violations: List[str] = []
    for label, pat in patterns:
        match = pat.search(text)
        if match:
            snippet = match.group(0)
            violations.append(
                f"[{firewall_tag}] {ctx}: forbidden token {label!r} matched {snippet!r}"
            )
    return violations


def _check_evidence_provenance(
    repo_root: Path,
    card_id: str,
    evidence_refs: List[Dict[str, Any]],
    *,
    is_failure_card: bool,
) -> List[str]:
    errors: List[str] = []
    resolved_root = repo_root.resolve()
    has_authoritative = False

    for idx, ref in enumerate(evidence_refs):
        rctx = f"{card_id}.evidence_refs[{idx}]"
        etype = ref["evidence_type"]
        rel_path = ref["repo_rel_path"]
        expected_sha = ref["sha256"]

        # Reject SCOUT_HYPOTHESIS for verdict/failure provenance
        if etype == "SCOUT_HYPOTHESIS":
            errors.append(
                f"[FIREWALL_2] {rctx}: SCOUT_HYPOTHESIS cannot be cited as authoritative verdict/failure evidence"
            )
            continue

        if etype in AUTHORITATIVE_EVIDENCE_TYPES:
            has_authoritative = True

        # Reject external paths, Windows paths, traversal, or self-citing knowledge cards/compiled views
        if "\\" in rel_path or rel_path.startswith("/") or re.match(r"^[A-Za-z]:", rel_path):
            errors.append(
                f"[FIREWALL_2] {rctx}: repo_rel_path must be a relative POSIX path inside repo ({rel_path!r})"
            )
            continue
        if ".." in Path(rel_path).parts:
            errors.append(f"[FIREWALL_2] {rctx}: path traversal prohibited ({rel_path!r})")
            continue
        norm_rel = Path(rel_path).as_posix()
        if norm_rel.startswith("knowledge/"):
            errors.append(
                f"[FIREWALL_2] {rctx}: citing knowledge cards or compiled views as primary evidence is prohibited ({rel_path!r})"
            )
            continue

        target = (resolved_root / norm_rel).resolve()
        try:
            target.relative_to(resolved_root)
        except ValueError:
            errors.append(f"[FIREWALL_2] {rctx}: resolved path escapes repo root ({rel_path!r})")
            continue

        if not target.is_file():
            errors.append(f"[FIREWALL_2] {rctx}: primary source file does not exist ({norm_rel})")
            continue

        actual_sha = compute_sha256(target)
        if actual_sha != expected_sha.lower():
            errors.append(
                f"[FIREWALL_2] {rctx}: SHA-256 mismatch for {norm_rel} (expected={expected_sha}, actual={actual_sha})"
            )

    if not has_authoritative:
        kind = "failure card" if is_failure_card else "case card"
        errors.append(
            f"[FIREWALL_2] {card_id}: {kind} must cite at least one authoritative evidence_type ({sorted(AUTHORITATIVE_EVIDENCE_TYPES)})"
        )
    return errors


def run_all_firewalls(repo_root: Path) -> Dict[str, Any]:
    """
    Execute all 5 mandatory blindspot firewalls against repo_root.
    Returns structured report dict with 'passed': bool and per-firewall error lists.
    """
    resolved_root = repo_root.resolve()
    firewall_errors: Dict[str, List[str]] = {
        "firewall_1_stage1_label_free_purity": [],
        "firewall_2_evidence_type_and_sha256_provenance": [],
        "firewall_3_append_only_immutability_and_supersedes_dag": [],
        "firewall_4_anti_false_rejection_scope": [],
        "firewall_5_oos_isolation_and_compiled_tamper_guard": [],
    }

    cases, failures, file_hashes, schema_errors = load_all_cards(resolved_root)
    for err in schema_errors:
        # Route schema errors to appropriate firewall bucket (or #3/#4)
        if "applicability_scope" in err or "reopen_conditions" in err or "linked_case_ids" in err:
            firewall_errors["firewall_4_anti_false_rejection_scope"].append(f"[FIREWALL_4] {err}")
        else:
            firewall_errors["firewall_3_append_only_immutability_and_supersedes_dag"].append(
                f"[FIREWALL_3] {err}"
            )

    # Firewall #3: Supersedes DAG check (strict acyclic, no dangling refs)
    _, _, case_dag_errs = compute_supersedes_dag(cases, "case")
    _, _, fail_dag_errs = compute_supersedes_dag(failures, "failure")
    for err in case_dag_errs + fail_dag_errs:
        firewall_errors["firewall_3_append_only_immutability_and_supersedes_dag"].append(
            f"[FIREWALL_3] {err}"
        )

    # Firewall #2: Authoritative evidence_type + original source SHA-256 provenance
    for cid in sorted(cases.keys()):
        firewall_errors["firewall_2_evidence_type_and_sha256_provenance"].extend(
            _check_evidence_provenance(
                resolved_root, cid, cases[cid]["evidence_refs"], is_failure_card=False
            )
        )
    for fid in sorted(failures.keys()):
        firewall_errors["firewall_2_evidence_type_and_sha256_provenance"].extend(
            _check_evidence_provenance(
                resolved_root, fid, failures[fid]["evidence_refs"], is_failure_card=True
            )
        )

    # Firewall #4: Cross-link integrity (failure->case and case->failure) + scope/reopen completeness
    for fid in sorted(failures.keys()):
        f = failures[fid]
        for linked_cid in f["linked_case_ids"]:
            if linked_cid not in cases:
                firewall_errors["firewall_4_anti_false_rejection_scope"].append(
                    f"[FIREWALL_4] {fid}: linked_case_id {linked_cid!r} does not exist in cards/cases/"
                )
    for cid in sorted(cases.keys()):
        for linked_fid in cases[cid]["label_free_space"]["linked_failure_ids"]:
            if linked_fid not in failures:
                firewall_errors["firewall_4_anti_false_rejection_scope"].append(
                    f"[FIREWALL_4] {cid}: linked_failure_id {linked_fid!r} does not exist in cards/failures/"
                )

    # Firewall #1 (source label-free fields) & Firewall #5 (raw card text OOS/external path scan)
    for rel, (item_id, _) in sorted(file_hashes.items()):
        raw_text = (resolved_root / rel).read_text(encoding="utf-8")
        firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].extend(
            _scan_text_patterns(raw_text, OOS_AND_EXTERNAL_FORBIDDEN_PATTERNS, rel, "FIREWALL_5")
        )
        if item_id in cases:
            lfs = cases[item_id]["label_free_space"]
            lfs_chunks = [
                lfs["mechanism_summary_label_free"],
                *lfs["prohibited_rescues"],
            ]
            for chunk in lfs_chunks:
                firewall_errors["firewall_1_stage1_label_free_purity"].extend(
                    _scan_text_patterns(
                        chunk, LABEL_FREE_FORBIDDEN_PATTERNS, f"{rel}:label_free_space", "FIREWALL_1"
                    )
                )
        elif item_id in failures:
            f = failures[item_id]
            f_chunks = [
                f["title"],
                f["physical_mechanism_label_free"],
                *f["reopen_conditions"],
            ]
            for chunk in f_chunks:
                firewall_errors["firewall_1_stage1_label_free_purity"].extend(
                    _scan_text_patterns(
                        chunk, LABEL_FREE_FORBIDDEN_PATTERNS, f"{rel}:failure_label_free", "FIREWALL_1"
                    )
                )

    # Firewall #1 (Stage 1 Brief exit lint) & Firewall #5 (Compiled view tamper & OOS isolation guard)
    expected_compiled_md = [
        "knowledge/compiled/stage1_label_free_brief.md",
        "knowledge/compiled/director_full_audit_brief.md",
        "knowledge/compiled/explored_space_matrix.md",
        "knowledge/compiled/failure_dictionary.md",
    ]
    expected_all_compiled = expected_compiled_md + [
        "knowledge/compiled/knowledge_compile_manifest.json"
    ]

    # Check Stage 1 brief on disk directly even if schema/DAG had issues
    s1_path = resolved_root / "knowledge" / "compiled" / "stage1_label_free_brief.md"
    if s1_path.is_file():
        s1_text = s1_path.read_text(encoding="utf-8")
        firewall_errors["firewall_1_stage1_label_free_purity"].extend(
            _scan_text_patterns(
                s1_text,
                LABEL_FREE_FORBIDDEN_PATTERNS,
                "knowledge/compiled/stage1_label_free_brief.md",
                "FIREWALL_1",
            )
        )
    else:
        firewall_errors["firewall_1_stage1_label_free_purity"].append(
            "[FIREWALL_1] knowledge/compiled/stage1_label_free_brief.md does not exist"
        )

    # Check header, LF/BOM, OOS tokens, and byte-identical deterministic re-compile on all compiled files
    source_cards_sha256 = compute_source_cards_sha256(file_hashes)
    for rel in expected_all_compiled:
        p = resolved_root / rel
        if not p.is_file():
            firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                f"[FIREWALL_5] missing compiled file: {rel}"
            )
            continue
        raw = p.read_bytes()
        if raw.startswith(b"\xef\xbb\xbf"):
            firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                f"[FIREWALL_5] UTF-8 BOM found in compiled file: {rel}"
            )
        if b"\r" in raw:
            firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                f"[FIREWALL_5] CR byte found in compiled file: {rel}"
            )
        text = raw.decode("utf-8")
        firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].extend(
            _scan_text_patterns(text, OOS_AND_EXTERNAL_FORBIDDEN_PATTERNS, rel, "FIREWALL_5")
        )
        if rel.endswith(".md"):
            if "GENERATED_DO_NOT_EDIT" not in text:
                firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                    f"[FIREWALL_5] {rel}: missing GENERATED_DO_NOT_EDIT header"
                )
            if f"source_cards_sha256={source_cards_sha256}" not in text:
                firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                    f"[FIREWALL_5] {rel}: missing or stale source_cards_sha256 header"
                )

    # Fresh in-memory deterministic recompilation byte-for-byte comparison (Tamper / Split-Brain Guard)
    if not schema_errors and not case_dag_errs and not fail_dag_errs:
        fresh_artifacts, _ = build_compiled_artifacts(resolved_root)
        for rel, fresh_bytes in sorted(fresh_artifacts.items()):
            disk_path = resolved_root / rel
            if not disk_path.is_file():
                continue
            disk_bytes = disk_path.read_bytes()
            if disk_bytes != fresh_bytes:
                firewall_errors["firewall_5_oos_isolation_and_compiled_tamper_guard"].append(
                    f"[FIREWALL_5] TAMPER_OR_STALE_DETECTED: {rel} on disk differs from deterministic recompilation"
                )

    total_errors = sum(len(v) for v in firewall_errors.values())
    return {
        "passed": total_errors == 0,
        "total_errors": total_errors,
        "counts": {
            "case_cards": len(cases),
            "failure_cards": len(failures),
        },
        "firewalls": {
            name: {"passed": len(errs) == 0, "error_count": len(errs), "errors": errs}
            for name, errs in firewall_errors.items()
        },
    }


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="5-Blindspot Firewall Lint for GSR Knowledge Compiler"
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_ROOT_DEFAULT,
        help="Path to BO-EA-Edge-Discovery repository root",
    )
    args = parser.parse_args(argv)
    report = run_all_firewalls(args.repo_root.resolve())
    for fw_name, fw_res in report["firewalls"].items():
        status = "PASS" if fw_res["passed"] else f"FAIL ({fw_res['error_count']})"
        print(f"[{status}] {fw_name}")
        for err in fw_res["errors"]:
            print(f"  - {err}")
    if report["passed"]:
        print(
            f"[LINT ALL PASS] 5/5 firewalls passed | cases={report['counts']['case_cards']} | failures={report['counts']['failure_cards']} | total_errors=0"
        )
        return 0
    print(f"[LINT FAILED] total_errors={report['total_errors']}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
