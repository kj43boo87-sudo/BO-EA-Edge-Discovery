"""
compile_knowledge.py — Deterministic Knowledge Compiler (Phase 1 MVP).

Pure function of knowledge/schema/*.json and knowledge/cards/{cases,failures}/*.json.
Produces 5 strictly deterministic, pure-LF compiled artifacts in knowledge/compiled/:
  1. stage1_label_free_brief.md       (STRICTLY quarantined from director_audit_outcomes)
  2. director_full_audit_brief.md     (full audit summary for Master Director / Spark)
  3. explored_space_matrix.md         (structural coordinate map of explored space)
  4. failure_dictionary.md            (structural failure catalog with scope & reopen conditions)
  5. knowledge_compile_manifest.json  (strict allow_nan=False SHA-256 & DAG manifest)

Zero external dependencies beyond Python 3.12 stdlib + frozen gsr_audit_core.integrity.
Zero network calls, zero LLM calls, zero OOS/raw/Parquet data access.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

REPO_ROOT_DEFAULT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT_DEFAULT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT_DEFAULT))

from gsr_audit_core.integrity import compute_sha256, dumps_strict_json  # noqa: E402
from tools.knowledge_compiler.schema_validator import (  # noqa: E402
    load_strict_json_file,
    validate_case_card,
    validate_failure_card,
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest().lower()


def load_all_cards(
    repo_root: Path,
) -> Tuple[
    Dict[str, Dict[str, Any]],
    Dict[str, Dict[str, Any]],
    Dict[str, Tuple[str, str]],
    List[str],
]:
    """
    Load and schema-validate all case & failure cards deterministically sorted by filename.
    Returns (cases_by_id, failures_by_id, card_file_hashes_rel_to_sha, errors).
    """
    cases_dir = repo_root / "knowledge" / "cards" / "cases"
    failures_dir = repo_root / "knowledge" / "cards" / "failures"
    errors: List[str] = []
    cases: Dict[str, Dict[str, Any]] = {}
    failures: Dict[str, Dict[str, Any]] = {}
    file_hashes: Dict[str, Tuple[str, str]] = {}

    if not cases_dir.is_dir():
        errors.append(f"Missing cases directory: {cases_dir}")
    else:
        for path in sorted(cases_dir.glob("*.json"), key=lambda p: p.name):
            data, load_errs = load_strict_json_file(path)
            errors.extend(load_errs)
            if data is None:
                continue
            val_errs = validate_case_card(data, filename_stem=path.stem)
            errors.extend(val_errs)
            if not val_errs:
                cid = data["card_id"]
                if cid in cases:
                    errors.append(f"Duplicate case card_id: {cid}")
                else:
                    cases[cid] = data
                    rel = path.relative_to(repo_root).as_posix()
                    file_hashes[rel] = (cid, compute_sha256(path))

    if not failures_dir.is_dir():
        errors.append(f"Missing failures directory: {failures_dir}")
    else:
        for path in sorted(failures_dir.glob("*.json"), key=lambda p: p.name):
            data, load_errs = load_strict_json_file(path)
            errors.extend(load_errs)
            if data is None:
                continue
            val_errs = validate_failure_card(data, filename_stem=path.stem)
            errors.extend(val_errs)
            if not val_errs:
                fid = data["failure_id"]
                if fid in failures:
                    errors.append(f"Duplicate failure_id: {fid}")
                else:
                    failures[fid] = data
                    rel = path.relative_to(repo_root).as_posix()
                    file_hashes[rel] = (fid, compute_sha256(path))

    return cases, failures, file_hashes, errors


def compute_supersedes_dag(
    cards_by_id: Dict[str, Dict[str, Any]],
    kind: str,
) -> Tuple[List[str], List[str], List[str]]:
    """
    Validate supersedes references as a strict acyclic DAG.
    Returns (active_head_ids_sorted, superseded_ids_sorted, errors).
    """
    errors: List[str] = []
    superseded_by: Dict[str, List[str]] = {}

    for cid in sorted(cards_by_id.keys()):
        parent = cards_by_id[cid].get("supersedes")
        if parent is None:
            continue
        if parent == cid:
            errors.append(f"{kind} {cid}: self-supersedes cycle detected")
            continue
        if parent not in cards_by_id:
            errors.append(f"{kind} {cid}: dangling supersedes reference {parent!r}")
            continue
        superseded_by.setdefault(parent, []).append(cid)

    # Detect cycles via 3-color DFS on supersedes pointer
    WHITE, GRAY, BLACK = 0, 1, 2
    color: Dict[str, int] = {cid: WHITE for cid in cards_by_id}
    for start in sorted(cards_by_id.keys()):
        if color[start] != WHITE:
            continue
        curr: str | None = start
        trail: List[str] = []
        while curr is not None and curr in cards_by_id:
            if color[curr] == GRAY:
                cycle_idx = trail.index(curr)
                cycle_path = " -> ".join(trail[cycle_idx:] + [curr])
                errors.append(f"{kind}: supersedes cycle detected: {cycle_path}")
                break
            if color[curr] == BLACK:
                break
            color[curr] = GRAY
            trail.append(curr)
            curr = cards_by_id[curr].get("supersedes")
        for node in trail:
            color[node] = BLACK

    superseded_ids = sorted(superseded_by.keys())
    superseded_set = set(superseded_ids)
    active_ids = sorted([cid for cid in cards_by_id.keys() if cid not in superseded_set])
    return active_ids, superseded_ids, errors


def compute_source_cards_sha256(file_hashes: Dict[str, Tuple[str, str]]) -> str:
    """Compute a single deterministic aggregate SHA-256 over all sorted card relpaths & digests."""
    lines = [f"{rel}:{sha}" for rel, (_, sha) in sorted(file_hashes.items())]
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    return _sha256_bytes(payload)


def _generated_header(title: str, source_cards_sha256: str, view_name: str) -> List[str]:
    return [
        f"<!-- GENERATED_DO_NOT_EDIT | view={view_name} | source_cards_sha256={source_cards_sha256} -->",
        f"# {title}",
        "",
        "> **GENERATED_DO_NOT_EDIT**: This file is deterministically compiled by `tools/knowledge_compiler/compile_knowledge.py`.",
        f"> **source_cards_sha256**: `{source_cards_sha256}`",
        "> **Authority Hierarchy**: `PRIMARY_CANONICAL (00_Project_Control / research)` > `KNOWLEDGE_CARDS (knowledge/cards/*.json)` > `COMPILED_VIEWS (knowledge/compiled/*.md)`",
        "",
    ]


def _sort_case_ids(cases: Dict[str, Dict[str, Any]], ids: List[str]) -> List[str]:
    return sorted(ids, key=lambda cid: (cases[cid]["week_id"], cid))


def render_stage1_label_free_brief(
    cases: Dict[str, Dict[str, Any]],
    failures: Dict[str, Dict[str, Any]],
    active_case_ids: List[str],
    superseded_case_ids: List[str],
    active_failure_ids: List[str],
    source_cards_sha256: str,
) -> str:
    """
    Render Stage 1 Label-Free Brief.
    STRICT QUARANTINE: NEVER accesses director_audit_outcomes.
    """
    lines = _generated_header(
        "Stage 1 Label-Free Exploration Brief (Outcome-Quarantined View)",
        source_cards_sha256,
        "stage1_label_free_brief.md",
    )
    lines.append("## 0. Quarantine Contract")
    lines.append("")
    lines.append("- This view is compiled strictly from `label_free_space`, structural coordinates, governance status, OOS lock status, prohibited rescue boundaries, and label-free physical failure mechanisms.")
    lines.append("- Performance metrics and audit outcome blocks are physically excluded at compile time.")
    lines.append(f"- Active Head Case Cards: `{len(active_case_ids)}` (Superseded historical lineage nodes retained in manifest: `{len(superseded_case_ids)}`).")
    lines.append(f"- Active Structural Failure Cards: `{len(active_failure_ids)}`.")
    lines.append("")
    lines.append("## 1. Active Explored Mechanism Registry (Label-Free)")
    lines.append("")
    lines.append("| Case ID | Week | Domain | Status | OOS Lock | Symbols | TF | Direction | Mechanism Family | Linked Failures |")
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for cid in _sort_case_ids(cases, active_case_ids):
        c = cases[cid]
        lfs = c["label_free_space"]
        syms = ", ".join(lfs["symbols"])
        fids = ", ".join(lfs["linked_failure_ids"]) if lfs["linked_failure_ids"] else "NONE"
        lines.append(
            f"| `{cid}` | `{c['week_id']}` | `{c['domain']}` | `{c['status']}` | `{c['oos_status']}` | {syms} | `{lfs['timeframe']}` | `{lfs['direction_mode']}` | `{lfs['mechanism_family']}` | `{fids}` |"
        )
    lines.append("")
    lines.append("## 2. Prohibited Rescue & Structural Boundary Specifications")
    lines.append("")
    for cid in _sort_case_ids(cases, active_case_ids):
        c = cases[cid]
        lfs = c["label_free_space"]
        coords = lfs["structural_coords"]
        lines.append(f"### `{cid}` ({c['week_id']} / `{c['domain']}` / `{c['status']}`)")
        lines.append(f"- **OOS Lock**: `{c['oos_status']}`")
        lines.append(f"- **Mechanism (Label-Free)**: {lfs['mechanism_summary_label_free']}")
        lines.append(
            f"- **Structural Coords**: payoff=`{coords['payoff_type']}`, horizon=`{coords['holding_horizon_min']}m`, anchor=`{coords['session_anchor']}`, signal=`{coords['signal_family']}`, regime_gates=`{coords['regime_gates_count']}`"
        )
        lines.append("- **Prohibited Rescues**:")
        for rescue in lfs["prohibited_rescues"]:
            lines.append(f"  - {rescue}")
        lines.append("")
    lines.append("## 3. Structural Failure Mechanisms & Legitimate Reopen Conditions (Label-Free)")
    lines.append("")
    for fid in sorted(active_failure_ids):
        f = failures[fid]
        scope = f["applicability_scope"]
        lines.append(f"### `{fid}` — {f['title']}")
        lines.append(f"- **Physical Mechanism (Label-Free)**: {f['physical_mechanism_label_free']}")
        lines.append(
            f"- **Applicability Scope**: payoff=`{scope['payoff_structure']}` | timeframe=`{scope['timeframe']}` | execution=`{scope['execution_contract']}` | market=`{scope['market_scope']}`"
        )
        lines.append("- **Reopen Conditions (Required Premise Shifts)**:")
        for cond in f["reopen_conditions"]:
            lines.append(f"  - {cond}")
        lines.append("")
    if superseded_case_ids:
        lines.append("## 4. Superseded Case Lineage (Inactive Ancestors)")
        lines.append("")
        for cid in _sort_case_ids(cases, superseded_case_ids):
            c = cases[cid]
            lines.append(f"- `{cid}` (`{c['week_id']}` / `{c['status']}` — superseded by active head node)")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def render_director_full_audit_brief(
    cases: Dict[str, Dict[str, Any]],
    failures: Dict[str, Dict[str, Any]],
    active_case_ids: List[str],
    superseded_case_ids: List[str],
    active_failure_ids: List[str],
    source_cards_sha256: str,
) -> str:
    """Render full audit brief for Master Director / Aegis (Spark) with outcomes & provenance."""
    lines = _generated_header(
        "Master Director Full Audit Brief (Outcomes & Provenance)",
        source_cards_sha256,
        "director_full_audit_brief.md",
    )
    lines.append("## 0. Portfolio Governance Overview")
    lines.append("")
    lines.append(f"- **Active Head Cases**: `{len(active_case_ids)}` | **Superseded Ancestors**: `{len(superseded_case_ids)}` | **Active Failure Cards**: `{len(active_failure_ids)}`")
    lines.append("")
    lines.append("## 1. Active Case Audit Ledger")
    lines.append("")
    lines.append("| Case ID | Week | Domain | Status | OOS Status | Spark Audit | Verdict Summary |")
    lines.append("|---|---|---|---|---|---|---|")
    for cid in _sort_case_ids(cases, active_case_ids):
        c = cases[cid]
        dao = c["director_audit_outcomes"]
        lines.append(
            f"| `{cid}` | `{c['week_id']}` | `{c['domain']}` | `{c['status']}` | `{c['oos_status']}` | `{dao['spark_audit_id']}` (`{dao['spark_audit_verdict']}`) | {dao['verdict_summary']} |"
        )
    lines.append("")
    lines.append("## 2. Detailed Audit Outcomes & Primary SHA-256 Evidence")
    lines.append("")
    for cid in _sort_case_ids(cases, active_case_ids):
        c = cases[cid]
        dao = c["director_audit_outcomes"]
        lfs = c["label_free_space"]
        lines.append(f"### `{cid}` ({c['week_id']} / `{c['status']}`)")
        if c["supersedes"] is not None:
            lines.append(f"- **Supersedes**: `{c['supersedes']}`")
        lines.append(f"- **Evaluated Scope**: {dao['evaluated_scope']}")
        lines.append(f"- **Verdict Summary**: {dao['verdict_summary']}")
        lines.append(f"- **Key Metrics Note**: {dao['key_metrics_note']}")
        lines.append(f"- **Spark Independent Audit**: `{dao['spark_audit_id']}` -> `{dao['spark_audit_verdict']}`")
        lines.append(f"- **Linked Failure IDs**: `{', '.join(lfs['linked_failure_ids']) if lfs['linked_failure_ids'] else 'NONE'}`")
        lines.append("- **Verified Primary Evidence Refs**:")
        for ref in c["evidence_refs"]:
            lines.append(
                f"  - `[{ref['evidence_type']}]` `{ref['repo_rel_path']}` (SHA-256: `{ref['sha256']}`) — {ref['note']}"
            )
        lines.append("")
    if superseded_case_ids:
        lines.append("## 3. Superseded Historical Case Cards (Append-Only Lineage)")
        lines.append("")
        for cid in _sort_case_ids(cases, superseded_case_ids):
            c = cases[cid]
            dao = c["director_audit_outcomes"]
            lines.append(f"- `{cid}` (`{c['week_id']}` / `{c['status']}`): {dao['verdict_summary']}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def render_explored_space_matrix(
    cases: Dict[str, Dict[str, Any]],
    active_case_ids: List[str],
    source_cards_sha256: str,
) -> str:
    """Render deterministic structural coordinate matrix of active explored space."""
    lines = _generated_header(
        "Explored Research Space Matrix (Structural Coordinates)",
        source_cards_sha256,
        "explored_space_matrix.md",
    )
    lines.append("| Case ID | Week | Domain | Status | Payoff | Horizon (min) | Session Anchor | Signal Family | Regime Gates | Symbols | OOS Lock |")
    lines.append("|---|---|---|---|---|---:|---|---|---:|---|---|")
    for cid in _sort_case_ids(cases, active_case_ids):
        c = cases[cid]
        lfs = c["label_free_space"]
        sc = lfs["structural_coords"]
        syms = ", ".join(lfs["symbols"])
        lines.append(
            f"| `{cid}` | `{c['week_id']}` | `{c['domain']}` | `{c['status']}` | `{sc['payoff_type']}` | {sc['holding_horizon_min']} | `{sc['session_anchor']}` | `{sc['signal_family']}` | {sc['regime_gates_count']} | {syms} | `{c['oos_status']}` |"
        )
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def render_failure_dictionary(
    failures: Dict[str, Dict[str, Any]],
    active_failure_ids: List[str],
    superseded_failure_ids: List[str],
    source_cards_sha256: str,
) -> str:
    """Render deterministic structural failure dictionary with scope & reopen conditions."""
    lines = _generated_header(
        "Structural Failure Dictionary (Anti-False-Rejection Scoped Catalog)",
        source_cards_sha256,
        "failure_dictionary.md",
    )
    lines.append(f"- **Active Structural Failure Cards**: `{len(active_failure_ids)}` | **Superseded**: `{len(superseded_failure_ids)}`")
    lines.append("")
    lines.append("| Failure ID | Title | Payoff Scope | Timeframe Scope | Linked Cases |")
    lines.append("|---|---|---|---|---|")
    for fid in sorted(active_failure_ids):
        f = failures[fid]
        sc = f["applicability_scope"]
        linked = ", ".join(f["linked_case_ids"])
        lines.append(
            f"| `{fid}` | {f['title']} | {sc['payoff_structure']} | {sc['timeframe']} | `{linked}` |"
        )
    lines.append("")
    for fid in sorted(active_failure_ids):
        f = failures[fid]
        sc = f["applicability_scope"]
        lines.append(f"## `{fid}` — {f['title']}")
        lines.append("")
        lines.append(f"- **Physical Mechanism (Label-Free)**: {f['physical_mechanism_label_free']}")
        lines.append("- **Applicability Scope**:")
        lines.append(f"  - `payoff_structure`: {sc['payoff_structure']}")
        lines.append(f"  - `timeframe`: {sc['timeframe']}")
        lines.append(f"  - `execution_contract`: {sc['execution_contract']}")
        lines.append(f"  - `market_scope`: {sc['market_scope']}")
        lines.append("- **Reopen Conditions (Legitimate Premise Changes)**:")
        for cond in f["reopen_conditions"]:
            lines.append(f"  - {cond}")
        lines.append(f"- **Linked Case IDs**: `{', '.join(f['linked_case_ids'])}`")
        lines.append("- **Primary Evidence Refs**:")
        for ref in f["evidence_refs"]:
            lines.append(
                f"  - `[{ref['evidence_type']}]` `{ref['repo_rel_path']}` (SHA-256: `{ref['sha256']}`) — {ref['note']}"
            )
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def build_compiled_artifacts(repo_root: Path) -> Tuple[Dict[str, bytes], Dict[str, Any]]:
    """
    Compile all knowledge cards into an in-memory map of {rel_posix_path: utf8_lf_bytes}
    and the manifest dict. Fails closed on any schema or DAG error.
    """
    cases, failures, file_hashes, errors = load_all_cards(repo_root)
    if errors:
        raise ValueError("Schema validation failed:\n" + "\n".join(errors))

    active_cases, superseded_cases, case_dag_errs = compute_supersedes_dag(cases, "case")
    active_failures, superseded_failures, fail_dag_errs = compute_supersedes_dag(failures, "failure")
    dag_errors = case_dag_errs + fail_dag_errs
    if dag_errors:
        raise ValueError("Supersedes DAG validation failed:\n" + "\n".join(dag_errors))

    source_cards_sha256 = compute_source_cards_sha256(file_hashes)

    schema_paths = [
        repo_root / "knowledge" / "schema" / "case_card.schema.json",
        repo_root / "knowledge" / "schema" / "failure_card.schema.json",
    ]
    schema_hashes: Dict[str, str] = {}
    for sp in schema_paths:
        if not sp.is_file():
            raise FileNotFoundError(f"Missing required schema file: {sp}")
        schema_hashes[sp.relative_to(repo_root).as_posix()] = compute_sha256(sp)

    views_text: Dict[str, str] = {
        "knowledge/compiled/stage1_label_free_brief.md": render_stage1_label_free_brief(
            cases,
            failures,
            active_cases,
            superseded_cases,
            active_failures,
            source_cards_sha256,
        ),
        "knowledge/compiled/director_full_audit_brief.md": render_director_full_audit_brief(
            cases,
            failures,
            active_cases,
            superseded_cases,
            active_failures,
            source_cards_sha256,
        ),
        "knowledge/compiled/explored_space_matrix.md": render_explored_space_matrix(
            cases,
            active_cases,
            source_cards_sha256,
        ),
        "knowledge/compiled/failure_dictionary.md": render_failure_dictionary(
            failures,
            active_failures,
            superseded_failures,
            source_cards_sha256,
        ),
    }

    artifacts: Dict[str, bytes] = {}
    compiled_views_meta: List[Dict[str, Any]] = []
    for rel_path in sorted(views_text.keys()):
        raw = views_text[rel_path].encode("utf-8")
        if b"\r" in raw:
            raise RuntimeError(f"CR byte detected in rendered artifact {rel_path}")
        artifacts[rel_path] = raw
        compiled_views_meta.append(
            {
                "repo_rel_path": rel_path,
                "size_bytes": len(raw),
                "sha256": _sha256_bytes(raw),
            }
        )

    manifest: Dict[str, Any] = {
        "schema_version": "1.0",
        "compiler_version": "1.0.0",
        "deterministic_idempotent": True,
        "oos_locked": True,
        "oos_rows_inspected": 0,
        "hierarchy_contract": "PRIMARY_CANONICAL > KNOWLEDGE_CARDS > COMPILED_VIEWS",
        "source_cards_sha256": source_cards_sha256,
        "schema_hashes": schema_hashes,
        "counts": {
            "total_case_cards": len(cases),
            "active_case_cards": len(active_cases),
            "superseded_case_cards": len(superseded_cases),
            "total_failure_cards": len(failures),
            "active_failure_cards": len(active_failures),
            "superseded_failure_cards": len(superseded_failures),
            "compiled_markdown_views": len(compiled_views_meta),
        },
        "active_case_ids": _sort_case_ids(cases, active_cases),
        "superseded_case_ids": _sort_case_ids(cases, superseded_cases),
        "active_failure_ids": sorted(active_failures),
        "superseded_failure_ids": sorted(superseded_failures),
        "source_card_hashes": [
            {
                "repo_rel_path": rel,
                "id": card_id,
                "sha256": sha,
            }
            for rel, (card_id, sha) in sorted(file_hashes.items())
        ],
        "compiled_views": compiled_views_meta,
    }

    manifest_rel = "knowledge/compiled/knowledge_compile_manifest.json"
    manifest_bytes = (dumps_strict_json(manifest, indent=2) + "\n").encode("utf-8")
    if b"\r" in manifest_bytes:
        raise RuntimeError("CR byte detected in rendered manifest")
    artifacts[manifest_rel] = manifest_bytes
    return artifacts, manifest


def compile_to_disk(repo_root: Path) -> Dict[str, Any]:
    """Compile all cards deterministically and write 5 pure-LF files to knowledge/compiled/."""
    artifacts, manifest = build_compiled_artifacts(repo_root)
    compiled_dir = repo_root / "knowledge" / "compiled"
    compiled_dir.mkdir(parents=True, exist_ok=True)

    for rel_path, raw in sorted(artifacts.items()):
        out_path = repo_root / rel_path
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(raw)

    return manifest


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Deterministic Knowledge Compiler (Phase 1 MVP)"
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_ROOT_DEFAULT,
        help="Path to BO-EA-Edge-Discovery repository root",
    )
    args = parser.parse_args(argv)
    manifest = compile_to_disk(args.repo_root.resolve())
    print(
        f"[COMPILE OK] cases={manifest['counts']['total_case_cards']} "
        f"(active={manifest['counts']['active_case_cards']}, superseded={manifest['counts']['superseded_case_cards']}) | "
        f"failures={manifest['counts']['total_failure_cards']} | "
        f"source_cards_sha256={manifest['source_cards_sha256']}"
    )
    for view in manifest["compiled_views"]:
        print(
            f"  [VIEW] {view['repo_rel_path']} | {view['size_bytes']} B | {view['sha256']}"
        )
    m_path = args.repo_root.resolve() / "knowledge" / "compiled" / "knowledge_compile_manifest.json"
    print(f"  [MANIFEST] knowledge/compiled/knowledge_compile_manifest.json | {m_path.stat().st_size} B | {compute_sha256(m_path)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
