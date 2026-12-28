"""
schema_validator.py — Strict stdlib-only validator for GSR Knowledge Compiler JSON cards.

Enforces exact field sets, strict booleans (no int-as-bool), regex IDs, enums,
SHA-256 hex format, and pure UTF-8 LF without BOM or NaN/Inf.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Tuple

CASE_ID_RE = re.compile(r"^(GSR|BO)-[A-Z0-9-]+(_V[0-9]+)?$")
FAILURE_ID_RE = re.compile(r"^FAIL-[A-Z0-9-]+$")
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

ALLOWED_DOMAINS = frozenset({"BO_STANDARD", "FX_EXPANSION", "INFRA"})
ALLOWED_STATUSES = frozenset(
    {
        "REJECTED_PERMANENT_FREEZE",
        "CONDITIONAL_PASS_CANDIDATE",
        "OOS_FAIL_PERMANENT_FREEZE",
        "ADOPTED_GO_READY",
        "SUPERSEDED",
    }
)
ALLOWED_OOS_STATUSES = frozenset(
    {
        "UNTOUCHED_100PCT_LOCKED",
        "PARTIAL_VIEWED_LOCKED",
        "CONSUMED_VIEWED_EVAL_LOCKED",
    }
)
ALLOWED_EVIDENCE_TYPES = frozenset(
    {
        "DIRECTOR_RULING",
        "IS_MEASURED_JSON",
        "SPARK_AUDIT",
        "FROZEN_SPEC",
        "HANDOVER_CONTRACT",
        "SCOUT_HYPOTHESIS",
    }
)
AUTHORITATIVE_EVIDENCE_TYPES = frozenset(
    {
        "DIRECTOR_RULING",
        "IS_MEASURED_JSON",
        "SPARK_AUDIT",
        "HANDOVER_CONTRACT",
    }
)

CASE_REQUIRED_KEYS = frozenset(
    {
        "schema_version",
        "card_id",
        "immutable",
        "supersedes",
        "week_id",
        "domain",
        "status",
        "oos_status",
        "label_free_space",
        "director_audit_outcomes",
        "evidence_refs",
    }
)
LABEL_FREE_REQUIRED_KEYS = frozenset(
    {
        "symbols",
        "timeframe",
        "direction_mode",
        "mechanism_family",
        "mechanism_summary_label_free",
        "prohibited_rescues",
        "linked_failure_ids",
        "structural_coords",
    }
)
STRUCTURAL_COORDS_REQUIRED_KEYS = frozenset(
    {
        "payoff_type",
        "holding_horizon_min",
        "session_anchor",
        "signal_family",
        "regime_gates_count",
    }
)
DIRECTOR_OUTCOMES_REQUIRED_KEYS = frozenset(
    {
        "evaluated_scope",
        "verdict_summary",
        "key_metrics_note",
        "spark_audit_id",
        "spark_audit_verdict",
    }
)
FAILURE_REQUIRED_KEYS = frozenset(
    {
        "schema_version",
        "failure_id",
        "immutable",
        "supersedes",
        "title",
        "physical_mechanism_label_free",
        "applicability_scope",
        "reopen_conditions",
        "linked_case_ids",
        "evidence_refs",
    }
)
APPLICABILITY_SCOPE_REQUIRED_KEYS = frozenset(
    {
        "payoff_structure",
        "timeframe",
        "execution_contract",
        "market_scope",
    }
)
EVIDENCE_REF_REQUIRED_KEYS = frozenset(
    {
        "evidence_type",
        "repo_rel_path",
        "sha256",
        "note",
    }
)


def _is_nonempty_str(val: Any) -> bool:
    return isinstance(val, str) and len(val.strip()) > 0


def _is_strict_int(val: Any) -> bool:
    return type(val) is int


def _is_strict_bool(val: Any) -> bool:
    return type(val) is bool


def _reject_nonfinite_constant(token: str) -> Any:
    raise ValueError(f"Non-standard JSON constant rejected: {token}")


def load_strict_json_file(path: Path) -> Tuple[Any, List[str]]:
    """Load JSON strictly (rejecting CR, UTF-8 BOM, and NaN/Infinity constants)."""
    errors: List[str] = []
    if not path.is_file():
        return None, [f"{path}: file does not exist"]
    raw = path.read_bytes()
    if raw.startswith(b"\xef\xbb\xbf"):
        errors.append(f"{path}: UTF-8 BOM is prohibited")
    if b"\r" in raw:
        errors.append(f"{path}: CRLF/CR line endings prohibited (pure LF required)")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, errors + [f"{path}: invalid UTF-8 ({exc})"]
    try:
        data = json.loads(text, parse_constant=_reject_nonfinite_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        return None, errors + [f"{path}: strict JSON parse failed ({exc})"]
    return data, errors


def _check_exact_keys(
    obj: Any, required: frozenset[str], ctx: str, errors: List[str]
) -> bool:
    if not isinstance(obj, dict):
        errors.append(f"{ctx}: expected JSON object, got {type(obj).__name__}")
        return False
    actual = set(obj.keys())
    missing = sorted(required - actual)
    extra = sorted(actual - required)
    if missing:
        errors.append(f"{ctx}: missing required keys {missing}")
    if extra:
        errors.append(f"{ctx}: unexpected extra keys {extra}")
    return not missing and not extra


def _validate_evidence_refs(refs: Any, ctx: str, errors: List[str]) -> None:
    if not isinstance(refs, list) or len(refs) == 0:
        errors.append(f"{ctx}.evidence_refs: must be a non-empty list")
        return
    for idx, ref in enumerate(refs):
        rctx = f"{ctx}.evidence_refs[{idx}]"
        if not _check_exact_keys(ref, EVIDENCE_REF_REQUIRED_KEYS, rctx, errors):
            continue
        if ref["evidence_type"] not in ALLOWED_EVIDENCE_TYPES:
            errors.append(
                f"{rctx}.evidence_type: invalid value {ref['evidence_type']!r}"
            )
        if not _is_nonempty_str(ref["repo_rel_path"]):
            errors.append(f"{rctx}.repo_rel_path: must be a non-empty string")
        if not isinstance(ref["sha256"], str) or not SHA256_HEX_RE.match(ref["sha256"]):
            errors.append(f"{rctx}.sha256: must be 64 lowercase hex characters")
        if not _is_nonempty_str(ref["note"]):
            errors.append(f"{rctx}.note: must be a non-empty string")


def validate_case_card(data: Any, *, filename_stem: str | None = None) -> List[str]:
    """Validate a single case fact card dict against case_card.schema.json contract."""
    errors: List[str] = []
    ctx = filename_stem or "<case_card>"
    if not _check_exact_keys(data, CASE_REQUIRED_KEYS, ctx, errors):
        if not isinstance(data, dict):
            return errors

    if data.get("schema_version") != "1.0":
        errors.append(f"{ctx}.schema_version: must be '1.0'")

    card_id = data.get("card_id")
    if not isinstance(card_id, str) or not CASE_ID_RE.match(card_id):
        errors.append(f"{ctx}.card_id: invalid format {card_id!r}")
    elif filename_stem is not None and card_id != filename_stem:
        errors.append(
            f"{ctx}.card_id: {card_id!r} must match filename stem {filename_stem!r}"
        )

    immutable = data.get("immutable")
    if not (_is_strict_bool(immutable) and immutable is True):
        errors.append(f"{ctx}.immutable: must be strict boolean true")

    supersedes = data.get("supersedes")
    if supersedes is not None:
        if not isinstance(supersedes, str) or not CASE_ID_RE.match(supersedes):
            errors.append(f"{ctx}.supersedes: must be null or valid case card_id")

    if not _is_nonempty_str(data.get("week_id")):
        errors.append(f"{ctx}.week_id: must be a non-empty string")
    if data.get("domain") not in ALLOWED_DOMAINS:
        errors.append(f"{ctx}.domain: invalid value {data.get('domain')!r}")
    if data.get("status") not in ALLOWED_STATUSES:
        errors.append(f"{ctx}.status: invalid value {data.get('status')!r}")
    if data.get("oos_status") not in ALLOWED_OOS_STATUSES:
        errors.append(f"{ctx}.oos_status: invalid value {data.get('oos_status')!r}")

    lfs = data.get("label_free_space")
    if _check_exact_keys(lfs, LABEL_FREE_REQUIRED_KEYS, f"{ctx}.label_free_space", errors):
        symbols = lfs["symbols"]
        if not isinstance(symbols, list) or len(symbols) == 0 or not all(_is_nonempty_str(s) for s in symbols):
            errors.append(f"{ctx}.label_free_space.symbols: must be non-empty list of strings")
        for key in ("timeframe", "direction_mode", "mechanism_family", "mechanism_summary_label_free"):
            if not _is_nonempty_str(lfs[key]):
                errors.append(f"{ctx}.label_free_space.{key}: must be non-empty string")
        rescues = lfs["prohibited_rescues"]
        if not isinstance(rescues, list) or len(rescues) == 0 or not all(_is_nonempty_str(r) for r in rescues):
            errors.append(f"{ctx}.label_free_space.prohibited_rescues: must be non-empty list of strings")
        fids = lfs["linked_failure_ids"]
        if not isinstance(fids, list) or not all(isinstance(f, str) and FAILURE_ID_RE.match(f) for f in fids):
            errors.append(f"{ctx}.label_free_space.linked_failure_ids: must be list of valid FAIL-* IDs")

        coords = lfs["structural_coords"]
        if _check_exact_keys(
            coords, STRUCTURAL_COORDS_REQUIRED_KEYS, f"{ctx}.label_free_space.structural_coords", errors
        ):
            for key in ("payoff_type", "session_anchor", "signal_family"):
                if not _is_nonempty_str(coords[key]):
                    errors.append(f"{ctx}.label_free_space.structural_coords.{key}: must be non-empty string")
            if not (_is_strict_int(coords["holding_horizon_min"]) and coords["holding_horizon_min"] >= 1):
                errors.append(f"{ctx}.label_free_space.structural_coords.holding_horizon_min: must be int >= 1")
            if not (_is_strict_int(coords["regime_gates_count"]) and coords["regime_gates_count"] >= 0):
                errors.append(f"{ctx}.label_free_space.structural_coords.regime_gates_count: must be int >= 0")

    dao = data.get("director_audit_outcomes")
    if _check_exact_keys(dao, DIRECTOR_OUTCOMES_REQUIRED_KEYS, f"{ctx}.director_audit_outcomes", errors):
        for key in DIRECTOR_OUTCOMES_REQUIRED_KEYS:
            if not _is_nonempty_str(dao[key]):
                errors.append(f"{ctx}.director_audit_outcomes.{key}: must be non-empty string")

    _validate_evidence_refs(data.get("evidence_refs"), ctx, errors)
    return errors


def validate_failure_card(data: Any, *, filename_stem: str | None = None) -> List[str]:
    """Validate a single failure card dict against failure_card.schema.json contract."""
    errors: List[str] = []
    ctx = filename_stem or "<failure_card>"
    if not _check_exact_keys(data, FAILURE_REQUIRED_KEYS, ctx, errors):
        if not isinstance(data, dict):
            return errors

    if data.get("schema_version") != "1.0":
        errors.append(f"{ctx}.schema_version: must be '1.0'")

    failure_id = data.get("failure_id")
    if not isinstance(failure_id, str) or not FAILURE_ID_RE.match(failure_id):
        errors.append(f"{ctx}.failure_id: invalid format {failure_id!r}")
    elif filename_stem is not None and failure_id != filename_stem:
        errors.append(
            f"{ctx}.failure_id: {failure_id!r} must match filename stem {filename_stem!r}"
        )

    immutable = data.get("immutable")
    if not (_is_strict_bool(immutable) and immutable is True):
        errors.append(f"{ctx}.immutable: must be strict boolean true")

    supersedes = data.get("supersedes")
    if supersedes is not None:
        if not isinstance(supersedes, str) or not FAILURE_ID_RE.match(supersedes):
            errors.append(f"{ctx}.supersedes: must be null or valid failure_id")

    for key in ("title", "physical_mechanism_label_free"):
        if not _is_nonempty_str(data.get(key)):
            errors.append(f"{ctx}.{key}: must be non-empty string")

    scope = data.get("applicability_scope")
    if _check_exact_keys(scope, APPLICABILITY_SCOPE_REQUIRED_KEYS, f"{ctx}.applicability_scope", errors):
        for key in APPLICABILITY_SCOPE_REQUIRED_KEYS:
            if not _is_nonempty_str(scope[key]):
                errors.append(f"{ctx}.applicability_scope.{key}: must be non-empty string")

    reopen = data.get("reopen_conditions")
    if not isinstance(reopen, list) or len(reopen) == 0 or not all(_is_nonempty_str(x) for x in reopen):
        errors.append(f"{ctx}.reopen_conditions: must be non-empty list of non-empty strings")

    linked_cases = data.get("linked_case_ids")
    if (
        not isinstance(linked_cases, list)
        or len(linked_cases) == 0
        or not all(isinstance(c, str) and CASE_ID_RE.match(c) for c in linked_cases)
    ):
        errors.append(f"{ctx}.linked_case_ids: must be non-empty list of valid case card_ids")

    _validate_evidence_refs(data.get("evidence_refs"), ctx, errors)
    return errors
