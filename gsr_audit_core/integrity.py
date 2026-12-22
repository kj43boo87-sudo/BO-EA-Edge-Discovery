"""
gsr_audit_core.integrity — SHA256 verification and strict allow_nan=False JSON utilities.
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any, Dict, Tuple, Union

import numpy as np


def compute_sha256(path: Union[str, Path], chunk_size: int = 8 * 1024 * 1024) -> str:
    """Compute lowercase hexadecimal SHA256 digest of a file."""
    p = Path(path)
    h = hashlib.sha256()
    with p.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest().lower()


def verify_sha256(
    path: Union[str, Path],
    expected_sha256: str,
    *,
    raise_on_mismatch: bool = True,
) -> Dict[str, Any]:
    """Verify file SHA256 against expected lowercase/uppercase hex digest."""
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError(f"File not found for SHA256 verification: {p}")
    actual = compute_sha256(p)
    expected = expected_sha256.strip().lower()
    matched = actual == expected
    result = {
        "path": str(p),
        "expected_sha256": expected,
        "actual_sha256": actual,
        "matched": matched,
    }
    if not matched and raise_on_mismatch:
        raise ValueError(
            f"SHA256 mismatch for {p}: expected={expected}, actual={actual}"
        )
    return result


def normalize_json_types(obj: Any, *, allow_nonfinite_as_null: bool = False) -> Any:
    """
    Convert numpy scalars, arrays, and Paths into native Python types for JSON.
    By default (allow_nonfinite_as_null=False), NaN/Inf values are preserved as
    Python floats so json.dumps(..., allow_nan=False) fails fast on accidental NaN/Inf.
    """
    if obj is None or isinstance(obj, (str, bool, int)):
        return obj
    if isinstance(obj, float):
        if allow_nonfinite_as_null and (math.isnan(obj) or math.isinf(obj)):
            return None
        return obj
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        val = float(obj)
        if allow_nonfinite_as_null and (math.isnan(val) or math.isinf(val)):
            return None
        return val
    if isinstance(obj, np.ndarray):
        return [
            normalize_json_types(x, allow_nonfinite_as_null=allow_nonfinite_as_null)
            for x in obj.tolist()
        ]
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, dict):
        return {
            str(k): normalize_json_types(v, allow_nonfinite_as_null=allow_nonfinite_as_null)
            for k, v in obj.items()
        }
    if isinstance(obj, (list, tuple)):
        return [
            normalize_json_types(v, allow_nonfinite_as_null=allow_nonfinite_as_null)
            for v in obj
        ]
    return obj


def dumps_strict_json(payload: Any, *, indent: int = 2) -> str:
    """Serialize payload to strict JSON with allow_nan=False."""
    normalized = normalize_json_types(payload, allow_nonfinite_as_null=False)
    return json.dumps(normalized, ensure_ascii=False, indent=indent, allow_nan=False)


def write_strict_json(path: Union[str, Path], payload: Any, *, indent: int = 2) -> str:
    """Write strict allow_nan=False UTF-8 (LF) JSON to path and return its SHA256."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    text = dumps_strict_json(payload, indent=indent) + "\n"
    with p.open("w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    return compute_sha256(p)


def read_json_with_sha256(path: Union[str, Path]) -> Tuple[Any, str]:
    """Read a JSON file and return (parsed_obj, sha256_hex)."""
    p = Path(path)
    sha = compute_sha256(p)
    data = json.loads(p.read_text(encoding="utf-8"))
    return data, sha
