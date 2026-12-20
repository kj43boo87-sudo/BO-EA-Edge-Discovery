"""
gsr_audit_core.resource_guard — Runtime RAM fail-closed guard, thread caps, and telemetry.

Implements Champ Independent Audit controls:
- Internal BLAS/OpenMP/PyArrow thread count pinned to 1
- Real-time parent + recursive children RSS monitoring (limit: 24.0 GB)
- System available RAM monitoring (floor: 10.0 GB)
- Fail-Closed stop with strict evidence JSON output on breach
- Execution telemetry (duration, peak RSS, min available RAM, CPU temperature probe)
"""

from __future__ import annotations

import os
import platform
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import psutil

from gsr_audit_core.contracts import (
    FORCED_THREAD_ENV,
    MAX_PROCESS_TREE_RAM_GB,
    MIN_SYSTEM_AVAIL_RAM_GB,
)
from gsr_audit_core.integrity import write_strict_json

JST = timezone(timedelta(hours=9))
BYTES_PER_GB = float(1024 ** 3)


class ResourceLimitBreachError(RuntimeError):
    """Raised when process-tree RSS or system available RAM breaches hard coexistence limits."""

    def __init__(
        self,
        message: str,
        *,
        evidence: Optional[Dict[str, Any]] = None,
        evidence_path: Optional[Path] = None,
    ) -> None:
        super().__init__(message)
        self.evidence = evidence or {}
        self.evidence_path = evidence_path


def enforce_single_thread_env(override: bool = True) -> Dict[str, str]:
    """
    Pin OMP/OpenBLAS/MKL/NumExpr/PyArrow internal thread environment variables to '1'.
    Also configures pyarrow thread pools to 1 if pyarrow is importable.
    """
    applied: Dict[str, str] = {}
    for key, val in FORCED_THREAD_ENV.items():
        if override or key not in os.environ:
            os.environ[key] = val
        applied[key] = os.environ[key]

    try:
        import pyarrow as pa  # type: ignore

        pa.set_cpu_count(1)
        pa.set_io_thread_count(1)
    except Exception:
        pass

    return applied


def get_process_tree_rss_bytes(pid: Optional[int] = None) -> Tuple_RSS:
    """Return (total_rss_bytes, process_count, per_pid_breakdown) for pid and all descendants."""
    root_pid = os.getpid() if pid is None else int(pid)
    total_rss = 0
    procs: List[Dict[str, Any]] = []
    try:
        root = psutil.Process(root_pid)
        candidates = [root] + root.children(recursive=True)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0, 0, []

    for p in candidates:
        try:
            rss = int(p.memory_info().rss)
            total_rss += rss
            procs.append({"pid": int(p.pid), "name": p.name(), "rss_gb": round(rss / BYTES_PER_GB, 4)})
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    return total_rss, len(procs), procs


Tuple_RSS = tuple[int, int, List[Dict[str, Any]]]


def get_system_ram_snapshot() -> Dict[str, float]:
    """Return current system RAM metrics in GB."""
    vm = psutil.virtual_memory()
    return {
        "total_gb": round(vm.total / BYTES_PER_GB, 4),
        "available_gb": round(vm.available / BYTES_PER_GB, 4),
        "used_gb": round(vm.used / BYTES_PER_GB, 4),
        "percent": round(float(vm.percent), 2),
    }


def probe_cpu_temperature_c() -> Dict[str, Any]:
    """
    Best-effort non-blocking CPU temperature probe.
    On Linux/macOS uses psutil.sensors_temperatures if available.
    On non-admin Windows where thermal sensors are not exposed, returns available=False cleanly.
    """
    if hasattr(psutil, "sensors_temperatures"):
        try:
            temps = psutil.sensors_temperatures()  # type: ignore[attr-defined]
            if temps:
                readings: List[float] = []
                details: Dict[str, List[float]] = {}
                for sensor_name, entries in temps.items():
                    vals = [float(e.current) for e in entries if getattr(e, "current", None) is not None]
                    if vals:
                        details[sensor_name] = vals
                        readings.extend(vals)
                if readings:
                    return {
                        "available": True,
                        "max_temp_c": round(max(readings), 2),
                        "mean_temp_c": round(sum(readings) / len(readings), 2),
                        "sensors": details,
                        "source": "psutil.sensors_temperatures",
                    }
        except Exception as exc:
            return {
                "available": False,
                "max_temp_c": None,
                "mean_temp_c": None,
                "source": "psutil.sensors_temperatures_error",
                "note": str(exc),
            }

    return {
        "available": False,
        "max_temp_c": None,
        "mean_temp_c": None,
        "source": "unavailable_on_platform",
        "note": (
            f"CPU temperature sensors are not exposed via psutil or non-admin WMI on "
            f"{platform.system()} {platform.release()}."
        ),
    }


class ResourceGuard:
    """
    Real-time process-tree RSS & system available RAM guard with Fail-Closed evidence logging.

    Usage:
        with ResourceGuard(evidence_dir=..., label="parquet_build") as guard:
            guard.check("stage_1")
            ...
        telemetry = guard.telemetry()
    """

    def __init__(
        self,
        *,
        max_process_tree_ram_gb: float = MAX_PROCESS_TREE_RAM_GB,
        min_system_avail_ram_gb: float = MIN_SYSTEM_AVAIL_RAM_GB,
        evidence_dir: Optional[Union[str, Path]] = None,
        label: str = "gsr_run",
        poll_interval_sec: float = 0.5,
        enforce_threads: bool = True,
        root_pid: Optional[int] = None,
    ) -> None:
        self.max_process_tree_ram_gb = float(max_process_tree_ram_gb)
        self.min_system_avail_ram_gb = float(min_system_avail_ram_gb)
        self.evidence_dir = Path(evidence_dir) if evidence_dir is not None else Path.cwd()
        self.label = label
        self.poll_interval_sec = float(poll_interval_sec)
        self.root_pid = os.getpid() if root_pid is None else int(root_pid)

        self.forced_thread_env = enforce_single_thread_env(override=True) if enforce_threads else {}

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._monitor_thread: Optional[threading.Thread] = None

        self._start_perf = time.perf_counter()
        self._started_at_jst = datetime.now(JST).isoformat()
        self._ended_at_jst: Optional[str] = None
        self._elapsed_sec: Optional[float] = None

        self.sample_count: int = 0
        self.peak_process_tree_rss_gb: float = 0.0
        self.peak_process_count: int = 0
        self.min_system_avail_ram_gb_observed: float = float("inf")
        self.peak_cpu_percent: float = 0.0

        self.breached: bool = False
        self.breach_reason: Optional[str] = None
        self.breach_evidence: Optional[Dict[str, Any]] = None
        self.breach_evidence_path: Optional[Path] = None

        # Prime cpu_percent counter
        try:
            psutil.cpu_percent(interval=None)
        except Exception:
            pass

    def sample(self, stage: str = "") -> Dict[str, Any]:
        """Take a point-in-time RAM/CPU sample and update running peaks/minimums."""
        rss_bytes, proc_count, proc_list = get_process_tree_rss_bytes(self.root_pid)
        rss_gb = rss_bytes / BYTES_PER_GB
        sys_ram = get_system_ram_snapshot()
        avail_gb = sys_ram["available_gb"]
        try:
            cpu_pct = float(psutil.cpu_percent(interval=None))
        except Exception:
            cpu_pct = 0.0

        now_jst = datetime.now(JST).isoformat()
        snap = {
            "timestamp_jst": now_jst,
            "stage": stage,
            "process_tree_rss_gb": round(rss_gb, 4),
            "process_count": proc_count,
            "processes": proc_list,
            "system_ram": sys_ram,
            "cpu_percent": round(cpu_pct, 2),
        }

        with self._lock:
            self.sample_count += 1
            if rss_gb > self.peak_process_tree_rss_gb:
                self.peak_process_tree_rss_gb = rss_gb
            if proc_count > self.peak_process_count:
                self.peak_process_count = proc_count
            if avail_gb < self.min_system_avail_ram_gb_observed:
                self.min_system_avail_ram_gb_observed = avail_gb
            if cpu_pct > self.peak_cpu_percent:
                self.peak_cpu_percent = cpu_pct

        return snap

    def _record_breach_locked(self, reason: str, snap: Dict[str, Any]) -> Path:
        ts_slug = datetime.now(JST).strftime("%Y%m%d_%H%M%S_%f")
        ev_path = self.evidence_dir / f"fail_closed_ram_breach_{self.label}_{ts_slug}.json"
        evidence = {
            "event": "FAIL_CLOSED_RESOURCE_LIMIT_BREACH",
            "label": self.label,
            "reason": reason,
            "limits": {
                "max_process_tree_ram_gb": self.max_process_tree_ram_gb,
                "min_system_avail_ram_gb": self.min_system_avail_ram_gb,
            },
            "snapshot": snap,
            "observed_peaks": {
                "peak_process_tree_rss_gb": round(self.peak_process_tree_rss_gb, 4),
                "min_system_avail_ram_gb": round(self.min_system_avail_ram_gb_observed, 4),
                "sample_count": self.sample_count,
            },
            "cpu_temperature": probe_cpu_temperature_c(),
            "forced_thread_env": self.forced_thread_env,
        }
        sha = write_strict_json(ev_path, evidence)
        evidence["evidence_sha256"] = sha
        self.breached = True
        self.breach_reason = reason
        self.breach_evidence = evidence
        self.breach_evidence_path = ev_path
        return ev_path

    def check(self, stage: str = "") -> Dict[str, Any]:
        """
        Sample current resource usage and enforce Fail-Closed limits.
        Raises ResourceLimitBreachError (after writing evidence JSON) on breach.
        """
        self.raise_if_breached()
        snap = self.sample(stage=stage)
        rss_gb = snap["process_tree_rss_gb"]
        avail_gb = snap["system_ram"]["available_gb"]

        reasons: List[str] = []
        if rss_gb > self.max_process_tree_ram_gb:
            reasons.append(
                f"process_tree_rss_gb={rss_gb:.4f} > limit={self.max_process_tree_ram_gb:.4f}"
            )
        if avail_gb < self.min_system_avail_ram_gb:
            reasons.append(
                f"system_avail_ram_gb={avail_gb:.4f} < floor={self.min_system_avail_ram_gb:.4f}"
            )

        if reasons:
            reason_str = "; ".join(reasons)
            with self._lock:
                if not self.breached:
                    ev_path = self._record_breach_locked(reason_str, snap)
                else:
                    ev_path = self.breach_evidence_path  # type: ignore[assignment]
            raise ResourceLimitBreachError(
                f"[FAIL-CLOSED:{self.label}] Resource limit breached ({reason_str}). "
                f"Evidence saved to: {ev_path}",
                evidence=self.breach_evidence,
                evidence_path=ev_path,
            )

        return snap

    def raise_if_breached(self) -> None:
        """Raise ResourceLimitBreachError if background monitor already recorded a breach."""
        with self._lock:
            if self.breached:
                raise ResourceLimitBreachError(
                    f"[FAIL-CLOSED:{self.label}] Background monitor detected resource breach "
                    f"({self.breach_reason}). Evidence saved to: {self.breach_evidence_path}",
                    evidence=self.breach_evidence,
                    evidence_path=self.breach_evidence_path,
                )

    def _monitor_loop(self) -> None:
        while not self._stop_event.wait(self.poll_interval_sec):
            try:
                snap = self.sample(stage="background_monitor")
                rss_gb = snap["process_tree_rss_gb"]
                avail_gb = snap["system_ram"]["available_gb"]
                reasons: List[str] = []
                if rss_gb > self.max_process_tree_ram_gb:
                    reasons.append(
                        f"process_tree_rss_gb={rss_gb:.4f} > limit={self.max_process_tree_ram_gb:.4f}"
                    )
                if avail_gb < self.min_system_avail_ram_gb:
                    reasons.append(
                        f"system_avail_ram_gb={avail_gb:.4f} < floor={self.min_system_avail_ram_gb:.4f}"
                    )
                if reasons:
                    with self._lock:
                        if not self.breached:
                            self._record_breach_locked("; ".join(reasons), snap)
                    self._stop_event.set()
                    return
            except Exception:
                # Monitor thread must never crash silently without leaving state inspectable
                continue

    def start_monitor(self) -> "ResourceGuard":
        """Start background polling thread."""
        self.sample(stage="monitor_start")
        if self._monitor_thread is None or not self._monitor_thread.is_alive():
            self._stop_event.clear()
            self._monitor_thread = threading.Thread(
                target=self._monitor_loop,
                name=f"ResourceGuard-{self.label}",
                daemon=True,
            )
            self._monitor_thread.start()
        return self

    def stop_monitor(self) -> None:
        """Stop background polling thread and finalize elapsed timer."""
        self._stop_event.set()
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            self._monitor_thread.join(timeout=max(2.0, self.poll_interval_sec * 3.0))
        self.sample(stage="monitor_stop")
        with self._lock:
            self._ended_at_jst = datetime.now(JST).isoformat()
            self._elapsed_sec = time.perf_counter() - self._start_perf

    def __enter__(self) -> "ResourceGuard":
        self.start_monitor()
        self.check(stage="enter")
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.stop_monitor()

    def telemetry(self) -> Dict[str, Any]:
        """Return full serializable execution and hardware telemetry summary."""
        with self._lock:
            elapsed = (
                self._elapsed_sec
                if self._elapsed_sec is not None
                else (time.perf_counter() - self._start_perf)
            )
            min_avail = (
                None
                if self.min_system_avail_ram_gb_observed == float("inf")
                else round(self.min_system_avail_ram_gb_observed, 4)
            )
            return {
                "label": self.label,
                "started_at_jst": self._started_at_jst,
                "ended_at_jst": self._ended_at_jst or datetime.now(JST).isoformat(),
                "elapsed_sec": round(elapsed, 4),
                "sample_count": self.sample_count,
                "peak_process_tree_rss_gb": round(self.peak_process_tree_rss_gb, 4),
                "peak_process_count": self.peak_process_count,
                "min_system_avail_ram_gb": min_avail,
                "peak_cpu_percent": round(self.peak_cpu_percent, 2),
                "limits": {
                    "max_process_tree_ram_gb": self.max_process_tree_ram_gb,
                    "min_system_avail_ram_gb": self.min_system_avail_ram_gb,
                },
                "breached": self.breached,
                "breach_reason": self.breach_reason,
                "breach_evidence_path": str(self.breach_evidence_path)
                if self.breach_evidence_path is not None
                else None,
                "cpu_temperature": probe_cpu_temperature_c(),
                "forced_thread_env": self.forced_thread_env,
            }
