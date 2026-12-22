"""
gsr_audit_core.resource_guard — Runtime RAM fail-closed guard, thread caps, and telemetry.

Implements Champ Independent Audit controls & CR-01 / CR-01B Remediation
(Orders GSR-INFRA-20261220-01R3 & GSR-INFRA-20261222-01R4):
- Internal BLAS/OpenMP/PyArrow thread count pinned to 1
- Real-time parent + recursive children RSS monitoring (warning: 22.0 GiB, hard limit: 24.0 GiB)
- System available RAM monitoring (floor: 10.0 GiB)
- Strict distinction between monitoring failure (AccessDenied / NoSuchProcess) and RSS == 0:
  * Parent process memory inspection failure -> immediate Fail-Closed exception + evidence JSON
  * Child process AccessDenied -> immediate Fail-Closed exception + evidence JSON (never silenced)
  * Background monitor thread exceptions -> never swallowed; recorded & re-raised on parent checkpoints
- Cross-process shared stop event (Windows spawn-safe multiprocessing.Manager().Event()):
  * Immediately signaled on warning threshold, hard limit breach, or monitoring failure so
    workers abort before starting/committing and no pending jobs are dispatched.
- All memory units strictly measured and reported in GiB (1024^3 bytes)
"""

from __future__ import annotations

import os
import platform
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

import psutil

from gsr_audit_core.contracts import (
    FORCED_THREAD_ENV,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    WARNING_PROCESS_TREE_RAM_GIB,
)
from gsr_audit_core.integrity import write_strict_json

JST = timezone(timedelta(hours=9))
BYTES_PER_GIB = float(1024 ** 3)


class ResourceLimitBreachError(RuntimeError):
    """Raised when process-tree RSS, warning threshold, system RAM, or monitoring fails closed."""

    def __init__(
        self,
        message: str,
        *,
        evidence: Optional[Dict[str, Any]] = None,
        evidence_path: Optional[Path] = None,
        breach_kind: str = "HARD_LIMIT_BREACH",
    ) -> None:
        super().__init__(message)
        self.evidence = evidence or {}
        self.evidence_path = evidence_path
        self.breach_kind = breach_kind


class ResourceMonitoringError(ResourceLimitBreachError):
    """Raised when psutil cannot inspect parent/child RSS (e.g., AccessDenied / NoSuchProcess)."""

    def __init__(
        self,
        message: str,
        *,
        evidence: Optional[Dict[str, Any]] = None,
        evidence_path: Optional[Path] = None,
    ) -> None:
        super().__init__(
            message,
            evidence=evidence,
            evidence_path=evidence_path,
            breach_kind="MONITORING_UNAVAILABLE",
        )


class ResourceWarningThresholdError(ResourceLimitBreachError):
    """Raised when process-tree RSS enters the pre-limit warning zone (>= warning_rss_gib)."""

    def __init__(
        self,
        message: str,
        *,
        evidence: Optional[Dict[str, Any]] = None,
        evidence_path: Optional[Path] = None,
    ) -> None:
        super().__init__(
            message,
            evidence=evidence,
            evidence_path=evidence_path,
            breach_kind="WARNING_THRESHOLD_HALT",
        )


class SharedStopRequestedError(ResourceLimitBreachError):
    """Raised inside a worker when the parent's cross-process shared stop event is signaled."""

    def __init__(self, message: str) -> None:
        super().__init__(message, breach_kind="SHARED_STOP_REQUESTED")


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


def get_process_tree_rss_bytes(
    pid: Optional[int] = None,
    *,
    strict_child_nosuchprocess: bool = False,
) -> Tuple[int, int, List[Dict[str, Any]]]:
    """
    Return (total_rss_bytes, process_count, per_pid_breakdown) for pid and all descendants.

    Fail-Closed Monitoring Rules (CR-01):
    - Parent process AccessDenied / NoSuchProcess / Error -> ALWAYS raises ResourceMonitoringError
      (NEVER returns 0).
    - Child process AccessDenied -> ALWAYS raises ResourceMonitoringError (NEVER silenced as 0).
    - Child process NoSuchProcess -> raises ResourceMonitoringError if strict_child_nosuchprocess=True
      or if the PID still appears to exist; otherwise records transient exit without pretending RSS=0.
    """
    root_pid = os.getpid() if pid is None else int(pid)
    try:
        root = psutil.Process(root_pid)
        root_rss = int(root.memory_info().rss)
        root_name = root.name()
        children = root.children(recursive=True)
    except (psutil.AccessDenied, psutil.NoSuchProcess, psutil.Error) as exc:
        raise ResourceMonitoringError(
            f"Parent process (pid={root_pid}) memory monitoring failed ({type(exc).__name__}: {exc}). "
            f"Refusing to treat unreadable RSS as 0."
        ) from exc

    total_rss = root_rss
    procs: List[Dict[str, Any]] = [
        {
            "pid": int(root.pid),
            "role": "parent",
            "name": root_name,
            "rss_gib": round(root_rss / BYTES_PER_GIB, 4),
        }
    ]

    for child in children:
        c_pid = int(child.pid)
        try:
            c_rss = int(child.memory_info().rss)
            c_name = child.name()
        except psutil.AccessDenied as exc:
            raise ResourceMonitoringError(
                f"Child process (pid={c_pid}) AccessDenied during RSS monitoring ({exc}). "
                f"Refusing to silence unreadable child RSS."
            ) from exc
        except psutil.NoSuchProcess as exc:
            if strict_child_nosuchprocess or psutil.pid_exists(c_pid):
                raise ResourceMonitoringError(
                    f"Child process (pid={c_pid}) NoSuchProcess anomaly during RSS monitoring ({exc})."
                ) from exc
            continue
        except psutil.Error as exc:
            raise ResourceMonitoringError(
                f"Child process (pid={c_pid}) psutil error during RSS monitoring ({type(exc).__name__}: {exc})."
            ) from exc

        total_rss += c_rss
        procs.append(
            {
                "pid": c_pid,
                "role": "child",
                "name": c_name,
                "rss_gib": round(c_rss / BYTES_PER_GIB, 4),
            }
        )

    return total_rss, len(procs), procs


def get_system_ram_snapshot() -> Dict[str, Any]:
    """Return current system RAM metrics strictly in GiB (1024^3 bytes)."""
    try:
        vm = psutil.virtual_memory()
    except Exception as exc:
        raise ResourceMonitoringError(
            f"System virtual_memory() inspection failed ({type(exc).__name__}: {exc})."
        ) from exc
    return {
        "unit": "GiB (1024^3 bytes)",
        "total_gib": round(vm.total / BYTES_PER_GIB, 4),
        "available_gib": round(vm.available / BYTES_PER_GIB, 4),
        "used_gib": round(vm.used / BYTES_PER_GIB, 4),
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
    Real-time process-tree RSS & system available RAM guard with Fail-Closed evidence logging
    and cross-process shared stop signaling (CR-01 / CR-01B).
    """

    def __init__(
        self,
        *,
        max_process_tree_ram_gib: Optional[float] = None,
        warning_rss_gib: Optional[float] = None,
        min_system_avail_ram_gib: Optional[float] = None,
        max_process_tree_ram_gb: Optional[float] = None,
        min_system_avail_ram_gb: Optional[float] = None,
        evidence_dir: Optional[Union[str, Path]] = None,
        label: str = "gsr_run",
        poll_interval_sec: float = 0.5,
        enforce_threads: bool = True,
        root_pid: Optional[int] = None,
        strict_child_nosuchprocess: bool = False,
        shared_stop_event: Optional[Any] = None,
        commit_stop_lock: Optional[Any] = None,
    ) -> None:
        hard_gib = (
            max_process_tree_ram_gib
            if max_process_tree_ram_gib is not None
            else (max_process_tree_ram_gb if max_process_tree_ram_gb is not None else MAX_PROCESS_TREE_RAM_GIB)
        )
        avail_gib = (
            min_system_avail_ram_gib
            if min_system_avail_ram_gib is not None
            else (min_system_avail_ram_gb if min_system_avail_ram_gb is not None else MIN_SYSTEM_AVAIL_RAM_GIB)
        )
        self.max_process_tree_ram_gib = float(hard_gib)
        self.min_system_avail_ram_gib = float(avail_gib)

        if warning_rss_gib is None:
            self.warning_rss_gib = (
                WARNING_PROCESS_TREE_RAM_GIB
                if self.max_process_tree_ram_gib >= WARNING_PROCESS_TREE_RAM_GIB
                else round(self.max_process_tree_ram_gib * 0.9, 6)
            )
        else:
            self.warning_rss_gib = float(warning_rss_gib)

        if self.warning_rss_gib <= 0.0 or self.max_process_tree_ram_gib <= 0.0:
            raise ValueError("RAM limits (warning_rss_gib and max_process_tree_ram_gib) must be positive.")
        if self.warning_rss_gib > self.max_process_tree_ram_gib:
            raise ValueError(
                f"warning_rss_gib ({self.warning_rss_gib}) cannot exceed "
                f"max_process_tree_ram_gib ({self.max_process_tree_ram_gib})."
            )

        self.evidence_dir = Path(evidence_dir) if evidence_dir is not None else Path.cwd()
        self.label = label
        self.poll_interval_sec = float(poll_interval_sec)
        self.root_pid = os.getpid() if root_pid is None else int(root_pid)
        if not isinstance(strict_child_nosuchprocess, bool):
            raise ValueError(
                f"strict_child_nosuchprocess must be strict bool, got {type(strict_child_nosuchprocess).__name__}."
            )
        if not isinstance(enforce_threads, bool):
            raise ValueError(
                f"enforce_threads must be strict bool, got {type(enforce_threads).__name__}."
            )
        self.strict_child_nosuchprocess = strict_child_nosuchprocess
        self.shared_stop_event = shared_stop_event
        self.commit_stop_lock = commit_stop_lock

        self.forced_thread_env = enforce_single_thread_env(override=True) if enforce_threads else {}

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._monitor_thread: Optional[threading.Thread] = None

        self._start_perf = time.perf_counter()
        self._started_at_jst = datetime.now(JST).isoformat()
        self._ended_at_jst: Optional[str] = None
        self._elapsed_sec: Optional[float] = None

        self.sample_count: int = 0
        self.peak_process_tree_rss_gib: float = 0.0
        self.peak_process_count: int = 0
        self.min_system_avail_ram_gib_observed: float = float("inf")
        self.peak_cpu_percent: float = 0.0

        self.warning_triggered: bool = False
        self.new_work_halted: bool = False
        self.breached: bool = False
        self.breach_kind: Optional[str] = None
        self.breach_reason: Optional[str] = None
        self.breach_evidence: Optional[Dict[str, Any]] = None
        self.breach_evidence_path: Optional[Path] = None
        self._monitor_exception: Optional[BaseException] = None

        try:
            psutil.cpu_percent(interval=None)
        except Exception:
            pass

    def signal_stop(self) -> None:
        """
        Broadcast stop signal across parent and all child worker processes.
        CR-01C: Acquires commit_stop_lock (when provided) around shared_stop_event.set()
        so STOP issuance and Worker atomic os.replace() commits are strictly serialized.
        """
        if self.shared_stop_event is None:
            return
        if self.commit_stop_lock is not None:
            with self.commit_stop_lock:
                try:
                    self.shared_stop_event.set()
                except Exception:
                    pass
        else:
            try:
                self.shared_stop_event.set()
            except Exception:
                pass

    def is_shared_stop_set(self) -> bool:
        """Check whether the cross-process shared stop event has been signaled."""
        if self.shared_stop_event is None:
            return False
        try:
            return bool(self.shared_stop_event.is_set())
        except Exception:
            return True  # Fail-closed if IPC event proxy breaks

    def can_accept_new_work(self) -> bool:
        """Return False if warning threshold, hard limit, monitoring failure, or shared stop occurred."""
        with self._lock:
            local_ok = not (self.breached or self.warning_triggered or self.new_work_halted)
        return local_ok and (not self.is_shared_stop_set())

    def _write_evidence_locked(
        self,
        *,
        event: str,
        breach_kind: str,
        reason: str,
        snap: Optional[Dict[str, Any]],
        error_detail: Optional[str] = None,
    ) -> Path:
        ts_slug = datetime.now(JST).strftime("%Y%m%d_%H%M%S_%f")
        ev_path = self.evidence_dir / f"fail_closed_ram_breach_{self.label}_{ts_slug}.json"
        min_avail = (
            None
            if self.min_system_avail_ram_gib_observed == float("inf")
            else round(self.min_system_avail_ram_gib_observed, 4)
        )
        evidence: Dict[str, Any] = {
            "event": event,
            "breach_kind": breach_kind,
            "memory_unit": "GiB (1024^3 bytes)",
            "label": self.label,
            "timestamp_jst": datetime.now(JST).isoformat(),
            "reason": reason,
            "error_detail": error_detail,
            "shared_stop_signaled": self.shared_stop_event is not None,
            "limits_gib": {
                "warning_rss_gib": self.warning_rss_gib,
                "max_process_tree_ram_gib": self.max_process_tree_ram_gib,
                "min_system_avail_ram_gib": self.min_system_avail_ram_gib,
            },
            "snapshot": snap,
            "observed_peaks_gib": {
                "peak_process_tree_rss_gib": round(self.peak_process_tree_rss_gib, 4),
                "min_system_avail_ram_gib": min_avail,
                "sample_count": self.sample_count,
            },
            "cpu_temperature": probe_cpu_temperature_c(),
            "forced_thread_env": self.forced_thread_env,
        }
        sha = write_strict_json(ev_path, evidence)
        evidence["evidence_sha256"] = sha
        self.breached = True
        self.new_work_halted = True
        self.breach_kind = breach_kind
        self.breach_reason = reason
        self.breach_evidence = evidence
        self.breach_evidence_path = ev_path
        self.signal_stop()
        return ev_path

    def sample(self, stage: str = "") -> Dict[str, Any]:
        """
        Take a point-in-time RAM/CPU sample in GiB and update running peaks/minimums.
        On monitoring failure (AccessDenied / NoSuchProcess), writes Fail-Closed evidence JSON,
        signals shared_stop_event, and raises ResourceMonitoringError (NEVER returns RSS=0).
        """
        try:
            rss_bytes, proc_count, proc_list = get_process_tree_rss_bytes(
                self.root_pid,
                strict_child_nosuchprocess=self.strict_child_nosuchprocess,
            )
            sys_ram = get_system_ram_snapshot()
        except ResourceMonitoringError as exc:
            reason = f"monitoring_unavailable_at_stage={stage}: {exc}"
            with self._lock:
                self._monitor_exception = exc
                if not self.breached:
                    ev_path = self._write_evidence_locked(
                        event="FAIL_CLOSED_MONITORING_FAILURE",
                        breach_kind="MONITORING_UNAVAILABLE",
                        reason=reason,
                        snap=None,
                        error_detail=f"{type(exc).__name__}: {exc}",
                    )
                else:
                    ev_path = self.breach_evidence_path  # type: ignore[assignment]
                    self.signal_stop()
            raise ResourceMonitoringError(
                f"[FAIL-CLOSED:{self.label}] {reason}. Evidence saved to: {ev_path}",
                evidence=self.breach_evidence,
                evidence_path=ev_path,
            ) from exc

        rss_gib = rss_bytes / BYTES_PER_GIB
        avail_gib = float(sys_ram["available_gib"])
        try:
            cpu_pct = float(psutil.cpu_percent(interval=None))
        except Exception:
            cpu_pct = 0.0

        now_jst = datetime.now(JST).isoformat()
        snap = {
            "timestamp_jst": now_jst,
            "stage": stage,
            "memory_unit": "GiB (1024^3 bytes)",
            "process_tree_rss_gib": round(rss_gib, 4),
            "process_count": proc_count,
            "processes": proc_list,
            "system_ram": sys_ram,
            "cpu_percent": round(cpu_pct, 2),
        }

        with self._lock:
            self.sample_count += 1
            if rss_gib > self.peak_process_tree_rss_gib:
                self.peak_process_tree_rss_gib = rss_gib
            if proc_count > self.peak_process_count:
                self.peak_process_count = proc_count
            if avail_gib < self.min_system_avail_ram_gib_observed:
                self.min_system_avail_ram_gib_observed = avail_gib
            if cpu_pct > self.peak_cpu_percent:
                self.peak_cpu_percent = cpu_pct

        return snap

    def _evaluate_snapshot(self, snap: Dict[str, Any], *, halt_on_warning: bool) -> None:
        rss_gib = float(snap["process_tree_rss_gib"])
        avail_gib = float(snap["system_ram"]["available_gib"])

        hard_reasons: List[str] = []
        if rss_gib > self.max_process_tree_ram_gib:
            hard_reasons.append(
                f"process_tree_rss_gib={rss_gib:.4f} > hard_limit={self.max_process_tree_ram_gib:.4f}"
            )
        if avail_gib < self.min_system_avail_ram_gib:
            hard_reasons.append(
                f"system_avail_ram_gib={avail_gib:.4f} < floor={self.min_system_avail_ram_gib:.4f}"
            )

        if hard_reasons:
            reason_str = "; ".join(hard_reasons)
            with self._lock:
                if not self.breached:
                    ev_path = self._write_evidence_locked(
                        event="FAIL_CLOSED_RESOURCE_LIMIT_BREACH",
                        breach_kind="HARD_LIMIT_BREACH",
                        reason=reason_str,
                        snap=snap,
                    )
                else:
                    ev_path = self.breach_evidence_path  # type: ignore[assignment]
                    self.signal_stop()
            raise ResourceLimitBreachError(
                f"[FAIL-CLOSED:{self.label}] Hard resource limit breached ({reason_str}). "
                f"Evidence saved to: {ev_path}",
                evidence=self.breach_evidence,
                evidence_path=ev_path,
                breach_kind="HARD_LIMIT_BREACH",
            )

        if rss_gib >= self.warning_rss_gib:
            warn_reason = (
                f"process_tree_rss_gib={rss_gib:.4f} >= warning_rss_gib={self.warning_rss_gib:.4f} "
                f"(hard_limit={self.max_process_tree_ram_gib:.4f}); halting new work proactively"
            )
            with self._lock:
                self.warning_triggered = True
                self.new_work_halted = True
                if not self.breached:
                    ev_path = self._write_evidence_locked(
                        event="FAIL_CLOSED_WARNING_THRESHOLD_REACHED",
                        breach_kind="WARNING_THRESHOLD_HALT",
                        reason=warn_reason,
                        snap=snap,
                    )
                else:
                    ev_path = self.breach_evidence_path  # type: ignore[assignment]
                    self.signal_stop()
            if halt_on_warning:
                raise ResourceWarningThresholdError(
                    f"[FAIL-CLOSED-WARNING:{self.label}] {warn_reason}. Evidence saved to: {ev_path}",
                    evidence=self.breach_evidence,
                    evidence_path=ev_path,
                )

    def check(self, stage: str = "", *, halt_on_warning: bool = True) -> Dict[str, Any]:
        """
        Check shared stop event, sample current resource usage in GiB, and enforce Fail-Closed limits.
        Re-raises any background monitor failure.
        """
        self.raise_if_breached()
        if self.is_shared_stop_set():
            raise SharedStopRequestedError(
                f"[FAIL-CLOSED:{self.label}] Shared stop event signaled before stage={stage}."
            )
        snap = self.sample(stage=stage)
        self._evaluate_snapshot(snap, halt_on_warning=halt_on_warning)
        return snap

    def check_can_submit(self, stage: str = "submit_new_work") -> Dict[str, Any]:
        """Explicit pre-submission gate: halts new worker/task dispatch on warning, breach, or stop."""
        return self.check(stage=stage, halt_on_warning=True)

    def raise_if_breached(self) -> None:
        """Re-raise any breach, warning halt, or background monitor exception on the parent thread."""
        with self._lock:
            if not self.breached:
                return
            kind = self.breach_kind or "HARD_LIMIT_BREACH"
            reason = self.breach_reason or "unknown"
            ev = self.breach_evidence
            ev_path = self.breach_evidence_path
            orig_exc = self._monitor_exception

        msg = (
            f"[FAIL-CLOSED:{self.label}] Background/previous check failed ({kind}: {reason}). "
            f"Evidence saved to: {ev_path}"
        )
        if kind == "MONITORING_UNAVAILABLE":
            raise ResourceMonitoringError(msg, evidence=ev, evidence_path=ev_path) from orig_exc
        if kind == "WARNING_THRESHOLD_HALT":
            raise ResourceWarningThresholdError(msg, evidence=ev, evidence_path=ev_path) from orig_exc
        raise ResourceLimitBreachError(msg, evidence=ev, evidence_path=ev_path, breach_kind=kind) from orig_exc

    def _monitor_loop(self) -> None:
        while not self._stop_event.wait(self.poll_interval_sec):
            try:
                snap = self.sample(stage="background_monitor")
                self._evaluate_snapshot(snap, halt_on_warning=True)
            except ResourceLimitBreachError as exc:
                with self._lock:
                    self._monitor_exception = exc
                self.signal_stop()
                self._stop_event.set()
                return
            except Exception as exc:
                reason = f"background_monitor_unexpected_exception: {type(exc).__name__}: {exc}"
                with self._lock:
                    self._monitor_exception = exc
                    if not self.breached:
                        try:
                            self._write_evidence_locked(
                                event="FAIL_CLOSED_MONITOR_THREAD_EXCEPTION",
                                breach_kind="MONITORING_UNAVAILABLE",
                                reason=reason,
                                snap=None,
                                error_detail=f"{type(exc).__name__}: {exc}",
                            )
                        except Exception:
                            self.breached = True
                            self.new_work_halted = True
                            self.breach_kind = "MONITORING_UNAVAILABLE"
                            self.breach_reason = reason
                            self.signal_stop()
                self._stop_event.set()
                return

    def start_monitor(self) -> "ResourceGuard":
        """Start background polling thread after verifying monitoring is operational."""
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

    def stop_monitor(self, *, suppress_final_sample_error: bool = False) -> None:
        """Stop background polling thread and finalize elapsed timer."""
        self._stop_event.set()
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            self._monitor_thread.join(timeout=max(2.0, self.poll_interval_sec * 3.0))
        if not self.breached:
            try:
                self.sample(stage="monitor_stop")
            except ResourceMonitoringError:
                if not suppress_final_sample_error:
                    raise
        with self._lock:
            self._ended_at_jst = datetime.now(JST).isoformat()
            self._elapsed_sec = time.perf_counter() - self._start_perf

    def __enter__(self) -> "ResourceGuard":
        self.start_monitor()
        self.check(stage="enter")
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.stop_monitor(suppress_final_sample_error=(exc_type is not None))
        if exc_type is None:
            self.raise_if_breached()

    def telemetry(self) -> Dict[str, Any]:
        """Return full serializable execution and hardware telemetry summary strictly in GiB."""
        with self._lock:
            elapsed = (
                self._elapsed_sec
                if self._elapsed_sec is not None
                else (time.perf_counter() - self._start_perf)
            )
            min_avail = (
                None
                if self.min_system_avail_ram_gib_observed == float("inf")
                else round(self.min_system_avail_ram_gib_observed, 4)
            )
            return {
                "label": self.label,
                "memory_unit": "GiB (1024^3 bytes)",
                "started_at_jst": self._started_at_jst,
                "ended_at_jst": self._ended_at_jst or datetime.now(JST).isoformat(),
                "elapsed_sec": round(elapsed, 4),
                "sample_count": self.sample_count,
                "peak_process_tree_rss_gib": round(self.peak_process_tree_rss_gib, 4),
                "peak_process_count": self.peak_process_count,
                "min_system_avail_ram_gib": min_avail,
                "peak_cpu_percent": round(self.peak_cpu_percent, 2),
                "limits_gib": {
                    "warning_rss_gib": self.warning_rss_gib,
                    "max_process_tree_ram_gib": self.max_process_tree_ram_gib,
                    "min_system_avail_ram_gib": self.min_system_avail_ram_gib,
                },
                "warning_triggered": self.warning_triggered,
                "new_work_halted": self.new_work_halted,
                "shared_stop_signaled": self.is_shared_stop_set(),
                "breached": self.breached,
                "breach_kind": self.breach_kind,
                "breach_reason": self.breach_reason,
                "breach_evidence_path": str(self.breach_evidence_path)
                if self.breach_evidence_path is not None
                else None,
                "cpu_temperature": probe_cpu_temperature_c(),
                "forced_thread_env": self.forced_thread_env,
            }
