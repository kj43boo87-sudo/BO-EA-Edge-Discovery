"""
gsr_audit_core — Immutable shared quantitative audit core (v1.0.0).

Modules:
- contracts: Immutable constants & OOS physical guard (assert_is_only)
- resource_guard: Fail-Closed RAM monitor, single-thread pinning, telemetry
- stats_engine: EPS=1e-9 BO outcomes, Newey-West HAC 97.5% CLB (z & t), 3D disjoint marginals & PSEUDO_PLATEAU_WARNING
- stress_tests: Block bootstrap (ProcessPoolExecutor), friction stress, tick latency jitter
- capital_sim: Unified BO_STANDARD & FX_EXPANSION capital curve simulator (50,000 JPY / DD<=25%)
- integrity: SHA256 verification & strict allow_nan=False JSON utilities
"""

from gsr_audit_core.capital_sim import (
    VALID_AUDIT_MODES,
    compare_bo_and_fx_capital,
    simulate_bo_standard,
    simulate_fx_expansion,
    validate_official_eligibility,
)
from gsr_audit_core.contracts import (
    BREAKEVEN_WR,
    DEFAULT_WORKERS,
    EPS,
    FORCED_THREAD_ENV,
    HARD_MAX_WORKERS,
    IS_START_MS,
    IS_START_UTC,
    MAX_PROCESS_TREE_RAM_GB,
    MAX_PROCESS_TREE_RAM_GIB,
    MIN_SYSTEM_AVAIL_RAM_GB,
    MIN_SYSTEM_AVAIL_RAM_GIB,
    OOS_START_MS,
    OOS_START_UTC,
    PAYOFF,
    PAYOFF_LOSS,
    PAYOFF_WIN,
    PIP_SIZES,
    WARNING_PROCESS_TREE_RAM_GIB,
    assert_is_only,
    series_to_epoch_ms,
    validate_max_workers,
)
from gsr_audit_core.integrity import (
    compute_sha256,
    dumps_strict_json,
    read_json_with_sha256,
    verify_sha256,
    write_strict_json,
)
from gsr_audit_core.resource_guard import (
    ResourceGuard,
    ResourceLimitBreachError,
    ResourceMonitoringError,
    ResourceWarningThresholdError,
    SharedStopRequestedError,
    enforce_single_thread_env,
    get_process_tree_rss_bytes,
    get_system_ram_snapshot,
    probe_cpu_temperature_c,
)
from gsr_audit_core.stats_engine import (
    classify_bo_outcomes,
    compute_bo_stats,
    compute_disjoint_3d_marginals,
    compute_hac_clb_975,
    detect_pseudo_plateau_along_axis,
    newey_west_hac_se,
    select_nw_lag,
)
from gsr_audit_core.stress_tests import (
    block_bootstrap_test,
    friction_stress_test,
    tick_latency_jitter_test,
)

__version__ = "1.0.0"

__all__ = [
    "__version__",
    "PAYOFF",
    "PAYOFF_WIN",
    "PAYOFF_LOSS",
    "BREAKEVEN_WR",
    "EPS",
    "IS_START_UTC",
    "IS_START_MS",
    "OOS_START_UTC",
    "OOS_START_MS",
    "DEFAULT_WORKERS",
    "HARD_MAX_WORKERS",
    "MAX_PROCESS_TREE_RAM_GB",
    "MAX_PROCESS_TREE_RAM_GIB",
    "WARNING_PROCESS_TREE_RAM_GIB",
    "MIN_SYSTEM_AVAIL_RAM_GB",
    "MIN_SYSTEM_AVAIL_RAM_GIB",
    "FORCED_THREAD_ENV",
    "PIP_SIZES",
    "assert_is_only",
    "series_to_epoch_ms",
    "validate_max_workers",
    "compute_sha256",
    "verify_sha256",
    "dumps_strict_json",
    "write_strict_json",
    "read_json_with_sha256",
    "ResourceGuard",
    "ResourceLimitBreachError",
    "ResourceMonitoringError",
    "ResourceWarningThresholdError",
    "SharedStopRequestedError",
    "enforce_single_thread_env",
    "get_process_tree_rss_bytes",
    "get_system_ram_snapshot",
    "probe_cpu_temperature_c",
    "classify_bo_outcomes",
    "select_nw_lag",
    "newey_west_hac_se",
    "compute_hac_clb_975",
    "compute_bo_stats",
    "detect_pseudo_plateau_along_axis",
    "compute_disjoint_3d_marginals",
    "block_bootstrap_test",
    "friction_stress_test",
    "tick_latency_jitter_test",
    "VALID_AUDIT_MODES",
    "validate_official_eligibility",
    "simulate_bo_standard",
    "simulate_fx_expansion",
    "compare_bo_and_fx_capital",
]
