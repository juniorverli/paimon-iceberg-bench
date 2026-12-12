"""The validity rule for timed runs. Frozen: do not change it without re-judging every run of a series.

A run is judged by what happened to the measured containers themselves during its measured window, because the
laptop is shared with other workloads that this benchmark does not control:

- any container of the stack stalled on memory, CPU or IO (cgroup v2 PSI "some", share of the window) above the
  thresholds below;
- the stack's containers paged (swap-in plus swap-out from their cgroups) more than STACK_PAGING_MAX_PER_S;
- other processes used more than FOREIGN_CORES_MAX cores on average;
- another container on the host used noticeable CPU at the start or end of the run.

Host-wide PSI and paging are kept with every run as context; they are not part of the rule, because with no swap
for the stack they mostly count other processes stalling on their own swapped-out pages.

The CPU and IO thresholds were set from a baseline measured on a quiet host before any further decisive result
was looked at (results/diag/baseline-psi/, see BASELINE below).
"""

from __future__ import annotations

from . import env

RULE_VERSION = "2026-12-12 frozen (thresholds set 15:05)"

FOREIGN_CORES_MAX = 3.0
FOREIGN_CONTAINER_CPU_PCT_MAX = 15.0
STACK_PAGING_MAX_PER_S = 25.0
STACK_MEMORY_SOME_MAX = 0.05
# About 3 to 4 times the highest per-container value of the baseline, rounded: a run in which a measured container
# spent more than 2 % of the window waiting for CPU, or more than 5 % waiting for IO, was slowed by contention.
STACK_CPU_SOME_MAX = 0.02
STACK_IO_SOME_MAX = 0.05

# Baseline the thresholds come from: SF0.1, 500 events/s for 120 s, A and C, started 14:47 on 2026-12-12 after
# 30 s with foreign CPU 0.54 cores and host memory stall 0.2 %. During the windows foreign CPU was 2.30 (A) and
# 1.56 (C) cores: the host never stayed fully quiet. Highest per-container shares over both runs (container):
BASELINE = {
    "runs": "results/diag/baseline-psi/runs/",
    "stack_cpu_some_max": 0.0054,  # Kafka
    "stack_io_some_max": 0.0175,  # Kafka
    "stack_memory_some_max": 0.0008,  # Kafka
    "stack_paging_per_s": 0.0,
}


def _max_share(stack_psi: dict, key: str) -> float:
    return max((v.get(key, 0.0) for v in stack_psi.values()), default=0.0)


def judge(res: dict) -> dict:
    """Validity of one run record (bulk or stream). Returns valid, reasons, and the host-wide numbers as context."""
    cpu = res.get("cpu") or {}
    host = {
        "host_psi": cpu.get("psi"),
        "host_paging_per_s": cpu.get("paging_per_s"),
        "foreign_cores": cpu.get("foreign_cores"),
    }
    if "stack_psi" not in cpu or "stack_paging_per_s" not in cpu:
        return {
            "rule": RULE_VERSION,
            "valid": False,
            "judgeable": False,
            "reasons": ["not judgeable: recorded before per-container stall and paging measurements existed"],
            "host_context": host,
        }
    stack = {
        "memory_some": _max_share(cpu["stack_psi"], "memory_some"),
        "cpu_some": _max_share(cpu["stack_psi"], "cpu_some"),
        "io_some": _max_share(cpu["stack_psi"], "io_some"),
        "paging_per_s": cpu["stack_paging_per_s"],
    }
    reasons = []
    if cpu.get("foreign_cores", 0.0) > FOREIGN_CORES_MAX:
        reasons.append(f"foreign CPU {cpu['foreign_cores']:.2f} cores > {FOREIGN_CORES_MAX}")
    if stack["memory_some"] > STACK_MEMORY_SOME_MAX:
        reasons.append(f"stack memory stall {stack['memory_some']:.3f} > {STACK_MEMORY_SOME_MAX}")
    if STACK_CPU_SOME_MAX is not None and stack["cpu_some"] > STACK_CPU_SOME_MAX:
        reasons.append(f"stack CPU stall {stack['cpu_some']:.3f} > {STACK_CPU_SOME_MAX}")
    if STACK_IO_SOME_MAX is not None and stack["io_some"] > STACK_IO_SOME_MAX:
        reasons.append(f"stack IO stall {stack['io_some']:.3f} > {STACK_IO_SOME_MAX}")
    if stack["paging_per_s"] > STACK_PAGING_MAX_PER_S:
        reasons.append(f"stack paging {stack['paging_per_s']:.1f} pages/s > {STACK_PAGING_MAX_PER_S}")
    for when in ("start", "end"):
        snap = (res.get("env") or {}).get(when)
        if snap and env.busy(snap, FOREIGN_CONTAINER_CPU_PCT_MAX):
            reasons.append(f"another container busy at {when}")
    return {
        "rule": RULE_VERSION,
        "valid": not reasons,
        "judgeable": True,
        "reasons": reasons,
        "stack_max_shares": stack,
        "host_context": host,
    }
