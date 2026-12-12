"""Environment capture: hardware, storage, thermal/power state, load and foreign containers."""

from __future__ import annotations

import glob
import json
import os
import platform
import shutil
import subprocess
import time
from pathlib import Path

from . import config


def _read(path: str) -> str | None:
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def _run(*cmd: str) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def hardware() -> dict:
    cpuinfo = _read("/proc/cpuinfo") or ""
    model = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in cpuinfo.splitlines()
            if ln.startswith(("model name", "Model", "Hardware"))
        ),
        "",
    )
    if not model:
        model = (
            _run("lscpu").split("Model name:")[-1].splitlines()[0].strip()
            if "Model name:" in _run("lscpu")
            else platform.processor()
        )
    meminfo = _read("/proc/meminfo") or ""
    mem_mb = next((int(ln.split()[1]) // 1024 for ln in meminfo.splitlines() if ln.startswith("MemTotal")), 0)
    return {
        "cpu_model": model,
        "cores": os.cpu_count(),
        "mem_mb": mem_mb,
        "kernel": platform.release(),
        "arch": platform.machine(),
        "python": platform.python_version(),
        "cpu_governor": _read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "podman": _run(config.CONTAINER_CLI, "--version"),
    }


def storage() -> dict:
    data = str(config.DATA_DIR if config.DATA_DIR.exists() else config.ROOT)
    src = _run("findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", "-T", data)
    graph = _run(
        config.CONTAINER_CLI,
        "info",
        "--format",
        "{{.Store.GraphRoot}}" if config.CONTAINER_CLI == "podman" else "{{.DockerRootDir}}",
    )
    dev = src.split()[0] if src else ""
    base = (
        os.path.basename(dev).rstrip("0123456789p") if dev.startswith("/dev/nvme") else os.path.basename(dev)
    )
    model = _read(f"/sys/block/{base}/device/model") if base else None
    rot = _read(f"/sys/block/{base}/queue/rotational") if base else None
    return {
        "data_dir_mount": src,
        "podman_graph_root": graph,
        "device_model": model,
        "rotational": rot,
        "free_gb": round(shutil.disk_usage(data).free / 1e9, 1),
    }


def thermal_power() -> dict:
    temps = {}
    for z in glob.glob("/sys/class/thermal/thermal_zone*"):
        t = _read(f"{z}/temp")
        if t and t.lstrip("-").isdigit():
            temps[_read(f"{z}/type") or os.path.basename(z)] = int(t) / 1000.0
    power = {}
    for p in glob.glob("/sys/class/power_supply/*"):
        power[os.path.basename(p)] = {
            k: _read(f"{p}/{k}") for k in ("status", "capacity", "online") if _read(f"{p}/{k}") is not None
        }
    return {"max_temp_c": max(temps.values()) if temps else None, "power_supply": power}


def foreign_containers() -> list[dict]:
    """Running containers that are not part of this project, with CPU/memory use."""
    out = _run(config.CONTAINER_CLI, "stats", "--no-stream", "--format", "json")
    try:
        stats = json.loads(out) if out else []
    except json.JSONDecodeError:
        stats = []
    res = []
    for s in stats:
        name = s.get("name") or s.get("Name") or ""
        if name.startswith(f"{config.COMPOSE_PROJECT}-"):
            continue
        res.append(
            {
                "name": name,
                "cpu_percent": float(str(s.get("cpu_percent", s.get("CPU", "0"))).rstrip("%") or 0),
                "mem": s.get("mem_usage", s.get("MemUsage")),
            }
        )
    return res


def meminfo_mb() -> dict[str, int]:
    out = {}
    for ln in (_read("/proc/meminfo") or "").splitlines():
        k, v = ln.split(":", 1)
        if k in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
            out[k] = int(v.split()[0]) // 1024
    return out


def swap_pages() -> dict[str, int]:
    """Cumulative pages swapped in/out (/proc/vmstat); deltas across a run show whether the host swapped."""
    out = {}
    for ln in (_read("/proc/vmstat") or "").splitlines():
        k, _, v = ln.partition(" ")
        if k in ("pswpin", "pswpout"):
            out[k] = int(v)
    return out


def all_foreign_containers() -> list[str]:
    """Every container on the host (running or not) that is not this project's, as 'name status image'."""
    out = _run(config.CONTAINER_CLI, "ps", "-a", "--format", "{{.Names}}|{{.Status}}|{{.Image}}")
    return [ln for ln in out.splitlines() if ln and not ln.startswith(f"{config.COMPOSE_PROJECT}-")]


def container_mem_mb(name: str) -> float | None:
    """Current memory use of one container in MB (podman/docker stats)."""
    out = _run(config.CONTAINER_CLI, "stats", "--no-stream", "--format", "{{.MemUsage}}", name)
    if not out:
        return None
    used = out.split("/")[0].strip()
    units = {"kB": 1e-3, "KB": 1e-3, "KiB": 1 / 1024, "MB": 1, "MiB": 1, "GB": 1e3, "GiB": 1024, "B": 1e-6}
    for u in sorted(units, key=len, reverse=True):
        if used.endswith(u):
            try:
                return float(used[: -len(u)]) * units[u]
            except ValueError:
                return None
    return None


def container_swap_mb(name: str) -> float:
    """Swap held by the processes of one container, in MB (VmSwap summed over its cgroup)."""
    cid = _run(config.CONTAINER_CLI, "inspect", "--format", "{{.Id}}", name)
    if not cid:
        return 0.0
    total_kb = 0
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            if cid not in (proc / "cgroup").read_text():
                continue
            for ln in (proc / "status").read_text().splitlines():
                if ln.startswith("VmSwap:"):
                    total_kb += int(ln.split()[1])
        except (OSError, ValueError):
            continue
    return total_kb / 1024


# Pre-run gate: a timed run starts only when the host is not paging.
PSI_SOME_AVG60_MAX = 5.0  # percent, /proc/pressure/memory "some avg60"
SWAP_FREE_MIN_MB = 1024
DISK_FREE_MIN_GB = 20.0  # free space on the filesystem that holds the container storage and data/


def psi_avg60(resource: str = "memory", kind: str = "some") -> float:
    for ln in (_read(f"/proc/pressure/{resource}") or "").splitlines():
        if ln.startswith(kind):
            return float(next(f.split("=")[1] for f in ln.split() if f.startswith("avg60=")))
    return 0.0


def host_ok(need_mb: int) -> tuple[bool, dict]:
    m = meminfo_mb()
    state = {
        "available_mb": m.get("MemAvailable", 0),
        "swap_free_mb": m.get("SwapFree", 0),
        "psi_memory_some_avg60": psi_avg60(),
        "disk_free_gb": round(shutil.disk_usage(str(config.ROOT)).free / 1e9, 1),
        "need_mb": need_mb,
    }
    ok = (
        state["available_mb"] >= need_mb
        and state["psi_memory_some_avg60"] < PSI_SOME_AVG60_MAX
        and state["swap_free_mb"] >= SWAP_FREE_MIN_MB
        and state["disk_free_gb"] >= DISK_FREE_MIN_GB
    )
    return ok, state


def wait_for_memory(need_mb: int, timeout_s: float = 7200, poll_s: float = 30, settle: int = 2) -> dict:
    """Block until the host has `need_mb` available, memory pressure is low and swap is not nearly full.

    The host is shared with other work outside this benchmark's control. A run waits (the condition has to hold
    for `settle` consecutive polls) instead of being measured on a paging machine. The record of the wait is
    stored with the run. Raises TimeoutError after timeout_s.
    """
    t0 = time.time()
    _, first = host_ok(need_mb)
    good = 0
    while True:
        ok, state = host_ok(need_mb)
        good = good + 1 if ok else 0
        if good >= settle or (ok and time.time() - t0 < 1 and state["psi_memory_some_avg60"] < 1.0):
            return {**state, "at_first_check": first, "waited_s": round(time.time() - t0, 1)}
        if time.time() - t0 > timeout_s:
            raise TimeoutError(f"host not ready after {timeout_s:.0f}s: {state}")
        print(f"[{time.strftime('%H:%M:%S')}] [host] waiting: {state}", flush=True)
        time.sleep(poll_s)


def snapshot() -> dict:
    return {
        "load_avg": os.getloadavg(),
        "free_h": _run("free", "-h"),
        "meminfo_mb": meminfo_mb(),
        "swap_pages": swap_pages(),
        "all_foreign_containers": all_foreign_containers(),
        "thermal_power": thermal_power(),
        "foreign_containers": foreign_containers(),
        "mem_available_mb": next(
            (
                int(ln.split()[1]) // 1024
                for ln in (_read("/proc/meminfo") or "").splitlines()
                if ln.startswith("MemAvailable")
            ),
            None,
        ),
    }


def busy(snap: dict, cpu_threshold: float = 15.0) -> bool:
    """True if another container was using noticeable CPU: the measurement should be repeated."""
    return any(c["cpu_percent"] > cpu_threshold for c in snap["foreign_containers"])


def full() -> dict:
    return {"hardware": hardware(), "storage": storage(), "versions": config.VERSIONS, "start": snapshot()}


# A run in which some task was stalled on memory for more than this share of the measured window is invalid.
PSI_MEM_SOME_LIMIT = 0.05


def _cgroup_cpu_usec(pid: int) -> float | None:
    """CPU time (microseconds) consumed so far by the cgroup that holds `pid` (cgroup v2)."""
    try:
        rel = next(
            ln.split("::", 1)[1]
            for ln in Path(f"/proc/{pid}/cgroup").read_text().splitlines()
            if ln.startswith("0::")
        )
        stat = Path(f"/sys/fs/cgroup{rel}/cpu.stat").read_text()
        return float(next(ln.split()[1] for ln in stat.splitlines() if ln.startswith("usage_usec")))
    except (OSError, StopIteration):
        return None


def _host_busy_usec() -> float:
    f = (_read("/proc/stat") or "").splitlines()[0].split()[1:]
    user, nice, system, idle, iowait, irq, softirq, steal = (int(x) for x in f[:8])
    return (user + nice + system + irq + softirq + steal) * 1e6 / os.sysconf("SC_CLK_TCK")


def _pib_pids() -> list[int]:
    out = _run(
        config.CONTAINER_CLI, "ps", "--filter", f"name={config.COMPOSE_PROJECT}-", "--format", "{{.ID}}"
    )
    pids = []
    for cid in out.split():
        p = _run(config.CONTAINER_CLI, "inspect", "--format", "{{.State.Pid}}", cid)
        if p.isdigit():
            pids.append(int(p))
    return pids


def psi_totals() -> dict[str, float]:
    """Cumulative pressure-stall time in seconds (/proc/pressure): memory/io/cpu, 'some' and 'full' lines."""
    out = {}
    for res in ("memory", "io", "cpu"):
        for ln in (_read(f"/proc/pressure/{res}") or "").splitlines():
            kind, *fields = ln.split()
            tot = next((f.split("=")[1] for f in fields if f.startswith("total=")), None)
            if tot is not None:
                out[f"{res}_{kind}"] = int(tot) / 1e6
    return out


class CpuMeter:
    """Average CPU cores used by this benchmark's containers vs everything else on the host during a window.

    Needs cgroup v2 (rootless Podman on a recent Linux has it). `foreign_cores` = host busy cores minus
    the stack's own containers; it includes the benchmark harness itself (a fraction of a core).
    """

    def __init__(self) -> None:
        self.pids = _pib_pids()

    def start(self) -> CpuMeter:
        self.t0 = time.time()
        self.host0 = _host_busy_usec()
        self.pib0 = [_cgroup_cpu_usec(p) for p in self.pids]
        self.psi0 = psi_totals()
        return self

    def stop(self, threshold_cores: float = 3.0) -> dict:
        wall = time.time() - self.t0
        host = (_host_busy_usec() - self.host0) / 1e6
        pib = (
            sum(
                (b - a)
                for a, b in zip(self.pib0, [_cgroup_cpu_usec(p) for p in self.pids], strict=True)
                if a is not None and b is not None
            )
            / 1e6
        )
        res = {
            "wall_s": wall,
            "host_cores": host / wall,
            "pib_cores": pib / wall,
            "foreign_cores": max(0.0, host - pib) / wall,
        }
        psi1 = psi_totals()
        # share of the window in which tasks stalled on memory / io (Linux PSI); 'full' = all non-idle tasks
        res["psi"] = {k: round((psi1[k] - self.psi0.get(k, 0.0)) / wall, 4) for k in psi1}
        res["busy"] = (
            res["foreign_cores"] > threshold_cores or res["psi"].get("memory_some", 0.0) > PSI_MEM_SOME_LIMIT
        )
        return res
