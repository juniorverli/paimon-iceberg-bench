"""Environment capture: hardware, storage, thermal/power state, load and foreign containers."""

from __future__ import annotations

import glob
import json
import os
import platform
import shutil
import subprocess
import threading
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


def stack_memory() -> dict[str, dict]:
    """Memory limit, swap limit and current use (MB) of every container of this stack, from its cgroup v2.

    The limits come from compose.yaml (mem_limit, memswap_limit); recorded with every run.
    """
    out = {}
    for ln in _run(config.CONTAINER_CLI, "ps", "--format", "{{.Pid}} {{.Names}}").splitlines():
        pid, _, name = ln.partition(" ")
        if not name.startswith(f"{config.COMPOSE_PROJECT}-"):
            continue
        try:
            rel = next(
                x.split("::", 1)[1]
                for x in Path(f"/proc/{pid}/cgroup").read_text().splitlines()
                if x.startswith("0::")
            )
            scope = Path(f"/sys/fs/cgroup{rel}")  # inner cgroup that holds the processes
            vals = {}
            for f in ("memory.max", "memory.swap.max", "memory.current", "memory.swap.current"):
                v = (scope / f).read_text().strip()
                vals[f.removeprefix("memory.").replace(".", "_") + "_mb"] = v if v == "max" else int(v) >> 20
            out[name] = vals
        except (OSError, StopIteration, ValueError):
            out[name] = {}
    return out


class StackDown(RuntimeError):
    """A container of the stack exited or was OOM-killed while a run was in progress."""


class StackWatch:
    """Background check, every `every_s`, that every container of the stack that was running at start still runs.

    Records each container that stops (time, exit code, OOM-killed flag) and the cgroup oom_kill counters. `check()`
    raises StackDown once something stopped, so waits in the run abort at once instead of hanging.
    """

    def __init__(self, every_s: float = 5.0):
        self.every_s = every_s
        self.expected = [
            n for n in _run(config.CONTAINER_CLI, "ps", "--format", "{{.Names}}").split()
            if n.startswith(f"{config.COMPOSE_PROJECT}-")
        ]  # fmt: skip
        self.events: list[dict] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self.oom0 = oom_kills()

    def start(self) -> StackWatch:
        self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.wait(self.every_s):
            self._poll()

    def _poll(self) -> None:
        running = set(_run(config.CONTAINER_CLI, "ps", "--format", "{{.Names}}").split())
        for name in self.expected:
            if name not in running and not any(e["container"] == name for e in self.events):
                st = _run(
                    config.CONTAINER_CLI, "inspect", "--format",
                    "{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}", name,
                ).split()  # fmt: skip
                self.events.append({
                    "container": name, "t": time.strftime("%H:%M:%S"),
                    "status": st[0] if st else None, "exit_code": st[1] if len(st) > 1 else None,
                    "oom_killed": st[2] if len(st) > 2 else None,
                })  # fmt: skip

    def check(self) -> None:
        if self.events:
            raise StackDown(f"stack container stopped during the run: {self.events}")

    def stop(self) -> dict:
        self._stop.set()
        self._poll()  # one last look, so an abort that beat the next poll still records what stopped
        oom1 = oom_kills()
        return {
            "stopped": self.events,
            "oom_kills": {
                n: oom1.get(n, 0) - self.oom0.get(n, 0)
                for n in self.oom0
                if oom1.get(n, 0) - self.oom0.get(n, 0)
            },
        }


def stack_mem_in_use_mb() -> int:
    """Memory currently charged to this stack's running containers (freed when the stack is recreated)."""
    return sum(
        int(v.get("current_mb", 0)) for v in stack_memory().values() if isinstance(v.get("current_mb"), int)
    )


def oom_kills() -> dict[str, int]:
    """oom_kill counter (memory.events) of each running container of the stack."""
    out = {}
    for ln in _run(config.CONTAINER_CLI, "ps", "--format", "{{.Pid}} {{.Names}}").splitlines():
        pid, _, name = ln.partition(" ")
        if name.startswith(f"{config.COMPOSE_PROJECT}-") and pid.isdigit():
            st = _cgroup_stat(int(pid), "memory.events")
            if st is not None:
                out[name] = int(st.get("oom_kill", 0))
    return out


# Pre-run gate: a timed run starts only when the host is not paging.
PSI_SOME_AVG60_MAX = 5.0  # percent, /proc/pressure/memory "some avg60"
PAGING_MAX_PER_S = (
    25.0  # pswpin + pswpout pages/s (about 100 KB/s): before a run, and averaged over its window
)
PAGING_WINDOW_S = 30.0
GATE_MAX_WAIT_S = 1200.0
DISK_FREE_MIN_GB = 20.0  # free space on the filesystem that holds the container storage and data/


def psi_avg60(resource: str = "memory", kind: str = "some") -> float:
    for ln in (_read(f"/proc/pressure/{resource}") or "").splitlines():
        if ln.startswith(kind):
            return float(next(f.split("=")[1] for f in ln.split() if f.startswith("avg60=")))
    return 0.0


class HostNotReady(RuntimeError):
    """The pre-run gate gave up; the command stops instead of holding the stack up."""


def paging_rate(window_s: float) -> dict:
    """Pages swapped in and out per second over `window_s` (/proc/vmstat pswpin, pswpout)."""
    a = swap_pages()
    time.sleep(window_s)
    b = swap_pages()
    return {k: round((b.get(k, 0) - a.get(k, 0)) / window_s, 1) for k in ("pswpin", "pswpout")}


def host_ok(need_mb: int, window_s: float = PAGING_WINDOW_S) -> tuple[bool, dict]:
    """Room for the run, no memory stalls, no paging, enough disk. Takes `window_s` (paging is a rate).

    Gated on swap-out (the kernel evicting pages because memory is short). Swap occupancy and swap-in are
    recorded as context only: on this host swap stays full of stale pages for hours, and other processes touching
    their old pages keep host swap-in at 50 to 1000 pages/s even when nothing is being evicted. Whether the
    measured stack itself paged during a run is checked per container afterwards (CpuMeter).
    """
    rate = paging_rate(window_s)
    m = meminfo_mb()
    state = {
        "available_mb": m.get("MemAvailable", 0),
        "psi_memory_some_avg60": psi_avg60(),
        "paging_per_s": rate,
        "disk_free_gb": round(shutil.disk_usage(str(config.ROOT)).free / 1e9, 1),
        "swap_free_mb": m.get("SwapFree", 0),  # context only
        "need_mb": need_mb,
    }
    ok = (
        state["available_mb"] >= need_mb
        and state["psi_memory_some_avg60"] < PSI_SOME_AVG60_MAX
        and rate["pswpout"] <= PAGING_MAX_PER_S
        and state["disk_free_gb"] >= DISK_FREE_MIN_GB
    )
    return ok, state


def wait_for_memory(need_mb: int, max_wait_s: float = GATE_MAX_WAIT_S) -> dict:
    """Block until host_ok holds for one paging window; raise HostNotReady after max_wait_s.

    The host is shared with other work outside this benchmark's control. A run waits instead of being measured
    on a paging machine, and gives up visibly instead of waiting for hours. The record is stored with the run.
    """
    t0 = time.time()
    first = None
    while True:
        ok, state = host_ok(need_mb)
        first = first or state
        if ok:
            return {**state, "at_first_check": first, "waited_s": round(time.time() - t0, 1)}
        if time.time() - t0 > max_wait_s:
            raise HostNotReady(f"host gate: not ready after {max_wait_s / 60:.0f} min, giving up: {state}")
        print(f"[{time.strftime('%H:%M:%S')}] [host] waiting: {state}", flush=True)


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


def _cgroup_stat(pid: int, name: str) -> dict[str, float] | None:
    """A flat-keyed stat file (cpu.stat, memory.stat) of the cgroup v2 that holds `pid`."""
    try:
        rel = next(
            ln.split("::", 1)[1]
            for ln in Path(f"/proc/{pid}/cgroup").read_text().splitlines()
            if ln.startswith("0::")
        )
        text = Path(f"/sys/fs/cgroup{rel}/{name}").read_text()
    except (OSError, StopIteration):
        return None
    out = {}
    for ln in text.splitlines():
        k, _, v = ln.partition(" ")
        try:
            out[k] = float(v)
        except ValueError:
            continue
    return out


def _cgroup_cpu_usec(pid: int) -> float | None:
    """CPU time (microseconds) consumed so far by the cgroup that holds `pid` (cgroup v2)."""
    st = _cgroup_stat(pid, "cpu.stat")
    return st.get("usage_usec") if st else None


def _cgroup_pressure(pid: int) -> dict[str, float] | None:
    """Cumulative pressure-stall time in seconds of the cgroup that holds `pid`: memory/io/cpu, some and full."""
    try:
        rel = next(
            ln.split("::", 1)[1]
            for ln in Path(f"/proc/{pid}/cgroup").read_text().splitlines()
            if ln.startswith("0::")
        )
        out = {}
        for res in ("memory", "io", "cpu"):
            for ln in Path(f"/sys/fs/cgroup{rel}/{res}.pressure").read_text().splitlines():
                kind, *fields = ln.split()
                total = next(f for f in fields if f.startswith("total="))
                out[f"{res}_{kind}"] = int(total.split("=")[1]) / 1e6
        return out
    except (OSError, StopIteration, ValueError):
        return None


def _cgroup_paging(pid: int) -> tuple[float, float] | None:
    """Pages swapped in and out so far by the cgroup that holds `pid` (memory.stat pswpin, pswpout)."""
    st = _cgroup_stat(pid, "memory.stat")
    return (st.get("pswpin", 0.0), st.get("pswpout", 0.0)) if st else None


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
        by_pid = {}
        for ln in _run(config.CONTAINER_CLI, "ps", "--format", "{{.Pid}} {{.Names}}").splitlines():
            pid, _, name = ln.partition(" ")
            by_pid[pid] = name
        self.names = [by_pid.get(str(p), str(p)) for p in self.pids]

    def start(self) -> CpuMeter:
        self.t0 = time.time()
        self.host0 = _host_busy_usec()
        self.pib0 = [_cgroup_cpu_usec(p) for p in self.pids]
        self.psi0 = psi_totals()
        self.swap0 = swap_pages()
        self.pg0 = [_cgroup_paging(p) for p in self.pids]
        self.pr0 = [_cgroup_pressure(p) for p in self.pids]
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
        swap1 = swap_pages()
        res["paging_per_s"] = {k: round((swap1.get(k, 0) - self.swap0.get(k, 0)) / wall, 1) for k in swap1}
        pg1 = [_cgroup_paging(p) for p in self.pids]
        stack_pages = sum(
            (b[0] - a[0]) + (b[1] - a[1])
            for a, b in zip(self.pg0, pg1, strict=True)
            if a is not None and b is not None
        )
        # the stack's own containers paging in or out during the window: the measured system itself was disturbed
        res["stack_paging_per_s"] = round(stack_pages / wall, 1)
        res["stack_paging_by_container"] = {
            n: round(((b[0] - a[0]) + (b[1] - a[1])) / wall, 1)
            for n, a, b in zip(self.names, self.pg0, pg1, strict=True)
            if a is not None and b is not None
        }
        # Stall shares of the stack's own containers (cgroup PSI). Host-wide PSI ("psi" above) is context: it also
        # counts other processes stalling on their own swapped-out pages, which the stack (no swap) does not share.
        pr1 = [_cgroup_pressure(p) for p in self.pids]
        res["stack_psi"] = {
            n: {k: round((b[k] - a.get(k, 0.0)) / wall, 4) for k in b}
            for n, a, b in zip(self.names, self.pr0, pr1, strict=True)
            if a is not None and b is not None
        }
        res["stack_memory_some_max"] = max(
            (v.get("memory_some", 0.0) for v in res["stack_psi"].values()), default=0.0
        )
        res["busy"] = (
            res["foreign_cores"] > threshold_cores
            or res["stack_memory_some_max"] > PSI_MEM_SOME_LIMIT
            or res["stack_paging_per_s"] > PAGING_MAX_PER_S
        )
        return res
