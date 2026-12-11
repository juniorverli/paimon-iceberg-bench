"""Environment capture: hardware, storage, thermal/power state, load and foreign containers."""

from __future__ import annotations

import glob
import json
import os
import platform
import shutil
import subprocess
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


def snapshot() -> dict:
    return {
        "load_avg": os.getloadavg(),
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
