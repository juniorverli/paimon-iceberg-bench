"""Per-vertex job metrics and checkpoint history from the Flink REST API."""

from __future__ import annotations

import re

import requests

from . import config


def classify(name: str) -> str:
    """source | writer | committer | other, from the operator-chain name."""
    n = name.lower()
    if "committer" in n:
        return "committer"
    if "writer" in n:
        return "writer"
    if n.startswith("source"):
        return "source"
    return "other"


def table_of(name: str) -> str | None:
    m = re.search(
        r"(?:src_|k_|tgt\.[\w.]*?\.|Writer : |Committer : |Global Committer : )(\w+?)(?:\[|\b)", name
    )
    return m.group(1) if m else None


def job_vertices(job_id: str) -> list[dict]:
    d = requests.get(f"{config.FLINK_REST}/jobs/{job_id}", timeout=10).json()
    out = []
    for v in d["vertices"]:
        m = v["metrics"]
        out.append(
            {
                "name": v["name"],
                "role": classify(v["name"]),
                "start_ms": v["start-time"],
                "end_ms": v["end-time"],
                "duration_ms": v["duration"],
                "parallelism": v["parallelism"],
                "read_records": m["read-records"],
                "write_records": m["write-records"],
                "read_bytes": m["read-bytes"],
                "write_bytes": m["write-bytes"],
            }
        )
    return out


def job_summary(job_id: str) -> dict:
    d = requests.get(f"{config.FLINK_REST}/jobs/{job_id}", timeout=10).json()
    return {
        "job_id": job_id,
        "name": d["name"],
        "state": d["state"],
        "duration_ms": d["duration"],
        "start_ms": d["start-time"],
        "end_ms": d["end-time"],
        "vertices": job_vertices(job_id),
    }


def checkpoint_history(job_id: str) -> dict:
    c = requests.get(f"{config.FLINK_REST}/jobs/{job_id}/checkpoints", timeout=10).json()
    hist = [
        {
            "id": h["id"],
            "status": h["status"],
            "trigger_ms": h["trigger_timestamp"],
            "e2e_ms": h["end_to_end_duration"],
            "state_bytes": h["state_size"],
            "processed_bytes": h.get("processed_data"),
            "persisted_bytes": h.get("persisted_data"),
            "final": h.get("is_savepoint", False),
        }
        for h in c.get("history", [])
    ]
    return {"counts": c.get("counts", {}), "history": hist}


def live_taskmanagers(max_silence_ms: int = 30_000) -> list[dict]:
    """Registered task managers with a recent heartbeat. A dead one stays registered until the heartbeat
    timeout (600 s here) expires, so it must not be counted."""
    import time

    now = time.time() * 1000
    tms = requests.get(f"{config.FLINK_REST}/taskmanagers", timeout=5).json()["taskmanagers"]
    return [t for t in tms if now - t.get("timeSinceLastHeartbeat", 0) < max_silence_ms]


def _tm_ids() -> list[str]:
    return [t["id"] for t in live_taskmanagers()]


def tm_heap() -> dict:
    """Heap used/committed/max (bytes) summed over task managers, from the TM metrics endpoint."""
    out = {"used": 0, "committed": 0, "max": 0}
    names = {"Status.JVM.Memory.Heap.Used": "used", "Status.JVM.Memory.Heap.Committed": "committed",
             "Status.JVM.Memory.Heap.Max": "max"}  # fmt: skip
    for tm in _tm_ids():
        ms = requests.get(
            f"{config.FLINK_REST}/taskmanagers/{tm}/metrics", params={"get": ",".join(names)}, timeout=5
        ).json()
        for m in ms:
            out[names[m["id"]]] += int(float(m["value"]))
    return out


def tm_memory_config() -> list[dict]:
    """Effective memory configuration of each task manager (Flink's own breakdown, bytes)."""
    out = []
    for tm in _tm_ids():
        d = requests.get(f"{config.FLINK_REST}/taskmanagers/{tm}", timeout=5).json()
        out.append({"slots": d.get("slotsNumber"), **d.get("memoryConfiguration", {})})
    return out
