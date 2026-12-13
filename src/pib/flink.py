"""Run Flink SQL in the compose cluster and read job state from the REST API."""

from __future__ import annotations

import re
import subprocess
import time
from pathlib import Path

import requests

from . import config


def write_sql(name: str, statements: list[str]) -> Path:
    config.SQL_BUILD_DIR.mkdir(parents=True, exist_ok=True)
    p = config.SQL_BUILD_DIR / f"{name}.sql"
    p.write_text("\n".join(statements) + "\n")
    return p


def jobs() -> list[dict]:
    return requests.get(f"{config.FLINK_REST}/jobs/overview", timeout=10).json()["jobs"]


def job(job_id: str) -> dict:
    return requests.get(f"{config.FLINK_REST}/jobs/{job_id}", timeout=10).json()


def run_sql(
    name: str, statements: list[str], timeout: float = 1800, allow_fail: bool = False
) -> tuple[str, list[dict]]:
    """Run statements with sql-client -f. Returns (stdout, jobs started by this script).

    sql-client exits 0 even when a statement fails, so failure is detected from stdout and
    from the REST job states.
    """
    write_sql(name, statements)
    before = {j["jid"] for j in jobs()}
    t0 = time.time()
    r = subprocess.run(
        [
            config.CONTAINER_CLI,
            "exec",
            config.FLINK_JM_CONTAINER,
            "/opt/flink/bin/sql-client.sh",
            "-f",
            f"/opt/pib/sql/{name}.sql",
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    out = r.stdout + r.stderr
    new = [j for j in jobs() if j["jid"] not in before]
    errs = re.findall(r"\[ERROR\][^\n]*", out)
    failed = [j for j in new if j["state"] in ("FAILED", "CANCELED")]
    if (errs or failed or r.returncode != 0) and not allow_fail:
        raise RuntimeError(
            f"flink sql '{name}' failed ({time.time() - t0:.0f}s): {errs[:3]} failed_jobs={[j['name'] for j in failed]}\n{out[-3000:]}"
        )
    return out, new


def parse_tableau(out: str) -> list[list[list[str]]]:
    """Result sets from sql-client tableau output: one list of rows (cell lists) per result."""
    sets, cur = [], None
    for line in out.splitlines():
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        if line.startswith("+-") or line.startswith("+="):
            continue
        if line.startswith("|"):
            if cur is None:
                cur = []
            cur.append([c.strip() for c in line.strip().strip("|").split("|")])
        elif cur is not None:
            sets.append(cur)
            cur = None
    if cur is not None:
        sets.append(cur)
    return [s[1:] for s in sets if s]  # drop header row


def streaming_jobs(name_prefix: str = "pib-stream") -> list[dict]:
    return [j for j in jobs() if j["name"].startswith(name_prefix)]


def wait_job(job_id: str, states: tuple[str, ...], timeout: float, check=None) -> dict:
    """Poll until the job reaches one of `states`. `check()` is called every second and may raise to abort."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if check:
            check()
        j = job(job_id)
        if j["state"] in states:
            return j
        if j["state"] in ("FAILED", "CANCELED") and j["state"] not in states:
            raise RuntimeError(f"job {job_id} {j['state']}")
        time.sleep(1)
    raise TimeoutError(f"job {job_id} did not reach {states}")


def stop_with_drain(job_id: str, timeout: float = 600) -> float:
    """Stop-with-savepoint --drain: flushes and commits everything. Returns seconds taken."""
    t0 = time.time()
    r = requests.post(
        f"{config.FLINK_REST}/jobs/{job_id}/stop",
        json={"drain": True, "targetDirectory": "file:///flink-state/savepoints"},
        timeout=30,
    )
    r.raise_for_status()
    wait_job(job_id, ("FINISHED",), timeout)
    return time.time() - t0


def cancel_all() -> None:
    for j in jobs():
        if j["state"] in ("RUNNING", "CREATED", "RESTARTING"):
            requests.patch(f"{config.FLINK_REST}/jobs/{j['jid']}?mode=cancel", timeout=10)


def checkpoint_summary(job_id: str) -> dict:
    c = requests.get(f"{config.FLINK_REST}/jobs/{job_id}/checkpoints", timeout=10).json()
    counts, summ = c.get("counts", {}), c.get("summary", {})
    return {
        "completed": counts.get("completed"),
        "failed": counts.get("failed"),
        "e2e_duration_ms": summ.get("end_to_end_duration"),
        "state_size": summ.get("state_size"),
    }


def ensure_cluster(timeout: float = 120) -> None:
    """Make sure a task manager with free slots is registered; restart the container if it died."""

    def slots() -> int:
        from . import flinkmetrics

        try:
            return sum(t["freeSlots"] for t in flinkmetrics.live_taskmanagers())
        except (requests.RequestException, KeyError):
            return 0

    if slots() >= 2:
        return
    subprocess.run(
        [config.CONTAINER_CLI, "start", f"{config.COMPOSE_PROJECT}-flink-taskmanager-1"], capture_output=True
    )
    deadline = time.time() + timeout
    restarted = False
    while time.time() < deadline:
        if slots() >= 2:
            return
        if not restarted and time.time() > deadline - timeout + 45:
            # a running task manager does not always find a job manager that was recreated (new address)
            subprocess.run(
                [config.CONTAINER_CLI, "restart", f"{config.COMPOSE_PROJECT}-flink-taskmanager-1"],
                capture_output=True,
            )
            restarted = True
        time.sleep(2)
    raise RuntimeError("no Flink task manager with free slots")
