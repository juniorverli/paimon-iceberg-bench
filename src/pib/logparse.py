"""Parse write-path timings out of Flink task-manager logs and Polaris' access log.

Events (all with epoch seconds `t`):
  paimon_commit   Paimon FileStoreCommitImpl: 'Ready to commit' -> 'Successfully commit snapshot'
  iceberg_commit  Iceberg IcebergFilesCommitter: 'Committing ...' summary and 'Committed ... in N ms'
  polaris_commit  Polaris access log: table-update POST with its request time (needs %D in the pattern)
"""

from __future__ import annotations

import calendar
import re
import subprocess
import time
from collections import defaultdict

from . import config

_TS = r"(?P<ts>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})"
PAIMON_READY = re.compile(
    _TS
    + r" INFO\s+org\.apache\.paimon\.operation\.FileStoreCommitImpl\s+\[\] - Ready to commit to table (?P<table>\w+), number of commit messages: (?P<n>\d+)"
)
PAIMON_OK = re.compile(
    _TS
    + r" INFO\s+org\.apache\.paimon\.operation\.FileStoreCommitImpl\s+\[\] - Successfully commit snapshot (?P<id>\d+) to table (?P<table>\w+) by user \S+ with identifier (?P<ident>\d+) and kind (?P<kind>\w+)"
)
ICE_START = re.compile(
    _TS
    + r" INFO\s+org\.apache\.iceberg\.flink\.sink\.IcebergFilesCommitter\s+\[\] - Committing (?P<op>\w+) for checkpoint (?P<cp>\d+) to table (?P<table>\S+) branch \S+ with summary: CommitSummary\{dataFilesCount=(?P<dfc>\d+), dataFilesRecordCount=(?P<dfr>\d+), dataFilesByteCount=(?P<dfb>\d+), deleteFilesCount=(?P<xfc>\d+), deleteFilesRecordCount=(?P<xfr>\d+), deleteFilesByteCount=(?P<xfb>\d+)\}"
)
ICE_DONE = re.compile(
    _TS
    + r" INFO\s+org\.apache\.iceberg\.flink\.sink\.IcebergFilesCommitter\s+\[\] - Committed (?P<op>\w+) to table: (?P<table>\S+), branch: \S+, checkpointId (?P<cp>\d+) in (?P<ms>\d+) ms"
)
POLARIS = re.compile(
    _TS
    + r" INFO .*access-log.* \"(?P<method>[A-Z]+) (?P<path>\S+) HTTP/1\.1\" (?P<status>\d+) (?P<bytes>\S+) (?P<ms>\S+)$"
)


def epoch(ts: str) -> float:
    base, ms = ts.split(",")
    return calendar.timegm(time.strptime(base, "%Y-%m-%d %H:%M:%S")) + int(ms) / 1000.0


def container_logs(container: str, since_epoch: float) -> list[str]:
    r = subprocess.run(
        [config.CONTAINER_CLI, "logs", "--since", str(int(since_epoch)), container],
        capture_output=True,
        text=True,
    )
    return (r.stdout + r.stderr).splitlines()


def flink_commit_events(since_epoch: float, containers: tuple[str, ...] | None = None) -> list[dict]:
    containers = containers or (f"{config.COMPOSE_PROJECT}-flink-taskmanager-1",)
    lines = [ln for c in containers for ln in container_logs(c, since_epoch)]
    events: list[dict] = []
    pending: dict[str, float] = {}
    iceberg_pending: dict[tuple[str, str], dict] = {}
    for ln in lines:
        if m := PAIMON_READY.search(ln):
            pending[m["table"]] = epoch(m["ts"])
        elif m := PAIMON_OK.search(ln):
            # One commit can write two snapshots (APPEND, then COMPACT); both are timed from the same
            # 'Ready to commit', so the commit's duration is the larger of the two.
            t_end = epoch(m["ts"])
            t_start = pending.get(m["table"], t_end)
            events.append(
                {
                    "type": "paimon_commit",
                    "t": t_end,
                    "table": m["table"],
                    "snapshot": int(m["id"]),
                    "identifier": int(m["ident"]),
                    "kind": m["kind"],
                    "duration_ms": (t_end - t_start) * 1000.0,
                }
            )
        elif m := ICE_START.search(ln):
            iceberg_pending[(m["table"], m["cp"])] = {
                "data_files": int(m["dfc"]),
                "data_records": int(m["dfr"]),
                "data_bytes": int(m["dfb"]),
                "delete_files": int(m["xfc"]),
                "delete_records": int(m["xfr"]),
                "delete_bytes": int(m["xfb"]),
            }
        elif m := ICE_DONE.search(ln):
            summ = iceberg_pending.pop((m["table"], m["cp"]), {})
            events.append(
                {
                    "type": "iceberg_commit",
                    "t": epoch(m["ts"]),
                    "table": m["table"].rsplit(".", 1)[-1],
                    "checkpoint": int(m["cp"]),
                    "op": m["op"],
                    "duration_ms": float(m["ms"]),
                    **summ,
                }
            )
    return sorted(events, key=lambda e: e["t"])


def polaris_commit_events(namespace: str, since_epoch: float) -> list[dict]:
    """Table-update requests (POST .../tables/<t>) with request duration, plus table creates."""
    out = []
    for ln in container_logs(config.POLARIS_CONTAINER, since_epoch):
        m = POLARIS.search(ln.strip())
        if not m or m["method"] != "POST" or m["ms"] == "-":
            continue
        pm = re.search(rf"/namespaces/{re.escape(namespace)}/tables(?:/(\w+))?$", m["path"])
        if pm:
            out.append(
                {
                    "type": "polaris_commit" if pm.group(1) else "polaris_create",
                    "t": epoch(m["ts"]),
                    "table": pm.group(1),
                    "status": int(m["status"]),
                    "duration_ms": float(m["ms"]),
                }
            )
    return out


def pair_paimon_publish(paimon: list[dict], polaris: list[dict]) -> list[dict]:
    """Approximate B's Iceberg publish time per Paimon snapshot.

    For each Paimon commit, take the first Polaris table-update for the same table that finishes at or after
    the Paimon commit completed: its end time minus the Paimon commit time bounds the publish phase
    (metadata file writes plus the REST commit). Clocks are the same host's, resolution is 1 ms.
    """
    by_table = defaultdict(list)
    for p in polaris:
        by_table[p["table"]].append(p)
    out = []
    for e in paimon:
        cand = next(
            (p for p in by_table.get(e["table"], []) if p["t"] >= e["t"] and not p.get("_used")), None
        )
        if cand:
            cand["_used"] = True
            out.append({**e, "publish_ms": (cand["t"] - e["t"]) * 1000.0, "polaris_ms": cand["duration_ms"]})
        else:
            out.append({**e, "publish_ms": None, "polaris_ms": None})
    return out
