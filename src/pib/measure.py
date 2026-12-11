"""Background measurement helpers: freshness probes, file-layout sampler, Polaris commit latency."""

from __future__ import annotations

import re
import statistics
import subprocess
import threading
import time
from collections.abc import Callable

from . import catalog, config, s3util


class Poller:
    """Calls fn() every `interval` s on a thread; records (time_ms, result) pairs."""

    def __init__(self, fn: Callable[[], object], interval: float, name: str):
        self.fn, self.interval, self.name = fn, interval, name
        self.samples: list[tuple[int, object]] = []
        self.errors: list[str] = []
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> Poller:
        self._t.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._t.join(timeout=60)

    def _loop(self) -> None:
        while not self._stop.is_set():
            t0 = time.monotonic()
            try:
                r = self.fn()
                self.samples.append((int(time.time() * 1000), r))
            except Exception as exc:  # noqa: BLE001 - transient errors while tables are being replaced
                self.errors.append(f"{type(exc).__name__}: {str(exc)[:200]}")
            self._stop.wait(max(0.0, self.interval - (time.monotonic() - t0)))


def freshness(markers: list[tuple[int, int]], samples: list[tuple[int, object]]) -> dict:
    """Latency from marker produce time to first observation of that marker (or a later one).

    samples: (observed_ms, highest_visible_seq_or_None). The resolution is the poll interval
    plus the probe's own query time.
    """
    lat, missing = [], 0
    for seq, produced in markers:
        seen = next((t for t, s in samples if s is not None and s >= seq and t >= produced), None)
        if seen is None:
            missing += 1
        else:
            lat.append((seen - produced) / 1000.0)
    return summarize(lat) | {"markers": len(markers), "never_visible": missing}


def summarize(xs: list[float]) -> dict:
    if not xs:
        return {"n": 0}
    xs = sorted(xs)
    p95 = xs[min(len(xs) - 1, int(round(0.95 * (len(xs) - 1))))]
    return {"n": len(xs), "median": statistics.median(xs), "p95": p95, "min": xs[0], "max": xs[-1],
            "mean": statistics.fmean(xs)}


def paimon_watermark_probe(table_prefix: str) -> Callable[[], int | None]:
    """Returns the highest watermark (ms) in committed Paimon snapshots of the table, via the object store."""
    state = {"seen": 0, "wm": None}

    def probe() -> int | None:
        snaps = s3util.paimon_snapshots_since(table_prefix, state["seen"])
        for s in snaps:
            state["seen"] = max(state["seen"], s["id"])
            wm = s.get("watermark")
            if wm is not None and wm > 0 and (state["wm"] is None or wm > state["wm"]):
                state["wm"] = wm
        return state["wm"]

    return probe


def seq_from_watermark(markers: list[tuple[int, int]], samples: list[tuple[int, object]]) -> list[tuple[int, object]]:
    """Convert (observed_ms, watermark_ms) samples into (observed_ms, highest marker seq at or below watermark)."""
    out = []
    for t, wm in samples:
        seq = None
        if wm is not None:
            for s, ts in markers:
                if ts <= wm:
                    seq = s
        out.append((t, seq))
    return out


def iceberg_snapshot_probe(namespace: str, table: str = "orders") -> Callable[[], tuple[str, int | None]]:
    def probe():
        meta = catalog.load_table(namespace, table)
        if meta is None:
            return ("", None)
        return (meta["metadata-location"], meta["metadata"].get("current-snapshot-id"))
    return probe


def snapshot_appearances(samples: list[tuple[int, object]]) -> list[int]:
    """Observation times at which the table's current Iceberg metadata location changed."""
    out, last = [], None
    for t, v in samples:
        loc = v[0] if v else None
        if loc and loc != last:
            if last is not None:
                out.append(t)
            last = loc
    return out


_LOG = re.compile(r'\[+(?P<ts>[^\]]+)\]+ "(?P<method>[A-Z]+) (?P<path>\S+) HTTP/1\.1" (?P<status>\d+) (?P<bytes>\S+) (?P<ms>\d+)$')


def polaris_commit_latencies(namespace: str, since_epoch: float) -> list[dict]:
    """Table-commit (updateTable POST) request times from Polaris' access log, in ms."""
    r = subprocess.run(["podman", "logs", "--since", str(int(since_epoch)), config.POLARIS_CONTAINER],
                       capture_output=True, text=True)
    out = []
    for line in (r.stdout + r.stderr).splitlines():
        m = _LOG.search(line.strip())
        if not m or m["method"] != "POST":
            continue
        pm = re.search(rf"/namespaces/{re.escape(namespace)}/tables/(\w+)$", m["path"])
        if pm:
            out.append({"table": pm.group(1), "status": int(m["status"]), "ms": int(m["ms"])})
    return out


class LayoutSampler:
    """Samples object counts and bytes under the run's prefixes every `interval` seconds."""

    def __init__(self, prefixes: dict[str, str], interval: float = 10.0):
        self.prefixes = prefixes
        self.rows: list[dict] = []
        self._p = Poller(self._sample, interval, "layout")
        self.t0 = 0.0

    def _sample(self):
        row = {"t_s": round(time.time() - self.t0, 1)}
        for role, prefix in self.prefixes.items():
            for kind, v in s3util.layout(prefix).items():
                row[f"{role}.{kind}.files"] = v["files"]
                row[f"{role}.{kind}.bytes"] = v["bytes"]
        self.rows.append(row)
        return row

    def start(self) -> LayoutSampler:
        self.t0 = time.time()
        self._p.start()
        return self

    def stop(self) -> list[dict]:
        self._p.stop()
        return self.rows
