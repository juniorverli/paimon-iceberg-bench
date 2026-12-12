"""Background measurement helpers: freshness probes, file-layout sampler, Polaris commit latency."""

from __future__ import annotations

import statistics
import threading
import time
from collections.abc import Callable

from . import s3util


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


def summarize(xs: list[float]) -> dict:
    if not xs:
        return {"n": 0}
    xs = sorted(xs)
    p95 = xs[min(len(xs) - 1, int(round(0.95 * (len(xs) - 1))))]
    return {
        "n": len(xs),
        "median": statistics.median(xs),
        "p95": p95,
        "min": xs[0],
        "max": xs[-1],
        "mean": statistics.fmean(xs),
    }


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
