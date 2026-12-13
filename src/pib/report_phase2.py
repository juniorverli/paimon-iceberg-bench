"""Phase 2 report: the decisive (live, 10 s checkpoints) and catch-up change-stream blocks at SF0.1.

Only runs the frozen validity rule accepts are used; every run is re-judged here, so a stored run that the rule
rejects can never reach a table or chart. Output: CSV tables, two charts and a markdown summary under results/.

Visibility is measured two ways:
- probe: a marker row's Kafka timestamp to the first 2 s probe (DuckDB through Polaris) that sees it. B and C only.
- commit-based estimate: the marker's Kafka timestamp to the commit of the first checkpoint triggered after it
  (Paimon snapshot time for A and B, Iceberg snapshot time for C). This is when a reader of that table could
  first see the change. A has no Iceberg reader, so this is its only number; it is computed for B and C as well
  so A can be compared on the same footing, and C's estimate against C's probe shows how close the two are.
"""

from __future__ import annotations

import bisect
import json
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from . import validity  # noqa: E402
from .report import COLORS, write_csv  # noqa: E402
from .report_stream import commit_durations  # noqa: E402

NAME = {"A": "A: Paimon", "B": "B: Paimon + Iceberg view", "C": "C: Iceberg"}
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
TARGET_S = 20.0  # flight-weather-streamhouse target: p95 commit-to-reader at 10 s checkpoints


def q(xs, p: float):
    """Percentile with linear interpolation (numpy's default); None for no data."""
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def spread(xs) -> tuple:
    xs = [x for x in xs if x is not None]
    return (statistics.median(xs), min(xs), max(xs)) if xs else (None, None, None)


def load_valid(runs_dir: Path) -> tuple[list[dict], list[tuple[str, list[str]]]]:
    ok, rejected = [], []
    for p in sorted(runs_dir.glob("stream-*-sf0.1-*.json")):
        r = json.loads(p.read_text())
        v = validity.judge(r)
        if v["valid"] and r.get("verify", {}).get("all_ok"):
            ok.append(r)
        else:
            rejected.append((p.name, v["reasons"] or ["verification failed"]))
    return ok, rejected


def variant(r: dict) -> str:
    return r["spec"]["variant"]


def commit_times(r: dict, table: str = "orders") -> list[tuple[int, int]]:
    """(checkpoint id, commit time ms) of each snapshot of `table`, first snapshot per checkpoint."""
    snaps = r.get("snapshots", {}).get(table, {})
    out: dict[int, int] = {}
    for s in snaps.get("paimon") or []:
        out.setdefault(s["commitIdentifier"], s["timeMillis"])
    if not snaps.get("paimon"):
        for s in snaps.get("iceberg") or []:
            if s.get("checkpoint") is not None:
                out.setdefault(int(s["checkpoint"]), s["t_ms"])
    return sorted(out.items())


def commit_visibility(r: dict) -> list[int]:
    """Per marker: ms from its Kafka timestamp to the commit of the first checkpoint triggered after it."""
    trig = sorted(
        (h["trigger_ms"], h["id"]) for h in r["checkpoints"]["history"] if h["status"] == "COMPLETED"
    )
    commits = commit_times(r)
    ids = [c[0] for c in commits]
    out = []
    for _seq, ts in r.get("markers") or []:
        i = bisect.bisect_right([t for t, _ in trig], ts)
        if i == len(trig):
            continue
        j = bisect.bisect_left(ids, trig[i][1])  # first commit of that checkpoint or a later one
        if j < len(commits):
            out.append(commits[j][1] - ts)
    return out


def probe_lags(r: dict) -> list[int]:
    return list((r.get("visibility") or {}).get("lags_ms") or [])


def read_s(r: dict, table: str):
    """DuckDB read-back time of `table` (B: its Iceberg view; C: the Iceberg table). None for A."""
    for block in (r.get("iceberg_view_check") or {}, r.get("verify") or {}):
        for res in block.values():
            if isinstance(res, dict) and isinstance(res.get("read_s"), dict):
                return res["read_s"].get(table)
    return None


def layout_bytes(r: dict, key: str = "layout_after_stream") -> dict:
    data = meta = files = 0
    for role in r[key].values():
        for kind, v in role.items():
            files += v["files"]
            if kind == "data":
                data += v["bytes"]
            else:
                meta += v["bytes"]
    return {"data_mb": data / 1e6, "metadata_mb": meta / 1e6, "files": files}


def live_row(r: dict) -> dict:
    v = variant(r)
    probe, est = probe_lags(r), commit_visibility(r)
    ck = [h["e2e_ms"] for h in r["checkpoints"]["history"] if h["status"] == "COMPLETED"]
    dur = commit_durations(r)
    pub = [c["publish_ms"] for c in r["commits"] if c.get("publish_ms") is not None]
    pol = [p["duration_ms"] for p in r["polaris"] if p["type"] == "polaris_commit"]
    lay = layout_bytes(r)
    ice_last = (r.get("snapshots", {}).get("lineitem", {}).get("iceberg") or [{}])[-1]
    ord_last = (r.get("snapshots", {}).get("orders", {}).get("iceberg") or [{}])[-1]
    mem = (r.get("memory_gate") or {}).get("stack_memory") or {}
    row = {
        "variant": v,
        "rep": r["rep"],
        "started": r["started"],
        "events": r["n_events"],
        "job_s": r["throughput"]["job_duration_s"],
        "markers": len(r.get("markers") or []),
        "markers_not_visible": (r.get("visibility") or {}).get("not_visible"),
        "probe_p50_s": _s(q(probe, 0.5)),
        "probe_p95_s": _s(q(probe, 0.95)),
        "probe_p99_s": _s(q(probe, 0.99)),
        "probe_max_s": _s(max(probe) if probe else None),
        "final_marker_s": _s((r.get("visibility") or {}).get("final_marker_lag_ms")),
        "commit_est_p50_s": _s(q(est, 0.5)),
        "commit_est_p95_s": _s(q(est, 0.95)),
        "commit_est_p99_s": _s(q(est, 0.99)),
        "checkpoints": len(ck),
        "checkpoint_ms_p50": q(ck, 0.5),
        "checkpoint_ms_p95": q(ck, 0.95),
        "checkpoint_ms_p99": q(ck, 0.99),
        "commit_ms_p50": q(dur, 0.5),
        "commit_ms_p95": q(dur, 0.95),
        "commit_ms_p99": q(dur, 0.99),
        "iceberg_publish_ms_p50": q(pub, 0.5),
        "iceberg_publish_ms_p95": q(pub, 0.95),
        "polaris_commit_ms_p50": q(pol, 0.5),
        "polaris_commit_ms_p95": q(pol, 0.95),
        "stack_cores": r["cpu"]["pib_cores"],
        "foreign_cores": r["cpu"]["foreign_cores"],
        "tm_mem_at_start_mb": (mem.get("pib-flink-taskmanager-1") or {}).get("current_mb"),
        "stack_mem_at_start_mb": sum(m.get("current_mb", 0) for m in mem.values()) or None,
        "oom_kills": sum((r.get("stack_watch") or {}).get("oom_kills", {}).values()) or 0,
        "files_after_stream": lay["files"],
        "data_mb_after_stream": lay["data_mb"],
        "metadata_mb_after_stream": lay["metadata_mb"],
        "bytes_mb_after_stream": lay["data_mb"] + lay["metadata_mb"],
        "iceberg_live_delete_files": (
            ice_last.get("total-delete-files", 0) + ord_last.get("total-delete-files", 0)
            if v == "C"
            else None
        ),
        "iceberg_equality_deletes": (
            int(ice_last.get("total-equality-deletes", 0)) + int(ord_last.get("total-equality-deletes", 0))
            if v == "C"
            else None
        ),
        "duckdb_read_lineitem_s": read_s(r, "lineitem"),
        "duckdb_read_orders_s": read_s(r, "orders"),
        "orders_rows": r["verify"][next(k for k in r["verify"] if k != "all_ok")]["orders"]["count"],
        "lineitem_rows": r["verify"][next(k for k in r["verify"] if k != "all_ok")]["lineitem"]["count"],
    }
    return row


def catchup_row(r: dict) -> dict:
    m = r.get("maintenance") or {}
    if isinstance(m.get("rewrite_data_files_s"), dict):
        compaction = sum(m["rewrite_data_files_s"].values())
    else:
        compaction = sum(v for k, v in m.items() if k.startswith("full_compaction") and isinstance(v, float))
    expire = m.get("expire_snapshots_s") or 0.0
    job = r["throughput"]["job_duration_s"]
    after = layout_bytes(r, "layout_after_maintenance") if r.get("layout_after_maintenance") else {}
    before = layout_bytes(r)
    ck = [h["e2e_ms"] for h in r["checkpoints"]["history"] if h["status"] == "COMPLETED"]
    dur = commit_durations(r)
    return {
        "variant": variant(r),
        "rep": r["rep"],
        "started": r["started"],
        "events": r["n_events"],
        "job_s": job,
        "events_per_s": r["throughput"]["events_per_s"],
        "checkpoints": len(ck),
        "checkpoint_ms_p50": q(ck, 0.5),
        "checkpoint_ms_p95": q(ck, 0.95),
        "commit_ms_p50": q(dur, 0.5),
        "commit_ms_p95": q(dur, 0.95),
        "stack_cores": r["cpu"]["pib_cores"],
        "maint_compaction_s": compaction,
        "maint_expire_s": expire,
        "maint_engine": "Spark" if variant(r) == "C" else "Flink",
        "total_with_maintenance_s": job + compaction + expire,
        "files_after_stream": before["files"],
        "bytes_mb_after_stream": before["data_mb"] + before["metadata_mb"],
        "files_after_maintenance": after.get("files"),
        "bytes_mb_after_maintenance": (after["data_mb"] + after["metadata_mb"]) if after else None,
        "duckdb_read_lineitem_s": read_s(r, "lineitem"),
        "duckdb_read_lineitem_after_maint_s": (
            read_s({"verify": r["verify_after_maintenance"]}, "lineitem")
            if r.get("verify_after_maintenance")
            else None
        ),
        "verified_after_stream": r["verify"]["all_ok"],
        "verified_after_maintenance": (r.get("verify_after_maintenance") or {}).get("all_ok"),
    }


def _s(ms):
    return None if ms is None else ms / 1000.0


def summary(rows: list[dict], keys: list[str]) -> list[dict]:
    out = []
    for v in "ABC":
        rs = [r for r in rows if r["variant"] == v]
        if not rs:
            continue
        row = {"variant": v, "runs": len(rs)}
        for k in keys:
            m, lo, hi = spread([r.get(k) for r in rs])
            row[f"{k}_median"], row[f"{k}_min"], row[f"{k}_max"] = m, lo, hi
        out.append(row)
    return out


def pooled(runs: list[dict]) -> list[dict]:
    """Percentiles over all markers of all runs of a variant (151 markers per run)."""
    out = []
    for v in "ABC":
        rs = [r for r in runs if variant(r) == v]
        for kind, fn in (("probe", probe_lags), ("commit_estimate", commit_visibility)):
            xs = [x for r in rs for x in fn(r)]
            if not xs:
                continue
            out.append(
                {
                    "variant": v,
                    "measure": kind,
                    "runs": len(rs),
                    "markers": len(xs),
                    "p50_s": _s(q(xs, 0.5)),
                    "p95_s": _s(q(xs, 0.95)),
                    "p99_s": _s(q(xs, 0.99)),
                    "max_s": _s(max(xs)),
                    "share_over_20s": sum(x > TARGET_S * 1000 for x in xs) / len(xs),
                }
            )
    return out


def calibration(runs: list[dict]) -> list[dict]:
    """Per run of B and C: probe minus commit-based estimate, per marker (positive: the probe saw it later)."""
    out = []
    for r in runs:
        if variant(r) == "A":
            continue
        trig_est = commit_visibility(r)
        probe = probe_lags(r)
        if len(trig_est) != len(probe):
            continue
        d = [p - e for p, e in zip(probe, trig_est)]
        out.append(
            {
                "variant": variant(r),
                "rep": r["rep"],
                "diff_p50_s": _s(q(d, 0.5)),
                "diff_p05_s": _s(q(d, 0.05)),
                "diff_p95_s": _s(q(d, 0.95)),
                "share_probe_earlier": sum(x < 0 for x in d) / len(d),
            }
        )
    return out


PAIRS = [
    ("live", "probe_p50_s", "C", "B"),
    ("live", "probe_p95_s", "C", "B"),
    ("live", "final_marker_s", "C", "B"),
    ("live", "commit_est_p95_s", "B", "A"),
    ("live", "commit_est_p95_s", "C", "A"),
    ("live", "checkpoint_ms_p50", "B", "A"),
    ("live", "checkpoint_ms_p50", "C", "A"),
    ("live", "bytes_mb_after_stream", "B", "A"),
    ("live", "bytes_mb_after_stream", "C", "A"),
    ("live", "stack_cores", "B", "A"),
    ("live", "stack_cores", "C", "A"),
    ("catchup", "events_per_s", "B", "A"),
    ("catchup", "events_per_s", "C", "A"),
    ("catchup", "events_per_s", "C", "B"),
    ("catchup", "total_with_maintenance_s", "B", "A"),
    ("catchup", "total_with_maintenance_s", "C", "A"),
]


def paired(rows: dict[str, list[dict]]) -> list[dict]:
    """Ratios per repetition (same rep number, same rotation of variant order), then their median and range."""
    out = []
    for mode, key, num, den in PAIRS:
        by = {(r["variant"], r["rep"]): r.get(key) for r in rows[mode]}
        ratios = [
            by[(num, rep)] / by[(den, rep)]
            for (v, rep) in sorted(by)
            if v == num and by.get((den, rep)) and by[(num, rep)] is not None
        ]
        if not ratios:
            continue
        m, lo, hi = spread(ratios)
        out.append(
            {
                "mode": mode,
                "metric": key,
                "ratio": f"{num}/{den}",
                "pairs": len(ratios),
                "median": m,
                "min": lo,
                "max": hi,
                "per_rep": " ".join(f"{x:.2f}" for x in ratios),
            }
        )
    return out


def rejected_attempts(invalid_dir: Path, queue_state: Path) -> list[dict]:
    """Every change-stream attempt at SF0.1 that did not produce a valid run, with its reason."""
    out = []
    for p in sorted(invalid_dir.glob("stream-live-sf0.1-*")) + sorted(
        invalid_dir.glob("stream-catchup-sf0.1-*")
    ):
        if p.suffix == ".json":
            r = json.loads(p.read_text())
            if "-FAILED" in p.name:
                reason = (r.get("error") or "failed").splitlines()[0][:160]
            else:
                reason = "; ".join(validity.judge(r)["reasons"])
        else:
            reason = p.read_text().splitlines()[0][:160]
        out.append({"source": f"results/invalid/{p.name}", "reason": reason})
    if queue_state.exists():
        for a in json.loads(queue_state.read_text())["attempts"]:
            if a["outcome"] != "valid":
                out.append(
                    {
                        "source": f"queue {a['step']} {a['config']} rep{a['rep']} {a['started']}",
                        "reason": f"{a['outcome']}: {a['reason'][:160]}",
                    }
                )
    return out


# ---- charts ------------------------------------------------------------------------------------------------


def _style(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(axis="y", color=GRID, lw=0.6)
    ax.set_axisbelow(True)


def _ecdf(ax, xs, color, label, ls="-"):
    xs = sorted(x / 1000 for x in xs)
    n = len(xs)
    ax.step(xs, [(i + 1) / n for i in range(n)], where="post", color=color, lw=2, ls=ls, label=label)


def chart_visibility(runs: list[dict], out: Path, meta: str) -> None:
    fig, axs = plt.subplots(1, 2, figsize=(11, 4.2), sharey=True)
    ax = axs[0]
    for v in "BC":
        xs = [x for r in runs if variant(r) == v for x in probe_lags(r)]
        n = sum(variant(r) == v for r in runs)
        _ecdf(ax, xs, COLORS[v], f"{NAME[v]} ({n} runs, {len(xs)} markers)")
    ax.set_title("Probe: DuckDB through Polaris sees the marker", fontsize=10, color=INK, loc="left")
    ax = axs[1]
    for v in "ABC":
        xs = [x for r in runs if variant(r) == v for x in commit_visibility(r)]
        n = sum(variant(r) == v for r in runs)
        _ecdf(ax, xs, COLORS[v], f"{NAME[v]} ({n} runs)", ls="-" if v != "B" else "--")
    ax.set_title(
        "Commit-based estimate: first commit after the marker\n(B dashed: the Paimon table, not its Iceberg view)",
        fontsize=10,
        color=INK,
        loc="left",
    )
    for ax in axs:
        _style(ax)
        ax.grid(axis="x", color=GRID, lw=0.6)
        ax.axvline(TARGET_S, color=AXIS, lw=1, ls=":")
        ax.text(TARGET_S, 0.04, " 20 s target", color=INK2, fontsize=7)
        ax.set_xlim(0, 24)
        ax.set_xlabel("seconds from the marker's Kafka timestamp", color=INK2, fontsize=8)
        ax.legend(
            fontsize=7, loc="center right", labelcolor=INK, facecolor="white", edgecolor="none", framealpha=1
        )
    axs[0].set_ylabel("share of markers visible", color=INK2, fontsize=8)
    fig.suptitle(
        "Change stream SF0.1, 500 events/s, 10 s checkpoints: time until a change is visible",
        fontsize=11,
        color=INK,
        x=0.01,
        ha="left",
    )
    fig.text(0.01, 0.01, meta, fontsize=6, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    fig.savefig(out, dpi=140)
    plt.close(fig)


def _dots(ax, x, ys, color, hollow=False, half=0.25):
    xs = [x + (j - (len(ys) - 1) / 2) * 0.06 for j in range(len(ys))]
    ax.scatter(xs, ys, s=36, facecolor="white" if hollow else color, edgecolor=color, lw=1.5, zorder=3)
    m = statistics.median(ys)
    ax.plot([x - half, x + half], [m, m], color=INK, lw=1.2, zorder=2)


def _strip(ax, rows, key, title, unit, scale=1.0, hollow_key=None):
    """One column per variant. With hollow_key, a second metric is drawn hollow to the right of the first."""
    for i, v in enumerate("ABC"):
        ys = [r[key] * scale for r in rows if r["variant"] == v and r.get(key) is not None]
        hs = [r[hollow_key] * scale for r in rows if hollow_key and r["variant"] == v and r.get(hollow_key)]
        off = 0.17 if hs and ys else 0.0
        if ys:
            _dots(ax, i - off, ys, COLORS[v], half=0.25 if not off else 0.13)
        if hs:
            _dots(ax, i + off, hs, COLORS[v], hollow=True, half=0.25 if not off else 0.13)
    ax.set_xticks(range(3), ["A\nPaimon", "B\nPaimon + Iceberg", "C\nIceberg"], fontsize=8)
    ax.set_xlim(-0.6, 2.6)
    ax.set_ylim(bottom=0)
    ax.set_title(title, fontsize=9, color=INK, loc="left")
    ax.set_ylabel(unit, color=INK2, fontsize=8)
    _style(ax)


def chart_runs(live: list[dict], catch: list[dict], out: Path, meta: str) -> None:
    fig, axs = plt.subplots(2, 3, figsize=(13, 7.5))
    _strip(
        axs[0][0],
        live,
        "probe_p95_s",
        "Visibility p95 per run: filled = probe (B, C),\nhollow = commit-based estimate (A has only this)",
        "s",
        hollow_key="commit_est_p95_s",
    )
    axs[0][0].axhline(TARGET_S, color=AXIS, lw=1, ls=":")
    axs[0][0].set_ylim(0, TARGET_S + 2)
    axs[0][0].text(2.55, TARGET_S, "20 s target", color=INK2, fontsize=7, ha="right", va="bottom")
    _strip(axs[0][1], live, "checkpoint_ms_p95", "Checkpoint end to end, p95 per run (live)", "ms")
    _strip(axs[0][2], live, "commit_ms_p95", "Commit per table and checkpoint, p95 per run (live)", "ms")
    _strip(axs[1][0], live, "bytes_mb_after_stream", "Bytes on RustFS after the live stream", "MB")
    _strip(axs[1][1], catch, "events_per_s", "Catch-up throughput (150,000-event backlog)", "events/s")
    _strip(axs[1][2], catch, "total_with_maintenance_s", "Catch-up job plus maintenance", "s")
    fig.suptitle(
        "Change stream SF0.1, valid runs only: each dot is one run, the bar is the median",
        fontsize=11,
        color=INK,
        x=0.01,
        ha="left",
    )
    fig.text(0.01, 0.005, meta, fontsize=6, color=INK2)
    fig.tight_layout(rect=(0, 0.02, 1, 0.97))
    fig.savefig(out, dpi=140)
    plt.close(fig)


# ---- markdown ----------------------------------------------------------------------------------------------


def _f(x, nd=1):
    if x is None:
        return "n/a"
    return f"{x:,.{nd}f}"


def _mmm(rows, v, key, nd=1):
    m, lo, hi = spread([r.get(key) for r in rows if r["variant"] == v])
    if m is None:
        return "n/a"
    return f"{_f(m, nd)} ({_f(lo, nd)} to {_f(hi, nd)})"


def markdown(live, catch, pool, cal, pairs, rejected) -> str:
    L = []
    L.append("#### Visibility, pooled over all markers of the valid runs (seconds)\n")
    L.append("| Variant | Measure | Runs | Markers | p50 | p95 | p99 | max | over 20 s |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    for p in pool:
        L.append(
            f"| {NAME[p['variant']]} | {p['measure'].replace('_', ' ')} | {p['runs']} | {p['markers']} | "
            f"{_f(p['p50_s'])} | {_f(p['p95_s'])} | {_f(p['p99_s'])} | {_f(p['max_s'])} | "
            f"{p['share_over_20s'] * 100:.1f} % |"
        )
    L.append("\n#### Live runs: median of the runs (min to max)\n")
    keys = [
        ("probe_p50_s", "Visibility p50, probe (s)", 1),
        ("probe_p95_s", "Visibility p95, probe (s)", 1),
        ("probe_p99_s", "Visibility p99, probe (s)", 1),
        ("final_marker_s", "Last marker visible after (s)", 1),
        ("commit_est_p50_s", "Visibility p50, commit-based estimate (s)", 1),
        ("commit_est_p95_s", "Visibility p95, commit-based estimate (s)", 1),
        ("checkpoint_ms_p50", "Checkpoint end to end p50 (ms)", 0),
        ("checkpoint_ms_p95", "Checkpoint end to end p95 (ms)", 0),
        ("checkpoint_ms_p99", "Checkpoint end to end p99 (ms)", 0),
        ("commit_ms_p50", "Commit per table p50 (ms)", 0),
        ("commit_ms_p95", "Commit per table p95 (ms)", 0),
        ("commit_ms_p99", "Commit per table p99 (ms)", 0),
        ("iceberg_publish_ms_p50", "B: Iceberg publish after Paimon commit p50 (ms)", 0),
        ("polaris_commit_ms_p50", "Polaris commit request p50 (ms)", 0),
        ("stack_cores", "Stack CPU, average cores", 2),
        ("files_after_stream", "Files on RustFS after the stream", 0),
        ("data_mb_after_stream", "Data MB after the stream", 1),
        ("metadata_mb_after_stream", "Metadata MB after the stream", 1),
        ("iceberg_live_delete_files", "C: live delete files at the end (orders + lineitem)", 0),
        ("duckdb_read_orders_s", "DuckDB read of orders after the stream (s)", 2),
        ("duckdb_read_lineitem_s", "DuckDB read of lineitem after the stream (s)", 2),
    ]
    L.append("| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |")
    L.append("|---|---|---|---|")
    L.append(f"| Valid runs | {' | '.join(str(sum(r['variant'] == v for r in live)) for v in 'ABC')} |")
    for k, label, nd in keys:
        L.append(f"| {label} | {' | '.join(_mmm(live, v, k, nd) for v in 'ABC')} |")
    L.append("\n#### Catch-up runs: median of the runs (min to max)\n")
    ckeys = [
        ("events_per_s", "Throughput (events/s)", 0),
        ("job_s", "Stream job (s)", 1),
        ("checkpoints", "Checkpoints in the job", 0),
        ("commit_ms_p95", "Commit per table p95 (ms)", 0),
        ("stack_cores", "Stack CPU, average cores", 2),
        ("duckdb_read_lineitem_s", "DuckDB read of lineitem after the stream (s)", 2),
        ("duckdb_read_lineitem_after_maint_s", "DuckDB read of lineitem after maintenance (s)", 2),
        ("maint_compaction_s", "Maintenance: compaction (s)", 1),
        ("maint_expire_s", "Maintenance: expire snapshots (s)", 1),
        ("total_with_maintenance_s", "Stream job plus maintenance (s)", 1),
        ("files_after_stream", "Files after the stream", 0),
        ("files_after_maintenance", "Files after maintenance", 0),
        ("bytes_mb_after_stream", "MB after the stream", 1),
        ("bytes_mb_after_maintenance", "MB after maintenance", 1),
    ]
    L.append("| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |")
    L.append("|---|---|---|---|")
    L.append(f"| Valid runs | {' | '.join(str(sum(r['variant'] == v for r in catch)) for v in 'ABC')} |")
    for k, label, nd in ckeys:
        L.append(f"| {label} | {' | '.join(_mmm(catch, v, k, nd) for v in 'ABC')} |")
    ver = all(r["verified_after_stream"] and r["verified_after_maintenance"] for r in catch)
    L.append(
        f"\nAll catch-up runs verified after the stream and after maintenance: {'yes' if ver else 'NO'}."
    )
    L.append("\n#### Paired ratios (same repetition number, same rotation of variant order)\n")
    L.append("| Block | Metric | Ratio | Pairs | Median | Min | Max | Per repetition |")
    L.append("|---|---|---|---|---|---|---|---|")
    for p in pairs:
        L.append(
            f"| {p['mode']} | {p['metric']} | {p['ratio']} | {p['pairs']} | {p['median']:.2f} | "
            f"{p['min']:.2f} | {p['max']:.2f} | {p['per_rep']} |"
        )
    L.append("\n#### Probe minus commit-based estimate, per run (seconds)\n")
    L.append("| Variant | Rep | p05 | p50 | p95 | Probe earlier than estimate |")
    L.append("|---|---|---|---|---|---|")
    for c in cal:
        L.append(
            f"| {c['variant']} | {c['rep']} | {_f(c['diff_p05_s'])} | {_f(c['diff_p50_s'])} | "
            f"{_f(c['diff_p95_s'])} | {c['share_probe_earlier'] * 100:.0f} % |"
        )
    L.append("\n#### Attempts that did not produce a valid run (change stream, SF0.1)\n")
    L.append("| Attempt | Reason |")
    L.append("|---|---|")
    for x in rejected:
        L.append(f"| `{x['source']}` | {x['reason'].replace('|', '/')} |")
    return "\n".join(L) + "\n"


def render(runs_dir: Path, out_dir: Path) -> None:
    runs, rejected_now = load_valid(runs_dir)
    if not runs:
        return
    live_runs = [r for r in runs if r["mode"] == "live" and r["spec"]["checkpoint_s"] == 10]
    catch_runs = [r for r in runs if r["mode"] == "catchup"]
    live = [live_row(r) for r in live_runs]
    catch = [catchup_row(r) for r in catch_runs]
    pool = pooled(live_runs)
    cal = calibration(live_runs)
    pairs = paired({"live": live, "catchup": catch})
    rejected = rejected_attempts(out_dir / "invalid", out_dir / "queue" / "state.json")
    rejected += [{"source": f"results/runs/{n}", "reason": "; ".join(rs)} for n, rs in rejected_now]
    write_csv(out_dir / "phase2_live_runs.csv", live)
    write_csv(out_dir / "phase2_catchup_runs.csv", catch)
    write_csv(out_dir / "phase2_visibility_pooled.csv", pool)
    write_csv(out_dir / "phase2_probe_vs_estimate.csv", cal)
    write_csv(out_dir / "phase2_paired_ratios.csv", pairs)
    write_csv(out_dir / "phase2_rejected_attempts.csv", rejected)
    meta = (
        f"valid runs only (frozen rule: {validity.RULE_VERSION}); SF0.1, 150,000 events, 2 GB task manager, "
        "parallelism 2, RustFS on local NVMe, one shared arm64 laptop"
    )
    chart_visibility(live_runs, out_dir / "phase2_visibility.png", meta)
    chart_runs(live, catch, out_dir / "phase2_runs.png", meta)
    (out_dir / "phase2_summary.md").write_text(markdown(live, catch, pool, cal, pairs, rejected))
