"""Phase 2 aggregation and charts: write-path cost of the change stream per variant and checkpoint interval."""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from . import config  # noqa: E402
from .report import COLORS, med, run_meta, write_csv  # noqa: E402

READER_OF = {"A": "flink-paimon", "B": "duckdb", "C": "duckdb"}


def load(runs_dir: Path) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted(runs_dir.glob("stream-*.json"))]


def pct(xs: list[float], q: float):
    xs = sorted(x for x in xs if x is not None)
    return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))] if xs else None


def config_label(variant: str, fc: int | None) -> str:
    if variant == "C":
        return "C: Iceberg"
    return f"{variant}: Paimon{' + Iceberg view' if variant == 'B' else ''}, fc={fc if fc else 'default'}"


def commit_durations(r: dict) -> list[float]:
    """One duration per (table, checkpoint) commit. Paimon: 'Ready to commit' to the last snapshot of that commit
    (APPEND and, if any, COMPACT). Iceberg: the committer's own 'Committed ... in N ms'."""
    by_commit: dict[tuple, float] = {}
    for c in r["commits"]:
        if c["type"] == "paimon_commit":
            k = (c["table"], c.get("identifier", c["snapshot"]))
            by_commit[k] = max(by_commit.get(k, 0.0), c["duration_ms"])
        elif c["type"] == "iceberg_commit":
            by_commit[(c["table"], c["checkpoint"])] = c["duration_ms"]
    return list(by_commit.values())


def last_iceberg(r: dict, table: str) -> dict:
    snaps = r.get("snapshots", {}).get(table, {}).get("iceberg") or []
    return snaps[-1] if snaps else {}


def summarize_run(r: dict) -> dict:
    spec = r["spec"]
    dur = commit_durations(r)
    pub = [c["publish_ms"] for c in r["commits"] if c.get("publish_ms") is not None]
    pol = [p["duration_ms"] for p in r["polaris"] if p["type"] == "polaris_commit"]
    ice = [c for c in r["commits"] if c["type"] == "iceberg_commit"]
    ck = [h["e2e_ms"] for h in r["checkpoints"]["history"] if h["status"] == "COMPLETED"]
    lay = r["layout_after_stream"]
    kinds: dict[str, int] = defaultdict(int)
    for role in lay.values():
        for kind, v in role.items():
            kinds[kind] += v["files"]
    snaps = r.get("snapshots", {})
    commit_lags = [
        s["lag_ms"]
        for t in config.STREAMED_TABLES
        for s in (snaps.get(t, {}).get("paimon") or snaps.get(t, {}).get("iceberg") or [])
        if s.get("lag_ms") is not None
    ]
    vis = r.get("visibility") or {}
    small = r.get("small_data_files", {})
    row = {
        "mode": r["mode"],
        "sf": spec["sf"],
        "variant": spec["variant"],
        "fc": spec["fc_delta_commits"],
        "config": config_label(spec["variant"], spec["fc_delta_commits"]),
        "checkpoint_s": spec["checkpoint_s"],
        "rep": r["rep"],
        "events": r["n_events"],
        "rate": r["rate"],
        "job_s": r["throughput"]["job_duration_s"],
        "events_per_s": r["throughput"]["events_per_s"],
        "drain_after_replay_s": r["throughput"]["drain_after_replay_s"],
        "checkpoints_completed": len(ck),
        "checkpoint_ms_median": med(ck),
        "checkpoint_ms_p95": pct(ck, 0.95),
        "commits": len(dur),
        "commit_ms_median": med(dur),
        "commit_ms_p95": pct(dur, 0.95),
        "commit_ms_max": max(dur) if dur else None,
        "commit_lag_ms_median": med(commit_lags),
        "iceberg_publish_ms_median": med(pub),
        "iceberg_publish_ms_p95": pct(pub, 0.95),
        "polaris_commits": len(pol),
        "polaris_commit_ms_median": med(pol),
        "polaris_commit_ms_p95": pct(pol, 0.95),
        "iceberg_delete_files_committed": sum(c.get("delete_files", 0) for c in ice) if ice else None,
        "snapshots_orders": len(
            snaps.get("orders", {}).get("paimon") or snaps.get("orders", {}).get("iceberg") or []
        ),
        "iceberg_snapshots_orders": len(snaps.get("orders", {}).get("iceberg") or []) or None,
        "data_files": sum(v["data_files"] for v in small.values()),
        "small_data_files": sum(v["small"] for v in small.values()),
        "metadata_files": sum(v for k, v in kinds.items() if k != "data"),
        "files_total": r["layout_after_stream_total"]["files"],
        "bytes_total": r["layout_after_stream_total"]["bytes"],
        "iceberg_live_data_files": sum(
            last_iceberg(r, t).get("total-data-files", 0) for t in config.STREAMED_TABLES
        )
        or None,
        "iceberg_live_delete_files": sum(
            last_iceberg(r, t).get("total-delete-files", 0) for t in config.STREAMED_TABLES
        )
        if spec["variant"] != "A"
        else None,
        "visible_lag_ms_median": (vis.get("summary") or {}).get("median"),
        "visible_lag_ms_p95": (vis.get("summary") or {}).get("p95"),
        "visible_lag_ms_max": (vis.get("summary") or {}).get("max"),
        "markers_not_visible": vis.get("not_visible"),
        "markers": vis.get("markers"),
        "foreign_cores": r["cpu"]["foreign_cores"],
        "psi_memory_full": r["cpu"].get("psi", {}).get("memory_full"),
        "interference": r["interference"],
        "verified": r["verify"]["all_ok"],
        # B only: does the Iceberg view (read by DuckDB) show the final state at the end of the stream?
        "iceberg_view_final": (r.get("iceberg_view_check") or {}).get("all_ok"),
    }
    m = r.get("maintenance")
    if m:
        row["maint_compaction_s"] = sum(
            v for k, v in m.items() if k.startswith("full_compaction") and isinstance(v, (int, float))
        ) or (
            sum(m["rewrite_data_files_s"].values())
            if isinstance(m.get("rewrite_data_files_s"), dict)
            else None
        )
        row["maint_expire_s"] = m.get("expire_snapshots_s")
        row["maint_orphans_s"] = m.get("remove_orphan_files_s")
        row["files_after_maintenance"] = r["layout_after_maintenance_total"]["files"]
        row["bytes_after_maintenance"] = r["layout_after_maintenance_total"]["bytes"]
        row["verified_after_maintenance"] = r["verify_after_maintenance"]["all_ok"]
    return row


def cross_check(runs: list[dict]) -> list[dict]:
    """Every run that replayed the same events must end with identical per-table row counts and checksums.

    Groups runs by (mode, sf, stream, events); within a group compares each table's checksum as read back by
    each run's reader. Returns one row per (group, table); `equal` is False on any difference.
    """
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in runs:
        groups[
            (r["mode"], r["spec"]["sf"], r.get("stream_id") or json.dumps(r["stream"]), r["n_events"])
        ].append(r)
    out = []
    for (mode, sf, sid, n), rs in sorted(groups.items()):
        for t in config.TABLES:
            seen = {}
            for r in rs:
                for reader, res in r["verify"].items():
                    if isinstance(res, dict) and isinstance(res.get(t), dict):
                        seen[f"{r['run_id']}#{r['rep']}/{reader}"] = tuple(res[t].get("fingerprint") or ())
            values = set(seen.values())
            out.append(
                {
                    "mode": mode,
                    "sf": sf,
                    "stream": sid,
                    "events": n,
                    "table": t,
                    "runs": len(rs),
                    "reads": len(seen),
                    "equal": len(values) == 1 and () not in values,
                    "row_count": next(iter(values))[0] if len(values) == 1 and () not in values else None,
                }
            )
    return out


def group_stats(rows: list[dict], key: str) -> dict[tuple, tuple[float, float, float]]:
    """{(config, checkpoint_s): (median, min, max)} of `key` over repetitions."""
    by: dict[tuple, list[float]] = defaultdict(list)
    for r in rows:
        if r.get(key) is not None:
            by[(r["config"], r["checkpoint_s"])].append(r[key])
    return {k: (statistics.median(v), min(v), max(v)) for k, v in by.items()}


def summary_table(rows: list[dict], keys: list[str]) -> list[dict]:
    out = []
    configs = sorted({(r["mode"], r["config"], r["checkpoint_s"]) for r in rows})
    for mode, cfg, ck in configs:
        rs = [r for r in rows if (r["mode"], r["config"], r["checkpoint_s"]) == (mode, cfg, ck)]
        row = {"mode": mode, "config": cfg, "checkpoint_s": ck, "runs": len(rs)}
        for k in keys:
            vals = [r[k] for r in rs if r.get(k) is not None]
            row[f"{k}_median"] = statistics.median(vals) if vals else None
            row[f"{k}_min"] = min(vals) if vals else None
            row[f"{k}_max"] = max(vals) if vals else None
        row["verified"] = all(r["verified"] for r in rs)
        row["interference_runs"] = sum(bool(r["interference"]) for r in rs)
        out.append(row)
    return out


SWEEP_KEYS = [
    "commit_ms_median",
    "checkpoint_ms_median",
    "polaris_commit_ms_median",
    "iceberg_publish_ms_median",
    "snapshots_orders",
    "data_files",
    "small_data_files",
    "metadata_files",
    "bytes_total",
    "visible_lag_ms_median",
    "visible_lag_ms_max",
    "commit_lag_ms_median",
]
CATCHUP_KEYS = [
    "events_per_s",
    "job_s",
    "commit_ms_median",
    "checkpoint_ms_median",
    "polaris_commit_ms_median",
]


def _color(cfg: str) -> str:
    return COLORS[cfg[0]]


def _style(cfg: str) -> str:
    return "--" if "fc=5" in cfg or "default" in cfg and cfg.startswith("B") else "-"


def _sweep_panel(ax, rows, key, ylabel, title, scale=1.0, log=False):
    st = group_stats(rows, key)
    for cfg in sorted({k[0] for k in st}):
        xs = sorted(ck for c, ck in st if c == cfg)
        m = [st[(cfg, x)][0] * scale for x in xs]
        lo = [(st[(cfg, x)][0] - st[(cfg, x)][1]) * scale for x in xs]
        hi = [(st[(cfg, x)][2] - st[(cfg, x)][0]) * scale for x in xs]
        ax.errorbar(xs, m, yerr=[lo, hi], marker="o", ls=_style(cfg), color=_color(cfg), label=cfg, capsize=3)
    ax.set_xscale("log")
    ax.set_xticks([10, 60, 300], ["10", "60", "300"])
    ax.set_xlabel("checkpoint interval (s)")
    ax.set_ylabel(ylabel)
    if log:
        ax.set_yscale("log")
    ax.set_title(title, fontsize=10)


def render(runs_dir: Path, out_dir: Path) -> None:
    runs = load(runs_dir)
    if not runs:
        return
    rows = [summarize_run(r) for r in runs]
    write_csv(out_dir / "stream_runs.csv", rows)
    checks = cross_check(runs)
    write_csv(out_dir / "stream_correctness.csv", checks)
    meta = run_meta([runs[0]])
    live = [r for r in rows if r["mode"] == "live"]
    catch = [r for r in rows if r["mode"] == "catchup"]
    if catch:
        write_csv(out_dir / "stream_catchup_summary.csv", summary_table(catch, CATCHUP_KEYS))
        fig, ax = plt.subplots(figsize=(7, 4))
        st = group_stats(catch, "events_per_s")
        labs = sorted(st)
        for i, k in enumerate(labs):
            m, lo, hi = st[k]
            ax.bar(i, m, yerr=[[m - lo], [hi - m]], color=_color(k[0]), capsize=3)
        ax.set_xticks(range(len(labs)), [k[0].replace(", ", "\n") for k in labs], fontsize=7)
        ax.set_ylabel("events / second (median, min-max)")
        ax.set_title(
            f"Change stream: sustained write throughput (Kafka backlog drain, checkpoint {labs[0][1]} s)"
        )
        fig.text(0.01, 0.01, meta, fontsize=6, color="#555")
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.savefig(out_dir / "stream_throughput.png", dpi=140)
        plt.close(fig)
    if live:
        write_csv(out_dir / "stream_sweep_summary.csv", summary_table(live, SWEEP_KEYS))
    # the sweep charts compare checkpoint intervals; with one interval they say nothing (see phase2_*.png)
    if len({r["checkpoint_s"] for r in live}) > 1:
        fig, axs = plt.subplots(2, 3, figsize=(15, 8))
        _sweep_panel(axs[0][0], live, "commit_ms_median", "ms (median per commit)", "Commit duration")
        _sweep_panel(
            axs[0][1], live, "checkpoint_ms_median", "ms (median)", "Checkpoint duration (end to end)"
        )
        _sweep_panel(
            axs[0][2], live, "polaris_commit_ms_median", "ms (median)", "Polaris commit request (B, C)"
        )
        _sweep_panel(axs[1][0], live, "snapshots_orders", "snapshots (orders)", "Snapshots written", log=True)
        _sweep_panel(axs[1][1], live, "small_data_files", "files < 1 MiB", "Small data files", log=True)
        _sweep_panel(axs[1][2], live, "bytes_total", "MB", "Bytes on RustFS after the stream", scale=1e-6)
        axs[0][0].legend(frameon=False, fontsize=7)
        fig.text(0.01, 0.005, meta, fontsize=6, color="#555")
        fig.tight_layout(rect=(0, 0.02, 1, 1))
        fig.savefig(out_dir / "stream_sweep.png", dpi=140)
        plt.close(fig)
        fig, axs = plt.subplots(1, 2, figsize=(12, 4))
        _sweep_panel(
            axs[0],
            live,
            "visible_lag_ms_median",
            "seconds",
            "Change visible to an Iceberg reader: median",
            1e-3,
            log=True,
        )
        _sweep_panel(
            axs[1],
            live,
            "visible_lag_ms_max",
            "seconds",
            "Change visible to an Iceberg reader: worst",
            1e-3,
            log=True,
        )
        axs[0].legend(frameon=False, fontsize=7)
        fig.text(0.01, 0.01, meta, fontsize=6, color="#555")
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.savefig(out_dir / "stream_visibility.png", dpi=140)
        plt.close(fig)
    bad = [c for c in checks if not c["equal"]]
    if bad:
        raise AssertionError(f"variants disagree after the same input: {bad[:5]}")
