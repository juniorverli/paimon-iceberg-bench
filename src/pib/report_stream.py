"""Phase 2 aggregation and charts: write-path cost of the change stream per variant and checkpoint interval."""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from .report import COLORS, med, run_meta, write_csv  # noqa: E402


def load(runs_dir: Path) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted(runs_dir.glob("stream-*.json"))]


def pct(xs: list[float], q: float):
    xs = sorted(x for x in xs if x is not None)
    return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))] if xs else None


def label(spec: dict) -> str:
    v = spec["variant"]
    return v if v == "C" else f"{v} fc={spec['fc_delta_commits'] or 'default'}"


def summarize_run(r: dict) -> dict:
    spec = r["spec"]
    commits = [c for c in r["commits"] if c["type"] in ("paimon_commit", "iceberg_commit")]
    data_commits = [c for c in commits if c["duration_ms"] > 0 or c["type"] == "iceberg_commit"]
    dur = [c["duration_ms"] for c in data_commits]
    pub = [c["publish_ms"] for c in commits if c.get("publish_ms") is not None]
    pol = [p["duration_ms"] for p in r["polaris"] if p["type"] == "polaris_commit"]
    ice = [c for c in commits if c["type"] == "iceberg_commit"]
    ck = [h["e2e_ms"] for h in r["checkpoints"]["history"] if h["status"] == "COMPLETED"]
    lay = r["layout_after_stream_total"]
    row = {
        "mode": r["mode"],
        "sf": spec["sf"],
        "variant": spec["variant"],
        "fc": spec["fc_delta_commits"],
        "checkpoint_s": spec["checkpoint_s"],
        "rep": r["rep"],
        "events": r["n_events"],
        "rate": r["rate"],
        "job_s": r["throughput"]["job_duration_s"],
        "events_per_s": r["throughput"]["events_per_s"],
        "drain_after_replay_s": r["throughput"]["drain_after_replay_s"],
        "checkpoints_completed": len(ck),
        "checkpoint_e2e_ms_median": med(ck),
        "checkpoint_e2e_ms_p95": pct(ck, 0.95),
        "commits": len(data_commits),
        "commit_ms_median": med(dur),
        "commit_ms_p95": pct(dur, 0.95),
        "commit_ms_max": max(dur) if dur else None,
        "iceberg_publish_ms_median": med(pub),
        "iceberg_publish_ms_p95": pct(pub, 0.95),
        "polaris_commit_ms_median": med(pol),
        "polaris_commits": len(pol),
        "iceberg_data_files_added": sum(c.get("data_files", 0) for c in ice) or None,
        "iceberg_delete_files_added": sum(c.get("delete_files", 0) for c in ice) if ice else None,
        "iceberg_delete_bytes_added": sum(c.get("delete_bytes", 0) for c in ice) if ice else None,
        "snapshots_orders": (r.get("paimon_snapshots") or r.get("iceberg_snapshots") or {}).get("orders"),
        "files_after_stream": lay["files"],
        "bytes_after_stream": lay["bytes"],
        "interference": r["interference"],
        "verify_before": r["verify_before_maintenance"]["all_ok"],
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
        row["verify_after"] = r["verify_after_maintenance"]["all_ok"]
    return row


def _series(ax, rows, key, ylabel, title):
    by = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r.get(key) is not None:
            by[label_of(r)][r["checkpoint_s"]].append(r[key])
    for i, (lab, d) in enumerate(sorted(by.items())):
        xs = sorted(d)
        ax.plot(
            xs,
            [statistics.median(d[x]) for x in xs],
            marker="o",
            label=lab,
            color=COLORS[lab[0]],
            alpha=1 - 0.18 * (i % 3),
        )
    ax.set_xscale("log")
    ax.set_xticks([10, 60, 300], ["10", "60", "300"])
    ax.set_xlabel("checkpoint interval (s)")
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=10)
    ax.legend(frameon=False, fontsize=7)


def label_of(row: dict) -> str:
    return row["variant"] if row["variant"] == "C" else f"{row['variant']} fc={row['fc'] or 'default'}"


def render(runs_dir: Path, out_dir: Path) -> None:
    runs = load(runs_dir)
    if not runs:
        return
    rows = [summarize_run(r) for r in runs]
    write_csv(out_dir / "stream_runs.csv", rows)
    meta = run_meta([runs[0]])
    live = [r for r in rows if r["mode"] == "live"]
    catch = [r for r in rows if r["mode"] == "catchup"]
    if catch:
        fig, ax = plt.subplots(figsize=(6, 4))
        by = defaultdict(list)
        for r in catch:
            by[label_of(r)].append(r["events_per_s"])
        for i, (lab, v) in enumerate(sorted(by.items())):
            m = statistics.median(v)
            ax.bar(i, m, yerr=[[m - min(v)], [max(v) - m]], color=COLORS[lab[0]], capsize=3)
        ax.set_xticks(range(len(by)), sorted(by), fontsize=8)
        ax.set_ylabel("events / second (sustained, Kafka backlog drain)")
        ax.set_title("Change-stream write throughput")
        fig.text(0.01, 0.01, meta, fontsize=6, color="#555")
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.savefig(out_dir / "stream_throughput.png", dpi=140)
        plt.close(fig)
    if live:
        fig, axs = plt.subplots(2, 3, figsize=(14, 7))
        _series(axs[0][0], live, "commit_ms_median", "ms (median per commit)", "Commit duration")
        _series(axs[0][1], live, "snapshots_orders", "snapshots (orders table)", "Snapshots created")
        _series(axs[0][2], live, "files_after_stream", "objects on RustFS", "Files after stream (all tables)")
        _series(axs[1][0], live, "bytes_after_stream", "bytes", "Bytes after stream")
        _series(axs[1][1], live, "checkpoint_e2e_ms_median", "ms", "Checkpoint end-to-end duration")
        _series(
            axs[1][2],
            live,
            "iceberg_publish_ms_median",
            "ms (median)",
            "B: Iceberg publish after Paimon commit",
        )
        fig.text(0.01, 0.005, meta, fontsize=6, color="#555")
        fig.tight_layout(rect=(0, 0.02, 1, 1))
        fig.savefig(out_dir / "stream_sweep.png", dpi=140)
        plt.close(fig)
        mrows = [r for r in live if r.get("maint_compaction_s") is not None]
        if mrows:
            fig, ax = plt.subplots(figsize=(8, 4))
            by = defaultdict(list)
            for r in mrows:
                by[(label_of(r), r["checkpoint_s"])].append(r["maint_compaction_s"])
            labs = sorted(by)
            ax.bar(
                range(len(labs)),
                [statistics.median(by[k]) for k in labs],
                color=[COLORS[k[0][0]] for k in labs],
            )
            ax.set_xticks(range(len(labs)), [f"{a}\nckpt {b}s" for a, b in labs], fontsize=7)
            ax.set_ylabel("seconds (full compaction / rewrite_data_files)")
            ax.set_title("Cost of a full compaction after the stream")
            fig.text(0.01, 0.01, meta, fontsize=6, color="#555")
            fig.tight_layout(rect=(0, 0.03, 1, 1))
            fig.savefig(out_dir / "stream_maintenance.png", dpi=140)
            plt.close(fig)
