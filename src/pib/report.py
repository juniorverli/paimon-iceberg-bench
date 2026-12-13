"""Aggregate run JSON files into CSV tables and matplotlib charts (median with min/max spread)."""

from __future__ import annotations

import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from . import config

# first three slots of the dataviz reference palette (they validate all-pairs for colour-vision deficiency)
COLORS = {"A": "#257de0", "B": "#f47230", "C": "#00b894"}
LABEL = config.VARIANT_LABELS


def load(runs_dir: Path, prefix: str) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted(runs_dir.glob(f"{prefix}*.json"))]


def phases(job: dict) -> dict:
    """Split a batch job (seconds): read, write, commit tail, finalize.

    Batch jobs use blocking exchanges, so the source operator ends before the writer starts. read = job start to
    source end; write = source end to writer end (0 for tiny tables where Flink chains writer and committer);
    commit tail = writer (or source) end to committer end; finalize = the rest.
    """
    vs = job["vertices"]
    t0 = job["start_ms"]
    src_end = max((v["end_ms"] for v in vs if v["role"] == "source"), default=t0)
    w_end = max((v["end_ms"] for v in vs if v["role"] == "writer"), default=src_end)
    c_end = max((v["end_ms"] for v in vs if v["role"] == "committer"), default=w_end)
    end = job["end_ms"]
    return {
        "read_s": max(0, src_end - t0) / 1000,
        "write_s": max(0, w_end - src_end) / 1000,
        "commit_tail_s": max(0, c_end - max(w_end, src_end)) / 1000,
        "finalize_s": max(0, end - max(c_end, w_end, src_end)) / 1000,
    }


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def spread(xs):
    xs = [x for x in xs if x is not None]
    return (min(xs), max(xs)) if xs else (None, None)


def bulk_tables(runs: list[dict]) -> list[dict]:
    rows = []
    for r in runs:
        for t, j in r["tables"].items():
            src = next((v for v in j["vertices"] if v["role"] == "source"), None)
            n = src["read_records"] if src else None
            ph = phases(j)
            rows.append(
                {
                    "sf": r["spec"]["sf"],
                    "variant": r["spec"]["variant"],
                    "rep": r["rep"],
                    "table": t,
                    "rows": n,
                    "job_s": j["duration_ms"] / 1000,
                    "rows_per_s": (n / (j["duration_ms"] / 1000)) if n else None,
                    **ph,
                    **{f"{v['role']}_ms": v["duration_ms"] for v in j["vertices"]},
                }
            )
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)


def bulk_summary(runs: list[dict]) -> list[dict]:
    groups = defaultdict(list)
    for r in runs:
        groups[(r["spec"]["sf"], r["spec"]["variant"])].append(r)
    out = []
    for (sf, v), rs in sorted(groups.items()):
        total_rows = [
            sum(
                (next((x["read_records"] for x in j["vertices"] if x["role"] == "source"), 0) or 0)
                for j in r["tables"].values()
            )
            for r in rs
        ]
        job_s = [r["job_seconds_sum"] for r in rs]
        commit = [
            c["duration_ms"]
            for r in rs
            for c in r["commits"]
            if c["type"] in ("paimon_commit", "iceberg_commit") and c["duration_ms"] > 0
        ]
        publish = [c["publish_ms"] for r in rs for c in r["commits"] if c.get("publish_ms") is not None]
        polaris = [p["duration_ms"] for r in rs for p in r["polaris"] if p["type"] == "polaris_commit"]
        out.append(
            {
                "sf": sf,
                "variant": v,
                "runs": len(rs),
                "rows_total": total_rows[0],
                "job_seconds_sum_median": med(job_s),
                "job_seconds_sum_min": spread(job_s)[0],
                "job_seconds_sum_max": spread(job_s)[1],
                "makespan_s_median": med([r["makespan_s"] for r in rs]),
                "insert_wall_s_median": med([r["insert_wall_s"] for r in rs]),
                "rows_per_s_median": med([n / s for n, s in zip(total_rows, job_s, strict=True)]),
                "files": med([r["layout_total"]["files"] for r in rs]),
                "bytes": med([r["layout_total"]["bytes"] for r in rs]),
                "commit_ms_median": med(commit),
                "commit_ms_max": max(commit) if commit else None,
                "iceberg_publish_ms_median": med(publish),
                "polaris_commit_ms_median": med(polaris),
                "verified": all(r.get("verify", {}).get("all_ok") for r in rs),
                "interference_runs": sum(bool(r["interference"]) for r in rs),
                "tm_process_mb": med([tm_mb(r) for r in rs]),
                "psi_memory_some_max": max(
                    (r["cpu"].get("psi", {}).get("memory_some", 0) for r in rs), default=None
                ),
                "foreign_cores_max": max(r["cpu"]["foreign_cores"] for r in rs),
            }
        )
    return out


def tm_mb(r: dict) -> float | None:
    cfg = r.get("flink_tm") or []
    return sum(c.get("totalProcessMemory", 0) for c in cfg) / 2**20 if cfg else None


def paired_ratios(runs: list[dict], ref: str = "A") -> list[dict]:
    """Per scale factor and repetition: each variant's write time divided by the reference variant's in the same
    repetition (runs of one repetition are back to back, so they share the host's state more than runs far apart)."""
    by = {(r["spec"]["sf"], r["rep"], r["spec"]["variant"]): r["job_seconds_sum"] for r in runs}
    out = []
    for (sf, rep, v), secs in sorted(by.items()):
        base = by.get((sf, rep, ref))
        if v != ref and base:
            out.append({"sf": sf, "rep": rep, "variant": v, "reference": ref, "ratio": secs / base})
    return out


def overlap(a: tuple[float, float], b: tuple[float, float]) -> bool:
    return a[0] <= b[1] and b[0] <= a[1]


def ranking_note(summary: list[dict]) -> list[str]:
    """For each scale factor: which pairs of variants have non-overlapping write-time ranges (min-max)."""
    notes = []
    for sf in sorted({s["sf"] for s in summary}):
        rows = {s["variant"]: s for s in summary if s["sf"] == sf}
        for a, b in (("A", "B"), ("A", "C"), ("B", "C")):
            if a in rows and b in rows:
                ra = (rows[a]["job_seconds_sum_min"], rows[a]["job_seconds_sum_max"])
                rb = (rows[b]["job_seconds_sum_min"], rows[b]["job_seconds_sum_max"])
                if overlap(ra, rb):
                    notes.append(
                        f"SF{sf:g}: {a} and {b} overlap ({ra[0]:.1f}-{ra[1]:.1f} s vs {rb[0]:.1f}-{rb[1]:.1f} s): no ranking"
                    )
                else:
                    faster = a if ra[1] < rb[0] else b
                    notes.append(
                        f"SF{sf:g}: {a} and {b} do not overlap ({ra[0]:.1f}-{ra[1]:.1f} s vs {rb[0]:.1f}-{rb[1]:.1f} s): {faster} faster in every run"
                    )
    return notes


def _bar_groups(ax, data: dict[tuple[float, str], list[float]], ylabel: str, title: str) -> None:
    sfs = sorted({k[0] for k in data})
    w = 0.26
    for i, v in enumerate(["A", "B", "C"]):
        xs, ys, lo, hi = [], [], [], []
        for k, sf in enumerate(sfs):
            vals = data.get((sf, v))
            if not vals:
                continue
            m = statistics.median(vals)
            xs.append(k + (i - 1) * w)
            ys.append(m)
            lo.append(m - min(vals))
            hi.append(max(vals) - m)
        ax.bar(xs, ys, w, yerr=[lo, hi], color=COLORS[v], label=LABEL[v], capsize=3, alpha=0.85)
        # every run as a point on its bar
        for x, sf in zip(xs, [sf for sf in sfs if data.get((sf, v))], strict=True):
            vals = data[(sf, v)]
            ax.scatter([x] * len(vals), vals, s=9, color="#222", zorder=3)
    ax.set_xticks(range(len(sfs)), [f"SF{sf:g}" for sf in sfs])
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend(frameon=False, fontsize=8, loc="upper left")


def chart_bulk(runs: list[dict], out_dir: Path, meta: str) -> list[Path]:
    paths = []
    thr, jobs = defaultdict(list), defaultdict(list)
    for r in runs:
        n = sum(
            (next((x["read_records"] for x in j["vertices"] if x["role"] == "source"), 0) or 0)
            for j in r["tables"].values()
        )
        key = (r["spec"]["sf"], r["spec"]["variant"])
        thr[key].append(n / r["job_seconds_sum"])
        jobs[key].append(r["job_seconds_sum"])
    fig, axs = plt.subplots(1, 2, figsize=(11, 4))
    _bar_groups(axs[0], jobs, "seconds (sum of Flink job durations, 8 tables)", "Bulk write time")
    _bar_groups(axs[1], thr, "rows / second", "Bulk write throughput")
    fig.text(0.01, 0.01, meta, fontsize=7, color="#555")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    p = out_dir / "bulk_time_throughput.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)

    # where the time goes: lineitem job, per variant, largest SF
    big = max(r["spec"]["sf"] for r in runs)
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, v in enumerate(["A", "B", "C"]):
        rs = [
            r
            for r in runs
            if r["spec"]["variant"] == v and r["spec"]["sf"] == big and "lineitem" in r["tables"]
        ]
        if not rs:
            continue
        ph = [phases(r["tables"]["lineitem"]) for r in rs]
        parts = [
            ("read_s", "read CSV (job start to source end)", "#c6dbef"),
            ("write_s", "shuffle + write (source end to writer end)", "#6baed6"),
            ("commit_tail_s", "commit (writer end to committer end)", "#e45756"),
            ("finalize_s", "job finalization", "#bab0ac"),
        ]
        bottom = 0
        for key, label, color in parts:
            val = statistics.median(p[key] for p in ph)
            ax.bar(i, val, bottom=bottom, color=color, label=label if i == 0 else None)
            bottom += val
    ax.set_xticks(range(3), [LABEL[v] for v in "ABC"], fontsize=8)
    ax.set_ylabel("seconds (median)")
    ax.set_title(f"Where the time goes: lineitem, SF{big:g}")
    ax.legend(frameon=False, fontsize=8)
    fig.text(0.01, 0.01, meta, fontsize=7, color="#555")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    p = out_dir / "bulk_breakdown_lineitem.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)

    # output size
    sz, fl = defaultdict(list), defaultdict(list)
    for r in runs:
        key = (r["spec"]["sf"], r["spec"]["variant"])
        sz[key].append(r["layout_total"]["bytes"] / 1e6)
        fl[key].append(r["layout_total"]["files"])
    fig, axs = plt.subplots(1, 2, figsize=(11, 4))
    _bar_groups(axs[0], sz, "MB on RustFS (all 8 tables, incl. metadata)", "Bytes written")
    _bar_groups(axs[1], fl, "objects", "Files written")
    fig.text(0.01, 0.01, meta, fontsize=7, color="#555")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    p = out_dir / "bulk_size_files.png"
    fig.savefig(p, dpi=140)
    plt.close(fig)
    paths.append(p)
    return paths


def run_meta(runs: list[dict]) -> str:
    e = runs[0]["env"]["hardware"]
    return (
        f"{e['cpu_model']} {e['cores']} cores, {e['mem_mb'] // 1024} GB, {e['kernel']}; Flink {config.VERSIONS['flink']}, "
        f"Paimon {config.VERSIONS['paimon']}, Iceberg {config.VERSIONS['iceberg_flink_runtime']}, Polaris {config.VERSIONS['polaris']}; RustFS on local disk"
    )


def render(runs_dir: Path, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    bulk = load(runs_dir, "bulk-")
    if bulk:
        write_csv(out_dir / "bulk_per_table.csv", bulk_tables(bulk))
        summ = bulk_summary(bulk)
        write_csv(out_dir / "bulk_summary.csv", summ)
        write_csv(out_dir / "bulk_paired_ratios.csv", paired_ratios(bulk))
        chart_bulk(bulk, out_dir, run_meta(bulk))
        (out_dir / "bulk_summary.md").write_text(
            bulk_markdown(bulk) + "\n" + "\n".join(f"- {n}" for n in ranking_note(summ)) + "\n"
        )
    sf3 = out_dir / "sf3-tm6144m"
    if sf3.is_dir() and load(sf3, "bulk-"):
        (sf3 / "bulk_summary.md").write_text(bulk_markdown(load(sf3, "bulk-")))
    try:
        from . import report_stream
    except ImportError:
        return
    report_stream.render(runs_dir, out_dir)
    from . import report_phase2

    report_phase2.render(runs_dir, out_dir)


def _f(x, nd=1, none="n/a"):
    return none if x is None else f"{x:.{nd}f}"


def bulk_markdown(runs: list[dict]) -> str:
    """Markdown table for the README: one row per (scale factor, variant)."""
    rows = [
        "| SF | Variant | Runs | Write time, s (median, min-max) | Rows/s (median) | Objects | MB written | Commit ms (median) | B: Iceberg publish ms (median) | Polaris commit ms (median) | Verified |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in bulk_summary(runs):
        rows.append(
            f"| {s['sf']:g} | {LABEL[s['variant']]} | {s['runs']} | {_f(s['job_seconds_sum_median'])} ({_f(s['job_seconds_sum_min'])}-{_f(s['job_seconds_sum_max'])}) "
            f"| {s['rows_per_s_median']:,.0f} | {s['files']:.0f} | {s['bytes'] / 1e6:.0f} | {_f(s['commit_ms_median'], 0)} "
            f"| {_f(s['iceberg_publish_ms_median'], 0)} | {_f(s['polaris_commit_ms_median'], 0)} | {'yes' if s['verified'] else 'NO'} |"
        )
    return "\n".join(rows) + "\n"
