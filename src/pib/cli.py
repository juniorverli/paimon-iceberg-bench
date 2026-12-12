"""pib: command line for the Paimon vs Iceberg write-path benchmark."""

from __future__ import annotations

import argparse
import sys

from . import config, datagen, env
from .config import RunSpec

RUNS = config.RESULTS_DIR / "runs"
VARIANTS = ["A", "B", "C"]


def cmd_up(a) -> None:
    import os

    from . import env, stack, up

    tm = (a.tm_mem or "2048m").lower()
    tm_mb = int(tm[:-1]) * (1024 if tm.endswith("g") else 1) if tm[-1] in "mg" else int(tm)
    settings = stack.stack_settings(tm_mb, swap=a.stack_swap)
    os.environ.update(settings)
    stack.write_stack_env(settings)
    # the containers' hard limits, Kafka's only if it is started; Spark is not part of `up`
    limits = {k: int(v[:-1]) for k, v in settings.items() if k.endswith("_LIMIT") and "SPARK" not in k}
    need = sum(v for k, v in limits.items() if a.kafka or "KAFKA" not in k) + 500 - env.stack_mem_in_use_mb()
    print("stack settings:", settings)
    print("host check before start:", env.wait_for_memory(need))
    up.ensure(
        None if a.kafka else ["rustfs", "rustfs-init", "polaris", "flink-jobmanager", "flink-taskmanager"]
    )
    print("stack memory:", env.stack_memory())
    print("stack ready")


def cmd_down(a) -> None:
    from . import stack

    stack.down(volumes=a.volumes)


def cmd_gen(a) -> None:
    print(datagen.generate_tpch(a.sf))
    if a.events:
        sp = datagen.StreamParams(seed=a.seed, n_events=a.events, skew=a.skew, sf=a.sf)
        print(datagen.generate_stream(sp))


def _spec(variant: str, sf: float, checkpoint: int = 10, fc: int | None = None, pk: bool = True) -> RunSpec:
    return RunSpec(
        variant, checkpoint_s=checkpoint, fc_delta_commits=fc if variant != "C" else None, sf=sf, pk=pk
    )


def invalidate(path, res: dict, attempt: int) -> None:
    """Move a run measured on a disturbed host to results/invalid, with the reason; the caller repeats it."""
    import json

    v = res.get("validity") or {}
    reason = f"invalid under rule {v.get('rule')}: {'; '.join(v.get('reasons', []))}; host context {v.get('host_context')}"
    bad = config.RESULTS_DIR / "invalid"
    bad.mkdir(parents=True, exist_ok=True)
    res["invalid_reason"] = reason
    (bad / f"{path.stem}-attempt{attempt}.json").write_text(json.dumps(res, indent=1, default=str))
    path.unlink(missing_ok=True)
    print("INVALID (repeating):", path.name, reason, file=sys.stderr)


def warmup(variants: list[str]) -> None:
    """Untimed warm-up after a stack start: one tiny bulk load per variant (JIT, class loading, catalog paths)."""
    from . import scenarios

    datagen.generate_tpch(0.01)
    for v in variants:
        scenarios.bulk_run(_spec(v, 0.01), 0, None, verify_result=False)


def cmd_bulk(a) -> None:
    """Phase 1: bulk write. Variants are rotated between repetitions so no variant always runs first."""
    from pathlib import Path

    from . import scenarios

    runs = Path(a.out) if a.out else RUNS
    variants = [v for v in VARIANTS if v in a.variants]
    if a.warmup:
        warmup(variants)
    used: dict[tuple[str, float], int] = {}  # attempts per variant and scale, across repetitions
    for sf in a.sf:
        datagen.generate_tpch(sf)
        for rep in range(1, a.reps + 1):
            k = (rep - 1) % len(variants)
            order = variants[k:] + variants[:k]
            for v in order:
                out = runs / f"bulk-sf{sf}-{v}{'' if a.pk else '-nopk'}-rep{rep}.json"
                if out.exists() and not a.force:
                    print("skip (done):", out.name)
                    continue
                for _attempt in (1, 2, 3):
                    if used.get((v, sf), 0) >= a.max_attempts:
                        print(f"attempt cap reached for {v} sf={sf} ({a.max_attempts}); rep {rep} not run")
                        break
                    used[(v, sf)] = used.get((v, sf), 0) + 1
                    try:
                        res = scenarios.bulk_run(
                            _spec(v, sf, pk=a.pk), rep, runs, verify_result=not a.no_verify, tables=a.tables
                        )
                    except env.HostNotReady:
                        raise
                    except Exception as exc:  # noqa: BLE001
                        print("FAILED", v, sf, rep, "attempt", _attempt, str(exc)[:500], file=sys.stderr)
                        if a.no_retry:
                            break
                        continue
                    if not res["interference"]:
                        break
                    invalidate(out, res, _attempt)


# Phase 2 configurations: "<variant>[:fc<N>|:default]@<checkpoint seconds>". fc = Paimon
# 'full-compaction.delta-commits' (a full compaction every N commits; B's Iceberg view only shows compacted data).
CATCHUP_CONFIGS = ["A:default@10", "B:fc1@10", "B:fc5@10", "C@10"]
SWEEP_CONFIGS = [
    *[f"{v}@{c}" for c in (10, 60, 300) for v in ("A:default", "B:fc1", "C")],
    "B:fc5@10",
]


def parse_config(text: str) -> tuple[str, int | None, int]:
    """'B:fc5@10' -> ('B', 5, 10); 'A:default@60' -> ('A', None, 60); 'C@300' -> ('C', None, 300)."""
    head, _, ck = text.partition("@")
    v, _, fc = head.partition(":")
    if v not in VARIANTS or not ck.isdigit() or (fc and fc != "default" and not fc.startswith("fc")):
        raise ValueError(f"bad config {text!r}")
    return v, (int(fc[2:]) if fc.startswith("fc") else None), int(ck)


def cmd_stream(a) -> None:
    """Phase 2: change-stream write. 'catchup' = sustained throughput; 'sweep' = live rate, checkpoint sweep.

    Every configuration replays the same prefix of the same seeded stream file. The order of the configurations
    is rotated between repetitions.
    """
    from pathlib import Path

    from . import stream

    runs = Path(a.out) if a.out else RUNS
    live = a.kind == "sweep"
    configs = [parse_config(c) for c in (a.configs or (SWEEP_CONFIGS if live else CATCHUP_CONFIGS))]
    n_events = int(a.rate * a.duration) if live else a.events
    sp = datagen.StreamParams(seed=a.seed, n_events=n_events, skew=a.skew, sf=a.sf)
    datagen.generate_tpch(a.sf)
    datagen.generate_stream(sp)
    mode = "live" if live else "catchup"
    if a.warmup:
        warmup(sorted({v for v, _, _ in configs}))
    for rep in range(a.rep_start, a.rep_start + a.reps):
        k = (rep - 1) % len(configs)
        pending, attempts = configs[k:] + configs[:k], {}
        while pending:
            v, fc, ck = pending.pop(0)
            attempts[(v, fc, ck)] = attempts.get((v, fc, ck), 0) + 1
            spec = _spec(v, a.sf, ck, fc)
            out = runs / f"{stream.run_name(mode, spec, rep)}.json"
            if out.exists() and not a.force:
                print("skip (done):", out.name)
                continue
            try:
                res = stream.stream_run(
                    spec, sp, mode=mode, rate=a.rate, n_events=n_events, rep=rep, out_dir=runs,
                    do_maintenance=a.maintenance,
                )  # fmt: skip
                if res["interference"]:
                    invalidate(out, res, attempts[(v, fc, ck)])
                    if attempts[(v, fc, ck)] < 3:
                        pending.append((v, fc, ck))
            except env.HostNotReady:
                raise
            except Exception as exc:  # noqa: BLE001
                runs.mkdir(parents=True, exist_ok=True)
                (runs / f"{out.stem}-FAILED.txt").write_text(f"{type(exc).__name__}: {exc}\n")
                print("FAILED", out.stem, str(exc)[:1000], file=sys.stderr)
                try:
                    from . import flink

                    flink.cancel_all()
                except Exception:  # noqa: BLE001
                    pass


def cmd_interop(a) -> None:
    from . import interop

    res = interop.run(a.duckdb, config.RESULTS_DIR / "interop" / "duckdb_read_check.json")
    for v, per in res["results"].items():
        for ver, r in per.items():
            bad = {t: c.get("error", c.get("detail")) for t, c in r.get("tables", {}).items() if not c["ok"]}
            print(
                f"{v} read by DuckDB {ver}: {'ok' if r['ok'] else 'FAILED'} {r.get('error', '')[:300]} {str(bad)[:600]}"
            )


def cmd_queue(a) -> int:
    from . import runqueue

    return {
        "run": lambda: runqueue.cmd_run(keep_stack=a.keep_stack),
        "start": runqueue.cmd_start,
        "status": runqueue.cmd_status,
        "stop": runqueue.cmd_stop,
    }[a.action]()


def cmd_report(a) -> None:
    from . import report

    report.render(RUNS, config.RESULTS_DIR)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="pib", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("up", help="start the Compose stack and bootstrap Polaris")
    p.add_argument("--tm-mem", help="task manager process size, e.g. 4096m (default 2048m)")
    p.add_argument(
        "--stack-swap", action="store_true", help="allow swap for the stack's containers (default: none)"
    )
    p.add_argument("--no-kafka", dest="kafka", action="store_false", help="bulk only: skip Kafka")
    p.set_defaults(fn=cmd_up)
    p = sub.add_parser("down", help="stop the stack")
    p.add_argument("-v", "--volumes", action="store_true")
    p.set_defaults(fn=cmd_down)
    p = sub.add_parser("gen", help="generate TPC-H data (and optionally the change stream)")
    p.add_argument("--sf", type=float, default=1.0)
    p.add_argument("--events", type=int, default=0)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--skew", default="uniform")
    p.set_defaults(fn=cmd_gen)
    p = sub.add_parser("bulk", help="phase 1: bulk write of TPC-H with variants A, B, C")
    p.add_argument("--sf", type=float, nargs="+", default=[1.0])
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--tables", nargs="+", default=None, help="subset of tables (default: all 8)")
    p.add_argument("--variants", nargs="+", default=VARIANTS, choices=VARIANTS)
    p.add_argument("--out", help="directory for the run JSON files (default: results/runs)")
    p.add_argument("--no-pk", dest="pk", action="store_false", help="diagnostic: tables without primary key")
    p.add_argument("--no-verify", action="store_true", help="diagnostic: skip the read-back check")
    p.add_argument(
        "--max-attempts", type=int, default=6, help="attempts per variant and scale over all repetitions"
    )
    p.add_argument("--no-retry", action="store_true", help="do not retry a failed run")
    p.add_argument("--no-warmup", dest="warmup", action="store_false", help="skip the untimed warm-up")
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_bulk)
    p = sub.add_parser("stream", help="phase 2: change-stream write (catchup throughput or checkpoint sweep)")
    p.add_argument("kind", choices=["catchup", "sweep"])
    p.add_argument("--sf", type=float, default=0.1)
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--rep-start", type=int, default=1)
    p.add_argument("--rate", type=float, default=500, help="events/s (sweep)")
    p.add_argument("--duration", type=float, default=300, help="seconds of replay (sweep)")
    p.add_argument("--events", type=int, default=300_000, help="events replayed (catchup)")
    p.add_argument(
        "--configs", nargs="+", help="e.g. A:default@10 B:fc5@10 C@60 (default: the standard plan)"
    )
    p.add_argument("--maintenance", action="store_true", help="run compaction/expiry after the stream")
    p.add_argument("--no-warmup", dest="warmup", action="store_false", help="skip the untimed warm-up")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--skew", default="uniform")
    p.add_argument("--out", help="directory for the run JSON files (default: results/runs)")
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_stream)
    p = sub.add_parser("interop", help="can other DuckDB versions read B's Iceberg view and C's tables?")
    p.add_argument(
        "--duckdb", nargs="+", default=["2.0.1"], help="DuckDB versions to try besides the project's"
    )
    p.set_defaults(fn=cmd_interop)
    p = sub.add_parser("queue", help="run the plan in queue.toml unattended and resumably")
    p.add_argument(
        "action", choices=["run", "start", "status", "stop"],
        help="run: in this terminal; start: detached, logging to results/queue.log; status; stop",
    )  # fmt: skip
    p.add_argument("--keep-stack", action="store_true", help="run: leave the stack up at the end")
    p.set_defaults(fn=cmd_queue)
    sub.add_parser("report", help="render CSV, charts and tables from results/runs").set_defaults(
        fn=cmd_report
    )
    a = ap.parse_args(argv)
    try:
        rc = a.fn(a)
    except env.HostNotReady as exc:
        print(f"STOPPED: {exc}", file=sys.stderr, flush=True)
        return 3
    return rc if isinstance(rc, int) else 0


if __name__ == "__main__":
    raise SystemExit(main())
