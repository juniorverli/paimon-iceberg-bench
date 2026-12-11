"""pib: command line for the Paimon vs Iceberg write-path benchmark."""

from __future__ import annotations

import argparse
import sys

from . import config, datagen
from .config import RunSpec

RUNS = config.RESULTS_DIR / "runs"
VARIANTS = ["A", "B", "C"]


def cmd_up(a) -> None:
    from . import up

    up.ensure()
    print("stack ready")


def cmd_down(a) -> None:
    from . import stack

    stack.down(volumes=a.volumes)


def cmd_gen(a) -> None:
    print(datagen.generate_tpch(a.sf))
    if a.events:
        sp = datagen.StreamParams(seed=a.seed, n_events=a.events, skew=a.skew, sf=a.sf)
        print(datagen.generate_stream(sp))


def _spec(variant: str, sf: float, checkpoint: int = 10, fc: int | None = None) -> RunSpec:
    return RunSpec(variant, checkpoint_s=checkpoint, fc_delta_commits=fc if variant != "C" else None, sf=sf)


def cmd_bulk(a) -> None:
    """Phase 1: bulk write. Variants are rotated between repetitions so no variant always runs first."""
    from . import scenarios

    for sf in a.sf:
        datagen.generate_tpch(sf)
        for rep in range(1, a.reps + 1):
            order = VARIANTS[(rep - 1) % 3 :] + VARIANTS[: (rep - 1) % 3]
            for v in order:
                out = RUNS / f"bulk-sf{sf}-{v}-rep{rep}.json"
                if out.exists() and not a.force:
                    print("skip (done):", out.name)
                    continue
                for _attempt in (1, 2):
                    try:
                        res = scenarios.bulk_run(_spec(v, sf), rep, RUNS, tables=a.tables)
                    except Exception as exc:  # noqa: BLE001
                        RUNS.mkdir(parents=True, exist_ok=True)
                        (RUNS / f"bulk-sf{sf}-{v}-rep{rep}-FAILED{_attempt}.txt").write_text(
                            f"{type(exc).__name__}: {exc}\n"
                        )
                        print("FAILED", v, sf, rep, "attempt", _attempt, exc, file=sys.stderr)
                        continue
                    if not res["interference"]:
                        break
                    print("foreign containers were busy during the run; repeating once", file=sys.stderr)


SWEEP_SECONDS = {
    10: 120,
    60: 300,
    300: 900,
}  # stream duration per checkpoint interval (>= 3 checkpoints each)
SWEEP_VARIANTS = [("A", 5), ("B", 1), ("B", 5), ("B", 20), ("C", None)]


def cmd_stream(a) -> None:
    """Phase 2: change-stream write. kind 'catchup' = max throughput; 'sweep' = checkpoint-interval sweep (live rate)."""
    from . import stream

    if a.kind == "catchup":
        n_file = a.events
        sp = datagen.StreamParams(seed=a.seed, n_events=n_file, skew=a.skew, sf=a.sf)
        plan = [(v, fc, a.checkpoint, "catchup", a.events) for v, fc in [("A", 5), ("B", 5), ("C", None)]]
    else:
        n_file = int(a.rate * max(SWEEP_SECONDS[c] for c in a.checkpoints))
        sp = datagen.StreamParams(seed=a.seed, n_events=n_file, skew=a.skew, sf=a.sf)
        plan = [
            (v, fc, c, "live", int(a.rate * SWEEP_SECONDS[c]))
            for c in a.checkpoints
            for v, fc in SWEEP_VARIANTS
        ]
    datagen.generate_tpch(a.sf)
    datagen.generate_stream(sp)
    for rep in range(1, a.reps + 1):
        for v, fc, ck, mode, n in plan:
            spec = _spec(v, a.sf, ck, fc)
            out = RUNS / f"stream-{mode}-sf{a.sf}-{spec.run_id}-rep{rep}.json"
            if out.exists() and not a.force:
                print("skip (done):", out.name)
                continue
            try:
                res = stream.stream_run(spec, sp, mode=mode, rate=a.rate, n_events=n, rep=rep, out_dir=RUNS)
                if res["interference"]:
                    print(
                        "foreign containers were busy during",
                        out.name,
                        "(flagged in the JSON)",
                        file=sys.stderr,
                    )
            except Exception as exc:  # noqa: BLE001
                RUNS.mkdir(parents=True, exist_ok=True)
                (RUNS / f"{out.stem}-FAILED.txt").write_text(f"{type(exc).__name__}: {exc}\n")
                print("FAILED", out.stem, exc, file=sys.stderr)


def cmd_report(a) -> None:
    from . import report

    report.render(RUNS, config.RESULTS_DIR)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="pib", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up", help="start the Compose stack and bootstrap Polaris").set_defaults(fn=cmd_up)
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
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_bulk)
    p = sub.add_parser("stream", help="phase 2: change-stream write (catchup throughput or checkpoint sweep)")
    p.add_argument("kind", choices=["catchup", "sweep"])
    p.add_argument("--sf", type=float, default=0.1)
    p.add_argument("--reps", type=int, default=1)
    p.add_argument("--rate", type=float, default=500, help="events/s (sweep)")
    p.add_argument("--events", type=int, default=200_000, help="events replayed (catchup)")
    p.add_argument("--checkpoint", type=int, default=10)
    p.add_argument("--checkpoints", type=int, nargs="+", default=[10, 60, 300])
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--skew", default="uniform")
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_stream)
    sub.add_parser("report", help="render CSV, charts and tables from results/runs").set_defaults(
        fn=cmd_report
    )
    a = ap.parse_args(argv)
    a.fn(a)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
