"""pib: command line for the Paimon vs Iceberg benchmark."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from . import config, datagen
from .config import RunSpec

RUNS = config.RESULTS_DIR / "runs"


def _spec_from(a) -> RunSpec:
    return RunSpec(a.variant, checkpoint_s=a.checkpoint, fc_delta_commits=a.fc, sf=a.sf)


def cmd_up(a) -> None:
    from . import up
    up.ensure()
    print("stack ready")


def cmd_down(a) -> None:
    from . import stack
    stack.down(volumes=a.volumes)


def cmd_gen(a) -> None:
    print(datagen.generate_tpch(a.sf))
    sp = datagen.StreamParams(seed=a.seed, n_events=a.events, skew=a.skew, sf=a.sf)
    print(datagen.generate_stream(sp))


def cmd_run(a) -> None:
    from . import scenarios
    spec = _spec_from(a)
    sp = datagen.StreamParams(seed=a.seed, n_events=a.stream_events, skew=a.skew, sf=a.sf)
    scenarios.run(spec, sp, mode=a.mode, rate=a.rate, n_events=a.events, reps=a.reps, out_dir=RUNS,
                  do_maintenance=not a.no_maintenance)


def cmd_bulk(a) -> None:
    from . import scenarios
    out = {}
    for v in a.variants:
        spec = RunSpec(v, sf=a.sf, fc_delta_commits=5 if v != "C" else None)
        scenarios.clean_run(spec)
        datagen.generate_tpch(a.sf)
        out[v] = scenarios.bulk_load(spec)
        out[v]["layout"] = scenarios.layout(spec)
        scenarios.log(f"bulk {v}: {out[v]['wall_s']:.1f}s")
        scenarios.clean_run(spec)
    out["env"] = scenarios.environment()
    RUNS.mkdir(parents=True, exist_ok=True)
    (RUNS / f"bulk-sf{a.sf}.json").write_text(json.dumps(out, indent=1, default=str))


def cmd_matrix(a) -> None:
    """Run a list of (variant, checkpoint, fc) combinations sequentially."""
    from . import scenarios
    plan = json.loads(Path(a.plan).read_text())
    for item in plan:
        spec = RunSpec(item["variant"], checkpoint_s=item["checkpoint"], fc_delta_commits=item.get("fc"), sf=item.get("sf", a.sf))
        out = RUNS / f"{spec.run_id}-sf{spec.sf}-{item.get('mode', 'live')}.json"
        if out.exists() and not a.force:
            print("skip (done):", out.name)
            continue
        sp = datagen.StreamParams(seed=item.get("seed", 42), n_events=item["stream_events"], skew=item.get("skew", "uniform"), sf=spec.sf)
        try:
            scenarios.run(spec, sp, mode=item.get("mode", "live"), rate=item.get("rate", 500), n_events=item["events"],
                          reps=item.get("reps", 3), out_dir=RUNS)
        except Exception as exc:  # noqa: BLE001 - keep the matrix going, record the failure
            RUNS.mkdir(parents=True, exist_ok=True)
            (RUNS / f"{spec.run_id}-sf{spec.sf}-FAILED.txt").write_text(f"{type(exc).__name__}: {exc}\n")
            print("FAILED", spec.run_id, exc, file=sys.stderr)


def cmd_report(a) -> None:
    from . import report
    report.render(RUNS, config.RESULTS_DIR)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="pib", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up", help="start the Compose stack and bootstrap Polaris").set_defaults(fn=cmd_up)
    p = sub.add_parser("down"); p.add_argument("-v", "--volumes", action="store_true"); p.set_defaults(fn=cmd_down)
    p = sub.add_parser("gen", help="generate TPC-H data and the change stream")
    p.add_argument("--sf", type=float, default=0.1); p.add_argument("--events", type=int, default=100_000)
    p.add_argument("--seed", type=int, default=42); p.add_argument("--skew", default="uniform"); p.set_defaults(fn=cmd_gen)
    p = sub.add_parser("run", help="one measured run")
    p.add_argument("variant", choices=["A", "B", "C"]); p.add_argument("--sf", type=float, default=0.1)
    p.add_argument("--checkpoint", type=int, default=10); p.add_argument("--fc", type=int, default=None)
    p.add_argument("--mode", choices=["live", "catchup"], default="live"); p.add_argument("--rate", type=float, default=500)
    p.add_argument("--events", type=int, default=60_000, help="events replayed in this run")
    p.add_argument("--stream-events", type=int, default=100_000, help="size of the generated stream file")
    p.add_argument("--seed", type=int, default=42); p.add_argument("--skew", default="uniform")
    p.add_argument("--reps", type=int, default=3); p.add_argument("--no-maintenance", action="store_true"); p.set_defaults(fn=cmd_run)
    p = sub.add_parser("bulk", help="bulk-load only, per variant")
    p.add_argument("--sf", type=float, default=1.0); p.add_argument("--variants", nargs="+", default=["A", "B", "C"]); p.set_defaults(fn=cmd_bulk)
    p = sub.add_parser("matrix", help="run a JSON plan of runs sequentially")
    p.add_argument("plan"); p.add_argument("--sf", type=float, default=0.1); p.add_argument("--force", action="store_true"); p.set_defaults(fn=cmd_matrix)
    sub.add_parser("report", help="render charts and tables from results/runs").set_defaults(fn=cmd_report)
    a = ap.parse_args(argv)
    a.fn(a)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
