"""Unattended, resumable runner for the measurement plan in queue.toml (`pib queue run|start|status|stop`).

State lives on disk, so the queue can be stopped and started again at any time:
- a configuration's repetition r is done when results/runs holds its run file and the frozen validity rule
  (src/pib/validity.py) accepts it; stored runs the rule rejects are moved to results/invalid at start;
- results/queue/state.json logs every attempt the queue made (outcome and reason), which the attempt cap counts.

The host gate, the watchdog, the timeouts and the validity judgement are those of a single run. When the gate gives
up, the queue waits and tries the same run again until the overall deadline. The queue brings the stack up for each
step (recreating it when a step needs other settings), warms it up, and brings it down (with volumes) at the end,
at the deadline, on SIGTERM and on a fatal error.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from . import config

QUEUE_FILE = config.ROOT / "queue.toml"
QDIR = config.RESULTS_DIR / "queue"
STATE = QDIR / "state.json"
PIDFILE = QDIR / "queue.pid"
LOG = config.RESULTS_DIR / "queue.log"
RUNS = config.RESULTS_DIR / "runs"
INVALID = config.RESULTS_DIR / "invalid"


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [queue] {msg}", flush=True)


# ------------------------------------------------------------------ plan


@dataclass(frozen=True)
class Cfg:
    text: str  # "B:fc1@10" for streams, "A" for bulk
    reps: int


@dataclass
class Step:
    name: str
    kind: str  # "stream" | "bulk"
    sf: float
    configs: list[Cfg]
    stack: dict
    mode: str = "live"
    rate: float = 500.0
    duration_s: float = 300.0
    events: int = 0
    maintenance: bool = False
    extra: dict = field(default_factory=dict)

    @property
    def n_events(self) -> int:
        return int(self.rate * self.duration_s) if self.mode == "live" else self.events


@dataclass
class Plan:
    steps: list[Step]
    deadline_hours: float
    gate_retry_minutes: float
    max_attempts_per_rep: int


def load_plan(path: Path = QUEUE_FILE) -> Plan:
    raw = tomllib.loads(path.read_text())
    steps = []
    for s in raw["step"]:
        steps.append(
            Step(
                name=s["name"], kind=s["kind"], sf=float(s["sf"]),
                configs=[Cfg(c["config"], int(c["reps"])) for c in s["configs"]],
                stack=s["stack"], mode=s.get("mode", "live"), rate=float(s.get("rate", 500)),
                duration_s=float(s.get("duration_s", 300)), events=int(s.get("events", 0)),
                maintenance=bool(s.get("maintenance", False)),
            )
        )  # fmt: skip
    return Plan(
        steps,
        float(raw.get("deadline_hours", 24)),
        float(raw.get("gate_retry_minutes", 10)),
        int(raw.get("max_attempts_per_rep", 2)),
    )


def spec_for(step: Step, cfg: Cfg):
    from .cli import _spec, parse_config

    if step.kind == "bulk":
        return _spec(cfg.text, step.sf)
    v, fc, ck = parse_config(cfg.text)
    return _spec(v, step.sf, ck, fc)


def run_path(step: Step, cfg: Cfg, rep: int) -> Path:
    if step.kind == "bulk":
        return RUNS / f"bulk-sf{step.sf}-{cfg.text}-rep{rep}.json"
    from .stream import run_name

    return RUNS / f"{run_name(step.mode, spec_for(step, cfg), rep)}.json"


# ------------------------------------------------------------------ state


def load_state() -> dict:
    return json.loads(STATE.read_text()) if STATE.exists() else {"attempts": []}


def save_state(state: dict) -> None:
    QDIR.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1, default=str))
    tmp.replace(STATE)


def attempts_of(state: dict, step: str, cfg: str) -> list[dict]:
    return [
        a for a in state["attempts"] if a["step"] == step and a["config"] == cfg and a["outcome"] != "gate"
    ]


def is_valid_file(path: Path) -> bool:
    from . import validity

    if not path.exists():
        return False
    try:
        return bool(validity.judge(json.loads(path.read_text()))["valid"])
    except (OSError, ValueError):
        return False


def order_for_rep(step: Step, rep: int) -> list[Cfg]:
    """Configurations that need repetition `rep`, rotated by rep so no configuration always runs first."""
    cs = [c for c in step.configs if c.reps >= rep]
    if not cs:
        return []
    k = (rep - 1) % len(cs)
    return cs[k:] + cs[:k]


def step_status(
    step: Step, state: dict, cap_per_rep: int, valid: Callable[[Path], bool] = is_valid_file
) -> list:
    rows = []
    for c in step.configs:
        att = attempts_of(state, step.name, c.text)
        rows.append({
            "config": c.text, "needed": c.reps,
            "valid": sum(valid(run_path(step, c, r)) for r in range(1, c.reps + 1)),
            "attempts": len(att), "cap": cap_per_rep * c.reps,
            "last": (att[-1]["outcome"] + ": " + att[-1].get("reason", "")[:160]) if att else "",
        })  # fmt: skip
    return rows


# ------------------------------------------------------------------ core loop (pure, testable)


def run_step(
    step: Step,
    state: dict,
    cap_per_rep: int,
    attempt: Callable[[Step, Cfg, int], tuple[str, str]],
    valid: Callable[[Path], bool] = is_valid_file,
    save: Callable[[dict], None] = save_state,
    out_of_time: Callable[[], bool] = lambda: False,
) -> bool:
    """Run every missing valid repetition of a step. `attempt` returns (outcome, reason) with outcome in
    valid | invalid | failed | gate ('gate' = host gate gave up; not counted, the same run is tried again).
    Returns False when stopped by the deadline."""
    for rep in range(1, max((c.reps for c in step.configs), default=0) + 1):
        pending = [c for c in order_for_rep(step, rep) if not valid(run_path(step, c, rep))]
        while pending:
            if out_of_time():
                return False
            c = pending.pop(0)
            if len(attempts_of(state, step.name, c.text)) >= cap_per_rep * c.reps:
                log(f"{step.name} {c.text} rep {rep}: attempt cap {cap_per_rep * c.reps} reached, not run")
                continue
            t0 = time.strftime("%Y-%m-%dT%H:%M:%S")
            outcome, reason = attempt(step, c, rep)
            state["attempts"].append(
                {"step": step.name, "config": c.text, "rep": rep, "started": t0,
                 "finished": time.strftime("%Y-%m-%dT%H:%M:%S"), "outcome": outcome, "reason": reason}
            )  # fmt: skip
            save(state)
            log(f"{step.name} {c.text} rep {rep}: {outcome} {reason[:300]}")
            if outcome == "gate":
                pending.insert(0, c)
            elif outcome != "valid":
                pending.append(c)
    return True


# ------------------------------------------------------------------ real execution


class Runner:
    def __init__(self, plan: Plan):
        self.plan = plan
        self.warm_for: dict | None = None
        self.deadline = time.time() + plan.deadline_hours * 3600

    def out_of_time(self) -> bool:
        return time.time() > self.deadline

    # stack -------------------------------------------------------------
    def ensure_stack(self, step: Step) -> None:
        """Bring the stack up with the step's settings (recreate if they differ); warm it up once per start."""
        from . import env, flink, stack, up
        from .cli import warmup

        tm = step.stack["tm_mem"].lower()
        tm_mb = int(tm[:-1]) * (1024 if tm.endswith("g") else 1)
        want = stack.stack_settings(tm_mb, swap=bool(step.stack.get("swap", False)))
        running = set(subprocess.run(
            [config.CONTAINER_CLI, "ps", "--format", "{{.Names}}"], capture_output=True, text=True
        ).stdout.split())  # fmt: skip
        needed = {
            f"{config.COMPOSE_PROJECT}-{s}"
            for s in ("rustfs", "polaris", "kafka", "flink-jobmanager", "flink-taskmanager")
        }
        if stack.read_stack_env() == want and needed <= running:
            flink.ensure_cluster()
        else:
            log(f"stack up for {step.name}: {want}")
            os.environ.update(want)
            stack.write_stack_env(want)
            limits = {k: int(v[:-1]) for k, v in want.items() if k.endswith("_LIMIT") and "SPARK" not in k}
            while True:
                try:
                    # the running stack's memory is freed when it is recreated
                    env.wait_for_memory(max(0, sum(limits.values()) + 500 - env.stack_mem_in_use_mb()))
                    break
                except env.HostNotReady as exc:
                    if self.out_of_time():
                        raise
                    log(f"host not ready for stack start, waiting {self.plan.gate_retry_minutes} min: {exc}")
                    time.sleep(self.plan.gate_retry_minutes * 60)
            up.ensure()
            flink.ensure_cluster()
            log(f"stack memory: {env.stack_memory()}")
            self.warm_for = None
        if self.warm_for != want:
            log("warm-up (untimed, SF0.01, every variant)")
            warmup(["A", "B", "C"])
            self.warm_for = want

    def ensure_stack_or_retry(self, step: Step) -> None:
        """A stack that will not come up is fatal (the queue stops), after one full down-and-up retry."""
        from . import env, stack

        try:
            self.ensure_stack(step)
        except env.HostNotReady:
            raise
        except Exception as exc:  # noqa: BLE001
            log(f"stack not usable ({type(exc).__name__}: {str(exc)[:300]}); recreating it once")
            stack.down(volumes=True)
            self.warm_for = None
            self.ensure_stack(step)

    def _gate(self, exc: Exception) -> tuple[str, str]:
        if self.out_of_time():
            return "failed", f"deadline reached while waiting for the host: {exc}"
        log(f"host gate gave up; waiting {self.plan.gate_retry_minutes} min before trying again")
        time.sleep(self.plan.gate_retry_minutes * 60)
        return "gate", str(exc)[:500]

    # one attempt -------------------------------------------------------
    def attempt(self, step: Step, cfg: Cfg, rep: int) -> tuple[str, str]:
        from . import datagen, env, flink, scenarios, stream
        from .cli import invalidate

        n_prev = len(attempts_of(load_state(), step.name, cfg.text))
        out = run_path(step, cfg, rep)
        spec = spec_for(step, cfg)
        try:
            self.ensure_stack_or_retry(step)
        except env.HostNotReady as exc:
            return self._gate(exc)
        try:
            datagen.generate_tpch(step.sf)
            if step.kind == "bulk":
                res = scenarios.bulk_run(spec, rep, RUNS)
            else:
                sp = datagen.StreamParams(seed=42, n_events=step.n_events, skew="uniform", sf=step.sf)
                datagen.generate_stream(sp)
                res = stream.stream_run(
                    spec, sp, mode=step.mode, rate=step.rate, n_events=step.n_events, rep=rep, out_dir=RUNS,
                    do_maintenance=step.maintenance,
                )  # fmt: skip
        except env.HostNotReady as exc:
            return self._gate(exc)
        except Exception as exc:  # noqa: BLE001 - a failed run is an outcome; the queue goes on
            try:
                flink.cancel_all()
            except Exception:  # noqa: BLE001
                pass
            set_aside_failed()
            return "failed", f"{type(exc).__name__}: {str(exc)[:800]}"
        v = res.get("validity") or {}
        if v.get("valid"):
            return "valid", ""
        invalidate(out, res, n_prev + 1)
        return "invalid", "; ".join(v.get("reasons", []))


def set_aside_failed() -> None:
    """Failed-run records stay as evidence, but under results/invalid, out of the result set."""
    INVALID.mkdir(parents=True, exist_ok=True)
    for f in RUNS.glob("*-FAILED.*"):
        f.replace(INVALID / f.name)


def rejudge(plan: Plan) -> list[str]:
    """Move every stored run of the plan that the frozen rule rejects to results/invalid (so it is repeated)."""
    from . import validity

    moved = []
    INVALID.mkdir(parents=True, exist_ok=True)
    for step in plan.steps:
        for c in step.configs:
            for r in range(1, c.reps + 1):
                p = run_path(step, c, r)
                if p.exists() and not is_valid_file(p):
                    res = json.loads(p.read_text())
                    v = validity.judge(res)
                    res["invalid_reason"] = f"rejudged under rule {v['rule']}: {'; '.join(v['reasons'])}"
                    (INVALID / f"{p.stem}-rejudged.json").write_text(json.dumps(res, indent=1, default=str))
                    p.unlink()
                    moved.append(p.name)
    set_aside_failed()
    return moved


# ------------------------------------------------------------------ commands


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def running_pid() -> int | None:
    if PIDFILE.exists():
        pid = int(PIDFILE.read_text().split()[0])
        if _alive(pid):
            return pid
    return None


def cmd_run(plan_path: Path = QUEUE_FILE, keep_stack: bool = False) -> int:
    from . import env, stack

    if (pid := running_pid()) and pid != os.getpid():
        log(f"another queue runner is active (pid {pid}); not starting")
        return 2
    QDIR.mkdir(parents=True, exist_ok=True)
    PIDFILE.write_text(f"{os.getpid()} {time.strftime('%Y-%m-%dT%H:%M:%S')}\n")
    plan = load_plan(plan_path)
    runner = Runner(plan)

    def on_term(signum, frame):  # noqa: ARG001
        raise SystemExit(f"signal {signum}")

    signal.signal(signal.SIGTERM, on_term)
    code = 0
    try:
        log(f"start: {len(plan.steps)} steps, deadline in {plan.deadline_hours} h")
        moved = rejudge(plan)
        if moved:
            log(f"rejected by the frozen rule and set aside for repetition: {moved}")
        state = load_state()
        for step in plan.steps:
            log(f"step {step.name}: {step_status(step, state, plan.max_attempts_per_rep)}")
            done = run_step(
                step, state, plan.max_attempts_per_rep, runner.attempt, out_of_time=runner.out_of_time
            )
            if not done:
                log("deadline reached; stopping")
                code = 4
                break
        log("finished" if code == 0 else "stopped")
    except (SystemExit, KeyboardInterrupt) as exc:
        log(f"stopped: {exc}")
        code = 5
    except env.HostNotReady as exc:
        log(f"stopped at the deadline while the host was not ready: {exc}")
        code = 4
    except Exception as exc:  # noqa: BLE001
        log(f"FATAL {type(exc).__name__}: {exc}")
        code = 1
    finally:
        if not keep_stack:
            log("stack down (containers and volumes; data/ is kept)")
            try:
                stack.down(volumes=True)
            except Exception as exc:  # noqa: BLE001
                log(f"stack down failed: {exc}")
        PIDFILE.unlink(missing_ok=True)
    return code


def cmd_start() -> int:
    """Start `pib queue run` detached from this terminal (survives the session), logging to results/queue.log."""
    if pid := running_pid():
        print(f"queue already running (pid {pid}); log: {LOG}")
        return 2
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(LOG, "a") as f:
        p = subprocess.Popen(
            [sys.executable, "-m", "pib.cli", "queue", "run"], stdout=f, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, cwd=config.ROOT, start_new_session=True,
        )  # fmt: skip
    print(f"queue started (pid {p.pid}); log: {LOG}; status: uv run pib queue status")
    return 0


def cmd_stop() -> int:
    pid = running_pid()
    if not pid:
        print("no queue running")
        return 0
    os.kill(pid, signal.SIGTERM)
    print(f"sent SIGTERM to the queue (pid {pid}); it brings the stack down and exits")
    return 0


def cmd_status(plan_path: Path = QUEUE_FILE) -> int:
    plan = load_plan(plan_path)
    state = load_state()
    pid = running_pid()
    print(f"queue: {'running, pid ' + str(pid) if pid else 'not running'}; log {LOG}; state {STATE}")
    for step in plan.steps:
        print(f"\n{step.name} ({step.kind}, sf {step.sf}{', ' + step.mode if step.kind == 'stream' else ''})")
        for r in step_status(step, state, plan.max_attempts_per_rep):
            print(
                f"  {r['config']:<16} valid {r['valid']}/{r['needed']}  attempts {r['attempts']}/{r['cap']}  {r['last']}"
            )
    if LOG.exists():
        lines = LOG.read_text(errors="replace").splitlines()
        print("\nlast log lines:")
        for ln in lines[-5:]:
            print("  " + ln[:200])
    return 0
