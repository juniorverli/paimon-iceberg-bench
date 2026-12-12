import json

from pib import runqueue as rq


def _step(reps=(2, 2, 1)):
    return rq.Step(
        name="s", kind="stream", sf=0.1, mode="live", stack={"tm_mem": "2048m"},
        configs=[rq.Cfg("B:fc1@10", reps[0]), rq.Cfg("C@10", reps[1]), rq.Cfg("A:default@10", reps[2])],
    )  # fmt: skip


def _run(step, state, outcomes, valid_paths=(), cap=2):
    calls = []
    valid = set(valid_paths)

    def attempt(st, c, rep):
        calls.append((c.text, rep))
        out = outcomes(c.text, rep, len(calls))
        if out == "valid":
            valid.add(rq.run_path(st, c, rep))
        return out, "why"

    done = rq.run_step(step, state, cap, attempt, valid=lambda p: p in valid, save=lambda s: None)
    return done, calls


def test_paired_and_rotated_order():
    _, calls = _run(_step(), {"attempts": []}, lambda c, r, n: "valid")
    # every config's rep 1 before any rep 2; the order rotates with the repetition; A only needs one rep
    assert calls == [("B:fc1@10", 1), ("C@10", 1), ("A:default@10", 1), ("C@10", 2), ("B:fc1@10", 2)]


def test_skips_existing_valid_runs():
    step = _step()
    have = [rq.run_path(step, step.configs[0], 1), rq.run_path(step, step.configs[2], 1)]
    _, calls = _run(step, {"attempts": []}, lambda c, r, n: "valid", valid_paths=have)
    assert ("B:fc1@10", 1) not in calls and ("A:default@10", 1) not in calls and len(calls) == 3


def test_invalid_repeated_up_to_cap_and_cap_survives_restart():
    step = _step(reps=(1, 0, 0))
    state = {"attempts": []}
    _, calls = _run(step, state, lambda c, r, n: "invalid", cap=3)
    assert len(calls) == 3  # cap = 3 x 1 rep
    # a new runner with the same state makes no further attempt
    _, calls2 = _run(step, state, lambda c, r, n: "valid", cap=3)
    assert calls2 == []


def test_gate_does_not_count_and_retries_same_run():
    step = _step(reps=(1, 0, 0))
    state = {"attempts": []}
    _, calls = _run(step, state, lambda c, r, n: "gate" if n < 3 else "valid", cap=1)
    assert calls == [("B:fc1@10", 1)] * 3
    assert [a["outcome"] for a in state["attempts"]] == ["gate", "gate", "valid"]


def test_deadline_stops():
    step = _step()
    done = rq.run_step(step, {"attempts": []}, 2, lambda *a: ("valid", ""), valid=lambda p: False,
                       save=lambda s: None, out_of_time=lambda: True)  # fmt: skip
    assert done is False


def test_rejudge_moves_rejected_runs(tmp_path, monkeypatch):
    monkeypatch.setattr(rq, "RUNS", tmp_path / "runs")
    monkeypatch.setattr(rq, "INVALID", tmp_path / "invalid")
    rq.RUNS.mkdir()
    step = rq.Step(name="b", kind="bulk", sf=2.0, stack={}, configs=[rq.Cfg("A", 1)])
    p = rq.run_path(step, step.configs[0], 1)
    p.write_text(json.dumps({"cpu": {"foreign_cores": 0.1}}))  # no per-container record: not judgeable
    (rq.RUNS / "x-FAILED.json").write_text("{}")
    moved = rq.rejudge(rq.Plan([step], 1, 1, 2))
    assert moved == [p.name] and not p.exists()
    assert (rq.INVALID / f"{p.stem}-rejudged.json").exists() and (rq.INVALID / "x-FAILED.json").exists()


def test_repo_queue_file_parses():
    plan = rq.load_plan()
    names = [s.name for s in plan.steps]
    assert names[0] == "decisive" and len(set(names)) == len(names)
    dec = plan.steps[0]
    assert {c.text: c.reps for c in dec.configs} == {"B:fc1@10": 5, "C@10": 5, "A:default@10": 3}
    assert all(s.kind in ("stream", "bulk") for s in plan.steps)
