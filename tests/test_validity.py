from pib import validity


def _run(**cpu):
    base = {
        "foreign_cores": 1.0,
        "psi": {"memory_some": 0.20},  # host-wide: context only
        "paging_per_s": {"pswpin": 900.0, "pswpout": 2000.0},
        "stack_paging_per_s": 0.0,
        "stack_psi": {"pib-flink-taskmanager-1": {"memory_some": 0.0, "cpu_some": 0.0, "io_some": 0.0}},
    }
    base.update(cpu)
    snap = {"foreign_containers": []}
    return {"cpu": base, "env": {"start": snap, "end": snap}}


def test_host_pressure_alone_does_not_invalidate():
    v = validity.judge(_run())
    assert v["valid"] and v["host_context"]["host_psi"]["memory_some"] == 0.20


def test_stack_stall_and_paging_invalidate():
    r = _run(stack_paging_per_s=100.0)
    r["cpu"]["stack_psi"]["pib-kafka-1"] = {"memory_some": 0.09}
    v = validity.judge(r)
    assert not v["valid"] and len(v["reasons"]) == 2


def test_old_records_are_not_judgeable():
    r = _run()
    del r["cpu"]["stack_psi"]
    v = validity.judge(r)
    assert not v["valid"] and not v["judgeable"]


def test_foreign_cpu_invalidates():
    assert not validity.judge(_run(foreign_cores=3.5))["valid"]
