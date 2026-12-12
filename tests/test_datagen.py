import json
from decimal import Decimal

from pib import config, datagen


def test_tpch_tables_and_columns(tiny_data):
    import duckdb

    pq = datagen.sf_dir(0.001) / "parquet"
    con = duckdb.connect()
    for t in config.TABLES:
        cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM '{pq}/{t}.parquet'").fetchall()]
        assert cols == [c for c, _ in config.SCHEMAS[t]]
    assert con.execute(f"SELECT count(*) FROM '{pq}/region.parquet'").fetchone()[0] == 5


def test_stream_is_deterministic_and_parameterised(tiny_data):
    sp = tiny_data["params"]
    first = (tiny_data["stream"] / "events.jsonl").read_text()
    again = datagen.generate_stream(sp, force=True)
    assert (again / "events.jsonl").read_text() == first
    other = datagen.generate_stream(datagen.StreamParams(sf=0.001, n_events=400, seed=8))
    assert (other / "events.jsonl").read_text() != first
    params = json.loads((tiny_data["stream"] / "params.json").read_text())
    assert params["seed"] == 7 and params["n_events"] == 400 and sum(params["event_counts"].values()) == 400


def test_events_are_well_formed(tiny_data):
    ops = {"c": 0, "u": 0, "d": 0}
    for e in datagen.load_events(tiny_data["stream"]):
        ops[e["op"]] += 1
        assert e["table"] in config.STREAMED_TABLES
        assert (e["after"] is None) == (e["op"] == "d") and (e["before"] is None) == (e["op"] == "c")
        row = e["after"] or e["before"]
        assert set(row) == {c for c, _ in config.SCHEMAS[e["table"]]}
    assert all(ops.values())


def test_update_events_chain_before_images(tiny_data):
    """A row's `before` image equals its previous `after` image: the stream is internally consistent."""
    last = {}
    for e in datagen.load_events(tiny_data["stream"]):
        pk = config.PRIMARY_KEYS[e["table"]]
        img = e["before"] or e["after"]
        key = (e["table"], *[img[c] for c in pk])
        if e["op"] == "u" and key in last:
            assert e["before"] == last[key]
        last[key] = e["after"]


def test_hot_skew_concentrates_updates(tiny_data):
    hot = datagen.generate_stream(datagen.StreamParams(sf=0.001, n_events=400, seed=7, skew="hot"))
    keys = [
        e["after"]["l_orderkey"]
        for e in datagen.load_events(hot)
        if e["table"] == "lineitem" and e["op"] == "u"
    ]
    assert len(set(keys)) < len(keys)  # some keys are updated repeatedly
    assert Decimal(1) == Decimal(1)
