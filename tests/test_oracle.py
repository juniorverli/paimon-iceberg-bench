from pib import config, datagen, oracle


def test_oracle_matches_python_application_of_events(tiny_data):
    sf, stream = tiny_data["sf"], tiny_data["stream"]
    base = oracle.build_base(sf)
    rows = {t: {} for t in config.STREAMED_TABLES}
    for t in config.STREAMED_TABLES:
        names = [c for c, _ in config.SCHEMAS[t]]
        idx = [names.index(c) for c in config.PRIMARY_KEYS[t]]
        for r in base.execute(f"SELECT * FROM {t}").fetchall():
            rows[t][tuple(r[i] for i in idx)] = 1
    for e in datagen.load_events(stream):
        t = e["table"]
        img = e["after"] or e["before"]
        key = tuple(img[c] for c in config.PRIMARY_KEYS[t])
        if e["op"] == "d":
            rows[t].pop(key, None)
        else:
            rows[t][key] = 1
    con = oracle.build(sf, stream, 400)
    for t in config.STREAMED_TABLES:
        assert con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] == len(rows[t])


def test_oracle_prefix_semantics(tiny_data):
    sf, stream = tiny_data["sf"], tiny_data["stream"]
    base = oracle.build_base(sf)
    zero = oracle.build(sf, stream, 0)
    for t in config.TABLES:
        assert (
            base.execute(oracle.fingerprint_sql(t)).fetchall()
            == zero.execute(oracle.fingerprint_sql(t)).fetchall()
        )
    full = oracle.build(sf, stream, 400)
    assert (
        base.execute(oracle.fingerprint_sql("orders")).fetchall()
        != full.execute(oracle.fingerprint_sql("orders")).fetchall()
    )


def test_fingerprint_dialects_differ_only_in_length_function():
    ansi, flink = oracle.fingerprint_sql("customer"), oracle.fingerprint_sql("customer", "flink")
    assert "length(" in ansi and "char_length(" in flink and "char_length" not in ansi
