"""Correctness oracle: DuckDB applies the same change events directly to the initial TPC-H tables.

The expected final state is: initial rows, minus every key the stream touched, plus the last
image of each touched key that was not deleted. Variants must reproduce it exactly.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

from . import config, datagen

_DUCK_TYPES = {"STRING": "VARCHAR", "INT": "INTEGER"}


def duck_type(t: str) -> str:
    return _DUCK_TYPES.get(t, t)


def build_base(sf: float, materialize: bool = True) -> duckdb.DuckDBPyConnection:
    """DuckDB with the initial TPC-H tables. materialize=False uses views over the Parquet files (large SF)."""
    con = duckdb.connect()
    # bounded so the check cannot push the shared host (and the task manager) into swap
    con.execute("SET memory_limit='2GB'; SET threads=4;")
    pq = datagen.sf_dir(sf) / "parquet"
    kind = "TABLE" if materialize else "VIEW"
    for t in config.TABLES:
        con.execute(f"CREATE {kind} {t} AS SELECT * FROM '{pq}/{t}.parquet'")
    return con


def build(sf: float, stream_dir: Path, n_events: int) -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB holding the expected final tables after the first `n_events` events."""
    con = build_base(sf)
    for t in config.STREAMED_TABLES:
        struct = ", ".join(f"{c} {duck_type(ty)}" for c, ty in config.SCHEMAS[t])
        pk = config.PRIMARY_KEYS[t]
        keys = ", ".join(f"coalesce(after.{c}, before.{c}) AS k_{c}" for c in pk)
        kcols = ", ".join(f"k_{c}" for c in pk)
        con.execute(f"""
            CREATE TEMP TABLE last_{t} AS
            SELECT * EXCLUDE rn FROM (
              SELECT *, row_number() OVER (PARTITION BY {kcols} ORDER BY seq DESC) AS rn FROM (
                SELECT seq, op, after, {keys} FROM (
                  SELECT row_number() OVER () AS seq, * FROM read_json('{stream_dir}/events.jsonl',
                    format='newline_delimited',
                    columns={{'table':'VARCHAR','op':'VARCHAR','before':'STRUCT({struct})','after':'STRUCT({struct})'}})
                ) WHERE seq <= {n_events} AND "table" = '{t}')
            ) WHERE rn = 1""")
        con.execute(f"DELETE FROM {t} WHERE ({', '.join(pk)}) IN (SELECT {kcols} FROM last_{t})")
        con.execute(f"INSERT INTO {t} SELECT after.* FROM last_{t} WHERE op <> 'd'")
    return con


def fingerprint_sql(table: str, dialect: str = "ansi") -> str:
    """Engine-neutral checksum query for a table (works on Trino, DuckDB and Flink SQL)."""
    parts = ["count(*)"]
    for c, t in config.SCHEMAS[table]:
        if t in ("BIGINT", "INT") or t.startswith("DECIMAL"):
            parts.append(f"sum(CAST({c} AS BIGINT))" if t in ("BIGINT", "INT") else f"sum({c})")
        elif t == "STRING":
            parts.append(f"sum({'char_length' if dialect == 'flink' else 'length'}({c}))")
        elif t == "DATE":
            parts.append(
                f"sum(extract(year from {c}) * 372 + extract(month from {c}) * 31 + extract(day from {c}))"
            )
    where = f" WHERE o_orderkey < {config.MARKER_BASE}" if table == "orders" else ""
    return f"SELECT {', '.join(parts)} FROM {table}{where}"
