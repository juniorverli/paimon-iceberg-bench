"""Readers: Trino (Iceberg connector), DuckDB (iceberg extension) and Flink SQL (Paimon / Iceberg connectors)."""

from __future__ import annotations

import statistics
import time
from decimal import Decimal

import duckdb
import requests
import trino

from . import catalog, config, flink, sqlgen
from .config import RunSpec


def load_query(name: str) -> str:
    return (config.QUERY_DIR / f"{name}.sql").read_text().strip().rstrip(";")


def normalize(rows) -> list[tuple]:
    """Engine-neutral rows: numbers as Decimal, everything else as str."""
    out = []
    for r in rows:
        nr = []
        for v in r:
            if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool):
                nr.append(Decimal(str(v)))
            elif v is None:
                nr.append(None)
            else:
                nr.append(str(v))
        out.append(tuple(nr))
    return out


def rows_equal(a: list[tuple], b: list[tuple], tol: Decimal = Decimal("0.011")) -> tuple[bool, str]:
    """Compare normalized result sets: exact for strings, absolute tolerance for numbers.

    Engines disagree on the scale of avg() over decimals, hence a 0.011 tolerance (one cent).
    """
    if len(a) != len(b):
        return False, f"row count {len(a)} != {len(b)}"
    for i, (ra, rb) in enumerate(zip(a, b, strict=True)):
        if len(ra) != len(rb):
            return False, f"row {i}: width {len(ra)} != {len(rb)}"
        for j, (x, y) in enumerate(zip(ra, rb, strict=True)):
            if isinstance(x, Decimal) and isinstance(y, Decimal):
                if abs(x - y) > tol:
                    return False, f"row {i} col {j}: {x} != {y}"
            elif (x.strip() if isinstance(x, str) else x) != (y.strip() if isinstance(y, str) else y):
                # strings are compared modulo outer whitespace: Flink's tableau output trims cells
                return False, f"row {i} col {j}: {x!r} != {y!r}"
    return True, ""


class TrinoReader:
    name = "trino"

    def __init__(self, spec: RunSpec):
        self.spec = spec
        self.conn = trino.dbapi.connect(host=config.TRINO_HOST, port=config.TRINO_PORT, user="pib",
                                        catalog="polaris", schema=spec.namespace)

    def query(self, sql: str) -> tuple[list[tuple], float]:
        cur = self.conn.cursor()
        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        return rows, time.perf_counter() - t0

    def execute(self, sql: str) -> float:
        return self.query(sql)[1]


class DuckReader:
    """DuckDB reading Iceberg metadata located through Polaris (iceberg_scan on the current metadata.json)."""

    name = "duckdb"

    def __init__(self, spec: RunSpec):
        self.spec = spec
        self.con = duckdb.connect()
        self.con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
        self.con.execute(f"""CREATE SECRET pib_s3 (TYPE S3, KEY_ID '{config.S3_ACCESS_KEY}', SECRET '{config.S3_SECRET_KEY}',
            ENDPOINT '{config.S3_ENDPOINT.removeprefix("http://")}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
        self.refresh()

    def refresh(self) -> None:
        """Re-resolve every table's current metadata location from the catalog and recreate views."""
        for t in config.TABLES:
            meta = catalog.load_table(self.spec.namespace, t)
            if meta is None:
                continue
            loc = meta["metadata-location"]
            self.con.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM iceberg_scan('{loc}')")

    def query(self, sql: str) -> tuple[list[tuple], float]:
        t0 = time.perf_counter()
        rows = self.con.execute(sql).fetchall()
        return rows, time.perf_counter() - t0

    def execute(self, sql: str) -> float:
        return self.query(sql)[1]


def flink_run_queries(spec: RunSpec, via: str, queries: list[str], reps: int = 1) -> dict[str, dict]:
    """Run each query `reps` times with Flink batch SQL. Returns {query: {rows, durations_s}}.

    Latency is the Flink job duration from the REST API (excludes sql-client JVM start-up and
    planning in the client), so it is comparable to engine time in Trino/DuckDB, not to their
    client-side wall time.
    """
    stmts = [*sqlgen.PREAMBLE, *sqlgen.read_catalog_sql(spec, via)]
    order = []
    for q in queries:
        for _ in range(reps):
            stmts.append(load_query(q) + ";")
            order.append(q)
    out, new = flink.run_sql(f"read_{spec.run_id}_{via}", stmts)
    sets = flink.parse_tableau(out)
    if len(sets) != len(order):
        raise RuntimeError(f"expected {len(order)} result sets from Flink, got {len(sets)}")
    jobs_sorted = sorted(new, key=lambda j: j["start-time"])
    res: dict[str, dict] = {q: {"rows": None, "durations_s": []} for q in queries}
    for q, rs, j in zip(order, sets, jobs_sorted, strict=True):
        res[q]["rows"] = rs
        res[q]["durations_s"].append(j["duration"] / 1000.0)
    return res


def median_spread(xs: list[float]) -> dict[str, float]:
    xs = sorted(xs)
    return {"median": statistics.median(xs), "min": xs[0], "max": xs[-1], "n": len(xs)}


def flink_run_queries_raw(spec: RunSpec, via: str, sqls: list[str]) -> list[list[list[str]]]:
    """Run arbitrary SQL statements once each with Flink batch; returns result rows per statement."""
    stmts = [*sqlgen.PREAMBLE, *sqlgen.read_catalog_sql(spec, via), *[s.rstrip(";") + ";" for s in sqls]]
    out, _ = flink.run_sql(f"raw_{spec.run_id}_{via}", stmts)
    sets = flink.parse_tableau(out)
    if len(sets) != len(sqls):
        raise RuntimeError(f"expected {len(sqls)} result sets from Flink, got {len(sets)}")
    return sets
