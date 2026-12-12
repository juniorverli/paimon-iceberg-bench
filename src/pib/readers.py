"""Readers used only to verify what the writers produced: DuckDB (iceberg extension) and Flink SQL."""

from __future__ import annotations

import re
import time
from decimal import Decimal

import duckdb

from . import catalog, config, flink, sqlgen
from .config import RunSpec

NUM = re.compile(r"^-?\d+(\.\d+)?$")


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
            elif isinstance(v, str) and NUM.match(v):
                nr.append(Decimal(v))
            else:
                nr.append(str(v))
        out.append(tuple(nr))
    return out


def rows_equal(a: list[tuple], b: list[tuple], tol: Decimal = Decimal(0)) -> tuple[bool, str]:
    if len(a) != len(b):
        return False, f"row count {len(a)} != {len(b)}"
    for i, (ra, rb) in enumerate(zip(a, b, strict=True)):
        for j, (x, y) in enumerate(zip(ra, rb, strict=True)):
            if isinstance(x, Decimal) and isinstance(y, Decimal):
                if abs(x - y) > tol:
                    return False, f"row {i} col {j}: {x} != {y}"
            elif x != y:
                return False, f"row {i} col {j}: {x!r} != {y!r}"
    return True, ""


class DuckReader:
    """DuckDB reading Iceberg tables: metadata location resolved through Polaris, then iceberg_scan."""

    def __init__(self, spec: RunSpec, memory_limit: str = "2GB", threads: int = 4):
        self.spec = spec
        self.con = duckdb.connect()
        self.con.execute(f"SET memory_limit='{memory_limit}'; SET threads={threads};")
        self.con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
        self.con.execute(f"""CREATE SECRET pib_s3 (TYPE S3, KEY_ID '{config.S3_ACCESS_KEY}', SECRET '{config.S3_SECRET_KEY}',
            ENDPOINT '{config.S3_ENDPOINT.removeprefix("http://")}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
        self.locations: dict[str, str] = {}
        for t in config.TABLES:
            meta = catalog.load_table(spec.namespace, t)
            if meta is not None:
                self.locations[t] = meta["metadata-location"]
                self.con.execute(
                    f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM iceberg_scan('{self.locations[t]}')"
                )

    def query(self, sql: str) -> tuple[list[tuple], float]:
        t0 = time.perf_counter()
        rows = self.con.execute(sql).fetchall()
        return rows, time.perf_counter() - t0


def duck_fingerprints(spec: RunSpec, sqls: dict[str, str]) -> tuple[dict[str, list], dict[str, float]]:
    """Run one fingerprint query per table with DuckDB; rows and seconds per table.

    Meant to run in a spawned child process (see scenarios.verify): DuckDB does not hand memory back to the OS,
    and reading an Iceberg table with many equality-delete files can take several GB.
    """
    rd = DuckReader(spec, memory_limit="1500MB", threads=2)
    rows, secs = {}, {}
    for t, sql in sqls.items():
        rows[t], secs[t] = rd.query(sql)
    return rows, secs


def flink_fingerprints(spec: RunSpec, via: str, sqls: list[str]) -> list[list[list[str]]]:
    """Run SQL statements once each with Flink batch (via='paimon'|'iceberg'); result rows per statement."""
    stmts = [*sqlgen.PREAMBLE, *sqlgen.read_catalog_sql(spec, via), *[s.rstrip(";") + ";" for s in sqls]]
    out, _ = flink.run_sql(f"verify_{spec.run_id}_{via}", stmts)
    sets = flink.parse_tableau(out)
    if len(sets) != len(sqls):
        raise RuntimeError(f"expected {len(sqls)} result sets from Flink, got {len(sets)}")
    return sets
