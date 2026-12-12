"""Input data: TPC-H from DuckDB's tpch extension plus a seeded, replayable change stream.

The change stream is generated ONCE from the TPC-H keys and written to a JSONL file together
with its parameters. Every variant replays the same file into Kafka, so all variants see
byte-identical input. No Faker and no Flink datagen is used for measured input.
"""

from __future__ import annotations

import datetime as dt
import json
import random
from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path

import duckdb

from . import config


def sf_dir(sf: float) -> Path:
    return config.DATA_DIR / f"sf{str(sf).replace('.', '_')}"


def generate_tpch(sf: float, force: bool = False) -> Path:
    """Generate TPC-H at scale factor `sf` into parquet (oracle/DuckDB) and pipe-CSV (Flink bulk load)."""
    out = sf_dir(sf)
    complete = all((out / "csv" / f"{t}.csv").exists() for t in config.TABLES)
    if (out / "DONE").exists() and complete and not force:
        return out
    (out / "csv").mkdir(parents=True, exist_ok=True)
    (out / "parquet").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    # bounded: the data generator must not starve the Flink task manager that shares this machine
    con.execute("SET memory_limit='3GB'; SET threads=4;")
    con.execute("INSTALL tpch; LOAD tpch;")
    con.execute(f"CALL dbgen(sf={sf})")
    for t in config.TABLES:
        cols = ", ".join(c for c, _ in config.SCHEMAS[t])
        con.execute(
            f"COPY (SELECT {cols} FROM {t} ORDER BY 1) TO '{out}/parquet/{t}.parquet' (FORMAT parquet)"
        )
        con.execute(
            f"COPY (SELECT {cols} FROM {t}) TO '{out}/csv/{t}.csv' (FORMAT csv, DELIMITER '|', HEADER false)"
        )
    (out / "DONE").write_text(f"duckdb {duckdb.__version__} tpch sf={sf}\n")
    return out


# ---------------------------------------------------------------- change stream


@dataclass(frozen=True)
class StreamParams:
    seed: int = 42
    n_events: int = 100_000
    mix_update: float = 0.70  # share of operations that update an existing row
    mix_insert: float = 0.20  # RF1-style: a new order plus 1..7 lineitems
    mix_delete: float = 0.10  # RF2-style: delete an order and its lineitems
    skew: str = "uniform"  # "uniform" | "hot" (80% of updates hit 20% of the pool)
    lineitem_update_share: float = 0.8
    sf: float = 0.1

    @property
    def stream_id(self) -> str:
        return (
            f"sf{str(self.sf).replace('.', '_')}-s{self.seed}-n{self.n_events}-"
            f"{int(self.mix_update * 100)}_{int(self.mix_insert * 100)}_{int(self.mix_delete * 100)}-{self.skew}"
        )


def _jsonable(row: dict) -> dict:
    out = {}
    for k, v in row.items():
        if isinstance(v, Decimal):
            out[k] = f"{v:.2f}"
        elif isinstance(v, (dt.date, dt.datetime)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


def _fetch(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict]:
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


class _Gen:
    def __init__(self, p: StreamParams, con: duckdb.DuckDBPyConnection):
        self.p, self.con = p, con
        self.rng = random.Random(p.seed)
        pq = sf_dir(p.sf) / "parquet"
        n_ops = max(p.n_events // 3, 100)
        n_orders = con.execute(f"SELECT count(*), max(o_orderkey) FROM '{pq}/orders.parquet'").fetchone()
        self.next_key = n_orders[1] + 1
        self.max_cust = con.execute(f"SELECT max(c_custkey) FROM '{pq}/customer.parquet'").fetchone()[0]
        self.max_part = con.execute(f"SELECT max(l_partkey) FROM '{pq}/lineitem.parquet'").fetchone()[0]
        self.max_supp = con.execute(f"SELECT max(s_suppkey) FROM '{pq}/supplier.parquet'").fetchone()[0]
        s = p.seed
        # disjoint pools: orders to update, orders whose lineitems get updated, orders to delete
        take = min(n_orders[0] // 3, n_ops)

        def pool(offset: int, n: int) -> list[int]:
            return [
                r[0]
                for r in con.execute(
                    f"SELECT o_orderkey FROM '{pq}/orders.parquet' ORDER BY hash(o_orderkey + {s}) "
                    f"OFFSET {offset} LIMIT {n}"
                ).fetchall()
            ]

        self.upd_keys = pool(0, take)
        self.li_order_keys = pool(take, take)
        self.del_keys = pool(2 * take, max(take // 2, 10))
        self.orders = {
            r["o_orderkey"]: r
            for r in _fetch(
                con,
                f"""SELECT * FROM '{pq}/orders.parquet'
            WHERE o_orderkey IN ({",".join(map(str, self.upd_keys))})""",
            )
        }
        li = _fetch(
            con,
            f"""SELECT * FROM '{pq}/lineitem.parquet'
            WHERE l_orderkey IN ({",".join(map(str, self.li_order_keys))})""",
        )
        self.li = {(r["l_orderkey"], r["l_linenumber"]): r for r in li}
        self.li_keys = sorted(self.li)
        dl = _fetch(
            con,
            f"""SELECT * FROM '{pq}/lineitem.parquet'
            WHERE l_orderkey IN ({",".join(map(str, self.del_keys))})""",
        )
        self.del_li: dict[int, list[dict]] = {}
        for r in dl:
            self.del_li.setdefault(r["l_orderkey"], []).append(r)
        self.del_orders = {
            r["o_orderkey"]: r
            for r in _fetch(
                con,
                f"""SELECT * FROM '{pq}/orders.parquet'
            WHERE o_orderkey IN ({",".join(map(str, self.del_keys))})""",
            )
        }
        self.del_i = 0
        self.template = self.orders[self.upd_keys[0]]

    def pick(self, seq: list):
        n = len(seq)
        if self.p.skew == "hot" and self.rng.random() < 0.8:
            return seq[self.rng.randrange(max(1, n // 5))]
        return seq[self.rng.randrange(n)]

    def ev(self, table: str, op: str, before: dict | None, after: dict | None) -> dict:
        return {
            "table": table,
            "op": op,
            "before": _jsonable(before) if before else None,
            "after": _jsonable(after) if after else None,
        }

    def update_order(self) -> list[dict]:
        k = self.pick(self.upd_keys)
        old = self.orders[k]
        new = dict(old)
        new["o_orderstatus"] = self.rng.choice("OFP")
        new["o_totalprice"] = (old["o_totalprice"] + Decimal(self.rng.randint(1, 5000)) / 100).quantize(
            Decimal("0.01")
        )
        new["o_comment"] = f"upd{self.rng.randrange(10**6)}"
        self.orders[k] = new
        return [self.ev("orders", "u", old, new)]

    def update_lineitem(self) -> list[dict]:
        k = self.pick(self.li_keys)
        old = self.li[k]
        new = dict(old)
        new["l_quantity"] = Decimal(self.rng.randint(1, 50))
        new["l_shipdate"] = old["l_shipdate"] + dt.timedelta(days=self.rng.randint(1, 30))
        new["l_linestatus"] = self.rng.choice("OF")
        self.li[k] = new
        return [self.ev("lineitem", "u", old, new)]

    def insert_order(self) -> list[dict]:
        r, k = self.rng, self.next_key
        self.next_key += 1
        date = dt.date(1992, 1, 1) + dt.timedelta(days=r.randrange(2400))
        o = dict(self.template)
        o.update(
            o_orderkey=k,
            o_custkey=r.randint(1, self.max_cust),
            o_orderstatus="O",
            o_totalprice=Decimal(0),
            o_orderdate=date,
            o_orderpriority=f"{r.randint(1, 5)}-NEW",
            o_clerk=f"Clerk#{r.randint(1, 1000):09d}",
            o_shippriority=0,
            o_comment="rf1 new order",
        )
        items, total = [], Decimal(0)
        for n in range(1, r.randint(1, 7) + 1):
            qty = Decimal(r.randint(1, 50))
            price = (qty * Decimal(r.randint(90000, 200000)) / 100).quantize(Decimal("0.01"))
            ship = date + dt.timedelta(days=r.randint(1, 121))
            items.append(
                {
                    "l_orderkey": k,
                    "l_partkey": r.randint(1, self.max_part),
                    "l_suppkey": r.randint(1, self.max_supp),
                    "l_linenumber": n,
                    "l_quantity": qty,
                    "l_extendedprice": price,
                    "l_discount": Decimal(r.randint(0, 10)) / 100,
                    "l_tax": Decimal(r.randint(0, 8)) / 100,
                    "l_returnflag": r.choice("RAN"),
                    "l_linestatus": "O",
                    "l_shipdate": ship,
                    "l_commitdate": date + dt.timedelta(days=r.randint(30, 90)),
                    "l_receiptdate": ship + dt.timedelta(days=r.randint(1, 30)),
                    "l_shipinstruct": "DELIVER IN PERSON",
                    "l_shipmode": r.choice(["AIR", "MAIL", "RAIL", "SHIP", "TRUCK"]),
                    "l_comment": "rf1 new line",
                }
            )
            total += price
        o["o_totalprice"] = total
        return [self.ev("orders", "c", None, o), *[self.ev("lineitem", "c", None, i) for i in items]]

    def delete_order(self) -> list[dict]:
        if self.del_i >= len(self.del_keys):
            return self.update_order()
        k = self.del_keys[self.del_i]
        self.del_i += 1
        evs = [
            self.ev("lineitem", "d", li, None)
            for li in sorted(self.del_li.get(k, []), key=lambda x: x["l_linenumber"])
        ]
        return [*evs, self.ev("orders", "d", self.del_orders[k], None)]

    def run(self) -> list[dict]:
        p, out = self.p, []
        ops = [
            (self.update_order, p.mix_update * (1 - p.lineitem_update_share)),
            (self.update_lineitem, p.mix_update * p.lineitem_update_share),
            (self.insert_order, p.mix_insert),
            (self.delete_order, p.mix_delete),
        ]
        fns, weights = [f for f, _ in ops], [w for _, w in ops]
        while len(out) < p.n_events:
            out.extend(self.rng.choices(fns, weights)[0]())
        return out[: p.n_events]


def generate_stream(p: StreamParams, force: bool = False) -> Path:
    """Write the change stream (JSONL, one Debezium-style event per line) and its parameters."""
    out = sf_dir(p.sf) / "streams" / p.stream_id
    if (out / "events.jsonl").exists() and not force:
        return out
    generate_tpch(p.sf)
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    events = _Gen(p, con).run()
    with open(out / "events.jsonl", "w") as f:
        f.writelines(json.dumps(e, separators=(",", ":")) + "\n" for e in events)
    counts: dict[str, int] = {}
    for e in events:
        counts[f"{e['table']}:{e['op']}"] = counts.get(f"{e['table']}:{e['op']}", 0) + 1
    (out / "params.json").write_text(json.dumps({**asdict(p), "event_counts": counts}, indent=2))
    return out


def load_events(stream_dir: Path, limit: int | None = None):
    with open(stream_dir / "events.jsonl") as f:
        for i, line in enumerate(f):
            if limit is not None and i >= limit:
                return
            yield json.loads(line)
