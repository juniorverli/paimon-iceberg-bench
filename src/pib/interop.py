"""Interoperability check: can a given DuckDB version read B's Iceberg view and C's Iceberg tables?

Writes TPC-H SF 0.01 with variants B and C (bulk), then reads every table through Polaris' metadata location with
the project's DuckDB and with other DuckDB versions in throwaway environments (`uv run --with duckdb==X`).
Each reader's row counts and checksums are compared with the oracle. Not a timing: a yes/no per version.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time

from . import catalog, config, datagen, flink, oracle, readers, scenarios, sqlgen
from .config import RunSpec

READ_SCRIPT = r"""
import json, sys, duckdb
args = json.loads(sys.argv[1])
con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
con.execute(args["secret"])
out = {"duckdb": duckdb.__version__, "tables": {}}
for t, (loc, sql) in args["tables"].items():
    try:
        rows = con.execute(sql.replace("FROM " + t, f"FROM iceberg_scan('{loc}')", 1)).fetchall()
        out["tables"][t] = {"rows": [[str(v) for v in r] for r in rows]}
    except Exception as exc:
        out["tables"][t] = {"error": f"{type(exc).__name__}: {str(exc)[:400]}"}
print(json.dumps(out))
"""


def read_with(version: str | None, tables: dict[str, tuple[str, str]]) -> dict:
    secret = (
        f"CREATE SECRET pib_s3 (TYPE S3, KEY_ID '{config.S3_ACCESS_KEY}', SECRET '{config.S3_SECRET_KEY}', "
        f"ENDPOINT '{config.S3_ENDPOINT.removeprefix('http://')}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
    )
    arg = json.dumps({"secret": secret, "tables": tables})
    cmd = (
        [sys.executable, "-c", READ_SCRIPT, arg]
        if version is None
        else ["uv", "run", "--no-project", "--with", f"duckdb=={version}", "python", "-c", READ_SCRIPT, arg]
    )
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        return {"duckdb": version, "error": r.stderr[-1500:]}
    return json.loads(r.stdout.strip().splitlines()[-1])


def run(versions: list[str], out_path) -> dict:
    sf = 0.01
    sf_dir = datagen.generate_tpch(sf)
    exp = scenarios.expected_fingerprints(sf)
    res: dict = {"started": time.strftime("%Y-%m-%dT%H:%M:%S"), "sf": sf, "results": {}}
    for v, fc in (("B", 1), ("C", None)):
        spec = RunSpec(v, fc_delta_commits=fc, sf=sf)
        scenarios.clean_run(spec)
        flink.run_sql(f"ddl_{spec.run_id}", sqlgen.ddl_sql(spec))
        flink.run_sql(f"bulk_{spec.run_id}", sqlgen.insert_sql(spec, f"/data/{sf_dir.name}"))
        tables = {
            t: (catalog.load_table(spec.namespace, t)["metadata-location"], oracle.fingerprint_sql(t))
            for t in config.TABLES
        }
        per_version = {}
        for ver in [None, *versions]:
            got = read_with(ver, tables)
            label = got.get("duckdb") or ver
            if "error" in got:
                per_version[label] = {"ok": False, "error": got["error"]}
                continue
            checks = {}
            for t in config.TABLES:
                tr = got["tables"][t]
                if "error" in tr:
                    checks[t] = {"ok": False, "error": tr["error"]}
                else:
                    ok, msg = readers.rows_equal(readers.normalize(tr["rows"]), exp[t])
                    checks[t] = {"ok": ok, "detail": msg}
            per_version[label] = {"ok": all(c["ok"] for c in checks.values()), "tables": checks}
        res["results"][v] = per_version
        scenarios.clean_run(spec)
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(res, indent=1))
    return res
