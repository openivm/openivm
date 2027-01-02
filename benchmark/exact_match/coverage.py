"""Execute the pinned ClickBench workload and a separate positive control."""
import argparse
import csv
import hashlib
import json
import os
import platform
import random
import statistics
import sys
from collections import Counter
from math import ceil
from pathlib import Path
from time import perf_counter_ns
from urllib.request import urlopen

# The Linux wheel exports the C++ symbols resolved by loadable extensions.
flags = sys.getdlopenflags()
try:
    sys.setdlopenflags(flags | os.RTLD_GLOBAL)
    import duckdb
finally:
    sys.setdlopenflags(flags)

RAW = "https://raw.githubusercontent.com/"
SQL = RAW + "ClickHouse/ClickBench/9c7ce3f52e950876c0ef791b47b8834375306983/duckdb/"
FIXTURE = RAW + "tamnd/rudb/74a1cc1931d199af0bcca71c1c702bbc1d2f5600/crates/rudb/testdata/"
INPUTS = {
    "create.sql": (SQL, "8065807651b163ab7006b8e451d820e2f6ddc757a6c6bd033800fe1dbc3f81e7"),
    "queries.sql": (SQL, "274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6"),
    "hits.parquet": (FIXTURE, "d37cb5d1f9ae34fc12ff1062baddcc8f604dd04dbbd8b624d2dcc2a7b89c919c"),
}
# One independently reviewed disqualifier per one-based SQL line. The file
# digests above prevent reusing this classification on a changed workload.
REASONS = {
    "no grouped aggregate": [1, 2, 3, 4, 5, 6, 7, 20, 21, 24, 25, 26, 27, 30],
    "filter below aggregate": [8, *range(11, 16), 22, 23, 28, 29, 31, 32, *range(37, 44)],
    "COUNT DISTINCT": [9, 10],
    "BIGINT group key UserID": [16, 17, 18, 19],
    "BIGINT group key WatchID": [33],
    "VARCHAR group key URL": [34, 35],
    "computed group keys": [36],
}
QUERY = "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM amounts GROUP BY k"
CONFIG = {"allow_unsigned_extensions": "true", "threads": 1, "memory_limit": "1GB"}


def check(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def inputs(folder):
    folder.mkdir(parents=True, exist_ok=True)
    for name, (base, digest) in INPUTS.items():
        path = folder / name
        if not path.exists():
            with urlopen(base + name, timeout=60) as response:
                data = response.read()
            check(hashlib.sha256(data).hexdigest() == digest, name)
            path.write_bytes(data)
        check(hashlib.sha256(path.read_bytes()).hexdigest() == digest, name)


def connect(ext):
    c = duckdb.connect(config=CONFIG)
    c.load_extension(str(ext))
    c.execute("SET openivm_disable_daemon=true; SET openivm_enable_view_matching=true")
    return c


def result(c, sql):
    r = c.execute(sql)
    return [(x[0], str(x[1])) for x in r.description], r.fetchall()


def profile(c, sql):
    c.enable_profiling()
    try:
        data = result(c, sql)
        plan = json.loads(c.get_profiling_information())
    finally:
        c.disable_profiling()

    def tables(nodes):
        for node in nodes:
            if "Table" in node["extra_info"]:
                yield node["extra_info"]["Table"]
            yield from tables(node.get("children", []))

    return data, list(tables(plan.get("operator", []))), plan


def parity(c, actual, expected, ordered=False):
    check(actual[0] == expected[0], "column names or types differ")
    if ordered:
        check(actual[1] == expected[1], "ordered rows differ")
    # Compare fetched results, never a wrapper that replans the measured query.
    schema = ",".join(f"v{i} {t}" for i, (_, t) in enumerate(expected[0]))
    placeholders = ",".join("?" for _ in expected[0])
    for name, rows in (("observed", actual[1]), ("reference_rows", expected[1])):
        c.execute(f"CREATE OR REPLACE TEMP TABLE {name} ({schema})")
        if rows:
            c.executemany(f"INSERT INTO {name} VALUES ({placeholders})", rows)
    delta = c.execute("""(FROM observed EXCEPT ALL FROM reference_rows)
                         UNION ALL (FROM reference_rows EXCEPT ALL FROM observed)""")
    check(delta.fetchone() is None, "row multiplicities differ")


def workload(args):
    inputs(args.cache)
    queries = (args.cache / "queries.sql").read_text().splitlines()
    reasons = {i: r for r, ids in REASONS.items() for i in ids}
    check(len(queries) == 43 and set(reasons) == set(range(1, 44)), "query manifest")
    rows = []
    with connect(args.extension) as c, duckdb.connect(config=CONFIG) as compare:
        c.execute((args.cache / "create.sql").read_text())
        c.execute("INSERT INTO hits BY NAME FROM read_parquet(?)", [str(args.cache / "hits.parquet")])
        check(c.table("hits").shape == (10000, 105), "fixture shape")
        # Install a valid key over the same source, without altering public SQL.
        c.execute("CREATE MATERIALIZED VIEW by_ip AS SELECT ClientIP, COUNT(*) AS n FROM hits GROUP BY ClientIP")
        ref = c.cursor()
        ref.execute("SET openivm_enable_view_matching=false")
        probe = "SELECT ClientIP, COUNT(*) AS n FROM hits GROUP BY ClientIP"
        actual, scans, _ = profile(c, probe)
        check(len(scans) == 1 and "openivm_visible_" in scans[0], ("fixture control", scans))
        parity(compare, actual, result(ref, probe))
        for i, sql in enumerate(queries, 1):
            expected = result(ref, sql)
            actual, scans, plan = profile(c, sql)
            parity(compare, actual, expected, "ORDER BY" in sql.upper())
            note = ""
            if i == 1 and plan.get("result") == "error":
                # DuckDB 2.0.1's metadata-only COUNT has no operator profile.
                c.execute("SET disabled_optimizers='statistics_propagation'")
                try:
                    retry, scans, plan = profile(c, sql)
                    parity(compare, retry, expected)
                finally:
                    c.execute("RESET disabled_optimizers")
                note = "default profile unavailable; scan from statistics_propagation off"
            check(set(scans) == {"memory.main.hits"}, (i, scans))
            rows.append((i, False, reasons[i], " | ".join(scans), note, len(actual[1]), "pass", sql))
    with (args.out / "queries.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "eligible", "reason", "scan", "note", "rows", "parity", "sql"])
        writer.writerows(rows)
    print("ClickBench synthetic fixture: 0/43 eligible, hits/eligible N/A, 43 parity checks passed")


def timed(c, sql):
    start = perf_counter_ns()
    data = result(c, sql)
    return (perf_counter_ns() - start) / 1e6, data


def seed(c, n, groups):
    c.execute(f"""CREATE TABLE amounts AS SELECT
        CASE WHEN i%101<>0 THEN (i%{groups})::INTEGER END k,
        CASE WHEN i%17<>0 THEN (i%13)::INTEGER END v FROM range({n}) t(i)""")


def control(ext, n, groups, repeats):
    rng = random.Random(412)
    modes = ["no_mv", "off", "miss", "hit"]
    db = {mode: connect(ext) for mode in modes}
    stats = {}
    try:
        for mode, c in db.items():
            seed(c, n - (mode == "miss"), groups)
            if mode != "no_mv":
                stats[mode + "_create_ms"], _ = timed(c, "CREATE MATERIALIZED VIEW sums AS " + QUERY)
            if mode in ("no_mv", "off"):
                c.execute("SET openivm_enable_view_matching=false")
            if mode == "miss":
                i = n - 1
                c.execute("INSERT INTO amounts VALUES (?, ?)",
                          [i % groups if i % 101 else None, i % 13 if i % 17 else None])
        ref = db["hit"].cursor()
        ref.execute("SET openivm_enable_view_matching=false")
        with duckdb.connect(config=CONFIG) as compare:
            expected = result(ref, QUERY)
            samples = {mode: [] for mode in modes}
            for _ in range(repeats + 1):
                rng.shuffle(modes)
                for mode in modes:
                    ms, data = timed(db[mode], QUERY)
                    check(data[0] == expected[0] and Counter(data[1]) == Counter(expected[1]), mode)
                    samples[mode].append(ms)

            def verify(c, label, hit):
                data, scans, _ = profile(c, QUERY)
                parity(compare, data, result(ref, QUERY))
                check(len(scans) == 1 and (scans[0].startswith("memory.main.openivm_visible_")
                      if hit else scans[0] == "memory.main.amounts"), (label, scans))
                stats[label + "_scan"] = scans[0]

            for mode, times in samples.items():
                verify(db[mode], mode, mode == "hit")
                warm = sorted(times[1:])
                stats[mode] = dict(first_ms=times[0], warm_n=repeats,
                                   p50_ms=statistics.median(warm), p95_ms=warm[ceil(.95 * repeats) - 1])
            c = db["hit"]
            c.execute("BEGIN; INSERT INTO amounts VALUES (1, 9); ROLLBACK")
            verify(c, "rollback", True)
            lagging = "SELECT k, COUNT(*) AS n FROM amounts GROUP BY k"
            c.execute("CREATE MATERIALIZED VIEW lagging AS " + lagging)
            for size in (1, 1000):
                sql = f"INSERT INTO amounts SELECT 1, 9 FROM range({size})"
                stats[f"write_no_mv_{size}_ms"], _ = timed(db["no_mv"], sql)
                stats[f"write_two_mvs_{size}_ms"], _ = timed(c, sql)
                verify(c, f"pending_{size}", False)
                stats[f"refresh_{size}_ms"], _ = timed(c, "PRAGMA refresh('sums')")
                verify(c, f"refreshed_{size}", True)
                data, scans, _ = profile(c, lagging)
                check(scans == ["memory.main.amounts"], ("lagging", scans))
                parity(compare, data, result(ref, lagging))
                stats[f"lagging_{size}_scan"] = scans[0]
                check(c.execute("SELECT count(*) FROM openivm_delta_amounts").fetchone()[0] > 0,
                      "lagging consumer lost pending rows")
        return stats
    finally:
        for c in db.values():
            c.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("extension", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--cache", type=Path, default=Path("clickbench-inputs"))
    p.add_argument("--repeats", type=int, default=25)
    args = p.parse_args()
    args.extension = args.extension.resolve(strict=True)
    args.out.mkdir(parents=True, exist_ok=False)
    check(args.repeats > 0, "positive repeats required")
    with connect(args.extension) as c:
        engine = c.execute("PRAGMA version").fetchone()
        version = c.execute("SELECT extension_version FROM duckdb_extensions() WHERE extension_name='openivm'").fetchone()
        check(engine[:2] == ("v2.0.1", "8d78114e90"), engine)
    report = dict(engine=engine, extension=version[0], machine=platform.platform(),
                  config=CONFIG, inputs=INPUTS, python=sys.version, cpu_count=os.cpu_count())
    workload(args)
    report["controls"] = {f"{n}_{g}": control(args.extension, n, g, args.repeats)
                          for n, g in [(10000, 16), (1000000, 257)]}
    (args.out / "controls.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Native controls passed at both scales")


if __name__ == "__main__":
    main()
