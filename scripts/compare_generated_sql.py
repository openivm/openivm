#!/usr/bin/env python3
"""Compare the SQL that two builds generate while they run the SQL tests.

    scripts/compare_generated_sql.py capture OUT [TEST ...]    (once for each build)
    scripts/compare_generated_sql.py compare BEFORE AFTER

capture runs the tests with the compiled SQL archive on. After each test it saves the CREATE and refresh
programs that ran, and the Spark refresh program of each view. compare prints the programs that differ
and exits with 1 if there are any. Timestamps and clock-based names differ between two runs of one build,
so compare numbers them within each program. It also ignores where a line breaks: the printer wraps a line
by its length, which the digits of a timestamp change.

Two more things differ between two runs of one build, and capture avoids both. A test with a concurrent loop
generates SQL that depends on the interleaving, so capture skips it. A refresh that reads its changed keys gets
them in the order in which the threads finish, so capture runs with one thread.

Two builds of different commits differ in their version, which CREATE stores with a view that is refreshed in
full. capture saves the version of its build, and compare ignores it.
"""

import argparse
import csv
import difflib
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Differs between two runs of one build: a timestamp literal, the clock reading that ends a generated name, and
# the one that starts the signature of a full-refresh plan.
VOLATILE = re.compile(
    r"'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?(?:[+-]\d\d(?::\d\d)?)?'|(?<=_)\d{13,}\b|(?<=')\d{13,}(?=/)"
)
# A quoted string or name, or a run of white space outside one.
LAYOUT = re.compile(r"""('(?:[^']|'')*'|"(?:[^"]|"")*"|`[^`]*`)|\s+""")
CONCURRENT = re.compile(r"(?m)^concurrent(loop|foreach)\b")

# The test runner executes this after each test. Every statement may fail: a test can end without views, and the
# Spark compiler rejects some views with an internal error.
CLEANUP = """
set always_fail_error_messages

statement maybe
CREATE OR REPLACE TEMP MACRO openivm_capture_name(parts) AS array_to_string([format('"{}"', replace(part, '"', '""')) for part in parts], '.')
----
<REGEX>:(?s).*

# A lake keeps its archive in its metadata database, which duckdb_tables() does not list.
statement maybe
SET VARIABLE openivm_capture_archives = (SELECT list(DISTINCT archive ORDER BY archive) FROM (
SELECT openivm_capture_name([database_name, schema_name]) AS archive FROM duckdb_tables() WHERE table_name = 'openivm_compiled_programs'
UNION ALL
SELECT openivm_capture_name(['__ducklake_metadata_' || database_name, schema_name]) FROM duckdb_databases(), unnest(['openivm', current_setting('openivm_metadata_schema')]) AS schemas(schema_name) WHERE type = 'ducklake' AND schema_name != ''))
----
<REGEX>:(?s).*

loop i 1 @ARCHIVES@

statement maybe
COPY (SELECT concat_ws(' ', openivm_capture_name([view_catalog, view_schema, view_sql_name]), operation, version) AS program, stmt_order, sql FROM query_table(getvariable('openivm_capture_archives')[{i}] || '.openivm_compiled_programs') JOIN query_table(getvariable('openivm_capture_archives')[{i}] || '.openivm_compiled_statements') USING (view_name, operation, version)) TO '@OUT@/{TEST_NAME__NO_SLASH}.duckdb{i}.csv'
----
<REGEX>:(?s).*

endloop

statement maybe
SET VARIABLE openivm_capture_views = (SELECT list(view ORDER BY view) FROM (SELECT openivm_capture_name([database_name, schema_name, view_name]) AS view FROM duckdb_views() WHERE NOT internal))
----
<REGEX>:(?s).*

loop i 1 @VIEWS@

statement maybe
COPY (SELECT getvariable('openivm_capture_views')[{i}] || ' spark refresh' AS program, stmt_order, '-- ' || stmt_kind || chr(10) || sql AS sql FROM openivm_compile_with_facts(coalesce(getvariable('openivm_capture_views')[{i}], ''), '{"target_dialect":"spark","compile_only":true}')) TO '@OUT@/{TEST_NAME__NO_SLASH}.spark{i}.csv'
----
<REGEX>:(?s).*

endloop

statement maybe
COPY (SELECT len(getvariable('openivm_capture_archives')), len(getvariable('openivm_capture_views'))) TO '@OUT@/{TEST_NAME__NO_SLASH}.count' (FORMAT csv, HEADER false)
----
<REGEX>:(?s).*

statement maybe
COPY (SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'openivm') TO '@OUT@/version' (FORMAT csv, HEADER false, QUOTE '')
----
<REGEX>:(?s).*
"""
# The most metadata locations and views that the loops above save for a test. capture fails if a test has more.
LIMITS = {"@ARCHIVES@": 8, "@VIEWS@": 1024}


def capture(out, unittest, patterns):
    tests = sorted(
        {path.relative_to(ROOT) for pattern in patterns or ["test/sql/*.test"] for path in ROOT.glob(pattern)}
    )
    deterministic = [str(test) for test in tests if not CONCURRENT.search((ROOT / test).read_text())]
    if not deterministic:
        sys.exit("No test to run: name test files relative to the repository")
    print(f"Running {len(deterministic)} tests, skipping {len(tests) - len(deterministic)} with a concurrent loop")
    sys.stdout.flush()
    out.mkdir(parents=True)
    selection = out / "tests.txt"
    selection.write_text("\n".join(deterministic) + "\n")
    cleanup = out / "capture.test"
    script = CLEANUP.replace("@OUT@", str(out).replace("'", "''"))
    for name, limit in LIMITS.items():
        script = script.replace(name, str(limit + 1))
    cleanup.write_text(script)
    config = out / "config.json"
    config.write_text(
        json.dumps(
            {
                "description": "Capture the generated SQL of each test.",
                "statically_loaded_extensions": ["core_functions", "openivm"],
                "on_new_connection": "SET threads = 1; SET openivm_archive_compiled_sql = true;"
                " SET openivm_compiled_sql_retention = 1000000000;",
                "cleanup_sqllogic": str(cleanup),
            }
        )
    )
    command = [str(unittest), "--test-config", str(config), "-f", str(selection)]
    status = subprocess.call(["sh", "-c", 'ulimit -s 32768 && exec "$@"', "sh", *command], cwd=ROOT)
    for path in sorted(out.glob("*.count")):
        counts = [int(count or 0) for count in path.read_text().strip().split(",")]
        if any(count > limit for count, limit in zip(counts, LIMITS.values())):
            sys.exit(f"{path.stem} has {counts} metadata locations and views, more than LIMITS saves: {LIMITS}")
    return status


def load(directory):
    """Returns {(test, program): [statement]} with volatile values numbered in order of appearance."""
    csv.field_size_limit(sys.maxsize)
    version = Path(directory) / "version"
    build = version.read_text().strip() if version.exists() else ""
    rows = defaultdict(list)
    for path in Path(directory).glob("*.csv"):
        test = path.name.rsplit(".", 2)[0]
        with open(path, newline="") as file:
            for row in csv.DictReader(file):
                rows[test, row["program"]].append((int(row["stmt_order"]), row["sql"]))
    programs = {}
    for key, statements in rows.items():
        numbers = {}
        programs[key] = [
            VOLATILE.sub(
                lambda match: numbers.setdefault(match[0], f"<{len(numbers) + 1}>"),
                sql.replace(f"'{build}'", "'<version>'") if build else sql,
            )
            for _, sql in sorted(statements)
        ]
    return programs


def without_layout(program):
    return program and [LAYOUT.sub(lambda match: match[1] or " ", statement) for statement in program]


def compare(before, after):
    old, new = load(before), load(after)
    differences = 0
    for key in sorted(old.keys() | new.keys()):
        if old.get(key) == new.get(key) or without_layout(old.get(key)) == without_layout(new.get(key)):
            continue
        differences += 1
        name = ": ".join(key)
        if key not in old or key not in new:
            print(f"only in {before if key in old else after}: {name}")
            continue
        old_lines, new_lines = ("\n".join(side[key]).splitlines() for side in (old, new))
        print(
            *difflib.unified_diff(old_lines, new_lines, f"{before}: {name}", f"{after}: {name}", lineterm=""), sep="\n"
        )
    print(f"{differences} of {len(old.keys() | new.keys())} programs differ")
    return 1 if differences else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    capture_parser = commands.add_parser("capture")
    capture_parser.add_argument("out", type=Path, help="new directory for the captured SQL")
    capture_parser.add_argument("tests", nargs="*", help="test files to run, default test/sql/*.test")
    capture_parser.add_argument("--unittest", type=Path, default=ROOT / "build/release/test/unittest")
    compare_parser = commands.add_parser("compare")
    compare_parser.add_argument("before")
    compare_parser.add_argument("after")
    args = parser.parse_args()
    if args.command == "capture":
        return capture(args.out.resolve(), args.unittest.resolve(), args.tests)
    return compare(args.before, args.after)


if __name__ == "__main__":
    sys.exit(main())
