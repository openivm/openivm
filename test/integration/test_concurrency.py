#!/usr/bin/env python3
"""Run deterministic lock interleavings with a process deadline for deadlocks."""

import subprocess
import sys
import tempfile
from pathlib import Path

binary = Path(sys.argv[1]).resolve()
repository = binary.parents[2] / "repository"
ducklake = sorted(repository.glob("*/*/ducklake.duckdb_extension"))[:1]
if not ducklake:
    print(f"SKIP: no DuckLake extension under {repository}; the lake cases are not run")

with tempfile.TemporaryDirectory(prefix="openivm-concurrency-") as directory:
    subprocess.run(
        [str(binary), directory, *map(str, ducklake)],
        check=True,
        timeout=120,
    )
