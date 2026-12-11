#!/usr/bin/env python3
"""Check new SQLLogicTest refreshes and guard existing bag comparisons."""

import re
import subprocess
import sys
from pathlib import Path


REFRESH = re.compile(
    r"(?im)^[ \t]*PRAGMA[ \t]+refresh\s*\(\s*'((?:''|[^'])+)'\s*\)"
)
HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", re.MULTILINE)
IDENTIFIER = r'(?:"(?:[^"]|"")+"|[\w{}]+)'
FROM = re.compile(rf"\bfrom\s+({IDENTIFIER}(?:\s*\.\s*{IDENTIFIER})*)", re.I)
SELECT = re.compile(r"\bselect\b", re.I)
REDUCED_RESULT = re.compile(r"^\s*distinct\b|\b(?:count|sum|min|max|avg)\s*\(", re.I)
SET_OPERATOR = re.compile(r"\b(except\s+all|except|union(?:\s+all)?|intersect(?:\s+all)?)\b", re.I)
SQL_COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
SQL_STRING_OR_COMMENT = re.compile(r"'(?:''|[^'])*'|--[^\n]*|/\*.*?\*/", re.S)


def relation(name):
    return tuple(
        part.strip('"').replace('""', '"').lower()
        for part in re.findall(IDENTIFIER, name)
    )


def empty_difference_directions(record, target):
    if not record.startswith("query "):
        return []
    query, separator, expected = record.partition("\n----")
    if not separator or expected.strip() not in ("", "0"):
        return []

    def contains_view(arm):
        for match in FROM.finditer(arm):
            name = relation(match[1])
            if name[-len(target):] == target or target[-len(name):] == name:
                projection = SELECT.split(arm[:match.start()])[-1]
                if projection.strip() and not REDUCED_RESULT.search(projection):
                    return True
        return False

    arms = SET_OPERATOR.split(SQL_STRING_OR_COMMENT.sub(" ", query))
    return [
        contains_view(arms[i - 1])
        for i in range(1, len(arms), 2)
        if arms[i].lower().split() == ["except", "all"]
        and contains_view(arms[i - 1]) != contains_view(arms[i + 1])
    ]


def refresh_checks(test):
    test = re.sub(r"(?m)^[ \t]*#.*$", "", test)
    records = [
        (test.count("\n", 0, match.start()) + 1, match[0])
        for match in re.finditer(r"(?m)^[^\n]+(?:\n(?![ \t]*$)[^\n]+)*", test)
        if match[0].strip()
    ]
    for index, (first_line, record) in enumerate(records):
        # Expected errors do not successfully refresh a materialized view.
        if not record.startswith("statement ok"):
            continue
        for refresh in REFRESH.finditer(SQL_COMMENT.sub(
            lambda match: re.sub(r"[^\n]", " ", match[0]), record
        )):
            line = first_line + record.count("\n", 0, refresh.start())
            last = first_line + record.count("\n", 0, refresh.end())
            name = refresh[1].replace("''", "'")
            directions = set()
            for _, following in records[index + 1:]:
                if following.startswith("statement "):
                    break
                directions.update(empty_difference_directions(following, relation(name)))
                if len(directions) == 2:
                    break
            yield line, last, name, len(directions) == 2


def existing_line(line, hunks):
    offset = 0
    for prior, removed, _, inserted in hunks:
        if line < prior or (line == prior and not removed):
            break
        if line < prior + removed:
            return None
        offset += inserted - removed
    return line + offset


def unchecked_refreshes(test, added_lines, previous_checks=()):
    for line, last, view, checked in refresh_checks(test):
        if not checked and ((line, view) in previous_checks or not added_lines.isdisjoint(range(line, last + 1))):
            yield line, view


def diff(*args):
    return subprocess.check_output(["git", "diff", "--no-ext-diff", *args], text=True)


def main(base):
    failed = False
    for name in diff("--name-only", "-z", "--diff-filter=ACMR", base, "--", "test/sql").split("\0"):
        if not name.endswith(".test"):
            continue
        patch = diff("--unified=0", base, "--", name)
        hunks = [(int(old), int(remove or "1"), int(new), int(add or "1"))
                 for old, remove, new, add in HUNK.findall(patch)]
        if not hunks:
            continue
        added_lines = set()
        for _, _, start, count in hunks:
            added_lines.update(range(start, start + count))
        old_file = subprocess.run(
            ["git", "show", f"{base}:{name}"], text=True, capture_output=True, check=False
        )
        previous_checks = {
            (existing_line(line, hunks), view)
            for line, _, view, checked in refresh_checks(old_file.stdout)
            if old_file.returncode == 0 and checked
        }
        for line, view in unchecked_refreshes(Path(name).read_text(), added_lines, previous_checks):
            print(f"{name}:{line}: refresh of {view!r} needs an empty EXCEPT ALL check in both directions")
            failed = True
    return int(failed)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} BASE_COMMIT")
    sys.exit(main(sys.argv[1]))
