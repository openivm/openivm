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
TOKEN = re.compile(r"""--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|"(?:[^"]|"")*"|[\w{}]+|\S""", re.S)
SET_OPERATORS = {"except", "union", "intersect"}
COUNT_PREFIX = ("select", "count", "(", "*", ")", "from")


def relation(name):
    return tuple(
        part.strip('"').replace('""', '"').lower()
        for part in re.findall(IDENTIFIER, name)
    )


def top_level(tokens):
    depth = 0
    for i, token in enumerate(tokens):
        if token == ")":
            depth -= 1
        if depth == 0:
            yield i, token
        if token == "(":
            depth += 1


def unwrap(tokens):
    while tokens[:1] == ("(",):
        close = next((i for i, token in top_level(tokens) if token == ")"), None)
        if close != len(tokens) - 1:
            break
        tokens = tokens[1:-1]
    return tokens


def split_at(tokens, separators, width):
    start = 0
    for index in separators:
        yield tokens[start:index]
        start = index + width
    yield tokens[start:]


def split_with(tokens):
    if tokens[:1] != ("with",):
        return (), tokens
    start = next((i for i, token in top_level(tokens)
                  if token in {"select", "from", "insert", "update", "delete", "values"}), len(tokens))
    return tokens[:start], tokens[start:]


def operand_key(scope, arm):
    # EXCEPT ALL compares by position. Keep aliases used by other expressions or clauses.
    local, body = split_with(arm)
    skip = set()
    for i, token in top_level(body):
        if token == "from":
            break
        if token == "as" and i + 1 < len(body):
            alias = body[i + 1].strip('"')
            if not any(t.strip('"') == alias for t in body[i + 2:]):
                skip.update((i, i + 1))
    return scope, local, tuple(t for i, t in enumerate(body) if i not in skip)


def bag_differences(tokens):
    tokens = unwrap(tokens)
    outer_tokens = tuple(top_level(tokens))
    # Row limits can hide a nonempty difference, including on a UNION result.
    if any(token in ("limit", "offset", "fetch") for _, token in outer_tokens):
        return
    operators = [i for i, token in outer_tokens if token in SET_OPERATORS]
    if not operators:
        return
    if all(tokens[i:i + 2] == ("union", "all") for i in operators):
        for arm in split_at(tokens, operators, 2):
            yield from bag_differences(arm)
    elif len(operators) == 1 and tokens[operators[0]:operators[0] + 2] == ("except", "all"):
        left, right = (unwrap(arm) for arm in split_at(tokens, operators, 2))
        if all(
            split_with(arm)[1][:1] in (("select",), ("from",))
            and not any(token in SET_OPERATORS | {"limit", "offset", "fetch"}
                        for _, token in top_level(arm))
            for arm in (left, right)
        ):
            yield left, right


def count_source(tokens):
    tokens = unwrap(tokens)
    if tokens[:len(COUNT_PREFIX)] == COUNT_PREFIX:
        source = tokens[len(COUNT_PREFIX):]
        if source[:1] == ("(",) and source[-1:] == (")",) and unwrap(source) != source:
            return source
    return ()


def reads_view(arm, target):
    _, arm = split_with(arm)
    for i, token in top_level(arm):
        if token == "from":
            match = FROM.match(" ".join(arm[i:]))
            if not match:
                return False
            name = relation(match[1])
            return (name[-len(target):] == target or target[-len(name):] == name) and not (
                REDUCED_RESULT.search(" ".join(arm[1:i]))
            )
    return False


def empty_differences(record, target):
    header, _, body = record.partition("\n")
    if not header.startswith("query "):
        return
    query, separator, expected = body.partition("\n----")
    if not separator:
        return
    tokens = tuple(
        tok if tok.startswith("'") else tok.lower()
        for tok in TOKEN.findall(query) if not SQL_COMMENT.fullmatch(tok)
    )
    if tokens[-1:] == (";",):
        tokens = tokens[:-1]
    scope, tokens = split_with(tokens)
    if not expected.strip():
        sources = (tokens,)
    elif tokens[:1] == ("select",) and all(value == "0" for value in expected.split()):
        # Each expected zero must correspond to an independent scalar count.
        columns = tokens[1:]
        commas = [i for i, token in top_level(columns) if token == ","]
        fields = tuple(split_at(columns, commas, 1))
        if len(fields) != len(expected.split()):
            return
        sources = tuple(count_source(field) for field in fields) if commas else (count_source(tokens),)
        if not all(sources):
            return
    else:
        return
    for source in sources:
        for left, right in bag_differences(source):
            if reads_view(left, target) != reads_view(right, target):
                yield operand_key(scope, left), operand_key(scope, right)


def test_records(test):
    test = re.sub(r"(?m)^[ \t]*#.*$", "", test)
    for match in re.finditer(r"(?m)^[^\n]+(?:\n(?![ \t]*$)[^\n]+)*", test):
        if match[0].strip():
            yield test.count("\n", 0, match.start()) + 1, match[0]


def expanded_records(test, base):
    # Keep line numbers in the caller for diff mapping. Only expand standalone
    # includes, never treat a conditional check as unconditional evidence.
    for line, record in test_records(test):
        if not re.search(r"(?m)^include\s", record):
            yield line, record
            continue
        include = re.fullmatch(r"include (test/sql/\w+\.test_template)", record)
        if not include:
            raise ValueError(f"line {line}: expected a standalone SQL test include")
        path = include[1]
        if base:
            text = subprocess.check_output(["git", "show", f"{base}:{path}"], text=True)
        else:
            text = Path(path).read_text()
        for _, item in test_records(text):
            if not item.startswith(("query ", "require ", "statement ok\n")) or REFRESH.search(item):
                raise ValueError(f"line {line}: {path} must contain only setup or unconditional checks")
            yield line, item


def refresh_checks(test, base=None):
    records = list(expanded_records(test, base))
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
            differences = set()
            checked = False
            for _, following in records[index + 1:]:
                if following.startswith("statement "):
                    break
                for left, right in empty_differences(following, relation(name)):
                    if (right, left) in differences:
                        checked = True
                    differences.add((left, right))
                if checked:
                    break
            yield line, last, name, checked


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


def changed_tests(base):
    paths = diff("--name-only", "-z", "--no-renames", base, "--", "test/sql").split("\0")
    tests = {name for name in paths if name.endswith(".test") and Path(name).is_file()}
    # Editing or deleting a shared check can remove coverage in unchanged tests.
    if any(name.endswith(".test_template") for name in paths):
        tests.update(str(p) for p in Path("test/sql").rglob("*.test") if "include " in p.read_text())
    return sorted(tests)


def main(base):
    failed = False
    for name in changed_tests(base):
        patch = diff("--unified=0", base, "--", name)
        hunks = [(int(old), int(remove or "1"), int(new), int(add or "1"))
                 for old, remove, new, add in HUNK.findall(patch)]
        added_lines = set()
        for _, _, start, count in hunks:
            added_lines.update(range(start, start + count))
        old_file = subprocess.run(
            ["git", "show", f"{base}:{name}"], text=True, capture_output=True, check=False
        )
        previous_checks = {
            (existing_line(line, hunks), view)
            for line, _, view, checked in refresh_checks(old_file.stdout, base)
            if old_file.returncode == 0 and checked
        }
        try:
            for line, view in unchecked_refreshes(Path(name).read_text(), added_lines, previous_checks):
                print(f"{name}:{line}: refresh of {view!r} needs an empty EXCEPT ALL check in both directions")
                failed = True
        except (ValueError, OSError) as error:
            print(f"{name}: {error}")
            failed = True
    return int(failed)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} BASE_COMMIT")
    sys.exit(main(sys.argv[1]))
