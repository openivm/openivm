import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from check_refresh_bag_tests import existing_line, unchecked_refreshes


REFRESH = "statement ok\nPRAGMA refresh('main.mv');\n\n"
FORWARD = "SELECT * FROM main.mv EXCEPT ALL SELECT * FROM expected"
REVERSE = "SELECT * FROM expected EXCEPT ALL SELECT * FROM main.mv"


def zero(sql):
    return f"query I\nSELECT count(*) FROM ({sql});\n----\n0\n\n"


class RefreshBagLintTest(unittest.TestCase):
    def test_change_only_the_included_check(self):
        checker = SCRIPTS / "check_refresh_bag_tests.py"
        with tempfile.TemporaryDirectory() as root:
            sql = Path(root) / "test/sql"
            sql.mkdir(parents=True)
            template = sql / "compare.test_template"
            include = "include test/sql/compare.test_template\n"
            test = sql / "caller.test"
            test.write_text(REFRESH + include)
            template.write_text(zero(FORWARD) + zero(REVERSE))
            subprocess.check_call(["git", "init", "-q"], cwd=root)
            subprocess.check_call(["git", "add", "test"], cwd=root)
            base = subprocess.check_output(["git", "write-tree"], cwd=root, text=True).strip()

            def check(expected):
                result = subprocess.run([sys.executable, checker, base], cwd=root, text=True, capture_output=True)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                if expected:
                    self.assertIn("caller.test:", result.stdout)

            template.write_text(zero(f"({FORWARD}) UNION ALL ({REVERSE})"))
            check(0)
            for broken in (
                zero(FORWARD),
                zero(FORWARD) + "statement ok\nDELETE FROM src;\n\n" + zero(REVERSE),
                zero(FORWARD) + zero(REVERSE.replace("main.mv", "other")),
                include,
            ):
                with self.subTest(template=broken):
                    template.write_text(broken)
                    check(1)
            template.unlink()
            check(1)
            template.write_text(zero(FORWARD) + zero(REVERSE))
            test.write_text(REFRESH + "onlyif x=1\n" + include)
            check(1)

    def test_accepts_combined_and_separate_bag_checks(self):
        separate = zero(FORWARD) + zero(REVERSE)
        together = zero(f"({FORWARD}) UNION ALL ({REVERSE})")
        for check in (separate, together):
            with self.subTest(check=check):
                self.assertEqual(list(unchecked_refreshes(REFRESH + check, {2})), [])

    def test_cte_counts_only_use_the_outer_query(self):
        prefix = "WITH src AS (SELECT * FROM t), expected AS (SELECT * FROM src) "
        checks = (zero(FORWARD) + zero(REVERSE)).replace("query I\n", "query I\n" + prefix)
        self.assertEqual(list(unchecked_refreshes(REFRESH + checks, {2})), [])
        hidden = f"query I\nWITH unused AS ({REVERSE}) SELECT 0;\n----\n0\n"
        self.assertEqual(list(unchecked_refreshes(REFRESH + zero(FORWARD) + hidden, {2})), [(2, "main.mv")])

    def test_cte_operand_and_outer_scope(self):
        source = "(WITH items AS (SELECT * FROM src) SELECT * FROM items)"
        checks = (zero(FORWARD) + zero(REVERSE)).replace("SELECT * FROM expected", source)
        self.assertEqual(list(unchecked_refreshes(REFRESH + checks, {2})), [])
        prefix = "WITH expected AS (SELECT * FROM src) "
        first = zero(FORWARD).replace("SELECT count", prefix + "SELECT count")
        second = zero(REVERSE).replace("SELECT count", prefix + "SELECT count")
        changed = second.replace("FROM src", "FROM src WHERE false")
        self.assertEqual(list(unchecked_refreshes(REFRESH + first + changed, {2})), [(2, "main.mv")])

    def test_positional_aliases(self):
        projected = "SELECT region, SUM(amount) AS total FROM sales GROUP BY region"
        first = zero(FORWARD.replace("SELECT * FROM expected", projected))
        second = zero(REVERSE.replace("SELECT * FROM expected", projected.replace(" AS total", "")))
        self.assertEqual(list(unchecked_refreshes(REFRESH + first + second, {2})), [])
        checks = (first + second).replace("GROUP BY region", "GROUP BY region HAVING total > 0")
        self.assertEqual(list(unchecked_refreshes(REFRESH + checks, {2})), [(2, "main.mv")])

    def test_rejects_missing_or_unasserted_reverse_check(self):
        for check in (
            zero(FORWARD) + zero(FORWARD),
            zero(FORWARD) + zero(REVERSE.replace("EXCEPT ALL", "EXCEPT")),
            zero(FORWARD) + zero(REVERSE.replace("main.mv", "other_view")),
            zero(FORWARD) + zero(REVERSE).replace("----\n0", "----\n1"),
            zero(FORWARD) + zero(f"SELECT '{REVERSE}'"),
            zero(FORWARD) + zero(f"SELECT 0 /* {REVERSE} */"),
            zero(FORWARD.replace("*", "count(*)")) + zero(REVERSE.replace("*", "count(*)")),
            zero(FORWARD.replace("*", "DISTINCT k")) + zero(REVERSE.replace("*", "DISTINCT k")),
            zero(FORWARD) + "statement ok\nDELETE FROM src;\n\n" + zero(REVERSE),
        ):
            with self.subTest(check=check):
                self.assertEqual(list(unchecked_refreshes(REFRESH + check, {2})), [(2, "main.mv")])

    def test_paired_counts_accept_duckdb_from_first_syntax(self):
        check = (
            "query II\n"
            "SELECT (SELECT count(*) FROM (FROM main.mv EXCEPT ALL FROM expected)),\n"
            "       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM main.mv));\n"
            "----\n0\t0\n"
        )
        self.assertEqual(list(unchecked_refreshes(REFRESH + check, {2})), [])
        self.assertEqual(
            list(unchecked_refreshes(REFRESH + check.replace("0\t0", "0\t1"), {2})),
            [(2, "main.mv")],
        )

    def test_compound_set_operations_cannot_mask_missing_rows(self):
        for sql in (
            REVERSE + " EXCEPT ALL SELECT * FROM expected",
            f"({FORWARD}) EXCEPT ALL ({REVERSE})",
            f"({FORWARD}) INTERSECT ALL ({REVERSE})",
            f"({FORWARD}) UNION ALL ({REVERSE}) LIMIT 0",
            f"({FORWARD}) UNION ALL ({REVERSE.replace('expected', 'other_expected')})",
        ):
            with self.subTest(sql=sql):
                self.assertEqual(list(unchecked_refreshes(REFRESH + zero(sql), {2})), [(2, "main.mv")])

    def test_ignores_existing_refreshes_and_expected_errors(self):
        self.assertEqual(list(unchecked_refreshes(REFRESH, {1})), [])
        self.assertEqual(list(unchecked_refreshes(REFRESH.replace("ok", "error"), {2})), [])

    def test_detects_removed_bag_check_after_unchanged_refresh(self):
        hunks = [(1, 0, 2, 1), (12, 4, 12, 0)]
        self.assertEqual(existing_line(1, hunks), 1)
        self.assertEqual(existing_line(2, hunks), 3)
        self.assertIsNone(existing_line(12, hunks))
        self.assertEqual(existing_line(16, hunks), 13)
        updated = REFRESH.replace("ok\n", "ok\nSET threads=1;\n") + zero(FORWARD)
        self.assertEqual(list(unchecked_refreshes(updated, {2}, {(3, "main.mv")})), [(3, "main.mv")])


if __name__ == "__main__":
    unittest.main()
