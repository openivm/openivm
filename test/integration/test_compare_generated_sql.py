import contextlib
import csv
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from compare_generated_sql import compare

VIEW = '"memory"."main"."mv" refresh 1'


def capture(directory, rows, name="test_sql_a.test.duckdb1.csv"):
    with open(Path(directory) / name, "w", newline="") as file:
        csv.writer(file).writerows([("program", "stmt_order", "sql"), *rows])


class CompareGeneratedSqlTest(unittest.TestCase):
    def compare(self, before, after):
        with tempfile.TemporaryDirectory() as old, tempfile.TemporaryDirectory() as new:
            capture(old, before)
            capture(new, after)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                status = compare(old, new)
            return status, output.getvalue()

    def test_two_runs_of_one_build_are_equal(self):
        before = [
            (
                VIEW,
                0,
                "CREATE TABLE memory.main.openivm_recompute___openivm_mv_6d_6d_6d__9299848522309458 AS\nSELECT 1",
            ),
            (VIEW, 1, "DELETE FROM d WHERE ts > '2027-01-01 23:45:47.771115'::TIMESTAMP"),
            (VIEW, 2, "UPDATE m SET a = '2027-01-01 23:45:47.771115'::TIMESTAMP, b = '2027-01-01 23:45:48'::TIMESTAMP"),
            (VIEW, 3, "DROP TABLE `memory`.`main`.`openivm_recompute___openivm_mv_6d_6d_6d__9299848522309458`"),
            (VIEW, 4, "SELECT CAST('2027-01-01 23:45:40.5+00' AS TIMESTAMP WITH TIME ZONE)"),
            (VIEW, 5, "UPDATE v SET full_refresh_plan = '1798847147771115/v2.0.1//5956bbad'"),
        ]
        # Another run has other clock readings and may list the statements in another order.
        after = [
            (VIEW, 3, "DROP TABLE `memory`.`main`.`openivm_recompute___openivm_mv_6d_6d_6d__9299849399211708`"),
            (
                VIEW,
                0,
                "CREATE TABLE memory.main.openivm_recompute___openivm_mv_6d_6d_6d__9299849399211708 AS\nSELECT 1",
            ),
            (VIEW, 1, "DELETE FROM d WHERE ts > '2027-01-02 08:00:00.5'::TIMESTAMP"),
            (VIEW, 2, "UPDATE m SET a = '2027-01-02 08:00:00.5'::TIMESTAMP, b = '2027-01-02 08:00:01.25'::TIMESTAMP"),
            (VIEW, 4, "SELECT CAST('2027-01-02 07:59:59+00' AS TIMESTAMP WITH TIME ZONE)"),
            (VIEW, 5, "UPDATE v SET full_refresh_plan = '1798876800500000/v2.0.1//5956bbad'"),
        ]
        self.assertEqual(self.compare(before, after), (0, "0 of 1 programs differ\n"))

    def test_line_wrapped_after_a_longer_timestamp(self):
        before = [(VIEW, 0, "SELECT `a b`\nWHERE   (p > 8) AND (ts >= TIMESTAMP '2027-01-02 00:32:19.936')")]
        after = [(VIEW, 0, "SELECT `a b`\nWHERE   (p > 8) AND\n        (ts >= TIMESTAMP '2027-01-02 00:32:21.710608')")]
        self.assertEqual(self.compare(before, after)[0], 0)

    def test_white_space_in_a_string_or_name(self):
        for before, after in (
            ("SELECT 'a b'", "SELECT 'a  b'"),
            ('SELECT "a b"', 'SELECT "a\nb"'),
            ("SELECT `a b`", "SELECT `a  b`"),
        ):
            self.assertEqual(self.compare([(VIEW, 0, before)], [(VIEW, 0, after)])[0], 1, before)

    def test_changed_plan_signature(self):
        status, _ = self.compare(
            [(VIEW, 0, "UPDATE v SET full_refresh_plan = '1798847147771115/v2.0.1//5956bbad'")],
            [(VIEW, 0, "UPDATE v SET full_refresh_plan = '1798847147771115/v2.0.1//113cccd4'")],
        )
        self.assertEqual(status, 1)

    def test_changed_statement(self):
        status, output = self.compare(
            [(VIEW, 0, "SELECT a\nFROM t"), (VIEW, 1, "SELECT 2")],
            [(VIEW, 0, "SELECT b\nFROM t"), (VIEW, 1, "SELECT 2")],
        )
        self.assertEqual(status, 1)
        self.assertIn(f"test_sql_a.test: {VIEW}", output)
        self.assertIn("-SELECT a\n+SELECT b\n FROM t", output)
        self.assertIn("1 of 1 programs differ", output)

    def test_a_statement_that_moved(self):
        status, _ = self.compare(
            [(VIEW, 0, "SELECT 1"), (VIEW, 1, "SELECT 2")], [(VIEW, 0, "SELECT 2"), (VIEW, 1, "SELECT 1")]
        )
        self.assertEqual(status, 1)

    def test_one_timestamp_that_became_two(self):
        before = [(VIEW, 0, "UPDATE m SET a = '2027-01-01 10:00:00.1', b = '2027-01-01 10:00:00.1'")]
        after = [(VIEW, 0, "UPDATE m SET a = '2027-01-01 10:00:00.1', b = '2027-01-01 10:00:00.2'")]
        status, output = self.compare(before, after)
        self.assertEqual(status, 1)
        self.assertIn("-UPDATE m SET a = <1>, b = <1>\n+UPDATE m SET a = <1>, b = <2>", output)

    def test_hexadecimal_name_parts_are_kept(self):
        # A view named "quarter" is 71756172746572 in its internal names.
        status, _ = self.compare(
            [(VIEW, 0, "DELETE FROM openivm_data___openivm_mv_6d_6d_71756172746572_")],
            [(VIEW, 0, "DELETE FROM openivm_data___openivm_mv_6d_6d_71756172746573_")],
        )
        self.assertEqual(status, 1)

    def test_version_of_the_build(self):
        insert = "INSERT INTO openivm_views (view_name, classification_version) VALUES ('v', '{}')"
        with tempfile.TemporaryDirectory() as old, tempfile.TemporaryDirectory() as new:
            capture(old, [(VIEW, 0, insert.format("24b89942ea"))])
            capture(new, [(VIEW, 0, insert.format("dcb4691f5b"))])
            with contextlib.redirect_stdout(io.StringIO()):
                # Without the version of each build, the literal is a difference like any other.
                self.assertEqual(compare(old, new), 1)
                (Path(old) / "version").write_text("24b89942ea\n")
                (Path(new) / "version").write_text("dcb4691f5b\n")
                self.assertEqual(compare(old, new), 0)
                # Another literal that changed is still reported.
                capture(new, [(VIEW, 0, insert.format("dcb4691f5c"))])
                self.assertEqual(compare(old, new), 1)

    def test_program_on_one_side(self):
        spark = '"memory"."main"."mv" spark refresh'
        with tempfile.TemporaryDirectory() as old, tempfile.TemporaryDirectory() as new:
            capture(old, [(VIEW, 0, "SELECT 1")])
            capture(new, [(VIEW, 0, "SELECT 1")])
            capture(new, [(spark, 0, "-- data\nSELECT 1")], "test_sql_a.test.spark1.csv")
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                status = compare(old, new)
        self.assertEqual(status, 1)
        self.assertIn(f"only in {new}: test_sql_a.test: {spark}", output.getvalue())


if __name__ == "__main__":
    unittest.main()
