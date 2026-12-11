import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from check_refresh_bag_tests import existing_line, unchecked_refreshes


REFRESH = "statement ok\nPRAGMA refresh('main.mv');\n\n"
FORWARD = "SELECT * FROM main.mv EXCEPT ALL SELECT * FROM expected"
REVERSE = "SELECT * FROM expected EXCEPT ALL SELECT * FROM main.mv"


def zero(sql):
    return f"query I\nSELECT count(*) FROM ({sql});\n----\n0\n\n"


class RefreshBagLintTest(unittest.TestCase):
    def test_accepts_combined_and_separate_bag_checks(self):
        separate = zero(FORWARD) + zero(REVERSE)
        together = zero(f"({FORWARD}) UNION ALL ({REVERSE})")
        for check in (separate, together):
            with self.subTest(check=check):
                self.assertEqual(list(unchecked_refreshes(REFRESH + check, {2})), [])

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
