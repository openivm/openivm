#!/usr/bin/env python3
"""Generate the paired TPC-C compiler stress queries.

The inputs are five independently mutable TPC-C relations. Each pair asks
the same question using two SQL formulations. Family and pair IDs in the
headers allow the suite to be reported separately from the original corpus.
"""

import argparse
import json
from itertools import product
from pathlib import Path


SOURCES = {
    "lines": ("order_line", "ol_w_id", "ol_d_id", "ol_o_id", "ol_i_id", "ol_amount"),
    "orders": ("oorder", "o_w_id", "o_d_id", "o_id", "o_c_id", "o_ol_cnt"),
    "customers": ("customer", "c_w_id", "c_d_id", "c_id", "c_payment_cnt", "c_balance"),
    "stock": ("stock", "s_w_id", "1 + s_i_id % 4", "s_i_id", "s_order_cnt", "s_quantity"),
    "history": ("history", "h_c_w_id", "h_c_d_id", "h_c_id", "h_d_id", "h_amount"),
}

FOLDABLE = (
    ("SUM(v)", "SUM"),
    ("COUNT(*)", "SUM"),
    ("SUM(CASE WHEN j IS NULL THEN v ELSE 0 END)", "SUM"),
    ("MIN(v)", "MIN"),
    ("MAX(v)", "MAX"),
)


def source(name):
    table, warehouse, district, key, item, value = SOURCES[name]
    return (
        f"src AS (\n    SELECT {warehouse} AS w, {district} AS d, {key} AS k,\n"
        f"           {item} AS j, CAST({value} AS DECIMAL(18,2)) AS v\n"
        f"    FROM {table} WHERE {key} BETWEEN 1 AND 24\n)"
    )


def scores(name):
    return (
        f"{source(name)},\nscores AS (\n"
        "    SELECT w, d, k, COALESCE(SUM(v), 0) AS score\n"
        "    FROM src GROUP BY w, d, k\n)"
    )


def nested_aggregates():
    district = (
        "district_map AS (\n"
        "    SELECT d_w_id AS w, d_id AS d, MIN(d_state) AS segment\n"
        "    FROM district GROUP BY d_w_id, d_id\n)"
    )
    for name, (measure, fold), join in product(SOURCES, FOLDABLE, ("JOIN", "LEFT JOIN")):
        nested = (
            f"WITH {source(name)},\n{district},\n"
            f"totals AS (SELECT w, d, k, {measure} AS part FROM src GROUP BY w, d, k)\n"
            f"SELECT p.w, m.segment, {fold}(p.part) AS result\n"
            f"FROM totals p {join} district_map m ON p.w = m.w AND p.d = m.d\n"
            "GROUP BY p.w, m.segment"
        )
        flattened = (
            f"WITH {source(name)},\n{district}\n"
            f"SELECT p.w, m.segment, {measure} AS result\n"
            f"FROM src p {join} district_map m ON p.w = m.w AND p.d = m.d\n"
            "GROUP BY p.w, m.segment"
        )
        yield nested, flattened


def null_sensitive_joins():
    key_expressions = (
        "NULLIF(j, 1)",
        "NULLIF(k, d)",
        "CASE WHEN v >= 10 THEN j END",
        "CASE WHEN v < 50 THEN k END",
        "CASE WHEN j % 2 = 0 THEN d END",
    )
    right_inputs = (
        "SELECT w, d, nk, v FROM keyed",
        "SELECT DISTINCT w, d, nk, v FROM keyed",
        "SELECT w, d, nk, MAX(v) AS v FROM keyed GROUP BY w, d, nk",
        "SELECT w, d, nk, v FROM keyed WHERE v >= 0\n"
        "    UNION ALL SELECT w, d, nk, v FROM keyed WHERE v < 0 OR v IS NULL",
        "SELECT w, d, nk, v FROM (\n"
        "        SELECT w, d, nk, v, DENSE_RANK() OVER (PARTITION BY w, d ORDER BY v DESC NULLS LAST) AS rn\n"
        "        FROM keyed\n"
        "    ) ranked WHERE rn <= 2",
    )
    null_safe = "l.nk IS NOT DISTINCT FROM r.nk"
    disjunction = "(l.nk = r.nk OR (l.nk IS NULL AND r.nk IS NULL))"
    for (name, key), right, outer in product(zip(SOURCES, key_expressions), right_inputs, (True, False)):
        base = (
            f"WITH {source(name)},\nkeyed AS (SELECT *, {key} AS nk FROM src),\n"
            f"rhs AS (\n    {right}\n)\n"
        )

        def statement(predicate):
            condition = f"l.w = r.w AND l.d = r.d AND {predicate} AND r.v > l.v"
            if outer:
                return base + (
                    "SELECT l.w, l.d, l.k, l.nk, COUNT(r.w) AS matches, SUM(r.v) AS total\n"
                    f"FROM keyed l LEFT JOIN rhs r ON {condition}\n"
                    "GROUP BY l.w, l.d, l.k, l.nk"
                )
            return base + (
                "SELECT l.w, l.d, l.k, l.nk, l.v FROM keyed l\n"
                f"WHERE NOT EXISTS (SELECT 1 FROM rhs r WHERE {condition})"
            )

        yield statement(disjunction), statement(null_safe)


def bag_set_operations():
    pending = "pending AS (SELECT no_w_id AS w, no_d_id AS d, no_o_id AS k FROM new_order)"
    downstream = (
        "SELECT w, d, SUM(n) AS n FROM weights GROUP BY w, d",
        "SELECT x.w, x.d, SUM(x.n) AS n FROM weights x\n"
        "JOIN src s ON x.w = s.w AND x.d = s.d AND x.k = s.k GROUP BY x.w, x.d",
        "SELECT x.w, x.d, MIN(m.d_tax) AS tax, SUM(x.n) AS n FROM weights x\n"
        "LEFT JOIN district m ON x.w = m.d_w_id AND x.d = m.d_id GROUP BY x.w, x.d",
        "SELECT x.w, x.d, x.k, x.n FROM weights x\n"
        "WHERE EXISTS (SELECT 1 FROM item i WHERE i.i_id = x.k AND i.i_im_id IS NOT NULL)",
    )
    for name, operator, tail in product(SOURCES, ("EXCEPT", "INTERSECT"), downstream):
        prefix = f"WITH {source(name)},\n{pending},\n"
        row_count = "l.n - COALESCE(r.n, 0)" if operator == "EXCEPT" else "LEAST(l.n, COALESCE(r.n, 0))"
        challenge = prefix + (
            "selected AS (\n"
            f"    SELECT w, d, k FROM src {operator} ALL SELECT w, d, k FROM pending\n),\n"
            "weights AS (SELECT w, d, k, COUNT(*) AS n FROM selected GROUP BY w, d, k)\n"
        ) + tail
        control = prefix + (
            "left_counts AS (SELECT w, d, k, COUNT(*) AS n FROM src GROUP BY w, d, k),\n"
            "right_counts AS (SELECT w, d, k, COUNT(*) AS n FROM pending GROUP BY w, d, k),\n"
            f"weights AS (\n    SELECT l.w, l.d, l.k, {row_count} AS n\n"
            "    FROM left_counts l LEFT JOIN right_counts r\n"
            "      ON l.w IS NOT DISTINCT FROM r.w AND l.d IS NOT DISTINCT FROM r.d\n"
            "     AND l.k IS NOT DISTINCT FROM r.k\n"
            f"    WHERE {row_count} > 0\n)\n"
        ) + tail
        yield challenge, control


def windows():
    for name, partition, function in product(SOURCES, (("w",), ("d",), ("w", "d")), ("rank", "range", "topk")):
        prefix = f"WITH {scores(name)},\n"
        keys = ", ".join(partition)
        same_partition = " AND ".join(f"t.{key} IS NOT DISTINCT FROM s.{key}" for key in partition)
        if function == "rank":
            expression = f"DENSE_RANK() OVER (PARTITION BY {keys} ORDER BY score DESC)"
            match = "t.score > s.score"
            reference = f"1 + (SELECT COUNT(DISTINCT t.score) FROM scores t WHERE {same_partition} AND {match})"
        elif function == "range":
            expression = (
                f"SUM(score) OVER (PARTITION BY {keys} ORDER BY score "
                "RANGE BETWEEN 10 PRECEDING AND CURRENT ROW)"
            )
            match = "t.score BETWEEN s.score - 10 AND s.score"
            reference = f"(SELECT SUM(t.score) FROM scores t WHERE {same_partition} AND {match})"
        else:
            expression = f"ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY score DESC, w, d, k)"
            match = (
                "(t.score > s.score OR (t.score = s.score AND (t.w < s.w OR "
                "(t.w = s.w AND (t.d < s.d OR (t.d = s.d AND t.k < s.k))))))"
            )
            reference = f"1 + (SELECT COUNT(*) FROM scores t WHERE {same_partition} AND {match})"
        tail = "\nSELECT * FROM ranked" + (" WHERE result <= 3" if function == "topk" else "")
        yield (
            prefix + f"ranked AS (SELECT w, d, k, score, {expression} AS result FROM scores)" + tail,
            prefix + f"ranked AS (SELECT w, d, k, score, {reference} AS result FROM scores s)" + tail,
        )


def grouping_sets():
    configurations = (
        (("w", "d"), (("w", "d"), ("w",), ()), "SUM(v)", ""),
        (("w", "bucket"), (("w", "bucket"), ("bucket",), ()), "COUNT(DISTINCT k)", ""),
        (("d", "bucket"), (("d", "bucket"), ("d",), ("bucket",)), "COUNT(DISTINCT j)", " HAVING COUNT(*) >= 2"),
        (("w", "d", "bucket"), (("w", "d", "bucket"), ("w", "d"), ("w",)), "MIN(v)", ""),
        (("w", "d", "bucket"), (("w", "d"), ("w", "bucket"), ()), "MAX(v)", " HAVING MAX(v) >= 1"),
        (("w", "bucket"), (("w", "bucket"), ("w",), ("bucket",), ()), "SUM(v) FILTER (WHERE j IS NOT NULL)", ""),
        (("d", "bucket"), (("d", "bucket"), ("d",), ()), "COUNT(DISTINCT k) FILTER (WHERE v >= 10)", ""),
    )
    for name, (keys, levels, measure, having) in product(SOURCES, configurations):
        prefix = f"WITH {source(name)},\ninputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)\n"
        projected = [*keys, *(f"GROUPING({key}) AS subtotal_{key}" for key in keys), f"{measure} AS result"]
        groups = ", ".join(f"({', '.join(level)})" for level in levels)
        challenge = prefix + f"SELECT {', '.join(projected)} FROM inputs\nGROUP BY GROUPING SETS ({groups}){having}"
        ordinary = []
        for level in levels:
            projected = [*(key if key in level else f"CAST(NULL AS INTEGER) AS {key}" for key in keys),
                         *(f"{int(key not in level)} AS subtotal_{key}" for key in keys),
                         f"{measure} AS result"]
            grouping = f" GROUP BY {', '.join(level)}" if level else ""
            ordinary.append(f"SELECT {', '.join(projected)} FROM inputs{grouping}{having}")
        yield challenge, prefix + "\nUNION ALL\n".join(ordinary)


def engine_boundaries():
    for name in SOURCES:
        input_scores = scores(name)
        # Stock uses four interleaved district buckets. Follow links within
        # a bucket so the recursive arm can visit more than its anchor.
        step = 4 if name == "stock" else 1
        yield "unpartitioned_window", (
            f"WITH {input_scores}\nSELECT w, d, k,\n"
            "       ROW_NUMBER() OVER (ORDER BY score DESC, w, k) AS position\nFROM scores WHERE d = 1"
        ), (
            f"WITH {input_scores}\nSELECT w, d, k,\n"
            "       ROW_NUMBER() OVER (PARTITION BY d ORDER BY score DESC, w, k) AS position\nFROM scores WHERE d = 1"
        )
        yield "recursive_cte", (
            f"WITH RECURSIVE {input_scores},\n"
            "paths(w, d, k, depth) AS (\n"
            "    SELECT w, d, k, 0 FROM scores WHERE k = 1\n    UNION ALL\n"
            "    SELECT s.w, s.d, s.k, p.depth + 1 FROM paths p JOIN scores s\n"
            f"      ON p.w = s.w AND p.d = s.d AND s.k = p.k + {step} WHERE p.depth < 2\n)\n"
            "SELECT * FROM paths"
        ), (
            f"WITH {input_scores},\n"
            "p0 AS (SELECT w, d, k FROM scores WHERE k = 1),\n"
            f"p1 AS (SELECT s.* FROM p0 p JOIN scores s ON p.w = s.w AND p.d = s.d AND s.k = p.k + {step}),\n"
            f"p2 AS (SELECT s.* FROM p1 p JOIN scores s ON p.w = s.w AND p.d = s.d AND s.k = p.k + {step})\n"
            "SELECT w, d, k, 0 AS depth FROM p0 UNION ALL\n"
            "SELECT w, d, k, 1 AS depth FROM p1 UNION ALL SELECT w, d, k, 2 AS depth FROM p2"
        )
        yield "distinct_window", (
            f"WITH {source(name)}\nSELECT w, d, k, j, COUNT(DISTINCT j) OVER (PARTITION BY w) AS n FROM src"
        ), (
            f"WITH {source(name)},\ndistinct_counts AS (SELECT w, COUNT(DISTINCT j) AS n FROM src GROUP BY w)\n"
            "SELECT s.w, s.d, s.k, s.j, c.n FROM src s JOIN distinct_counts c ON s.w IS NOT DISTINCT FROM c.w"
        )
        yield "left_lateral_unnest", (
            f"WITH {source(name)}\nSELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(\n"
            "    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END\n) AS u(n) ON TRUE"
        ), (
            f"WITH {source(name)}\nSELECT w, d, k, j AS n FROM src UNION ALL\n"
            "SELECT w, d, k, j FROM src WHERE j IS NOT NULL"
        )
        yield "regression_aggregate", (
            f"WITH {source(name)}\nSELECT w, REGR_COUNT(v, j) AS n FROM src GROUP BY w"
        ), (
            f"WITH {source(name)}\n"
            "SELECT w, COUNT(*) FILTER (WHERE v IS NOT NULL AND j IS NOT NULL) AS n FROM src GROUP BY w"
        )
        yield "aggregate_below_window", (
            f"WITH {input_scores}\nSELECT w, d, k, score,\n"
            "       SUM(score) OVER (PARTITION BY w) AS warehouse_score FROM scores"
        ), (
            f"WITH {input_scores},\nwarehouse_totals AS (SELECT w, SUM(v) AS total FROM src GROUP BY w)\n"
            "SELECT s.w, s.d, s.k, s.score, COALESCE(t.total, 0) AS warehouse_score\n"
            "FROM scores s JOIN warehouse_totals t ON s.w IS NOT DISTINCT FROM t.w"
        )


def query_pairs():
    families = {
        "aggregate": nested_aggregates,
        "null_join": null_sensitive_joins,
        "bag_set": bag_set_operations,
        "window": windows,
        "grouping_sets": grouping_sets,
    }
    for family, build in families.items():
        for challenge, control in build():
            yield family, {}, challenge, control
    for boundary, challenge, control in engine_boundaries():
        yield "engine_boundary", {"boundary": boundary}, challenge, control


def main():
    default_output = Path(__file__).resolve().parents[1] / "queries" / "tpcc"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=default_output)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    pairs = list(query_pairs())
    assert len(pairs) == 250
    assert len({sql for _, _, challenge, control in pairs for sql in (challenge, control)}) == 500
    for i, (family, details, challenge, control) in enumerate(pairs, 1):
        pair = f"stress_{i:03d}"
        for variant, sql in (("challenge", challenge), ("control", control)):
            metadata = {"suite": "stress", "family": family, "pair": pair, "variant": variant, **details}
            (args.output / f"{pair}_{variant}.sql").write_text(
                f"-- {json.dumps(metadata)}\n{sql};\n", encoding="utf-8"
            )


if __name__ == "__main__":
    main()
