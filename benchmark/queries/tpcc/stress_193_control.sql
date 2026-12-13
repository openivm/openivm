-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_193", "variant": "control"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, 0 AS subtotal_w, 0 AS subtotal_d, SUM(v) AS result FROM inputs GROUP BY w, d
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS d, 0 AS subtotal_w, 1 AS subtotal_d, SUM(v) AS result FROM inputs GROUP BY w
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, CAST(NULL AS INTEGER) AS d, 1 AS subtotal_w, 1 AS subtotal_d, SUM(v) AS result FROM inputs;
