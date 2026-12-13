-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_196", "variant": "control"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, bucket, 0 AS subtotal_w, 0 AS subtotal_d, 0 AS subtotal_bucket, MIN(v) AS result FROM inputs GROUP BY w, d, bucket
UNION ALL
SELECT w, d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_w, 0 AS subtotal_d, 1 AS subtotal_bucket, MIN(v) AS result FROM inputs GROUP BY w, d
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_w, 1 AS subtotal_d, 1 AS subtotal_bucket, MIN(v) AS result FROM inputs GROUP BY w;
