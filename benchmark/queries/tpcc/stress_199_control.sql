-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_199", "variant": "control"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, 0 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d, bucket
UNION ALL
SELECT d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d
UNION ALL
SELECT CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs;
