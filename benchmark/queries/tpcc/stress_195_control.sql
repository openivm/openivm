-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_195", "variant": "control"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, 0 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY d, bucket HAVING COUNT(*) >= 2
UNION ALL
SELECT d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY d HAVING COUNT(*) >= 2
UNION ALL
SELECT CAST(NULL AS INTEGER) AS d, bucket, 1 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY bucket HAVING COUNT(*) >= 2;
