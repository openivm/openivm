-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_220", "variant": "control"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, 0 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d, bucket
UNION ALL
SELECT d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d
UNION ALL
SELECT CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs;
