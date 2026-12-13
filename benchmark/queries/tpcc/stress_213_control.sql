-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_213", "variant": "control"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, 0 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d, bucket
UNION ALL
SELECT d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs GROUP BY d
UNION ALL
SELECT CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT k) FILTER (WHERE v >= 10) AS result FROM inputs;
