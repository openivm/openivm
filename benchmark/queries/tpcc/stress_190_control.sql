-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_190", "variant": "control"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_w, 0 AS subtotal_d, 1 AS subtotal_bucket, MAX(v) AS result FROM inputs GROUP BY w, d HAVING MAX(v) >= 1
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS d, bucket, 0 AS subtotal_w, 1 AS subtotal_d, 0 AS subtotal_bucket, MAX(v) AS result FROM inputs GROUP BY w, bucket HAVING MAX(v) >= 1
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_w, 1 AS subtotal_d, 1 AS subtotal_bucket, MAX(v) AS result FROM inputs HAVING MAX(v) >= 1;
