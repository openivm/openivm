-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_219", "variant": "control"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, bucket, 0 AS subtotal_w, 0 AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs GROUP BY w, bucket
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_w, 1 AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs GROUP BY w
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, bucket, 1 AS subtotal_w, 0 AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs GROUP BY bucket
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_w, 1 AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs;
