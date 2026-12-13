-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_212", "variant": "challenge"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, bucket, GROUPING(w) AS subtotal_w, GROUPING(bucket) AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs
GROUP BY GROUPING SETS ((w, bucket), (w), (bucket), ());
