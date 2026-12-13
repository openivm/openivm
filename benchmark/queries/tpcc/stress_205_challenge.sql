-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_205", "variant": "challenge"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, bucket, GROUPING(w) AS subtotal_w, GROUPING(bucket) AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs
GROUP BY GROUPING SETS ((w, bucket), (w), (bucket), ());
