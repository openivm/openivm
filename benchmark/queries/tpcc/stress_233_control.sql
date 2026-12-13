-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_233", "variant": "control", "boundary": "unpartitioned_window"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
)
SELECT w, d, k,
       ROW_NUMBER() OVER (PARTITION BY d ORDER BY score DESC, w, k) AS position
FROM scores WHERE d = 1;
