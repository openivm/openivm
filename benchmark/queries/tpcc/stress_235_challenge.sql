-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_235", "variant": "challenge", "boundary": "distinct_window"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
)
SELECT w, d, k, j, COUNT(DISTINCT j) OVER (PARTITION BY w) AS n FROM src;
