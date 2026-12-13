-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_235", "variant": "control", "boundary": "distinct_window"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
distinct_counts AS (SELECT w, COUNT(DISTINCT j) AS n FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.j, c.n FROM src s JOIN distinct_counts c ON s.w IS NOT DISTINCT FROM c.w;
