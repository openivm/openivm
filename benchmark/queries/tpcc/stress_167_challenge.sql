-- {"suite": "stress", "family": "window", "pair": "stress_167", "variant": "challenge"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, ROW_NUMBER() OVER (PARTITION BY w, d ORDER BY score DESC, w, d, k) AS result FROM scores)
SELECT * FROM ranked WHERE result <= 3;
