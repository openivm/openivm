-- {"suite": "stress", "family": "window", "pair": "stress_184", "variant": "challenge"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, SUM(score) OVER (PARTITION BY w, d ORDER BY score RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS result FROM scores)
SELECT * FROM ranked;
