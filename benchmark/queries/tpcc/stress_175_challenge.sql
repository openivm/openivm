-- {"suite": "stress", "family": "window", "pair": "stress_175", "variant": "challenge"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, SUM(score) OVER (PARTITION BY w, d ORDER BY score RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS result FROM scores)
SELECT * FROM ranked;
