-- {"suite": "stress", "family": "window", "pair": "stress_157", "variant": "challenge"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, SUM(score) OVER (PARTITION BY w, d ORDER BY score RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS result FROM scores)
SELECT * FROM ranked;
