-- {"suite": "stress", "family": "window", "pair": "stress_184", "variant": "control"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, (SELECT SUM(t.score) FROM scores t WHERE t.w IS NOT DISTINCT FROM s.w AND t.d IS NOT DISTINCT FROM s.d AND t.score BETWEEN s.score - 10 AND s.score) AS result FROM scores s)
SELECT * FROM ranked;
