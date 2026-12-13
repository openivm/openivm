-- {"suite": "stress", "family": "window", "pair": "stress_176", "variant": "control"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, 1 + (SELECT COUNT(*) FROM scores t WHERE t.w IS NOT DISTINCT FROM s.w AND t.d IS NOT DISTINCT FROM s.d AND (t.score > s.score OR (t.score = s.score AND (t.w < s.w OR (t.w = s.w AND (t.d < s.d OR (t.d = s.d AND t.k < s.k))))))) AS result FROM scores s)
SELECT * FROM ranked WHERE result <= 3;
