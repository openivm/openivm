-- {"suite": "stress", "family": "window", "pair": "stress_167", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, 1 + (SELECT COUNT(*) FROM scores t WHERE t.w IS NOT DISTINCT FROM s.w AND t.d IS NOT DISTINCT FROM s.d AND (t.score > s.score OR (t.score = s.score AND (t.w < s.w OR (t.w = s.w AND (t.d < s.d OR (t.d = s.d AND t.k < s.k))))))) AS result FROM scores s)
SELECT * FROM ranked WHERE result <= 3;
