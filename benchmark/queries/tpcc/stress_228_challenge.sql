-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_228", "variant": "challenge", "boundary": "recursive_cte"}
WITH RECURSIVE src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
paths(w, d, k, depth) AS (
    SELECT w, d, k, 0 FROM scores WHERE k = 1
    UNION ALL
    SELECT s.w, s.d, s.k, p.depth + 1 FROM paths p JOIN scores s
      ON p.w = s.w AND p.d = s.d AND s.k = p.k + 1 WHERE p.depth < 2
)
SELECT * FROM paths;
