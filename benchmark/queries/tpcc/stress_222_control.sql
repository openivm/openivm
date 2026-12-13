-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_222", "variant": "control", "boundary": "recursive_cte"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
p0 AS (SELECT w, d, k FROM scores WHERE k = 1),
p1 AS (SELECT s.* FROM p0 p JOIN scores s ON p.w = s.w AND p.d = s.d AND s.k = p.k + 1),
p2 AS (SELECT s.* FROM p1 p JOIN scores s ON p.w = s.w AND p.d = s.d AND s.k = p.k + 1)
SELECT w, d, k, 0 AS depth FROM p0 UNION ALL
SELECT w, d, k, 1 AS depth FROM p1 UNION ALL SELECT w, d, k, 2 AS depth FROM p2;
