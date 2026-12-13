-- {"suite": "stress", "family": "null_join", "pair": "stress_099", "variant": "challenge"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
keyed AS (SELECT *, CASE WHEN j % 2 = 0 THEN d END AS nk FROM src),
rhs AS (
    SELECT w, d, nk, v FROM (
        SELECT w, d, nk, v, DENSE_RANK() OVER (PARTITION BY w, d ORDER BY v DESC NULLS LAST) AS rn
        FROM keyed
    ) ranked WHERE rn <= 2
)
SELECT l.w, l.d, l.k, l.nk, COUNT(r.w) AS matches, SUM(r.v) AS total
FROM keyed l LEFT JOIN rhs r ON l.w = r.w AND l.d = r.d AND (l.nk = r.nk OR (l.nk IS NULL AND r.nk IS NULL)) AND r.v > l.v
GROUP BY l.w, l.d, l.k, l.nk;
