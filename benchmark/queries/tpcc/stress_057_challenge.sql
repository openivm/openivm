-- {"suite": "stress", "family": "null_join", "pair": "stress_057", "variant": "challenge"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
keyed AS (SELECT *, NULLIF(j, 1) AS nk FROM src),
rhs AS (
    SELECT w, d, nk, v FROM keyed WHERE v >= 0
    UNION ALL SELECT w, d, nk, v FROM keyed WHERE v < 0 OR v IS NULL
)
SELECT l.w, l.d, l.k, l.nk, COUNT(r.w) AS matches, SUM(r.v) AS total
FROM keyed l LEFT JOIN rhs r ON l.w = r.w AND l.d = r.d AND (l.nk = r.nk OR (l.nk IS NULL AND r.nk IS NULL)) AND r.v > l.v
GROUP BY l.w, l.d, l.k, l.nk;
