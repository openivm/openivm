-- {"suite": "stress", "family": "null_join", "pair": "stress_089", "variant": "challenge"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
keyed AS (SELECT *, CASE WHEN v < 50 THEN k END AS nk FROM src),
rhs AS (
    SELECT w, d, nk, v FROM (
        SELECT w, d, nk, v, DENSE_RANK() OVER (PARTITION BY w, d ORDER BY v DESC NULLS LAST) AS rn
        FROM keyed
    ) ranked WHERE rn <= 2
)
SELECT l.w, l.d, l.k, l.nk, COUNT(r.w) AS matches, SUM(r.v) AS total
FROM keyed l LEFT JOIN rhs r ON l.w = r.w AND l.d = r.d AND (l.nk = r.nk OR (l.nk IS NULL AND r.nk IS NULL)) AND r.v > l.v
GROUP BY l.w, l.d, l.k, l.nk;
