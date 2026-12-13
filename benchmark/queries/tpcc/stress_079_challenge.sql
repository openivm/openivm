-- {"suite": "stress", "family": "null_join", "pair": "stress_079", "variant": "challenge"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
keyed AS (SELECT *, CASE WHEN v >= 10 THEN j END AS nk FROM src),
rhs AS (
    SELECT w, d, nk, v FROM (
        SELECT w, d, nk, v, DENSE_RANK() OVER (PARTITION BY w, d ORDER BY v DESC NULLS LAST) AS rn
        FROM keyed
    ) ranked WHERE rn <= 2
)
SELECT l.w, l.d, l.k, l.nk, COUNT(r.w) AS matches, SUM(r.v) AS total
FROM keyed l LEFT JOIN rhs r ON l.w = r.w AND l.d = r.d AND (l.nk = r.nk OR (l.nk IS NULL AND r.nk IS NULL)) AND r.v > l.v
GROUP BY l.w, l.d, l.k, l.nk;
