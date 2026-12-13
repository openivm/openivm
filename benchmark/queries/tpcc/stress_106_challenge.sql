-- {"suite": "stress", "family": "bag_set", "pair": "stress_106", "variant": "challenge"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
pending AS (SELECT no_w_id AS w, no_d_id AS d, no_o_id AS k FROM new_order),
selected AS (
    SELECT w, d, k FROM src INTERSECT ALL SELECT w, d, k FROM pending
),
weights AS (SELECT w, d, k, COUNT(*) AS n FROM selected GROUP BY w, d, k)
SELECT x.w, x.d, SUM(x.n) AS n FROM weights x
JOIN src s ON x.w = s.w AND x.d = s.d AND x.k = s.k GROUP BY x.w, x.d;
