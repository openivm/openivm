-- {"suite": "stress", "family": "bag_set", "pair": "stress_107", "variant": "control"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
pending AS (SELECT no_w_id AS w, no_d_id AS d, no_o_id AS k FROM new_order),
left_counts AS (SELECT w, d, k, COUNT(*) AS n FROM src GROUP BY w, d, k),
right_counts AS (SELECT w, d, k, COUNT(*) AS n FROM pending GROUP BY w, d, k),
weights AS (
    SELECT l.w, l.d, l.k, LEAST(l.n, COALESCE(r.n, 0)) AS n
    FROM left_counts l LEFT JOIN right_counts r
      ON l.w IS NOT DISTINCT FROM r.w AND l.d IS NOT DISTINCT FROM r.d
     AND l.k IS NOT DISTINCT FROM r.k
    WHERE LEAST(l.n, COALESCE(r.n, 0)) > 0
)
SELECT x.w, x.d, MIN(m.d_tax) AS tax, SUM(x.n) AS n FROM weights x
LEFT JOIN district m ON x.w = m.d_w_id AND x.d = m.d_id GROUP BY x.w, x.d;
