-- {"suite": "stress", "family": "bag_set", "pair": "stress_124", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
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
SELECT x.w, x.d, x.k, x.n FROM weights x
WHERE EXISTS (SELECT 1 FROM item i WHERE i.i_id = x.k AND i.i_im_id IS NOT NULL);
