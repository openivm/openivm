-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_238", "variant": "control", "boundary": "aggregate_below_window"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
warehouse_totals AS (SELECT w, SUM(v) AS total FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.score, COALESCE(t.total, 0) AS warehouse_score
FROM scores s JOIN warehouse_totals t ON s.w IS NOT DISTINCT FROM t.w;
