-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_244", "variant": "control", "boundary": "aggregate_below_window"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
warehouse_totals AS (SELECT w, SUM(v) AS total FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.score, COALESCE(t.total, 0) AS warehouse_score
FROM scores s JOIN warehouse_totals t ON s.w IS NOT DISTINCT FROM t.w;
