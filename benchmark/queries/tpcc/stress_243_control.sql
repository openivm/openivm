-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_243", "variant": "control", "boundary": "regression_aggregate"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
)
SELECT w, COUNT(*) FILTER (WHERE v IS NOT NULL AND j IS NOT NULL) AS n FROM src GROUP BY w;
