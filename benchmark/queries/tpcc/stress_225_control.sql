-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_225", "variant": "control", "boundary": "regression_aggregate"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
)
SELECT w, COUNT(*) FILTER (WHERE v IS NOT NULL AND j IS NOT NULL) AS n FROM src GROUP BY w;
