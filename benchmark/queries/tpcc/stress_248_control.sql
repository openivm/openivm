-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_248", "variant": "control", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
)
SELECT w, d, k, j AS n FROM src UNION ALL
SELECT w, d, k, j FROM src WHERE j IS NOT NULL;
