-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_230", "variant": "control", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
)
SELECT w, d, k, j AS n FROM src UNION ALL
SELECT w, d, k, j FROM src WHERE j IS NOT NULL;
