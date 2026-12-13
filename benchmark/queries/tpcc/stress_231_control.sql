-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_231", "variant": "control", "boundary": "regression_aggregate"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
)
SELECT w, COUNT(*) FILTER (WHERE v IS NOT NULL AND j IS NOT NULL) AS n FROM src GROUP BY w;
