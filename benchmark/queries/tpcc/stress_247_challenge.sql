-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_247", "variant": "challenge", "boundary": "distinct_window"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
)
SELECT w, d, k, j, COUNT(DISTINCT j) OVER (PARTITION BY w) AS n FROM src;
