-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_245", "variant": "control", "boundary": "unpartitioned_window"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
)
SELECT w, d, k,
       ROW_NUMBER() OVER (PARTITION BY d ORDER BY score DESC, w, k) AS position
FROM scores WHERE d = 1;
