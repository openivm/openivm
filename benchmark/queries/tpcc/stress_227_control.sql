-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_227", "variant": "control", "boundary": "unpartitioned_window"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
)
SELECT w, d, k,
       ROW_NUMBER() OVER (PARTITION BY d ORDER BY score DESC, w, k) AS position
FROM scores WHERE d = 1;
