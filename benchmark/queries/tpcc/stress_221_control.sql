-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_221", "variant": "control", "boundary": "unpartitioned_window"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
)
SELECT w, d, k,
       ROW_NUMBER() OVER (PARTITION BY d ORDER BY score DESC, w, k) AS position
FROM scores WHERE d = 1;
