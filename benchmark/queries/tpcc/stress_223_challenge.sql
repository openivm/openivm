-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_223", "variant": "challenge", "boundary": "distinct_window"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
)
SELECT w, d, k, j, COUNT(DISTINCT j) OVER (PARTITION BY w) AS n FROM src;
