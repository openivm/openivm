-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_223", "variant": "control", "boundary": "distinct_window"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
distinct_counts AS (SELECT w, COUNT(DISTINCT j) AS n FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.j, c.n FROM src s JOIN distinct_counts c ON s.w IS NOT DISTINCT FROM c.w;
