-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_247", "variant": "control", "boundary": "distinct_window"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
distinct_counts AS (SELECT w, COUNT(DISTINCT j) AS n FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.j, c.n FROM src s JOIN distinct_counts c ON s.w IS NOT DISTINCT FROM c.w;
