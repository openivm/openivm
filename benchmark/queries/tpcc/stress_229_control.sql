-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_229", "variant": "control", "boundary": "distinct_window"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
distinct_counts AS (SELECT w, COUNT(DISTINCT j) AS n FROM src GROUP BY w)
SELECT s.w, s.d, s.k, s.j, c.n FROM src s JOIN distinct_counts c ON s.w IS NOT DISTINCT FROM c.w;
