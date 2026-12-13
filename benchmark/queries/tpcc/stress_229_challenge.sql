-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_229", "variant": "challenge", "boundary": "distinct_window"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
)
SELECT w, d, k, j, COUNT(DISTINCT j) OVER (PARTITION BY w) AS n FROM src;
