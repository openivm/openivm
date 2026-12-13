-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_198", "variant": "challenge"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, bucket, GROUPING(w) AS subtotal_w, GROUPING(bucket) AS subtotal_bucket, SUM(v) FILTER (WHERE j IS NOT NULL) AS result FROM inputs
GROUP BY GROUPING SETS ((w, bucket), (w), (bucket), ());
