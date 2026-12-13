-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_216", "variant": "challenge"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, GROUPING(d) AS subtotal_d, GROUPING(bucket) AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs
GROUP BY GROUPING SETS ((d, bucket), (d), (bucket)) HAVING COUNT(*) >= 2;
