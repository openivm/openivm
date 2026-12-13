-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_187", "variant": "challenge"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, bucket, GROUPING(w) AS subtotal_w, GROUPING(bucket) AS subtotal_bucket, COUNT(DISTINCT k) AS result FROM inputs
GROUP BY GROUPING SETS ((w, bucket), (bucket), ());
