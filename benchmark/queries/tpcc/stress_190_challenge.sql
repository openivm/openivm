-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_190", "variant": "challenge"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, bucket, GROUPING(w) AS subtotal_w, GROUPING(d) AS subtotal_d, GROUPING(bucket) AS subtotal_bucket, MAX(v) AS result FROM inputs
GROUP BY GROUPING SETS ((w, d), (w, bucket), ()) HAVING MAX(v) >= 1;
