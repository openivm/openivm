-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_204", "variant": "challenge"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, bucket, GROUPING(w) AS subtotal_w, GROUPING(d) AS subtotal_d, GROUPING(bucket) AS subtotal_bucket, MAX(v) AS result FROM inputs
GROUP BY GROUPING SETS ((w, d), (w, bucket), ()) HAVING MAX(v) >= 1;
