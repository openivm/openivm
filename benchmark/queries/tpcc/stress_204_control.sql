-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_204", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_w, 0 AS subtotal_d, 1 AS subtotal_bucket, MAX(v) AS result FROM inputs GROUP BY w, d HAVING MAX(v) >= 1
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS d, bucket, 0 AS subtotal_w, 1 AS subtotal_d, 0 AS subtotal_bucket, MAX(v) AS result FROM inputs GROUP BY w, bucket HAVING MAX(v) >= 1
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, CAST(NULL AS INTEGER) AS d, CAST(NULL AS INTEGER) AS bucket, 1 AS subtotal_w, 1 AS subtotal_d, 1 AS subtotal_bucket, MAX(v) AS result FROM inputs HAVING MAX(v) >= 1;
