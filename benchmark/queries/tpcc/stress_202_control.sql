-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_202", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT d, bucket, 0 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY d, bucket HAVING COUNT(*) >= 2
UNION ALL
SELECT d, CAST(NULL AS INTEGER) AS bucket, 0 AS subtotal_d, 1 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY d HAVING COUNT(*) >= 2
UNION ALL
SELECT CAST(NULL AS INTEGER) AS d, bucket, 1 AS subtotal_d, 0 AS subtotal_bucket, COUNT(DISTINCT j) AS result FROM inputs GROUP BY bucket HAVING COUNT(*) >= 2;
