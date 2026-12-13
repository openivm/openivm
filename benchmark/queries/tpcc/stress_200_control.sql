-- {"suite": "stress", "family": "grouping_sets", "pair": "stress_200", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
inputs AS (SELECT *, NULLIF(j % 3, 0) AS bucket FROM src)
SELECT w, d, 0 AS subtotal_w, 0 AS subtotal_d, SUM(v) AS result FROM inputs GROUP BY w, d
UNION ALL
SELECT w, CAST(NULL AS INTEGER) AS d, 0 AS subtotal_w, 1 AS subtotal_d, SUM(v) AS result FROM inputs GROUP BY w
UNION ALL
SELECT CAST(NULL AS INTEGER) AS w, CAST(NULL AS INTEGER) AS d, 1 AS subtotal_w, 1 AS subtotal_d, SUM(v) AS result FROM inputs;
