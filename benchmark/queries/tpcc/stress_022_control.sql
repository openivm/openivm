-- {"suite": "stress", "family": "aggregate", "pair": "stress_022", "variant": "control"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
),
district_map AS (
    SELECT d_w_id AS w, d_id AS d, MIN(d_state) AS segment
    FROM district GROUP BY d_w_id, d_id
)
SELECT p.w, m.segment, SUM(v) AS result
FROM src p LEFT JOIN district_map m ON p.w = m.w AND p.d = m.d
GROUP BY p.w, m.segment;
