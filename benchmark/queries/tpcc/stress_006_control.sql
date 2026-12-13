-- {"suite": "stress", "family": "aggregate", "pair": "stress_006", "variant": "control"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
district_map AS (
    SELECT d_w_id AS w, d_id AS d, MIN(d_state) AS segment
    FROM district GROUP BY d_w_id, d_id
)
SELECT p.w, m.segment, SUM(CASE WHEN j IS NULL THEN v ELSE 0 END) AS result
FROM src p LEFT JOIN district_map m ON p.w = m.w AND p.d = m.d
GROUP BY p.w, m.segment;
