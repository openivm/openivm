-- {"suite": "stress", "family": "aggregate", "pair": "stress_046", "variant": "challenge"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
),
district_map AS (
    SELECT d_w_id AS w, d_id AS d, MIN(d_state) AS segment
    FROM district GROUP BY d_w_id, d_id
),
totals AS (SELECT w, d, k, SUM(CASE WHEN j IS NULL THEN v ELSE 0 END) AS part FROM src GROUP BY w, d, k)
SELECT p.w, m.segment, SUM(p.part) AS result
FROM totals p LEFT JOIN district_map m ON p.w = m.w AND p.d = m.d
GROUP BY p.w, m.segment;
