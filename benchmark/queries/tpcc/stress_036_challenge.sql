-- {"suite": "stress", "family": "aggregate", "pair": "stress_036", "variant": "challenge"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
),
district_map AS (
    SELECT d_w_id AS w, d_id AS d, MIN(d_state) AS segment
    FROM district GROUP BY d_w_id, d_id
),
totals AS (SELECT w, d, k, SUM(CASE WHEN j IS NULL THEN v ELSE 0 END) AS part FROM src GROUP BY w, d, k)
SELECT p.w, m.segment, SUM(p.part) AS result
FROM totals p LEFT JOIN district_map m ON p.w = m.w AND p.d = m.d
GROUP BY p.w, m.segment;
