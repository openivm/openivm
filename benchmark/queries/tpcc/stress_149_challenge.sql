-- {"suite": "stress", "family": "window", "pair": "stress_149", "variant": "challenge"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
),
scores AS (
    SELECT w, d, k, COALESCE(SUM(v), 0) AS score
    FROM src GROUP BY w, d, k
),
ranked AS (SELECT w, d, k, score, ROW_NUMBER() OVER (PARTITION BY w, d ORDER BY score DESC, w, d, k) AS result FROM scores)
SELECT * FROM ranked WHERE result <= 3;
