-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_242", "variant": "challenge", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT s_w_id AS w, 1 + s_i_id % 4 AS d, s_i_id AS k,
           s_order_cnt AS j, CAST(s_quantity AS DECIMAL(18,2)) AS v
    FROM stock WHERE s_i_id BETWEEN 1 AND 24
)
SELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(
    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END
) AS u(n) ON TRUE;
