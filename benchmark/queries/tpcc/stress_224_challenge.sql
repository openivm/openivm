-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_224", "variant": "challenge", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT ol_w_id AS w, ol_d_id AS d, ol_o_id AS k,
           ol_i_id AS j, CAST(ol_amount AS DECIMAL(18,2)) AS v
    FROM order_line WHERE ol_o_id BETWEEN 1 AND 24
)
SELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(
    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END
) AS u(n) ON TRUE;
