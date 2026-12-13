-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_248", "variant": "challenge", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT h_c_w_id AS w, h_c_d_id AS d, h_c_id AS k,
           h_d_id AS j, CAST(h_amount AS DECIMAL(18,2)) AS v
    FROM history WHERE h_c_id BETWEEN 1 AND 24
)
SELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(
    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END
) AS u(n) ON TRUE;
