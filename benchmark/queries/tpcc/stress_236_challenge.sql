-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_236", "variant": "challenge", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT c_w_id AS w, c_d_id AS d, c_id AS k,
           c_payment_cnt AS j, CAST(c_balance AS DECIMAL(18,2)) AS v
    FROM customer WHERE c_id BETWEEN 1 AND 24
)
SELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(
    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END
) AS u(n) ON TRUE;
