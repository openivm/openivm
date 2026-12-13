-- {"suite": "stress", "family": "engine_boundary", "pair": "stress_230", "variant": "challenge", "boundary": "left_lateral_unnest"}
WITH src AS (
    SELECT o_w_id AS w, o_d_id AS d, o_id AS k,
           o_c_id AS j, CAST(o_ol_cnt AS DECIMAL(18,2)) AS v
    FROM oorder WHERE o_id BETWEEN 1 AND 24
)
SELECT s.w, s.d, s.k, u.n FROM src s LEFT JOIN LATERAL UNNEST(
    CASE WHEN s.j IS NULL THEN CAST([] AS INTEGER[]) ELSE [s.j, s.j] END
) AS u(n) ON TRUE;
