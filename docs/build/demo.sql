-- Create openivm_generated_sql in the working directory before running.
SET openivm_files_path = 'openivm_generated_sql';

CREATE TABLE sales (region VARCHAR, product VARCHAR, amount INT);
INSERT INTO sales VALUES ('US', 'Widget', 100), ('EU', 'Gadget', 200);

CREATE MATERIALIZED VIEW regional_totals AS
    SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
    FROM sales GROUP BY region;

-- Batch changes before refreshing once.
INSERT INTO sales VALUES ('US', 'Bolt', 50), ('JP', 'Gear', 300);
UPDATE sales SET amount = 110 WHERE product = 'Widget';
DELETE FROM sales WHERE product = 'Gadget';
PRAGMA refresh('regional_totals');

SELECT * FROM regional_totals ORDER BY region;
-- JP | 300 | 1
-- US | 160 | 2

WITH expected AS (
    SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales GROUP BY region
)
SELECT CASE WHEN EXISTS (
    (SELECT * FROM regional_totals EXCEPT ALL SELECT * FROM expected)
    UNION ALL
    (SELECT * FROM expected EXCEPT ALL SELECT * FROM regional_totals)
) THEN error('regional_totals differs from the base query') ELSE 'PASS' END AS bag_check;
