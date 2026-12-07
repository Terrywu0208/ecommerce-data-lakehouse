-- Q3: top products by category — the full-scan control.
-- Flat on every layout measured (partitioned / Z-ordered / plain),
-- which is the point: the layouts do not tax patterns they are not
-- aimed at.
SELECT product_name, category, sum(line_total) AS revenue
FROM gold_obt
GROUP BY product_name, category
ORDER BY revenue DESC
LIMIT 10;
