-- Q2: per-customer lookup (one median-activity customer in the bench).
-- The selective pattern that ZORDER(customer_id) + OPTIMIZE capped at
-- 16 MB files serves: 29.8 MB -> 3.5 MB scanned at 3.9M rows.
-- With default OPTIMIZE (one file) it scanned 28.1 MB — see ADR 0001.
SELECT count(*) AS lines, round(sum(line_total), 2) AS revenue
FROM gold_obt
WHERE customer_id = 7946;
