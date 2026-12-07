-- Q1: date-range revenue (3 days), grouped by day.
-- The selective pattern that order_date partitioning prunes:
-- 38.9 MB -> 5.8 MB scanned at 3.9M rows (Phase 3, benchmarks/results-phase3.md).
SELECT to_date(order_ts) AS day, sum(line_total) AS revenue
FROM gold_obt
WHERE order_ts >= '2024-03-10' AND order_ts < '2024-03-13'
GROUP BY to_date(order_ts)
ORDER BY day;
