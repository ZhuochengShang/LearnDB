-- Day 1: write this query yourself.
-- Input: orders registered from data/tpch/orders.parquet.
-- Keep orders with o_totalprice > 100000.
-- Group by o_custkey and sum o_totalprice AS total_order_value.
-- Sort total_order_value descending, then o_custkey ascending; take 10.
-- Predict: output columns, maximum rows, stateful operators.
-- TODO: SQL here.
SELECT
    o_custkey,
    SUM(o_totalprice) AS total_order_value
FROM orders
WHERE o_totalprice > 100000
GROUP BY o_custkey
ORDER BY total_order_value DESC, o_custkey ASC
LIMIT 10;
