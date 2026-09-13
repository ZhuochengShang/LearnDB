-- Run from the LearnDB project root, in a fresh in-memory DuckDB session.
-- mkdir -p data/tpch must run first. Do not reuse a partial output directory.
-- Offline dataset preparation only. This is not LearnDB query execution.
INSTALL tpch;
LOAD tpch;
CALL dbgen(sf = 0.1);
COPY customer TO 'data/tpch/customer.parquet' (FORMAT PARQUET);
COPY orders TO 'data/tpch/orders.parquet' (FORMAT PARQUET);
COPY lineitem TO 'data/tpch/lineitem.parquet' (FORMAT PARQUET);
SELECT 'customer' AS table_name, COUNT(*) AS rows FROM customer
UNION ALL SELECT 'orders', COUNT(*) FROM orders
UNION ALL SELECT 'lineitem', COUNT(*) FROM lineitem;
