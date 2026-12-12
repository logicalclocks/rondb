# batch_size_cases.inc — the statements of body_batch_size.inc, which runs
# them once with the batch the NDB API sent and once with the batch DBSPJ
# chooses (DUMP 2652).  Every statement is strict-diffed against MySQL.

DELIMITER |;

--echo
--echo === bs-1: first table over a batch, a table read by key below it ===

# lineitem has 3000 rows and one worker scans all of it, so the first
# table needs several batches.
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT p.p_brand, COUNT(*), SUM(l.l_quantity)
FROM lineitem AS l JOIN part AS p ON p.p_partkey = l.l_partkey
GROUP BY p.p_brand;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-2: joined table over a batch, a table read by key below it ===

# The 100 parts are one batch; their 3000 lineitem rows are several.
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT p.p_brand, COUNT(*), SUM(o.o_shippriority)
FROM part AS p JOIN lineitem AS l ON l.l_partkey = p.p_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY p.p_brand;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-3: the same with two fragments at once ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 2
let $QUERY=
SELECT p.p_brand, COUNT(*), SUM(o.o_shippriority)
FROM part AS p JOIN lineitem AS l ON l.l_partkey = p.p_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY p.p_brand;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-4: three scanned tables ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-5: five scanned tables, a joined scan over a batch with a scan below it ===

# Five scanned tables share the 4096 rows of the join, 819 each.  The
# 1500 rows of orders are more than that, and each batch of them is the
# keys of the scan of orders below.
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT r.r_regionkey, COUNT(*), SUM(o2.o_shippriority)
FROM region AS r JOIN nation AS n ON n.n_regionkey = r.r_regionkey
JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN orders AS o2 ON o2.o_custkey = o.o_custkey
GROUP BY r.r_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-6: CTE body of one table over a batch, read by key ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT l.l_partkey AS k, COUNT(*) AS n, SUM(l.l_quantity) AS q
  FROM lineitem AS l
  GROUP BY l.l_partkey)
SELECT COUNT(*) AS cnt, SUM(a.n) AS sn, SUM(a.q) AS sq
FROM part AS p JOIN a ON a.k = p.p_partkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-7: CTE body with a joined scan, read by key ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT c.c_nationkey AS k, COUNT(*) AS n
  FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
  GROUP BY c.c_nationkey)
SELECT COUNT(*) AS cnt, SUM(a.n) AS sn
FROM nation AS na JOIN a ON a.k = na.n_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-8: joined table over a batch, PARALLEL_SCANS = 16 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 16
let $QUERY=
SELECT p.p_brand, COUNT(*), SUM(o.o_shippriority)
FROM part AS p JOIN lineitem AS l ON l.l_partkey = p.p_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY p.p_brand;|
--source suite/ronsql/include/ronsql_compare.inc

DELIMITER ;|

# bs-10 to bs-21: scans of a CTE whose rows stay in the data nodes.
--source suite/ronsql_cte/include/batch_size_cte_scan_cases.inc
