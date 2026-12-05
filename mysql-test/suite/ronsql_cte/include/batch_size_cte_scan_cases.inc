# batch_size_cte_scan_cases.inc — statements that scan a CTE whose rows
# stay in the data nodes: the groups go from DBLQH to DBSPJ as the parent
# rows of the next table, none to the NDB API.  DBSPJ chooses the batch of
# such a scan, as for a table (Dbspj::setLocalBatchSizes: 990 rows, where
# the NDB API allows 256), and DBLQH takes real-time breaks between the
# rows of a batch (Dblqh::cteScanEmitResults).
#
# The CTE has one group per order, 1500 on the data nodes together, so a
# part of it is more than 256 groups on the topologies of up to four data
# nodes.
#
# The table below the scanned CTE is read by key in every case: RonSQL
# refuses a scanned table there ("A scan below a CTE scan is not
# supported"), so the groups of a CTE scan are never the key ranges of a
# scan.
#
# Sourced by batch_size_cases.inc (with the batch the NDB API sent and
# with the batch DBSPJ chooses) and by body_batch_size_break.inc (a
# real-time break after every group).  Every statement is strict-diffed
# against MySQL.

DELIMITER |;

--echo
--echo === bs-10: scan of a CTE, a table read by key below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n, SUM(o.o_shippriority) AS sp
  FROM orders AS o
  GROUP BY o.o_orderkey)
SELECT o2.o_orderstatus, COUNT(*), SUM(a.n), SUM(a.sp)
FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-11: CTE body that scans a CTE, a table read by key below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_custkey AS ck, COUNT(*) AS n2, SUM(o2.o_shippriority) AS sp
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  GROUP BY o2.o_custkey)
SELECT COUNT(*) AS cnt, SUM(b.n2) AS sn, SUM(b.sp) AS ss
FROM customer AS c JOIN b ON b.ck = c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bs-12: bs-11 with PARALLEL_SCANS = 16 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 16
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_custkey AS ck, COUNT(*) AS n2, SUM(o2.o_shippriority) AS sp
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  GROUP BY o2.o_custkey)
SELECT COUNT(*) AS cnt, SUM(b.n2) AS sn, SUM(b.sp) AS ss
FROM customer AS c JOIN b ON b.ck = c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

DELIMITER ;|
